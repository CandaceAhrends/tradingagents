//! Bare-minimum ingester: Massive WS -> route each event by ticker first letter
//! -> micro-batch per bucket -> publish raw bytes to NATS. No parsing beyond
//! locating "sym", no re-serialization, no calculations.

use std::{env, time::Duration};

use anyhow::{bail, Context, Result};
use async_nats::Subject;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use memchr::memmem::Finder;
use serde_json::value::RawValue;
use tokio::time::MissedTickBehavior;
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};

const NO_BUCKET: u8 = u8::MAX;

struct Config {
    ws_url: String,
    api_key: String,
    subscribe: String,
    nats_url: String,
    prefix: String,
    names: Vec<String>,   // bucket names, last one is "OTHER"
    letter_map: [u8; 26], // 'A'..'Z' -> bucket index
    flush_max_msgs: usize,
    flush_max_ms: u64,
}

fn opt(k: &str, d: &str) -> String {
    env::var(k).unwrap_or_else(|_| d.to_string())
}

/// Bucket names (last one "OTHER") and the 'A'..'Z' -> bucket index map, from BUCKET_MAP or
/// BUCKET_SIZE. market-data-consumer/src/workers/buckets.py applies the same rules.
fn buckets_from_env() -> Result<(Vec<String>, [u8; 26])> {
    // Build ranges from BUCKET_MAP ("A,B-C,...") or BUCKET_SIZE (letters per bucket)
    let ranges: Vec<(u8, u8)> = match env::var("BUCKET_MAP").ok().filter(|s| !s.trim().is_empty()) {
        Some(map) => map
            .split(',')
            .map(|r| {
                let r = r.trim().as_bytes();
                match r {
                    [a] => Ok((*a, *a)),
                    [a, b'-', b] => Ok((*a, *b)),
                    _ => bail!("bad BUCKET_MAP entry: {}", String::from_utf8_lossy(r)),
                }
            })
            .collect::<Result<_>>()?,
        None => {
            let size: u8 = opt("BUCKET_SIZE", "3").parse()?;
            if size == 0 {
                bail!("BUCKET_SIZE must be >= 1");
            }
            (b'A'..=b'Z')
                .step_by(size as usize)
                .map(|s| (s, s.saturating_add(size - 1).min(b'Z')))
                .collect()
        }
    };

    let mut letter_map = [NO_BUCKET; 26];
    let mut names = Vec::new();
    for (i, &(a, b)) in ranges.iter().enumerate() {
        let (a, b) = (a.to_ascii_uppercase(), b.to_ascii_uppercase());
        if !(a.is_ascii_uppercase() && b.is_ascii_uppercase() && a <= b) {
            bail!("bad bucket range {}-{}", a as char, b as char);
        }
        for c in a..=b {
            if letter_map[(c - b'A') as usize] != NO_BUCKET {
                bail!("letter {} in two buckets", c as char);
            }
            letter_map[(c - b'A') as usize] = i as u8;
        }
        names.push(if a == b {
            (a as char).to_string()
        } else {
            format!("{}-{}", a as char, b as char)
        });
    }
    if let Some(i) = letter_map.iter().position(|&x| x == NO_BUCKET) {
        bail!(
            "letter {} not assigned to any bucket",
            (b'A' + i as u8) as char
        );
    }
    names.push("OTHER".into()); // non A-Z / missing sym / status messages
    Ok((names, letter_map))
}

impl Config {
    fn from_env() -> Result<Self> {
        let get = |k: &str| env::var(k).with_context(|| format!("missing {k}"));
        let (names, letter_map) = buckets_from_env()?;

        Ok(Self {
            ws_url: get("MASSIVE_WS_URL")?,
            api_key: get("MASSIVE_API_KEY")?,
            // Per-second aggregates: the delayed plan rejects T.* (trades) with "not authorized".
            subscribe: opt("MASSIVE_SUBSCRIBE", "A.*"),
            nats_url: opt("NATS_URL", "nats://127.0.0.1:4222"),
            prefix: opt("SUBJECT_PREFIX", "trades.raw"),
            names,
            letter_map,
            flush_max_msgs: opt("FLUSH_MAX_MSGS", "500").parse()?,
            flush_max_ms: opt("FLUSH_MAX_MS", "5").parse()?,
        })
    }

    #[inline(always)]
    fn bucket_of(&self, first: u8) -> usize {
        if first.is_ascii_uppercase() {
            self.letter_map[(first - b'A') as usize] as usize
        } else {
            self.names.len() - 1
        }
    }
}

/// Raw events concatenated into a JSON array: [ev,ev,ev]
struct Bucket {
    subject: Subject,
    buf: Vec<u8>,
    count: usize,
    cap: usize,
}

impl Bucket {
    #[inline(always)]
    fn push(&mut self, ev: &[u8]) {
        self.buf.push(if self.count == 0 { b'[' } else { b',' });
        self.buf.extend_from_slice(ev);
        self.count += 1;
    }
    fn take(&mut self) -> Option<Bytes> {
        if self.count == 0 {
            return None;
        }
        self.buf.push(b']');
        self.count = 0;
        Some(Bytes::from(std::mem::replace(
            &mut self.buf,
            Vec::with_capacity(self.cap),
        )))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let cfg = Config::from_env()?;
    // Core publishes only. The JetStream stream and consumers belong to the workers
    // (market-data-consumer: workers-setup / workers-launch); run that first so the stream
    // exists and stores the very first batches.
    let nats = async_nats::connect(&cfg.nats_url).await?;

    let mut buckets: Vec<Bucket> = cfg
        .names
        .iter()
        .map(|n| Bucket {
            subject: Subject::from(format!("{}.{}", cfg.prefix, n)),
            buf: Vec::with_capacity(cfg.flush_max_msgs * 128),
            count: 0,
            cap: cfg.flush_max_msgs * 128,
        })
        .collect();

    // Reconnect forever; buckets are flushed on every timer tick so nothing is held long.
    loop {
        if let Err(e) = run(&cfg, &nats, &mut buckets).await {
            eprintln!("ws session ended: {e:#}; reconnecting in 1s");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run(cfg: &Config, nats: &async_nats::Client, buckets: &mut [Bucket]) -> Result<()> {
    // claud-inst:DO not remove `true` = disable Nagle (TCP_NODELAY) on the WS socket. Plain connect_async() leaves it on.
    // claud-inst:DO not remove allow tcp packets to go out immediately rather than stay buffered
    // claud-inst:DO not remove these comments
    let (mut ws, _) = connect_async_with_config(cfg.ws_url.as_str(), None, true).await?;
    ws.send(Message::Text(
        format!(r#"{{"action":"auth","params":"{}"}}"#, cfg.api_key).into(),
    ))
    .await?;
    ws.send(Message::Text(
        format!(r#"{{"action":"subscribe","params":"{}"}}"#, cfg.subscribe).into(),
    ))
    .await?;

    let sym = Finder::new(br#""sym":""#);
    let sym_len = br#""sym":""#.len();
    let mut tick = tokio::time::interval(Duration::from_millis(cfg.flush_max_ms));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            msg = ws.next() => {
                let text = match msg {
                    Some(Ok(Message::Text(t))) => t,
                    Some(Ok(Message::Close(_))) | None => bail!("socket closed"),
                    Some(Ok(_)) => continue,              // ping/pong handled by tungstenite
                    Some(Err(e)) => return Err(e.into()),
                };
                // Splits the frame into per-event slices without parsing their contents.
                let events: Vec<&RawValue> = serde_json::from_str(text.as_str())?;
                for ev in events {
                    let b = ev.get().as_bytes();
                    let first = sym.find(b).and_then(|i| b.get(i + sym_len).copied()).unwrap_or(0);
                    let bk = &mut buckets[cfg.bucket_of(first)];
                    bk.push(b);
                    if bk.count >= cfg.flush_max_msgs {
                        if let Some(p) = bk.take() {
                            nats.publish(bk.subject.clone(), p).await?;
                        }
                    }
                }
            }
            _ = tick.tick() => {
                for bk in buckets.iter_mut() {
                    if let Some(p) = bk.take() {
                        nats.publish(bk.subject.clone(), p).await?;
                    }
                }
            }
        }
    }
}
