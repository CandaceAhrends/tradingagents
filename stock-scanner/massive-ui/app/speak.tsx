"use client";

import { useEffect, useState } from "react";

/**
 * Read-aloud for agent comments. Audio comes from the text reader process (/api/speak, macOS
 * voices); if that isn't running, the browser's own speech is used instead. One comment plays at
 * a time: starting another stops the one playing.
 */

type Playing = { id: number; stop: () => void };
let current: Playing | null = null;
let nextId = 1;
const listeners = new Set<() => void>();
const notify = () => listeners.forEach((l) => l());

function stopAll() {
  current?.stop();
  current = null;
  notify();
}

async function play(id: number, text: string, onState: (s: "loading" | "playing") => void) {
  stopAll();
  let cancelled = false;
  const ctrl = new AbortController();
  current = { id, stop: () => { cancelled = true; ctrl.abort(); } };
  onState("loading");
  notify();
  const done = () => {
    if (current?.id === id) {
      current = null;
      notify();
    }
  };
  try {
    const r = await fetch("/api/speak", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ text }),
      signal: ctrl.signal,
    });
    if (!r.ok) throw new Error(String(r.status));
    const url = URL.createObjectURL(await r.blob());
    if (cancelled) return URL.revokeObjectURL(url);
    const audio = new Audio(url);
    const end = () => {
      URL.revokeObjectURL(url);
      done();
    };
    audio.onended = end;
    audio.onerror = end;
    current = { id, stop: () => { audio.pause(); URL.revokeObjectURL(url); } };
    onState("playing");
    await audio.play();
  } catch {
    if (cancelled) return;
    // the reader is down: fall back to the browser's built-in voice
    if (typeof speechSynthesis === "undefined") return done();
    const u = new SpeechSynthesisUtterance(text);
    u.onend = done;
    u.onerror = done;
    current = { id, stop: () => speechSynthesis.cancel() };
    onState("playing");
    speechSynthesis.speak(u);
  }
}

/** A small speaker button: click to hear `text`, click again to stop. */
export function SpeakButton({ text, className = "" }: { text: string; className?: string }) {
  const [id] = useState(() => nextId++);
  const [, rerender] = useState(0);
  const [phase, setPhase] = useState<"loading" | "playing">("loading");
  useEffect(() => {
    const l = () => rerender((n) => n + 1);
    listeners.add(l);
    return () => {
      listeners.delete(l);
      if (current?.id === id) stopAll();
    };
  }, [id]);
  if (!text.trim()) return null;
  const active = current?.id === id;
  const label = active ? (phase === "loading" ? "Preparing speech… click to stop" : "Stop reading") : "Read aloud";
  return (
    <button
      type="button"
      aria-label={label}
      title={label}
      onClick={(e) => {
        e.preventDefault();
        e.stopPropagation();
        if (active) stopAll();
        else play(id, text, setPhase);
      }}
      className={`inline-flex h-5 w-5 shrink-0 items-center justify-center rounded text-[11px] ${
        active ? "bg-sky-500/20 text-sky-300" : "text-zinc-500 hover:bg-white/10 hover:text-zinc-200"
      } ${className}`}
    >
      {active ? (phase === "loading" ? "…" : "■") : "🔊"}
    </button>
  );
}
