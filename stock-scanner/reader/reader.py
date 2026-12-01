"""Text reader: turns text into speech for massive-ui's speak buttons.

POST /speak {"text": "...", "voice": "Samantha", "rate": 190} -> audio/mp4 (AAC) of the text read aloud.
GET  /health -> {"ok": true, "voice": ...}
GET  /voices -> the macOS voices installed on this Mac.

It uses macOS's built-in `say` (no model, no download, no network), and returns the audio to the
browser instead of playing it here, so the speech comes out of whichever machine has the GUI
open (Candy opens it by IP from other Macs too). massive-ui reaches it through /api/speak.

Settings (.env or environment): READER_PORT (8003), READER_VOICE (the system voice),
READER_RATE (words a minute, 190), READER_MAX_CHARS (20000).
Run: ../ai-agents/.venv/bin/python reader.py   (./scanner.py start brings it up as "reader")
"""

import json
import os
import re
import subprocess
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")
load_dotenv()

PORT = int(os.getenv("READER_PORT", "8003"))
VOICE = os.getenv("READER_VOICE", "").strip()
RATE = int(os.getenv("READER_RATE", "190"))
MAX_CHARS = int(os.getenv("READER_MAX_CHARS", "20000"))
VOICE_NAME = re.compile(r"^[\w .()'-]{1,60}$")


def clean(text: str) -> str:
    """Drop the Markdown the models write, so it isn't read out as symbols."""
    text = re.sub(r"\*\*(.+?)\*\*", r"\1", text)
    text = re.sub(r"^#{1,6}\s+", "", text, flags=re.M)
    text = re.sub(r"^\s*[-*•]\s+", "", text, flags=re.M)
    text = re.sub(r"[`_*]", "", text)
    return text.strip()[:MAX_CHARS]


def speak_to_file(text: str, voice: str, rate: int) -> bytes:
    with tempfile.TemporaryDirectory() as d:
        src, out = Path(d) / "text.txt", Path(d) / "speech.m4a"
        src.write_text(text)
        cmd = ["say", "-f", str(src), "-o", str(out), "--file-format=m4af", "--data-format=aac", "-r", str(rate)]
        if voice:
            cmd += ["-v", voice]
        subprocess.run(cmd, check=True, capture_output=True, timeout=120)
        return out.read_bytes()


def voices() -> list[str]:
    out = subprocess.run(["say", "-v", "?"], capture_output=True, text=True).stdout
    return [re.split(r"\s{2,}", line.strip())[0] for line in out.splitlines() if line.strip()]


class Handler(BaseHTTPRequestHandler):
    def _json(self, code: int, body: dict) -> None:
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            return self._json(200, {"ok": True, "voice": VOICE or "system default", "rate": RATE})
        if self.path == "/voices":
            return self._json(200, {"voices": voices()})
        self._json(404, {"error": "not found"})

    def do_POST(self):
        if self.path != "/speak":
            return self._json(404, {"error": "not found"})
        try:
            body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        except ValueError:
            return self._json(400, {"error": "body must be JSON"})
        text = clean(str(body.get("text", "")))
        if not text:
            return self._json(400, {"error": "no text"})
        voice = str(body.get("voice") or VOICE)
        if voice and not VOICE_NAME.match(voice):
            return self._json(400, {"error": "bad voice"})
        try:
            rate = max(80, min(400, int(body.get("rate") or RATE)))
            audio = speak_to_file(text, voice, rate)
        except (ValueError, subprocess.SubprocessError, OSError) as e:
            return self._json(500, {"error": f"speech failed: {e}"})
        self.send_response(200)
        self.send_header("content-type", "audio/mp4")
        self.send_header("content-length", str(len(audio)))
        self.end_headers()
        self.wfile.write(audio)

    def log_message(self, fmt, *args):
        print(f"{self.address_string()} {fmt % args}", flush=True)


if __name__ == "__main__":
    print(f"text reader on http://127.0.0.1:{PORT} (voice: {VOICE or 'system default'}, {RATE} wpm)", flush=True)
    ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
