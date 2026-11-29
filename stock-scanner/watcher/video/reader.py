import asyncio
import base64
import time
from dataclasses import dataclass

import cv2
import mss
import numpy as np


@dataclass
class Frame:
    index: int
    timestamp: float
    b64: str
    width: int
    height: int


class Reader:
    def __init__(
        self,
        region: dict[str, int],
        duration_sec: int = 15,
        interval_sec: float = 5,
        pixel_diff_threshold: int = 500,
    ):
        self.region = region
        self.duration_sec = duration_sec
        self.interval_sec = interval_sec
        self.pixel_diff_threshold = pixel_diff_threshold
        self.frames: list[str] = []
        self._prev_gray = None
        self._count = 0

    def get_frames(self) -> list[str]:
        return self.frames

    def set_interval(self, interval_sec: float) -> None:
        self.interval_sec = interval_sec

    def _grab(self, sct) -> Frame | None:
        """Grab one frame; return it only if the chart changed."""
        # 1. Grab raw BGRA pixels -> NumPy array
        bgra = np.array(sct.grab(self.region))

        # 2. Convert to BGR (for encoding) and Grayscale (for diffing)
        bgr = cv2.cvtColor(bgra, cv2.COLOR_BGRA2BGR)
        gray = cv2.cvtColor(bgr, cv2.COLOR_BGR2GRAY)

        # 3. Compare with previous frame using OpenCV matrix math
        is_changed = True
        if self._prev_gray is not None and self._prev_gray.shape == gray.shape:
            diff = cv2.absdiff(self._prev_gray, gray)
            _, thresh = cv2.threshold(diff, 25, 255, cv2.THRESH_BINARY)
            is_changed = cv2.countNonZero(thresh) > self.pixel_diff_threshold
        self._prev_gray = gray

        if not is_changed:
            return None

        # 4. Encode changed frames to JPEG base64 strings in memory
        ok, buffer = cv2.imencode(".jpg", bgr, [cv2.IMWRITE_JPEG_QUALITY, 85])
        if not ok:
            return None
        self._count += 1
        h, w = bgr.shape[:2]
        return Frame(
            index=self._count,
            timestamp=time.time(),
            b64=base64.b64encode(buffer).decode("utf-8"),
            width=w,
            height=h,
        )

    def read(self) -> list[str]:
        """Batch mode: capture for duration_sec and return all changed frames."""
        self.frames.clear()
        with mss.mss() as sct:
            end_time = time.time() + self.duration_sec
            while time.time() < end_time:
                frame = self._grab(sct)
                if frame:
                    self.frames.append(frame.b64)
                    print(f"Captured frame #{len(self.frames)}")
                time.sleep(self.interval_sec)

        print(f"Done. Collected {len(self.frames)} unique chart frames.")
        return self.frames

    async def stream(self, queue: asyncio.Queue, stop: asyncio.Event) -> None:
        """Streaming mode: keep capturing until `stop` is set.

        Changed frames go into `queue`. If the agents fall behind and the
        queue is full, the oldest waiting frame is dropped so the newest
        chart state always gets through.
        """
        with mss.mss() as sct:
            while not stop.is_set():
                frame = self._grab(sct)
                if frame:
                    if queue.full():
                        queue.get_nowait()
                        queue.task_done()
                    queue.put_nowait(frame)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=self.interval_sec)
                except asyncio.TimeoutError:
                    pass
