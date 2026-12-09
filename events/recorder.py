import json
import os
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from uuid import uuid4

from events.context import current_trace


def compact(value, depth=0):
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, float):
        return value if abs(value) != float("inf") and value == value else str(value)
    if isinstance(value, str):
        return value[:400]
    if depth < 3 and isinstance(value, dict):
        return {str(key)[:80]: compact(item, depth + 1) for key, item in list(value.items())[:20]
                if key not in ("result", "pixels", "suffix", "logs")}
    if depth < 3 and isinstance(value, (list, tuple)):
        return [compact(item, depth + 1) for item in value[:20]]
    return f"<{type(value).__name__}>"


class EventRecorder:
    def __init__(self, node_id, directory=None, run_id=None, console=True,
                 queue_size=2048, max_bytes=2_000_000, max_files=None):
        if queue_size < 1 or max_bytes < 1 or (max_files is not None and max_files < 1):
            raise ValueError("Event limits must be positive")
        self.node_id = node_id
        self.run_id = run_id or uuid4().hex
        self.start_id = uuid4().hex
        self.console = console
        self.directory = Path(directory) if directory is not None else None
        self.max_bytes = max_bytes
        self.max_files = max_files
        self.sequence = 0
        self.lost = 0
        self.closed = False
        self.lock = Lock()
        self.stopping = Event()
        self.queue = Queue(maxsize=queue_size)
        self.thread = None
        self.warned = False
        if self.directory is not None:
            self.thread = Thread(target=self._write_events, name=f"events-{node_id}", daemon=True)
            self.thread.start()

    def _event(self, event_type, message, level, fields):
        self.sequence += 1
        event = {
            "schema_version": 1,
            "event_id": f"{self.start_id}:{self.sequence}",
            "run_id": self.run_id,
            "start_id": self.start_id,
            "sequence": self.sequence,
            "timestamp": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "monotonic_ns": time.monotonic_ns(),
            "node_id": self.node_id,
            "pid": os.getpid(),
            "event_type": event_type,
            "level": level,
            "message": message[:1000],
        }
        for key, value in compact(fields).items():
            if key not in event:
                event[key] = value
        return event

    def record(self, event_type, message, level="INFO", **fields):
        fields = current_trace.get() | fields
        with self.lock:
            if self.closed:
                return None
            event = self._event(event_type, message, level, fields)
            if self.thread is not None:
                try:
                    self.queue.put_nowait(event)
                except Full:
                    self.lost += 1
                    return None
        if self.thread is None:
            self._print(event)
        return event["event_id"]

    def _print(self, event):
        if self.console and event["level"] != "DEBUG":
            try:
                timestamp = event["timestamp"][11:23]
                print(f"[{timestamp}] [{self.node_id}] {event['message']}", flush=True)
            except OSError:
                pass

    def _warn(self, error):
        if not self.warned:
            self.warned = True
            try:
                print(f"[{self.node_id}] Event recording failed: {error}. The application continues running.",
                      file=sys.stderr, flush=True)
            except OSError:
                pass

    def _write_events(self):
        segment = 0
        size = 0
        stream = None
        files = []
        name = re.sub(r"[^a-zA-Z0-9_-]", "_", self.node_id)[:80]
        try:
            while not self.stopping.is_set() or not self.queue.empty():
                try:
                    event = self.queue.get(timeout=0.1)
                except Empty:
                    continue
                self._print(event)
                try:
                    line = (json.dumps(event, ensure_ascii=True, allow_nan=False) + "\n").encode("utf-8")
                    if len(line) > 60_000:
                        event = {key: value for key, value in event.items() if not isinstance(value, (dict, list))}
                        event["details_omitted"] = True
                        line = (json.dumps(event, ensure_ascii=True, allow_nan=False) + "\n").encode("utf-8")
                    if stream is None or (size and size + len(line) > self.max_bytes):
                        if stream is not None:
                            stream.close()
                            stream = None
                        self.directory.mkdir(parents=True, exist_ok=True)
                        path = self.directory / f"{name}-{self.start_id}-{segment:06d}.jsonl"
                        stream = path.open("ab")
                        files.append(path)
                        segment += 1
                        size = 0
                        while self.max_files is not None and len(files) > self.max_files:
                            files[0].unlink(missing_ok=True)
                            files.pop(0)
                    stream.write(line)
                    stream.flush()
                    size += len(line)
                    with self.lock:
                        if self.lost and self.queue.empty():
                            lost = self.lost
                            self.lost = 0
                            self.queue.put_nowait(self._event(
                                "recording.gap", f"Event recording missed {lost} events.", "WARNING", {"lost_count": lost},
                            ))
                except (OSError, ValueError, TypeError) as error:
                    with self.lock:
                        self.lost += 1
                    self._warn(error)
                    if stream is not None:
                        try:
                            stream.close()
                        except OSError:
                            pass
                        stream = None
                finally:
                    self.queue.task_done()
        finally:
            if stream is not None:
                try:
                    stream.close()
                except OSError as error:
                    self._warn(error)
            if self.lost:
                self._warn(f"{self.lost} events could not be saved")

    def close(self):
        with self.lock:
            self.closed = True
            self.stopping.set()
        if self.thread is not None:
            self.thread.join(timeout=3)
            if self.thread.is_alive():
                self._warn("the writer did not finish within 3 seconds")
