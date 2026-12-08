import json
from collections import deque
from pathlib import Path
from threading import Lock


class EventReader:
    def __init__(self, directory, run_id, capacity=5000):
        self.directory = Path(directory)
        self.run_id = run_id
        self.events = deque(maxlen=capacity)
        self.positions = {}
        self.cursor = 0
        self.next_file = 0
        self.history_gap = False
        self.lock = Lock()

    def _refresh(self):
        paths = sorted(self.directory.glob("*.jsonl"))
        names = {path.name for path in paths}
        for name in list(self.positions):
            if name not in names:
                self.history_gap = True
                del self.positions[name]
        if not paths:
            return False
        start = self.next_file % len(paths)
        paths = paths[start:] + paths[:start]
        self.next_file += 1
        budget = 1000
        pending = False
        for path in paths:
            if budget <= 0:
                return True
            try:
                if path.name not in self.positions and int(path.stem.rsplit("-", 1)[1]) > 0:
                    first_segment = path.with_name(path.name.rsplit("-", 1)[0] + "-000000.jsonl")
                    if not first_segment.exists():
                        self.history_gap = True
                with path.open("rb") as stream:
                    stream.seek(self.positions.get(path.name, 0))
                    for _ in range(min(100, budget)):
                        line = stream.readline(65536)
                        if not line or not line.endswith(b"\n"):
                            break
                        budget -= 1
                        self.positions[path.name] = stream.tell()
                        try:
                            event = json.loads(line)
                            if not isinstance(event, dict) or event.get("run_id") != self.run_id:
                                raise ValueError("Wrong event format or run")
                        except (ValueError, UnicodeError):
                            self.history_gap = True
                            continue
                        self.cursor += 1
                        self.events.append(dict(event, cursor=self.cursor))
                    pending = pending or stream.tell() < path.stat().st_size
            except (OSError, ValueError):
                self.history_gap = True
        return pending

    def read(self, after=0, limit=100):
        if after < 0 or not 1 <= limit <= 500:
            raise ValueError("Use after >= 0 and a limit between 1 and 500")
        with self.lock:
            pending = self._refresh()
            if after > self.cursor:
                raise ValueError("Cursor is ahead of this run; start again with after=0")
            oldest = self.events[0]["cursor"] if self.events else self.cursor + 1
            page = [event for event in self.events if event["cursor"] > after][:limit]
            next_cursor = page[-1]["cursor"] if page else after
            return {
                "run_id": self.run_id,
                "events": page,
                "next_cursor": next_cursor,
                "has_more": pending or next_cursor < self.cursor,
                "gap": self.history_gap or after < oldest - 1,
                "oldest_cursor": oldest,
            }
