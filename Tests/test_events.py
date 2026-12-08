import io
import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from unittest.mock import patch

from events import EventRecorder
from events.context import current_trace, new_message_headers, trace_from_headers
from events.reader import EventReader


def read_files(directory):
    events = []
    for path in sorted(Path(directory).glob("*.jsonl")):
        events.extend(json.loads(line) for line in path.read_text(encoding="utf-8").splitlines())
    return events


def test_recording_and_context():
    with TemporaryDirectory() as directory:
        recorder = EventRecorder("node_1", directory, "test", console=False)
        token = current_trace.set({"message_id": "request", "operation_id": "completion"})
        try:
            reply = trace_from_headers(new_message_headers())
            assert reply["reply_to"] == "request"
            assert reply["operation_id"] == "completion"
            assert reply["message_id"] != "request"
            recorder.record("test.received", "Received message.", result=[[100]], task_id=4)
        finally:
            current_trace.reset(token)
        with ThreadPoolExecutor(max_workers=4) as threads:
            list(threads.map(lambda index: recorder.record("test.parallel", "Parallel event.", index=index), range(300)))
        recorder.close()
        events = read_files(directory)
        assert len(events) == 301
        assert [event["sequence"] for event in events] == list(range(1, 302))
        assert len({event["event_id"] for event in events}) == 301
        assert events[0]["message_id"] == "request"
        assert events[0]["task_id"] == 4 and "result" not in events[0]
        assert "message_id" not in events[1]
        assert recorder.record("ignored", "Closed.") is None
        assert not recorder.thread.is_alive()


def test_overflow_is_visible():
    release = Event()
    writer = EventRecorder._write_events

    def delayed_writer(recorder):
        assert release.wait(5)
        writer(recorder)

    with TemporaryDirectory() as directory, patch.object(EventRecorder, "_write_events", delayed_writer):
        recorder = EventRecorder("node", directory, "test", console=False, queue_size=2)
        try:
            for index in range(5):
                recorder.record("test", "Event.", index=index)
        finally:
            release.set()
            recorder.close()
        events = read_files(directory)
        assert [event["sequence"] for event in events] == [1, 2, 6]
        assert events[-1]["event_type"] == "recording.gap"
        assert events[-1]["lost_count"] == 3


def test_rotation_and_io_failure():
    with TemporaryDirectory() as directory:
        sentinel = Path(directory) / "unrelated.txt"
        sentinel.write_text("keep", encoding="utf-8")
        recorder = EventRecorder("node", directory, "test", console=False, max_bytes=1200, max_files=2)
        for index in range(30):
            recorder.record("test", "Event.", index=index)
        recorder.close()
        assert len(list(Path(directory).glob("*.jsonl"))) == 2
        assert sentinel.read_text(encoding="utf-8") == "keep"
        reader = EventReader(directory, "test")
        assert reader.read()["gap"] is True
        assert read_files(directory)[-1]["index"] == 29
        with redirect_stderr(io.StringIO()) as errors:
            broken = EventRecorder("node", sentinel, "test", console=False)
            broken.record("test", "Recording must not crash the node.")
            broken.close()
            assert "Event recording failed" in errors.getvalue()
            assert not broken.thread.is_alive()


def test_reader_paging_and_partial_writes():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node-start-000000.jsonl"
        first = json.dumps({"run_id": "test", "event_id": "one"}) + "\n"
        second = json.dumps({"run_id": "test", "event_id": "two"}) + "\n"
        path.write_text(first + second[:10], encoding="utf-8")
        reader = EventReader(directory, "test", capacity=2)
        page = reader.read(limit=1)
        assert [event["event_id"] for event in page["events"]] == ["one"]
        assert not reader.read(after=page["next_cursor"])["events"]
        with path.open("a", encoding="utf-8") as stream:
            stream.write(second[10:])
            stream.write("invalid JSON\n")
            stream.write(json.dumps({"run_id": "test", "event_id": "three"}) + "\n")
        page = reader.read(after=1, limit=1)
        assert page["events"][0]["event_id"] == "two"
        assert page["has_more"] and page["gap"]
        page = reader.read(after=page["next_cursor"])
        assert [event["event_id"] for event in page["events"]] == ["three"]
        assert reader.read(after=0)["gap"]
        assert not reader.read(after=page["next_cursor"])["events"]
        for after, limit in ((-1, 1), (100, 1), (0, 501)):
            try:
                reader.read(after, limit)
            except ValueError:
                pass
            else:
                raise AssertionError("Invalid cursor or limit was accepted")


if __name__ == "__main__":
    test_recording_and_context()
    test_overflow_is_visible()
    test_rotation_and_io_failure()
    test_reader_paging_and_partial_writes()
    print("Event recording, correlation, concurrency, rotation, overflow, I/O failure and incremental reads passed!")
