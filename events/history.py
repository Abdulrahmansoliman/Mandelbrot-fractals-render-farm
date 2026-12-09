import json
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock
from uuid import UUID


class EventHistory:
    def __init__(self, root):
        self.root = Path(root).resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        self.database = self.root / "history.sqlite"
        self.lock = Lock()
        with closing(self._connect()) as connection:
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS events (
                    id INTEGER PRIMARY KEY, event_id TEXT UNIQUE,
                    simulation_id TEXT, run_id TEXT, timestamp TEXT, data TEXT
                );
                CREATE INDEX IF NOT EXISTS event_history_order
                    ON events(simulation_id, timestamp, id);
                CREATE TABLE IF NOT EXISTS sources (path TEXT PRIMARY KEY, position INTEGER);
                CREATE TABLE IF NOT EXISTS issues (
                    simulation_id TEXT, source TEXT, reason TEXT,
                    PRIMARY KEY(simulation_id, source, reason)
                );
            """)

    def _connect(self):
        connection = sqlite3.connect(self.database, timeout=15, check_same_thread=False)
        connection.row_factory = sqlite3.Row
        return connection

    def _runs(self):
        runs = []
        for path in self.root.glob("*/run.json"):
            try:
                if path.resolve().parent.parent != self.root:
                    continue
                run = json.loads(path.read_text(encoding="utf-8"))
                run["run_id"] = UUID(run["run_id"]).hex
                if run["run_id"] != path.parent.name:
                    continue
                run["simulation_id"] = UUID(run.get("simulation_id", run["run_id"])).hex
                run.setdefault("started_at", datetime.fromtimestamp(path.stat().st_mtime, timezone.utc).isoformat())
                runs.append(run)
            except (OSError, ValueError, KeyError, TypeError):
                continue
        return sorted(runs, key=lambda run: run["started_at"])

    def list_simulations(self):
        simulations = {}
        for run in self._runs():
            identifier = run["simulation_id"]
            if identifier not in simulations:
                simulations[identifier] = {
                    "simulation_id": identifier, "started_at": run["started_at"],
                    "mode": run.get("mode"), "worker_count": run.get("worker_count"),
                    "job": run.get("job"), "sessions": [],
                }
            simulations[identifier]["sessions"].append(run["run_id"])
        return sorted(simulations.values(), key=lambda item: item["started_at"], reverse=True)

    def get_simulation(self, simulation_id):
        identifier = UUID(simulation_id).hex
        for simulation in self.list_simulations():
            if simulation["simulation_id"] == identifier:
                return simulation
        raise ValueError("No saved history exists for this simulation")

    def refresh(self, simulation_id):
        simulation = self.get_simulation(simulation_id)
        identifier = simulation["simulation_id"]
        with self.lock, closing(self._connect()) as connection, connection:
            for run_id in simulation["sessions"]:
                for path in sorted((self.root / run_id).glob("*.jsonl")):
                    if path.is_symlink():
                        continue
                    source = f"{run_id}/{path.name}"
                    first = path.with_name(path.name.rsplit("-", 1)[0] + "-000000.jsonl")
                    if not first.exists():
                        self._issue(connection, identifier, source, "Older log segments are missing.")
                    saved = connection.execute("SELECT position FROM sources WHERE path = ?", (source,)).fetchone()
                    position = saved[0] if saved else 0
                    try:
                        with path.open("rb") as stream:
                            end = path.stat().st_size
                            if end < position:
                                self._issue(connection, identifier, source, "A recorded file was truncated.")
                                continue
                            stream.seek(position)
                            while stream.tell() < end:
                                line = stream.readline(65536)
                                if not line.endswith(b"\n"):
                                    break
                                position = stream.tell()
                                try:
                                    event = json.loads(line)
                                    if event["run_id"] != run_id or not all(isinstance(event[key], str) for key in
                                            ("event_id", "timestamp", "event_type", "node_id", "message")):
                                        raise ValueError("Invalid event")
                                    connection.execute(
                                        "INSERT OR IGNORE INTO events(event_id, simulation_id, run_id, timestamp, data) "
                                        "VALUES (?, ?, ?, ?, ?)",
                                        (event["event_id"], identifier, run_id, event["timestamp"], json.dumps(event)),
                                    )
                                    if event["event_type"] == "recording.gap":
                                        self._issue(connection, identifier, source, "The recorder reported dropped events.")
                                except (ValueError, KeyError, TypeError):
                                    self._issue(connection, identifier, source, "An unreadable event was skipped.")
                        connection.execute("INSERT OR REPLACE INTO sources VALUES (?, ?)", (source, position))
                    except OSError:
                        self._issue(connection, identifier, source, "A recorded file could not be read.")
            return connection.execute("SELECT COALESCE(MAX(id), 0) FROM events WHERE simulation_id = ?",
                                      (identifier,)).fetchone()[0]

    def _issue(self, connection, simulation_id, source, reason):
        connection.execute("INSERT OR IGNORE INTO issues VALUES (?, ?, ?)", (simulation_id, source, reason))

    def read(self, simulation_id, snapshot=None, offset=0, limit=200, kind="all", actor="", task_id=None, search=""):
        simulation = self.get_simulation(simulation_id)
        identifier = simulation["simulation_id"]
        if snapshot is None:
            snapshot = self.refresh(identifier)
        clauses = ["simulation_id = ?", "id <= ?"]
        parameters = [identifier, snapshot]
        if kind == "important":
            clauses.append("json_extract(data, '$.level') != 'DEBUG'")
        elif kind == "queue":
            clauses.append("(" + " OR ".join(
                "json_extract(data, '$.event_type') GLOB ?" for _ in range(4)) + ")")
            parameters.extend(["queue.*", "task.*", "job.*", "worker.*"])
        elif kind != "all":
            clauses.append("json_extract(data, '$.event_type') GLOB ?")
            parameters.append(kind + ".*")
        if actor:
            clauses.append("(" + " OR ".join(f"json_extract(data, '$.{field}') = ?" for field in
                                             ("node_id", "sender", "receiver", "worker_id", "process_id")) + ")")
            parameters.extend([actor] * 5)
        if task_id is not None:
            clauses.append("json_extract(data, '$.task_id') = ?")
            parameters.append(task_id)
        if search:
            clauses.append("instr(lower(data), lower(?)) > 0")
            parameters.append(search)
        where = " AND ".join(clauses)
        with closing(self._connect()) as connection:
            total = connection.execute(f"SELECT COUNT(*) FROM events WHERE {where}", parameters).fetchone()[0]
            rows = connection.execute(f"SELECT data FROM events WHERE {where} ORDER BY timestamp, id LIMIT ? OFFSET ?",
                                      [*parameters, limit, offset]).fetchall()
            warnings = [row[0] for row in connection.execute(
                "SELECT DISTINCT reason FROM issues WHERE simulation_id = ?", (identifier,))]
        return {"simulation": simulation, "snapshot": snapshot, "offset": offset, "total": total,
                "has_more": offset + len(rows) < total, "warnings": warnings,
                "events": [json.loads(row[0]) for row in rows]}

    def export(self, simulation_id, snapshot, format):
        with closing(self._connect()) as connection:
            if format == "txt":
                yield f"Simulation {simulation_id}\nRecorded event history, ordered by recorded UTC time.\n"
                yield "Clock order is not proof of causal order. Forced kills can lose buffered events.\n\n"
                for row in connection.execute("SELECT DISTINCT reason FROM issues WHERE simulation_id = ?", (simulation_id,)):
                    yield f"Recording warning: {row[0]}\n"
            rows = connection.execute(
                "SELECT data FROM events WHERE simulation_id = ? AND id <= ? ORDER BY timestamp, id",
                (simulation_id, snapshot),
            )
            for row in rows:
                if format == "jsonl":
                    yield row[0] + "\n"
                else:
                    event = json.loads(row[0])
                    details = " | ".join(f"{key}={event[key]}" for key in (
                        "run_id", "event_id", "term", "log_index", "task_id", "worker_id", "attempt",
                        "message_id", "reply_to", "operation_id",
                    ) if key in event)
                    yield (f"[{event['timestamp']}] [{event.get('node_id', '')}] [{event.get('event_type', '')}] "
                           f"{event.get('message', '')}\n  {details}\n\n")
