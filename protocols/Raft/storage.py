import json
import sqlite3
import time
from copy import deepcopy


class RaftStorage:
    def __init__(self, database_path):
        self.connection = sqlite3.connect(database_path)
        self.save_count = 0
        self.entries_written = 0
        self.last_save_ms = 0
        self.max_save_ms = 0
        self.total_save_ms = 0
        try:
            self.connection.execute("PRAGMA journal_mode=WAL")
            self.connection.execute("PRAGMA synchronous=FULL")
            with self.connection:
                self.connection.execute("BEGIN IMMEDIATE")
                self.connection.execute("""
                    CREATE TABLE IF NOT EXISTS raft_metadata (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        current_term INTEGER NOT NULL,
                        voted_for TEXT,
                        commit_length INTEGER NOT NULL
                    )
                """)
                self.connection.execute("""
                    CREATE TABLE IF NOT EXISTS raft_log (
                        position INTEGER PRIMARY KEY,
                        entry TEXT NOT NULL
                    )
                """)
                legacy = self.connection.execute(
                    "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'raft_state'"
                ).fetchone()
                if legacy:
                    term, vote, saved_logs, committed = self.connection.execute(
                        "SELECT current_term, voted_for, logs, commit_length FROM raft_state WHERE id = 1"
                    ).fetchone()
                    logs = json.loads(saved_logs)
                    if not 0 <= committed <= len(logs):
                        raise ValueError("Stored commit length is outside the log")
                    self.connection.execute("INSERT INTO raft_metadata VALUES (1, ?, ?, ?)",
                                            (term, vote, committed))
                    self.connection.executemany("INSERT INTO raft_log VALUES (?, ?)",
                                                [(i, json.dumps(entry)) for i, entry in enumerate(logs)])
                    self.connection.execute("DROP TABLE raft_state")
                else:
                    self.connection.execute("INSERT OR IGNORE INTO raft_metadata VALUES (1, 0, NULL, 0)")
            self.load_state()
        except BaseException:
            self.connection.close()
            raise

    def load_state(self):
        term, vote, committed = self.connection.execute(
            "SELECT current_term, voted_for, commit_length FROM raft_metadata WHERE id = 1"
        ).fetchone()
        rows = self.connection.execute("SELECT position, entry FROM raft_log ORDER BY position").fetchall()
        if any(position != index for index, (position, _) in enumerate(rows)):
            raise ValueError("Stored Raft log has missing positions")
        self._logs = [json.loads(entry) for _, entry in rows]
        if not 0 <= committed <= len(self._logs):
            raise ValueError("Stored commit length is outside the log")
        self._metadata = (term, vote, committed)
        return term, vote, deepcopy(self._logs), committed

    def save_state(self, current_term, voted_for, logs, commit_length):
        started = time.perf_counter()
        if not 0 <= commit_length <= len(logs):
            raise ValueError("Commit length is outside the log")
        prefix = 0
        for saved, proposed in zip(self._logs, logs):
            if saved != proposed:
                break
            prefix += 1
        changed = prefix != len(self._logs) or prefix != len(logs)
        suffix = deepcopy(logs[prefix:]) if changed else []
        rows = [(prefix + index, json.dumps(entry)) for index, entry in enumerate(suffix)]
        metadata = (current_term, voted_for, commit_length)
        with self.connection:
            if changed:
                self.connection.execute("DELETE FROM raft_log WHERE position >= ?", (prefix,))
                self.connection.executemany("INSERT INTO raft_log VALUES (?, ?)", rows)
            if metadata != self._metadata:
                self.connection.execute(
                    "UPDATE raft_metadata SET current_term = ?, voted_for = ?, commit_length = ? WHERE id = 1",
                    metadata,
                )
        if changed:
            self._logs[prefix:] = suffix
        self._metadata = metadata
        self.save_count += 1
        self.entries_written += len(rows)
        self.last_save_ms = (time.perf_counter() - started) * 1000
        self.max_save_ms = max(self.max_save_ms, self.last_save_ms)
        self.total_save_ms += self.last_save_ms

    def get_metrics(self):
        return {
            "save_count": self.save_count,
            "entries_written": self.entries_written,
            "last_save_ms": round(self.last_save_ms, 3),
            "max_save_ms": round(self.max_save_ms, 3),
            "mean_save_ms": round(self.total_save_ms / max(1, self.save_count), 3),
        }

    def close(self):
        self.connection.close()
