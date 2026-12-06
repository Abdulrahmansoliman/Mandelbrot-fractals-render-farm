import json
import sqlite3


class RaftStorage:
    def __init__(self, database_path):
        self.connection = sqlite3.connect(database_path)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        with self.connection:
            self.connection.execute("""
                CREATE TABLE IF NOT EXISTS raft_state (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    current_term INTEGER NOT NULL,
                    voted_for TEXT,
                    logs TEXT NOT NULL,
                    commit_length INTEGER NOT NULL
                )
            """)
            self.connection.execute(
                "INSERT OR IGNORE INTO raft_state VALUES (1, 0, NULL, '[]', 0)"
            )

    def load_state(self):
        row = self.connection.execute(
            "SELECT current_term, voted_for, logs, commit_length FROM raft_state WHERE id = 1"
        ).fetchone()
        current_term, voted_for, saved_logs, commit_length = row
        logs = json.loads(saved_logs)
        return current_term, voted_for, logs, commit_length

    def save_state(self, current_term, voted_for, logs, commit_length):
        with self.connection:
            self.connection.execute(
                "UPDATE raft_state SET current_term = ?, voted_for = ?, logs = ?, commit_length = ? WHERE id = 1",
                (current_term, voted_for, json.dumps(logs), commit_length),
            )

    def close(self):
        self.connection.close()
