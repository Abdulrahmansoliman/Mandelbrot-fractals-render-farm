import json
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from deployment.storage import import_database
from protocols.Raft.storage import RaftStorage


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "node.sqlite"

    def open(self):
        storage = RaftStorage(self.path)
        self.addCleanup(storage.close)
        return storage

    def test_metadata_does_not_rewrite_or_serialize_log(self):
        storage = self.open()
        logs = [{"term": 1, "msg": {"pixels": [[1] * 100 for _ in range(100)]}}]
        storage.save_state(1, "n1", logs, 0)
        statements = []
        storage.connection.set_trace_callback(statements.append)
        with patch("protocols.Raft.storage.json.dumps", side_effect=AssertionError("Log rewritten")):
            storage.save_state(2, "n2", logs, 1)
        self.assertFalse(any("raft_log" in sql for sql in statements))
        self.assertEqual(storage.get_metrics()["entries_written"], 1)
        self.assertEqual(storage.load_state(), (2, "n2", logs, 1))
        self.assertEqual(storage.connection.execute("PRAGMA synchronous").fetchone()[0], 2)

    def test_append_replace_truncate_and_reopen(self):
        storage = self.open()
        first = {"term": 1, "msg": "a"}
        storage.save_state(1, None, [first], 1)
        storage.save_state(2, None, [first, {"term": 2, "msg": "b"}], 1)
        replacement = {"term": 3, "msg": "c"}
        storage.save_state(3, None, [first, replacement], 1)
        self.assertEqual(storage.get_metrics()["entries_written"], 3)
        storage.save_state(3, None, [first], 1)
        reopened = self.open()
        self.assertEqual(reopened.load_state(), (3, None, [first], 1))

    def test_failed_transaction_preserves_disk_and_cache(self):
        storage = self.open()
        logs = [{"term": 1, "msg": "a"}]
        storage.save_state(1, None, logs, 0)
        storage.connection.execute("""CREATE TRIGGER fail_metadata BEFORE UPDATE ON raft_metadata
                                  BEGIN SELECT RAISE(ABORT, 'disk failure'); END""")
        new_logs = [*logs, {"term": 2, "msg": "b"}]
        with self.assertRaises(sqlite3.IntegrityError):
            storage.save_state(2, None, new_logs, 1)
        self.assertEqual(self.open().load_state(), (1, None, logs, 0))
        storage.connection.execute("DROP TRIGGER fail_metadata")
        storage.save_state(2, None, new_logs, 1)
        self.assertEqual(storage.load_state(), (2, None, new_logs, 1))

    def test_legacy_migration_preserves_committed_and_uncommitted_entries(self):
        logs = [{"term": 4, "msg": "committed"}, {"term": 5, "msg": "pending"}]
        with sqlite3.connect(self.path) as connection:
            connection.execute("CREATE TABLE raft_state (id INTEGER PRIMARY KEY, current_term INTEGER, voted_for TEXT, logs TEXT, commit_length INTEGER)")
            connection.execute("INSERT INTO raft_state VALUES (1, 5, 'n1', ?, 1)", (json.dumps(logs),))
        connection.close()
        self.assertEqual(self.open().load_state(), (5, "n1", logs, 1))
        self.assertEqual(self.open().load_state(), (5, "n1", logs, 1))

    def test_import_includes_wal_and_never_overwrites_destination(self):
        old = self.open()
        logs = [{"term": 1, "msg": "saved in WAL"}]
        old.save_state(1, "n1", logs, 1)
        destination = self.path.with_name("imported.sqlite")
        self.assertTrue(import_database(self.path, destination))
        imported = RaftStorage(destination)
        try:
            self.assertEqual(imported.load_state(), (1, "n1", logs, 1))
            old.save_state(2, None, logs, 1)
            self.assertFalse(import_database(self.path, destination))
            self.assertEqual(imported.load_state(), (1, "n1", logs, 1))
        finally:
            imported.close()

    def test_invalid_legacy_database_is_not_partially_migrated(self):
        with sqlite3.connect(self.path) as connection:
            connection.execute("CREATE TABLE raft_state (id INTEGER PRIMARY KEY, current_term INTEGER, voted_for TEXT, logs TEXT, commit_length INTEGER)")
            connection.execute("INSERT INTO raft_state VALUES (1, 2, NULL, '[]', 3)")
        connection.close()
        with self.assertRaises(ValueError):
            RaftStorage(self.path)
        with sqlite3.connect(self.path) as connection:
            self.assertEqual(connection.execute("SELECT commit_length FROM raft_state").fetchone()[0], 3)
            self.assertIsNone(connection.execute("SELECT name FROM sqlite_master WHERE name='raft_metadata'").fetchone())
        connection.close()

    def test_mutated_input_is_detected_and_invalid_commit_rejected(self):
        storage = self.open()
        logs = [{"term": 1, "msg": {"value": 1}}]
        storage.save_state(1, None, logs, 0)
        logs[0]["msg"]["value"] = 2
        storage.save_state(1, None, logs, 0)
        self.assertEqual(storage.load_state()[2], logs)
        with self.assertRaises(ValueError):
            storage.save_state(1, None, logs, 2)


if __name__ == "__main__":
    unittest.main()
