import os
import sqlite3
from contextlib import contextmanager, closing
from pathlib import Path


@contextmanager
def lock_database(directory):
    import fcntl

    with (Path(directory) / "node.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("Another coordinator is already using this database volume") from error
        yield


def import_database(source, destination):
    source, destination = Path(source), Path(destination)
    if destination.exists() or not source.exists():
        return False
    temporary = destination.with_suffix(".importing")
    try:
        with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as old:
            with closing(sqlite3.connect(temporary)) as new:
                old.backup(new)
                if new.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise RuntimeError("Legacy SQLite database failed its integrity check")
        os.replace(temporary, destination)
    finally:
        temporary.unlink(missing_ok=True)
    return True


def prepare():
    directory = Path("/data")
    with lock_database(directory):
        imported = import_database("/legacy/node.sqlite", directory / "node.sqlite")
        uid = int(os.environ["FARM_STORAGE_UID"])
        gid = int(os.environ["FARM_STORAGE_GID"])
        for path in [directory, *directory.iterdir()]:
            os.chown(path, uid, gid)
        print("Imported existing SQLite data" if imported else "Database volume ready", flush=True)


if __name__ == "__main__":
    prepare()
