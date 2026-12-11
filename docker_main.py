from pathlib import Path

from main import main


if __name__ == "__main__":
    try:
        main(execution="docker", port=8081,
             node_addresses={f"node_{i}": f"http://127.0.0.1:{8110 + i}" for i in range(1, 4)},
             database_dir=Path(__file__).resolve().parent / "data" / "docker" / "raft")
    except KeyboardInterrupt:
        print("Docker render farm stopped")
