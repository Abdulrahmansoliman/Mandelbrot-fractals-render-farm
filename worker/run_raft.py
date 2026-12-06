from protocols.Raft.run import nodes
from worker.worker_manager import WorkerManager


def main():
    manager = WorkerManager(worker_count=3, coordinator_url=list(nodes.values()))
    manager.run()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Raft workers stopped")
