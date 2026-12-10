import uvicorn

from protocols.Raft.server import create_app


nodes = {
    "node_1": "http://127.0.0.1:8011",
    "node_2": "http://127.0.0.1:8012",
    "node_3": "http://127.0.0.1:8013",
}


def run_node(node_id, database_path, nodes, listener, election_timeout=(3, 5), task_timeout=30, max_attempts=3,
             event_dir=None, run_id=None, network_path=None, speed_factor=1):
    app = create_app(node_id, database_path, nodes, election_timeout, task_timeout=task_timeout, max_attempts=max_attempts,
                     event_dir=event_dir, run_id=run_id, network_path=network_path, speed_factor=speed_factor)
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    server.run(sockets=[listener])


def main():
    from main import main as launch_cluster

    launch_cluster(mode="raft")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Raft cluster stopped")
