import socket
from contextlib import ExitStack
from io import BytesIO
from multiprocessing import Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from protocols.Raft.run import run_node
from renderer.image_assembler import ImageAssembler
from renderer.mandelbrot import MandelbrotRenderer
from Tests.test_raft_cluster import wait_for_leader, wait_for_status


def test_image_cluster():
    with TemporaryDirectory() as directory, ExitStack() as stack, requests.Session() as client:
        client.trust_env = False
        nodes = {}
        listeners = {}
        processes = {}
        for node_id in ("node_1", "node_2", "node_3"):
            listener = stack.enter_context(socket.socket())
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            nodes[node_id] = f"http://127.0.0.1:{listener.getsockname()[1]}"
            listeners[node_id] = listener

        def launch(node_id):
            process = Process(
                target=run_node,
                args=(node_id, Path(directory) / f"{node_id}.sqlite", nodes, listeners[node_id]),
                kwargs={"task_timeout": 300},
            )
            process.start()
            processes[node_id] = process

        def stop(node_id):
            process = processes[node_id]
            process.terminate()
            process.join(timeout=5)
            assert not process.is_alive()
            address = listeners[node_id].getsockname()
            listeners[node_id].close()
            return address

        try:
            for node_id in nodes:
                launch(node_id)
            leader = wait_for_leader(client, nodes, list(processes.values()))
            leader_id = leader["node_id"]
            leader_url = nodes[leader_id]
            follower_id = next(node_id for node_id in nodes if node_id != leader_id)
            response = client.get(f"{nodes[follower_id]}/jobs/image", timeout=8)
            assert response.status_code == 503
            assert response.json()["detail"]["leader_url"] == leader_url
            assert client.get(f"{leader_url}/jobs/image", timeout=8).status_code == 404

            response = client.post(
                f"{leader_url}/jobs",
                json={"width": 65, "height": 41, "tile_size": 32, "max_iterations": 40},
                timeout=8,
            )
            assert response.status_code == 200, response.text
            job = response.json()["job"]
            assert response.json()["task_count"] == 6
            assert client.get(f"{leader_url}/jobs/image", timeout=8).status_code == 409

            assignments = []
            for number in range(1, 7):
                worker_id = f"worker_{number}"
                response = client.post(f"{leader_url}/tasks/request", json={"worker_id": worker_id}, timeout=8)
                assert response.status_code == 200, response.text
                assignments.append((worker_id, response.json()))
            assert client.get(f"{leader_url}/jobs/image", timeout=8).status_code == 409

            renderer = MandelbrotRenderer(job)
            for worker_id, assignment in reversed(assignments):
                response = client.post(f"{leader_url}/tasks/complete", json={
                    "task_id": assignment["task"]["task_id"],
                    "worker_id": worker_id,
                    "attempt": assignment["attempt"],
                    "result": renderer.render_tile(assignment["task"]),
                }, timeout=8)
                assert response.status_code == 200, response.text
                assert response.json()["accepted"] is True

            response = client.get(f"{leader_url}/jobs/image", timeout=8)
            assert response.status_code == 200, response.text
            assert response.headers["Content-Type"] == "image/png"
            assert response.headers["Content-Disposition"] == 'inline; filename="mandelbrot.png"'
            assert response.headers["Cache-Control"] == "no-store"
            png = response.content
            expected = renderer.render_tile({"row_start": 0, "row_end": 41, "col_start": 0, "col_end": 65})
            assembler = ImageAssembler(job)
            with Image.open(BytesIO(png)) as image:
                assert image.size == (65, 41)
                assert image.mode == "RGB"
                for row in range(41):
                    for col in range(65):
                        assert image.getpixel((col, row)) == assembler.pixel_to_color(expected[row][col])

            download = client.get(f"{leader_url}/jobs/image?download=true", timeout=8)
            assert download.status_code == 200
            assert download.headers["Content-Disposition"] == 'attachment; filename="mandelbrot.png"'
            assert download.content == png
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 6, list(processes.values()))
            print("[TEST] Six tiles completed out of order; view and download contain every expected pixel", flush=True)

            print(f"[TEST] Killing {leader_id}; requesting the same image from the replacement", flush=True)
            address = stop(leader_id)
            survivors = {node_id: url for node_id, url in nodes.items() if node_id != leader_id}
            replacement = wait_for_leader(client, survivors, [processes[node_id] for node_id in survivors], minimum_term=leader["current_term"] + 1)
            replacement_url = nodes[replacement["node_id"]]
            response = client.get(f"{replacement_url}/jobs/image", timeout=8)
            assert response.status_code == 200, response.text
            assert response.content == png

            listener = stack.enter_context(socket.socket())
            listener.bind(address)
            listener.listen()
            listeners[leader_id] = listener
            launch(leader_id)
            wait_for_status(client, nodes[leader_id], lambda state: state["coordinator"]["tasks"]["COMPLETED"]["count"] == 6, list(processes.values()))
            current = wait_for_leader(client, nodes, list(processes.values()), minimum_term=replacement["current_term"])
            response = client.get(f"{nodes[current['node_id']]}/jobs/image", timeout=8)
            assert response.status_code == 200
            assert response.content == png
            print("[TEST] The replacement returns the same PNG; the restarted node restores all completed tiles", flush=True)

            for node_id in nodes:
                if node_id != current["node_id"]:
                    stop(node_id)
            response = client.get(f"{nodes[current['node_id']]}/jobs/image", timeout=8)
            assert response.status_code == 503, response.text
            assert "may still commit" in response.json()["detail"]["message"]
            print("[TEST] A completed job still requires a majority before its image can be served", flush=True)
        finally:
            for process in processes.values():
                if process.is_alive():
                    process.terminate()
            for process in processes.values():
                process.join(timeout=5)
                assert not process.is_alive()
    print("Image HTTP tests passed: errors, exact pixels, download, leader failure, restart and quorum loss!")


if __name__ == "__main__":
    test_image_cluster()
