import time
from io import BytesIO
from multiprocessing import Event, Process
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from PIL import Image

from cluster.manager import ClusterManager
from events import EventRecorder
from protocols.Raft.storage import RaftStorage
from renderer.image_assembler import ImageAssembler
from renderer.mandelbrot import MandelbrotRenderer
from Tests.test_cluster_manager import free_addresses, job, running_controls
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_raft_cluster import wait_for_leader, wait_for_status
from worker.worker import Worker


def finish_partitioned_task(urls, assignment, completed, event_dir, run_id):
    events = EventRecorder("partition_worker", directory=event_dir, run_id=run_id)
    try:
        worker = Worker("partition_worker", urls, events=events)
        worker.assigned_task = assignment["task"]
        worker.attempt = assignment["attempt"]
        result = MandelbrotRenderer(assignment["job"]).render_tile(assignment["task"])
        assert worker.submit_result(result)
        completed.set()
        worker.run()
    finally:
        events.close()


def test_total_partition():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(directory) / "raft", worker_count=1, task_timeout=120)
        with running_controls(manager) as controls:
            manager.kill_worker("worker_1")
            nodes = manager.nodes
            processes = list(manager.node_processes.values())
            pids = [process.pid for process in processes]
            leader = wait_for_leader(client, nodes, processes)
            leader_url = nodes[leader["node_id"]]
            run = {"run_id": manager.run_id}

            def post(url, path, payload, expected=200):
                response = client.post(url + path, json=payload, timeout=20)
                assert response.status_code == expected, response.text
                return response.json()

            def stored(node_id):
                storage = RaftStorage(manager.database_dir / f"{node_id}.sqlite")
                try:
                    return storage.load_state()
                finally:
                    storage.close()

            post(leader_url, "/jobs", job)
            first = post(leader_url, "/tasks/request", {"worker_id": "seed_worker"})
            first_pixels = MandelbrotRenderer(job).render_tile(first["task"])
            completion = {"worker_id": "seed_worker", "task_id": first["task"]["task_id"],
                          "attempt": first["attempt"], "result": first_pixels}
            assert post(leader_url, "/tasks/complete", completion)["accepted"]
            assignment = post(leader_url, "/tasks/request", {"worker_id": "partition_worker"})
            saved = stored(leader["node_id"])
            committed = saved[3]
            prefix = saved[2][:committed]
            for url in nodes.values():
                wait_for_status(client, url, lambda state: state["commit_length"] == committed, processes)
            print('[TEST 1/4] One tile committed, another assigned, two pending. Partitioning all three live coordinators.', flush=True)
            post(controls, "/network/partition-all", run)
            completed = Event()
            worker = Process(target=finish_partitioned_task,
                             args=([leader_url] + [url for url in nodes.values() if url != leader_url], assignment,
                                   completed, manager.event_dir, manager.run_id))
            worker.start()
            try:
                for url in nodes.values():
                    post(url, '/tasks/request', {"worker_id": "blocked_worker"}, expected=503)
                deadline = time.monotonic() + 7
                while time.monotonic() < deadline:
                    state = client.get(controls + '/dashboard/state', timeout=5).json()
                    assert state['recovery']['status'] == 'waiting_majority'
                    assert all(node['alive'] and node['reachable'] for node in state['nodes'])
                    assert all(node['state']['commit_length'] == committed for node in state['nodes'])
                    assert all(node['state']['counts']['COMPLETED'] == 1 for node in state['nodes'])
                    assert not completed.is_set(), 'A worker must not receive success without commitment'
                    assert worker.is_alive(), 'The worker must retain and retry its result'
                    for node_id in nodes:
                        current = stored(node_id)
                        assert current[3] == committed and current[2][:committed] == prefix
                    time.sleep(0.2)
                print('[TEST 2/4] No new commits or accepted assignments/completions during total partition; saved work is intact.', flush=True)
                post(controls, '/network/restore', run)
                state = wait_for_dashboard(client, controls, lambda state: state['preview']['counts']['COMPLETED'] == 4
                                           and state['recovery']['timing']['catch_up_seconds'] is not None
                                           and state['recovery']['timing']['tile_seconds'] is not None)
                assert completed.wait(5)
                worker.join(10)
                assert worker.exitcode == 0
                assert state['preview']['counts']['FAILED'] == 0
                assert all(state['recovery']['timing'][key] is not None for key in
                           ('majority_seconds', 'commit_seconds', 'tile_seconds', 'catch_up_seconds'))
                print('[TEST 3/4] Worker retry succeeded after healing. Recovery observations:', state['recovery']['timing'], flush=True)
                new_leader = wait_for_leader(client, nodes, processes)
                url = nodes[new_leader['node_id']]
                assert post(url, '/tasks/complete', completion)['status'] == 'already_completed'
                final = stored(new_leader['node_id'])
                for address in nodes.values():
                    wait_for_status(client, address, lambda item: item['commit_length'] >= final[3], processes)
                for node_id in nodes:
                    replica = stored(node_id)
                    assert replica[2][:committed] == prefix
                    assert replica[2][:final[3]] == final[2][:final[3]]
                    accepted = [entry['msg'] for entry in replica[2][:final[3]]
                                if entry['msg'].get('type') == 'COMPLETE_TASK'
                                and entry['msg'].get('task_id') == assignment['task']['task_id']]
                    assert len(accepted) == 1
                response = client.get(url + '/jobs/image', timeout=15)
                assert response.status_code == 200
                whole = {'task': {'row_start': 0, 'row_end': job['height'], 'col_start': 0, 'col_end': job['width']}}
                whole['result'] = MandelbrotRenderer(job).render_tile(whole['task'])
                expected = ImageAssembler(job).assemble([whole])
                with Image.open(BytesIO(response.content)) as image:
                    assert image.tobytes() == expected.tobytes()
                assert all(process.is_alive() for process in processes)
                assert [process.pid for process in processes] == pids
                print('[TEST 4/4] Committed logs agree, duplicate completion is safe, and the recovered PNG matches local rendering.', flush=True)
            finally:
                if worker.is_alive():
                    worker.terminate()
                worker.join(5)
    print('Total partition during unfinished work recovered without restarting coordinators or losing committed results.')


if __name__ == '__main__':
    test_total_partition()
