import time
from pathlib import Path
from tempfile import TemporaryDirectory

import psutil
import requests

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_simulation import dashboard


def test_simulation_pause():
    with TemporaryDirectory() as temporary, requests.Session() as client:
        client.trust_env = False
        manager = ClusterManager(free_addresses(3), Path(temporary), worker_count=2)
        with dashboard(manager) as (url, simulation):
            run = client.get(url + '/simulation', timeout=3).json()['run_id']
            payload = {'run_id': run, 'worker_count': 2, 'task_timeout': 10, 'speed_factor': 3,
                       'job': {'width': 16, 'height': 16, 'tile_size': 8, 'max_iterations': 20}}
            response = client.post(url + '/simulation/new', json=payload, timeout=100)
            assert response.status_code == 200, response.text
            run = response.json()['run_id']
            current = simulation.manager
            processes = [*current.node_processes.values(), *current.worker_manager.workers.values()]
            pids = [process.pid for process in processes]
            print('[TEST] Pausing a real Raft cluster and its workers', flush=True)
            assert client.post(url + '/simulation/pause', json={'run_id': 'stale'}, timeout=5).status_code == 409
            response = client.post(url + '/simulation/pause', json={'run_id': run}, timeout=15)
            assert response.status_code == 200, response.text
            assert response.json()['phase'] == 'paused'
            live = [psutil.Process(process.pid) for process in processes if process.is_alive()]
            assert len(live) >= 4, 'Must exercise coordinators and at least one active worker'
            assert all(process.status() == psutil.STATUS_STOPPED for process in live)
            assert client.post(url + '/simulation/pause', json={'run_id': run}, timeout=5).status_code == 200
            state = client.get(url + '/dashboard/state', timeout=3).json()
            assert state['snapshot_paused'] is True
            assert client.post(url + '/network/partition-all', json={'run_id': run}, timeout=3).status_code == 409
            time.sleep(6)
            assert all(process.status() == psutil.STATUS_STOPPED for process in live)
            assert client.get(url + '/dashboard/state', timeout=3).json() == state
            print('[TEST] Resuming the same processes and waiting for rendering', flush=True)
            response = client.post(url + '/simulation/resume', json={'run_id': run}, timeout=10)
            assert response.status_code == 200, response.text
            assert response.json()['phase'] == 'running'
            assert response.json()['run_id'] == run
            assert [process.pid for process in processes] == pids
            wait_for_dashboard(client, url, lambda state: state['preview'] and state['preview']['counts']['COMPLETED'] == 4,
                               timeout=90)
            print('[TEST] Stopping while paused must also clean up processes', flush=True)
            assert client.post(url + '/simulation/pause', json={'run_id': run}, timeout=15).status_code == 200
            response = client.post(url + '/simulation/stop', json={'run_id': run}, timeout=15)
            assert response.status_code == 200, response.text
            assert all(not process.is_alive() for process in processes)
    print('Real Raft pause/resume passed: suspended workers and coordinators, stable snapshot, same PIDs, completed rendering and clean stop.')


if __name__ == '__main__':
    test_simulation_pause()
