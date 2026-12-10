from tempfile import TemporaryDirectory

import requests

from cluster.manager import ClusterManager
from Tests.test_cluster_manager import free_addresses, post_control, running_controls
from Tests.test_dashboard_http import wait_for_dashboard
from Tests.test_raft_cluster import wait_for_leader, wait_for_status


def test_dlq_recovery():
    with TemporaryDirectory() as directory, requests.Session() as client:
        client.trust_env = False
        nodes = free_addresses(3)
        manager = ClusterManager(nodes, directory, worker_count=1, task_timeout=5)
        with running_controls(manager) as controls:
            post_control(client, controls, '/workers/worker_1/kill')
            leader = wait_for_leader(client, nodes, list(manager.node_processes.values()))
            leader_url = nodes[leader['node_id']]
            response = client.post(leader_url + '/jobs', json={
                'width': 2, 'height': 2, 'tile_size': 2, 'max_iterations': 10,
            }, timeout=10)
            assert response.status_code == 200, response.text
            for attempt in (1, 2, 3):
                response = client.post(leader_url + '/tasks/request', json={'worker_id': 'worker_1'}, timeout=10)
                assert response.status_code == 200, response.text
                assert response.json()['attempt'] == attempt
                expected = 'FAILED' if attempt == 3 else 'PENDING'
                wait_for_status(client, leader_url, lambda state: state['coordinator']['tasks'][expected]['count'] == 1,
                                list(manager.node_processes.values()))
            state = wait_for_dashboard(client, controls,
                lambda state: all(node['state'] and node['state']['counts']['FAILED'] == 1 for node in state['nodes']))
            payload = {'run_id': state['run_id'], 'job_id': state['preview']['job_id'], 'attempt': 3}
            retry_url = controls + '/dashboard/tasks/0/retry'
            for expected in ('requeued', 'already_requeued'):
                response = client.post(retry_url, json=payload, timeout=20)
                assert response.status_code == 200, response.text
                assert response.json()['status'] == expected
                assert response.json()['attempt_limit'] == 6
            wait_for_dashboard(client, controls,
                lambda state: all(node['state'] and node['state']['counts']['PENDING'] == 1 for node in state['nodes']))
            old_leader = leader['node_id']
            post_control(client, controls, f'/nodes/{old_leader}/kill')
            survivors = {name: address for name, address in nodes.items() if name != old_leader}
            replacement = wait_for_leader(client, survivors, [manager.node_processes[name] for name in survivors],
                                          minimum_term=leader['current_term'] + 1)
            old_result = client.post(nodes[replacement['node_id']] + '/tasks/complete', json={
                'task_id': 0, 'worker_id': 'worker_1', 'attempt': 3, 'result': [[0, 0], [0, 0]],
            }, timeout=10)
            assert old_result.status_code == 200 and not old_result.json()['accepted']
            post_control(client, controls, f'/nodes/{old_leader}/restart')
            post_control(client, controls, '/workers/worker_1/restart')
            state = wait_for_dashboard(client, controls,
                lambda state: all(node['state'] and node['state']['counts']['COMPLETED'] == 1 for node in state['nodes']))
            assert all(node['state']['tasks'][0]['attempt'] == 4 for node in state['nodes'])
            response = client.get(controls + '/dashboard/image', timeout=20)
            assert response.status_code == 200 and response.content.startswith(b'\x89PNG')
    print('DLQ HTTP recovery passed: three expiries, manual retry, duplicate reply, leader crash, stale result rejection, worker restart and PNG.')


if __name__ == '__main__':
    test_dlq_recovery()
