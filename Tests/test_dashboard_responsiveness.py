import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, patch

import requests

from cluster.chaos_plan import ChaosStep
from cluster.chaos_runner import ChaosRunner
from cluster.docker_manager import DockerClusterManager
from cluster.docker_runtime import DockerContainer
from Tests.test_docker_runtime import FakeDocker
from Tests.test_simulation import dashboard


class ResponsivenessTests(unittest.TestCase):
    def test_cancel_during_startup_does_not_restart_the_plan(self):
        runner = ChaosRunner(None, SimpleNamespace(events=Mock(), run_id='test'),
                             [ChaosStep(after_seconds=1, action='restore_network')])
        runner.cancel()
        runner.start()
        self.assertIsNone(runner.thread)
        self.assertEqual(runner.get_status()['phase'], 'cancelled')

    def test_slow_docker_and_active_action_do_not_block_reads_or_cancellation(self):
        inspect_entered, release_inspect = Event(), Event()
        action_entered, release_action = Event(), Event()
        with TemporaryDirectory() as directory:
            manager = DockerClusterManager({'node_1': 'http://127.0.0.1:1'}, Path(directory))
            docker = FakeDocker()
            manager.docker = docker
            with patch.object(manager, '_wait_until_ready'):
                manager.start(start_workers=False)
            process = manager.node_processes['node_1']
            process.state(fresh=True)
            process._observed = 0
            original = docker.run
            calls = []

            def slow_inspect(*args, **kwargs):
                if args[0] == 'inspect':
                    calls.append(args)
                    inspect_entered.set()
                    release_inspect.wait(10)
                    raise RuntimeError('Docker status unavailable')
                return original(*args, **kwargs)

            def slow_action(step):
                action_entered.set()
                release_action.wait(10)
                return {'status': 'completed', 'detail': 'Finished the already-running action'}

            try:
                with dashboard(manager) as (url, simulation), requests.Session() as client:
                    client.trust_env = False
                    runner = ChaosRunner(simulation, manager, [ChaosStep(after_seconds=0, action='isolate_leader'),
                                                             ChaosStep(after_seconds=1, action='restore_network')])
                    simulation.chaos = runner
                    with patch.object(runner.actions, 'execute', side_effect=slow_action) as execute, \
                         patch.object(docker, 'run', side_effect=slow_inspect):
                        try:
                            runner.start()
                            self.assertTrue(action_entered.wait(2))
                            for path in ('/simulation', '/cluster/status', '/events', '/dashboard/history',
                                         f'/dashboard/summary/{manager.simulation_id}'):
                                response = client.get(url + path, timeout=2)
                                self.assertEqual(response.status_code, 200, (path, response.text))
                            self.assertTrue(inspect_entered.wait(2))
                            response = client.post(url + '/simulation/chaos/cancel', json={'run_id':manager.run_id}, timeout=2)
                            self.assertEqual(response.status_code, 200)
                            steps = response.json()['chaos']['steps']
                            self.assertEqual([step['status'] for step in steps], ['running', 'cancelled'])
                            self.assertEqual(len(calls), 1, 'Polling must not launch more inspections while one is stuck')
                            self.assertEqual(client.post(url + '/simulation/chaos/cancel', json={'run_id':'old'}, timeout=2).status_code, 409)
                        finally:
                            release_action.set()
                            release_inspect.set()
                            runner.thread.join(3)
                            deadline = time.monotonic() + 3
                            while process._refreshing and time.monotonic() < deadline:
                                time.sleep(0.01)
                        execute.assert_called_once()
                        self.assertFalse(process._refreshing)
                        observation = process.observation()
                        self.assertIsNone(observation['alive'], 'An inspection failure does not prove a stopped process')
                        self.assertIn('unavailable', observation['process_status_error'])
            finally:
                release_action.set()
                release_inspect.set()
                manager.stop()

    def test_controls_still_require_a_fresh_docker_state(self):
        docker = FakeDocker()
        docker.states['test'] = {'Running':True,'Paused':False,'Pid':123,'ExitCode':0}
        process = DockerContainer(docker, 'test')
        process.state()
        with patch.object(docker, 'run', side_effect=RuntimeError('Docker unavailable')):
            with self.assertRaises(RuntimeError):
                process.terminate()
        self.assertTrue(docker.states['test']['Running'])


if __name__ == '__main__':
    unittest.main()
