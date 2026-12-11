import time
import unittest
from multiprocessing import Process, RawValue
from unittest.mock import Mock, patch

import psutil

from cluster.process_pause import ProcessPause
from cluster.chaos_plan import ChaosStep
from cluster.chaos_runner import ChaosRunner
from Tests.test_chaos import Simulation


def count(counter):
    while True:
        counter.value += 1
        time.sleep(0.01)


class PauseTests(unittest.TestCase):
    def test_real_process_stops_progress_then_resumes_same_pid(self):
        counter = RawValue('i', 0)
        process = Process(target=count, args=(counter,))
        controller = ProcessPause()
        process.start()
        try:
            deadline = time.monotonic() + 10
            while not counter.value and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreater(counter.value, 0)
            pid = process.pid
            controller.pause([process])
            frozen = counter.value
            time.sleep(0.3)
            self.assertEqual(counter.value, frozen)
            self.assertTrue(process.is_alive())
            controller.resume()
            deadline = time.monotonic() + 2
            while counter.value == frozen and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertGreater(counter.value, frozen)
            self.assertEqual(process.pid, pid)
            controller.pause([process])
            controller.stop()
            process.join(5)
            self.assertFalse(process.is_alive())
        finally:
            controller.stop()
            if process.is_alive():
                process.kill()
            process.join(5)

    def test_partial_pause_rolls_back(self):
        first, second = Mock(pid=1), Mock(pid=2)
        target1, target2 = Mock(), Mock()
        target2.suspend.side_effect = psutil.AccessDenied(2)
        controller = ProcessPause()
        with patch('cluster.process_pause.psutil.Process', side_effect=[target1, target2]):
            with self.assertRaises(psutil.AccessDenied):
                controller.pause([first, second])
        target1.resume.assert_called_once()
        self.assertEqual(controller.suspended, {})

    def test_chaos_waits_during_pause_and_resumes_remaining_delay(self):
        simulation = Simulation()
        runner = ChaosRunner(simulation, simulation.manager, [ChaosStep(after_seconds=0.3, action='kill_leader')])
        runner.actions.execute = Mock(return_value={'status': 'completed', 'detail': 'test'})
        with simulation.access():
            runner.start()
            runner.pause()
        try:
            elapsed = runner.get_status()['elapsed_seconds']
            time.sleep(0.45)
            runner.actions.execute.assert_not_called()
            self.assertEqual(runner.get_status()['elapsed_seconds'], elapsed)
            with simulation.access():
                runner.resume()
            time.sleep(0.1)
            runner.actions.execute.assert_not_called()
            runner.thread.join(2)
            runner.actions.execute.assert_called_once()
        finally:
            runner.cancel()
            runner.thread.join(2)


if __name__ == '__main__':
    unittest.main()
