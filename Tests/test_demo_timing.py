import asyncio
from inspect import signature
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, call, patch

import requests

from demo_timing import DemoTiming
from protocols.Raft.message import RequestVoteMessage, RequestVoteResultMessage
from protocols.Raft.server import create_app
from protocols.Raft.transport import RaftTransport
from worker.worker import Worker
from worker.worker_manager import WorkerManager, run_worker


def reply(body=None):
    response = Mock(status_code=200)
    response.json.return_value = body or {"accepted": True}
    return response


class DemoTimingTests(unittest.TestCase):
    def test_supported_factors_and_normal_speed(self):
        for factor, delay, pause in ((1, 0, 0), (3, 0.5, 4), (6, 1.25, 10)):
            timing = DemoTiming(factor)
            self.assertEqual(timing.message_delay, delay)
            self.assertEqual(timing.assignment_pause, pause)
            self.assertEqual(timing.scale(15), 15 * factor)
        for factor in (0, 2, -1, True, 3.0, "3", None):
            with self.assertRaises(ValueError):
                DemoTiming(factor)
        events = Mock()
        with patch("demo_timing.time.sleep") as sleep:
            DemoTiming().delay_message(events)
        sleep.assert_not_called()
        events.record.assert_not_called()

    def test_server_budgets_and_observation_are_consistent(self):
        async def check():
            with TemporaryDirectory() as directory:
                for factor in (1, 3, 6):
                    app = create_app("node_1", Path(directory) / f"{factor}.sqlite",
                                     {"node_1": "http://unused"}, speed_factor=factor)
                    with patch("demo_timing.time.sleep") as sleep:
                        async with app.router.lifespan_context(app):
                            self.assertEqual(app.state.node.election_timeout, (3 * factor, 5 * factor))
                            self.assertEqual(app.state.node.heartbeat_interval, factor)
                            self.assertEqual(app.state.node.transport.request_timeout, factor)
                            self.assertEqual(app.state.coordinator.commit_timeout, 5 * factor)
                            self.assertEqual(app.state.coordinator.task_timeout, 30 * factor)
                            health = next(route.endpoint for route in app.routes if getattr(route, "path", None) == "/health")
                            self.assertEqual(await health(), {"ready": True})
                            status = next(route.endpoint for route in app.routes if getattr(route, "path", None) == "/status")
                            self.assertEqual((await status())["current_term"], 0)
                            sleep.assert_not_called()
        asyncio.run(check())

    def test_raft_request_and_reply_delay_preserve_the_original_message(self):
        messages = [
            RequestVoteMessage(node_id="node_1", current_term=2, log_length=0, last_term=0),
            RequestVoteResultMessage(node_id="node_1", current_term=2, vote_granted=True),
        ]
        for message in messages:
            events = Mock(directory=None)
            transport = RaftTransport({"node_2": "http://node2"}, events=events, speed_factor=3)
            transport.network.post = Mock(return_value=reply())

            def wait(seconds):
                self.assertEqual(seconds, 0.5)
                self.assertEqual(events.record.call_args_list[0].args[0], "network.send_started")
                self.assertEqual(events.record.call_args_list[1].args[0], "demo.message_delay")
                transport.network.post.assert_not_called()
                message.current_term = 99

            with patch("demo_timing.time.sleep", side_effect=wait), patch("protocols.Raft.transport.requests.Session"):
                self.assertTrue(transport.send("node_2", message))
            self.assertEqual(transport.network.post.call_args.kwargs["json"]["current_term"], 2)
            self.assertEqual(transport.network.post.call_args.kwargs["timeout"], 3)

    def test_normal_raft_transport_has_no_added_wait(self):
        transport = RaftTransport({"node_1": "http://node1"}, events=Mock(directory=None))
        transport.network.post = Mock(return_value=reply())
        message = RequestVoteMessage(node_id="node_1", current_term=1, log_length=0, last_term=0)
        with patch("demo_timing.time.sleep") as sleep, patch("protocols.Raft.transport.requests.Session"):
            self.assertTrue(transport.send("node_1", message))
        sleep.assert_not_called()
        self.assertEqual(transport.network.post.call_args.kwargs["timeout"], 1)

    def test_network_delay_runs_outside_the_event_loop(self):
        async def check():
            loop = asyncio.get_running_loop()
            entered = loop.create_future()
            release = threading.Event()
            loop_thread = threading.get_ident()
            transport = RaftTransport({"node_1": "http://node1"}, events=Mock(directory=None), speed_factor=6)
            transport.network.post = Mock(return_value=reply())
            message = RequestVoteMessage(node_id="node_1", current_term=1, log_length=0, last_term=0)

            def wait(seconds):
                self.assertNotEqual(threading.get_ident(), loop_thread)
                self.assertEqual(seconds, 1.25)
                loop.call_soon_threadsafe(entered.set_result, True)
                self.assertTrue(release.wait(2), "The event loop must remain available during the delay")

            with patch("demo_timing.time.sleep", side_effect=wait), patch("protocols.Raft.transport.requests.Session"):
                pending = asyncio.create_task(transport.broadcast(message))
                try:
                    await asyncio.wait_for(entered, timeout=1)
                    await asyncio.sleep(0)
                    self.assertFalse(pending.done())
                    transport.network.post.assert_not_called()
                finally:
                    release.set()
                self.assertEqual(await pending, {"node_1": True})
        asyncio.run(check())

    def test_worker_outbound_delay_and_read_only_status(self):
        worker = Worker("worker_1", ["http://node1"], events=Mock(), speed_factor=6)
        with patch("worker.worker.requests.Session") as session, patch("demo_timing.time.sleep") as sleep:
            client = session.return_value.__enter__.return_value
            client.request.return_value = reply()
            worker._request_with_retry("POST", "/tasks/complete", {"task_id": 0, "attempt": 1})
            sleep.assert_called_once_with(1.25)
            self.assertEqual(client.request.call_args.kwargs["timeout"], (12, 90))
            sleep.reset_mock()
            worker.get_status()
            sleep.assert_not_called()

    def test_assignment_pause_happens_before_render_and_is_labelled(self):
        worker = Worker("worker_1", ["http://node1"], events=Mock(), speed_factor=3)
        worker.request_task = Mock(return_value={"task_id": 4})
        worker.attempt = 2
        worker.render = Mock(return_value=[[1]])
        worker.submit_result = Mock(return_value=True)

        def wait(seconds):
            self.assertEqual(seconds, 4)
            worker.render.assert_not_called()
            worker.submit_result.assert_not_called()
            self.assertEqual(worker.events.record.call_args.args[0], "demo.assignment_pause")

        with patch("worker.worker.time.sleep", side_effect=wait):
            self.assertTrue(worker.run_once())
        worker.render.assert_called_once()
        worker.submit_result.assert_called_once_with([[1]])

    def test_worker_retry_and_idle_backoff_scale_together(self):
        worker = Worker("worker_1", ["http://node1"], events=Mock(), speed_factor=3)
        with patch("worker.worker.requests.Session") as session, patch("worker.worker.time.sleep") as sleep, \
                patch.object(worker.timing, "delay_message"), patch("worker.worker.random.uniform", side_effect=lambda low, high: high):
            client = session.return_value.__enter__.return_value
            client.request.side_effect = [requests.Timeout()] * 6 + [reply({"task": None})]
            worker._request_with_retry("POST", "/tasks/request", {"worker_id": worker.id})
            self.assertEqual(sleep.call_args_list, [call(value) for value in (3, 6, 12, 15, 15, 15)])
        worker = Worker("worker_1", ["http://node1"], events=Mock(), speed_factor=3)
        worker._request_with_retry = Mock(side_effect=[
            *[{"task": None, "finished": False, "failed_count": 0}] * 5,
            {"task": None, "finished": True, "failed_count": 0},
        ])
        with patch("worker.worker.time.sleep") as sleep:
            worker.run()
        self.assertEqual(sleep.call_args_list, [call(value) for value in (6, 12, 24, 30, 30)])

    def test_worker_start_and_restart_keep_the_selected_speed(self):
        manager = WorkerManager(worker_count=1, events=Mock(), speed_factor=6)
        with patch("worker.worker_manager.Process") as process:
            manager.start()
            arguments = signature(run_worker).bind(*process.call_args.kwargs["args"]).arguments
            self.assertEqual(arguments["speed_factor"], 6)
            process.return_value.is_alive.return_value = False
            self.assertTrue(manager.restart("worker_1"))
            arguments = signature(run_worker).bind(*process.call_args.kwargs["args"]).arguments
            self.assertEqual(arguments["speed_factor"], 6)
        with patch("worker.worker_manager.EventRecorder"), patch("worker.worker_manager.Worker") as worker:
            run_worker("worker_1", ["http://node1"], speed_factor=3)
            self.assertEqual(worker.call_args.kwargs["speed_factor"], 3)

    def test_worker_status_does_not_wait_for_startup_lock(self):
        manager = WorkerManager(events=Mock())
        process = Mock(pid=123, exitcode=None)
        process.is_alive.return_value = True
        manager.workers["worker_1"] = process
        observed = []
        with manager.lock:
            thread = threading.Thread(target=lambda: observed.append(manager.get_status()))
            thread.start()
            thread.join(timeout=1)
            self.assertFalse(thread.is_alive(), "Status must stay readable during process startup")
        thread.join(timeout=1)
        self.assertTrue(observed[0]["worker_1"]["alive"])


if __name__ == "__main__":
    unittest.main()
