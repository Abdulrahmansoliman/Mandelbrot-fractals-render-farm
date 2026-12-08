from copy import deepcopy
from unittest.mock import Mock, patch

import requests

from worker.worker import Worker


def response(status, body):
    reply = Mock(status_code=status)
    reply.json.return_value = body
    if status >= 400:
        reply.raise_for_status.side_effect = requests.HTTPError(str(status))
    return reply


def test_result_survives_retries():
    worker = Worker("worker_1", ["http://node1", "http://node2", "http://node3"])
    worker.assigned_task = {"task_id": 7}
    worker.attempt = 2
    worker.request_task = Mock(return_value=worker.assigned_task)
    worker.render = Mock(return_value=[[1, None]])
    bodies = []
    traces = []
    replies = iter([
        requests.ReadTimeout("completion reply was lost"),
        response(503, {"detail": {"leader_url": "http://node3"}}),
        response(503, {"detail": "election in progress"}),
        requests.ConnectionError("old leader died"),
        response(503, {"detail": {"leader_url": "http://node3"}}),
        response(200, {"accepted": True, "status": "already_completed"}),
    ])

    def request(method, url, json, timeout, headers):
        bodies.append(deepcopy(json))
        traces.append(headers.copy())
        reply = next(replies)
        if isinstance(reply, Exception):
            raise reply
        return reply

    with patch("worker.worker.requests.Session") as session, patch("worker.worker.time.sleep") as sleep:
        session.return_value.__enter__.return_value.request.side_effect = request
        worker.run_once()
    worker.render.assert_called_once()
    worker.request_task.assert_called_once()
    assert len(bodies) == 6
    assert len({trace["X-Message-ID"] for trace in traces}) == 6
    assert len({trace["X-Operation-ID"] for trace in traces}) == 1
    assert all(body == {"task_id": 7, "worker_id": "worker_1", "attempt": 2, "result": [[1, None]]} for body in bodies)
    assert worker.coordinator_url == "http://node3"
    assert sleep.call_count == 1
    assert 0.8 <= sleep.call_args.args[0] <= 1
    print("The same calculated result and attempt survive a lost reply, election and leader change without rendering again!")


def test_retry_delay_and_definite_responses():
    worker = Worker("worker_1", ["http://node1"])
    with patch("worker.worker.requests.Session") as session, patch("worker.worker.time.sleep") as sleep:
        client = session.return_value.__enter__.return_value
        client.request.side_effect = [requests.Timeout()] * 6 + [response(200, {"task": None, "finished": False, "failed_count": 0})]
        assert worker.request_task() is None
        for call, maximum in zip(sleep.call_args_list, (1, 2, 4, 5, 5, 5)):
            assert maximum * 0.8 <= call.args[0] <= maximum
        assert sleep.call_count == 6

    worker.assigned_task = {"task_id": 0}
    worker.attempt = 1
    for code in (404, 422, 500):
        with patch("worker.worker.requests.Session") as session, patch("worker.worker.time.sleep") as sleep:
            client = session.return_value.__enter__.return_value
            client.request.return_value = response(code, {"detail": "invalid request or server error"})
            try:
                worker.submit_result([[1]])
            except requests.HTTPError:
                pass
            else:
                raise AssertionError("Permanent errors must be reported, not retried indefinitely")
            client.request.assert_called_once()
            sleep.assert_not_called()
    with patch.object(worker, "_request_with_retry", return_value={"accepted": False, "reason": "stale_assignment"}):
        assert worker.submit_result([[1]]) is False
    print("Retry delays are capped, stale assignments are rejected, and permanent errors are surfaced!")


def test_authoritative_status_and_waiting_for_job():
    worker = Worker("worker_1", ["http://node1", "http://node2"])
    worker._request_with_retry = Mock(side_effect=[
        {"task": None, "finished": False, "failed_count": 0},
        {"task": None, "finished": True, "failed_count": 0},
    ])
    worker.get_status = Mock(side_effect=AssertionError("Idle workers should not send another status request"))
    with patch("worker.worker.time.sleep") as sleep:
        worker.run()
    sleep.assert_called_once_with(2)
    assert worker._request_with_retry.call_count == 2
    for call in worker._request_with_retry.call_args_list:
        assert call.args == ("POST", "/tasks/request", {"worker_id": "worker_1"})
    worker.get_status.assert_not_called()
    worker = Worker("worker_1", ["http://node1"])
    with patch.object(worker, "_request_with_retry", return_value={}) as request:
        worker.get_status()
    request.assert_called_once_with("GET", "/jobs/status")
    print("Raft workers use the confirmed task reply to wait or stop without another status request!")


def test_idle_backoff_and_reset():
    worker = Worker("worker_1", ["http://node1"])
    idle = {"task": None, "finished": False, "failed_count": 0}
    assignment = {
        "task": {"task_id": 0}, "attempt": 1,
        "job": {"width": 2, "height": 2, "real_min": -2, "real_max": 1,
                "imag_min": -1, "imag_max": 1, "max_iterations": 10},
    }
    worker._request_with_retry = Mock(side_effect=[
        *[idle] * 5,
        assignment,
        {"accepted": True},
        idle,
        {"task": None, "finished": True, "failed_count": 1},
    ])
    worker.render = Mock(return_value=[[1, None], [0, 2]])
    with patch("worker.worker.time.sleep") as sleep, patch.object(worker.events, "record") as log:
        worker.run()
    assert [call.args[0] for call in sleep.call_args_list] == [2, 4, 8, 10, 10, 2]
    worker.render.assert_called_once()
    assert all(call.args[1] != "/jobs/status" for call in worker._request_with_retry.call_args_list)
    log.assert_any_call("worker.job_finished", "Job finished with 1 failed tasks.", failed_count=1)
    print("Idle polling backs off to 10 seconds, resets after work, and reports terminal failures!")


if __name__ == "__main__":
    test_result_survives_retries()
    test_retry_delay_and_definite_responses()
    test_authoritative_status_and_waiting_for_job()
    test_idle_backoff_and_reset()
