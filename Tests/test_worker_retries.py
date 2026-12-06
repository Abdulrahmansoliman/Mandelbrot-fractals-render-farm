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
    replies = iter([
        requests.ReadTimeout("completion reply was lost"),
        response(503, {"detail": {"leader_url": "http://node3"}}),
        response(503, {"detail": "election in progress"}),
        requests.ConnectionError("old leader died"),
        response(503, {"detail": {"leader_url": "http://node3"}}),
        response(200, {"accepted": True, "status": "already_completed"}),
    ])

    def request(method, url, json, timeout):
        bodies.append(deepcopy(json))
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
    assert all(body == {"task_id": 7, "worker_id": "worker_1", "attempt": 2, "result": [[1, None]]} for body in bodies)
    assert worker.coordinator_url == "http://node3"
    assert sleep.call_count == 1
    assert 0.8 <= sleep.call_args.args[0] <= 1
    print("The same calculated result and attempt survive a lost reply, election and leader change without rendering again!")


def test_retry_delay_and_definite_responses():
    worker = Worker("worker_1", ["http://node1"])
    with patch("worker.worker.requests.Session") as session, patch("worker.worker.time.sleep") as sleep:
        client = session.return_value.__enter__.return_value
        client.request.side_effect = [requests.Timeout()] * 6 + [response(200, {"task": None})]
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
    worker.request_task = Mock(return_value=None)
    worker.get_status = Mock(side_effect=[
        {"finished": False, "tasks": {}},
        {"finished": True, "tasks": {"FAILED": {"count": 0}}},
    ])
    with patch("worker.worker.time.sleep") as sleep:
        worker.run()
    sleep.assert_called_once_with(2)
    assert worker.request_task.call_count == 2
    worker = Worker("worker_1", ["http://node1"])
    with patch.object(worker, "_request_with_retry", return_value={}) as request:
        worker.get_status()
    request.assert_called_once_with("GET", "/jobs/status")
    print("Raft workers wait for a job and use the leader-confirmed status endpoint before stopping!")


if __name__ == "__main__":
    test_result_survives_retries()
    test_retry_delay_and_definite_responses()
    test_authoritative_status_and_waiting_for_job()
