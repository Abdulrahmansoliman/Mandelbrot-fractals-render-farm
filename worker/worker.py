import random
import time
from uuid import uuid4

import requests

from events import EventRecorder
from events.context import new_message_headers, trace_from_headers
from renderer.mandelbrot import MandelbrotRenderer


class Worker:
    def __init__(self, worker_id, coordinator_url, events=None):
        self.id = worker_id
        self.events = events or EventRecorder(worker_id)
        if isinstance(coordinator_url, str):
            self.raft = False
            urls = [coordinator_url]
        else:
            self.raft = True
            urls = list(coordinator_url)

        if not urls:
            raise ValueError("Provide at least one coordinator URL")

        self.coordinator_urls = []
        for url in urls:
            if not isinstance(url, str) or not url.strip():
                raise ValueError("Provide at least one coordinator URL")
            url = url.rstrip("/")
            if url not in self.coordinator_urls:
                self.coordinator_urls.append(url)
        self.coordinator_url = self.coordinator_urls[0]
        self.job = None
        self.renderer = None
        self.assigned_task = None
        self.attempt = None
        self.job_finished = False
        self.failed_tasks = 0

    def _request_with_retry(self, method, path, payload=None):
        retry_delay = 1
        failed_requests = 0
        operation_id = uuid4().hex
        with requests.Session() as client:
            client.trust_env = False
            while True:
                remaining_urls = [self.coordinator_url]
                for url in self.coordinator_urls:
                    if url != self.coordinator_url:
                        remaining_urls.append(url)

                tried_urls = set()
                while remaining_urls:
                    url = remaining_urls.pop(0)
                    if url in tried_urls:
                        continue
                    tried_urls.add(url)
                    headers = new_message_headers(operation_id)
                    fields = trace_from_headers(headers)
                    fields.update(sender=self.id, receiver=url, method=method, path=path)
                    if payload:
                        fields.update(task_id=payload.get("task_id"), attempt=payload.get("attempt"))
                    self.events.record("network.send_started", f"Sending {method} {path} to {url}.", level="DEBUG", **fields)
                    started = time.monotonic()
                    try:
                        response = client.request(method, f"{url}{path}", json=payload, headers=headers, timeout=(2, 15))
                    except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                        failed_requests += 1
                        self.events.record("network.send_failed", f"No confirmed reply from {url}{path}; delivery is uncertain. Retrying.",
                                           level="WARNING" if failed_requests == 1 else "DEBUG", delivery="uncertain", **fields)
                        continue
                    self.events.record("network.http_response", f"Received HTTP {response.status_code} from {url}{path}.",
                                       level="DEBUG", http_status=response.status_code,
                                       duration_ms=round((time.monotonic() - started) * 1000, 3), **fields)
                    if response.status_code in (502, 503, 504):
                        failed_requests += 1
                        leader_url = None
                        try:
                            detail = response.json().get("detail", {})
                            if isinstance(detail, dict):
                                leader_url = detail.get("leader_url")
                        except (ValueError, AttributeError):
                            pass
                        if leader_url in self.coordinator_urls and leader_url not in tried_urls:
                            remaining_urls.insert(0, leader_url)
                        continue
                    response.raise_for_status()
                    self.coordinator_url = url
                    if failed_requests:
                        self.events.record("worker.request_recovered", f"Request recovered: {path} via {url} after {failed_requests} failed requests.",
                                           failed_requests=failed_requests, **fields)
                    return response.json()
                self.events.record("worker.retry_wait", f"Coordinators unavailable; retrying {path} in up to {retry_delay}s.",
                                   operation_id=operation_id, path=path, delay_seconds=retry_delay)
                pause = random.uniform(retry_delay * 0.8, retry_delay)
                time.sleep(pause)
                retry_delay = min(retry_delay * 2, 5)

    def request_task(self):
        assignment = self._request_with_retry("POST", "/tasks/request", {"worker_id": self.id})
        self.assigned_task = assignment["task"]

        if self.raft and self.assigned_task is None:
            self.job_finished = assignment["finished"]
            self.failed_tasks = assignment["failed_count"]

        if self.assigned_task is not None:
            self.attempt = assignment["attempt"]
            self.events.record("task.assignment_received", f"Received task {self.assigned_task['task_id']}, attempt {self.attempt}.",
                               task_id=self.assigned_task["task_id"], attempt=self.attempt, coordinator_url=self.coordinator_url)
            job = assignment["job"]
            if job != self.job:
                self.job = job
                self.renderer = MandelbrotRenderer(job)

        return self.assigned_task

    def get_status(self):
        if self.raft:
            return self._request_with_retry("GET", "/jobs/status")
        return self._request_with_retry("GET", "/status")

    def render(self):
        return self.renderer.render_tile(self.assigned_task)

    def submit_result(self, result):
        payload = {
            "task_id": self.assigned_task["task_id"],
            "worker_id": self.id,
            "result": result,
            "attempt": self.attempt,
        }
        completion = self._request_with_retry("POST", "/tasks/complete", payload)
        if completion.get("status") == "already_completed":
            self.events.record("task.completion_duplicate_confirmed", f"Task {payload['task_id']} was already committed; retry confirmed it without completing it twice.",
                               task_id=payload["task_id"], attempt=self.attempt)
        return completion["accepted"]

    def run_once(self):
        task = self.request_task()

        if task is None:
            return False

        started = time.monotonic()
        self.events.record("task.render_started", f"Rendering task {task['task_id']}, attempt {self.attempt}.",
                           task_id=task["task_id"], attempt=self.attempt)
        result = self.render()
        self.events.record("task.render_finished", f"Finished calculating task {task['task_id']}; submitting its result.",
                           task_id=task["task_id"], attempt=self.attempt,
                           duration_ms=round((time.monotonic() - started) * 1000, 3),
                           rows=len(result), columns=len(result[0]) if result else 0)

        if self.submit_result(result):
            self.events.record("task.completion_confirmed", f"Completed task {task['task_id']}, attempt {self.attempt}; coordinator confirmed acceptance.",
                               task_id=task["task_id"], attempt=self.attempt)
        else:
            self.events.record("task.result_rejected", f"The coordinator did not accept the result from task {task['task_id']}, attempt {self.attempt}.",
                               task_id=task["task_id"], attempt=self.attempt)
        return True

    def run(self):
        waiting = False
        idle_delay = 2
        while True:
            handled_task = self.run_once()
            if handled_task:
                waiting = False
                idle_delay = 2
                continue

            if self.raft:
                finished = self.job_finished
                failed_count = self.failed_tasks
            else:
                counts = self.get_status()
                pending = counts["PENDING"]["count"]
                running = counts["RUNNING"]["count"]
                finished = pending == 0 and running == 0
                failed_count = counts["FAILED"]["count"]

            if finished:
                if failed_count > 0:
                    self.events.record("worker.job_finished", f"Job finished with {failed_count} failed tasks.", failed_count=failed_count)
                else:
                    self.events.record("worker.job_finished", "All tasks completed; stopping this worker.", failed_count=0)
                return

            if not waiting:
                self.events.record("worker.waiting", "No task available right now; waiting for work or job completion.")
                waiting = True
            time.sleep(idle_delay)
            idle_delay = min(idle_delay * 2, 10)
