import random
import time

import requests

from event_log import log_event
from renderer.mandelbrot import MandelbrotRenderer


class Worker:
    def __init__(self, worker_id, coordinator_url):
        self.id = worker_id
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
                    try:
                        response = client.request(method, f"{url}{path}", json=payload, timeout=(2, 15))
                    except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                        failed_requests += 1
                        if failed_requests == 1:
                            log_event(self.id, f"No confirmed reply from {url}{path}; trying the coordinators again")
                        continue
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
                        log_event(self.id, f"Request recovered: {path} via {url} after {failed_requests} failed requests")
                    return response.json()
                log_event(self.id, f"Coordinators unavailable; retrying {path} in up to {retry_delay}s")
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
            log_event(self.id, f"Received task {self.assigned_task['task_id']}, attempt {self.attempt}")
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
            log_event(self.id, f"Task {payload['task_id']} was already committed; retry confirmed it without completing it twice")
        return completion["accepted"]

    def run_once(self):
        task = self.request_task()

        if task is None:
            return False

        result = self.render()

        if self.submit_result(result):
            log_event(self.id, f"Completed task {task['task_id']}, attempt {self.attempt}; coordinator confirmed acceptance")
        else:
            log_event(self.id, f"The coordinator did not accept the result from task {task['task_id']}, attempt {self.attempt}")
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
                    log_event(self.id, f"Job finished with {failed_count} failed tasks")
                else:
                    log_event(self.id, "All tasks completed; stopping this worker")
                return

            if not waiting:
                log_event(self.id, "No task available right now; waiting for work or job completion")
                waiting = True
            time.sleep(idle_delay)
            idle_delay = min(idle_delay * 2, 10)
