import random
import time

import requests

from renderer.mandelbrot import MandelbrotRenderer


class Worker:
    def __init__(self, worker_id, coordinator_url):
        self.id = worker_id
        self.raft = not isinstance(coordinator_url, str)
        urls = list(coordinator_url) if self.raft else [coordinator_url]
        if not urls or any(not isinstance(url, str) or not url.strip() for url in urls):
            raise ValueError("Provide at least one coordinator URL")
        self.coordinator_urls = list(dict.fromkeys(url.rstrip("/") for url in urls))
        self.coordinator_url = self.coordinator_urls[0]
        self.job = None
        self.renderer = None
        self.assigned_task = None
        self.attempt = None

    def _request_with_retry(self, method, path, payload=None):
        delay = 1
        with requests.Session() as client:
            client.trust_env = False
            while True:
                remaining = [self.coordinator_url] + [
                    url for url in self.coordinator_urls if url != self.coordinator_url
                ]
                tried = set()
                while remaining:
                    url = remaining.pop(0)
                    if url in tried:
                        continue
                    tried.add(url)
                    try:
                        response = client.request(method, f"{url}{path}", json=payload, timeout=(2, 15))
                    except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                        continue
                    if response.status_code in (502, 503, 504):
                        try:
                            detail = response.json().get("detail", {})
                            leader = detail.get("leader_url") if isinstance(detail, dict) else None
                        except (ValueError, AttributeError):
                            leader = None
                        if leader in self.coordinator_urls and leader not in tried:
                            remaining.insert(0, leader)
                        continue
                    response.raise_for_status()
                    self.coordinator_url = url
                    return response.json()
                print(f"{self.id}: coordinators unavailable; retrying {path}", flush=True)
                time.sleep(random.uniform(delay * 0.8, delay))
                delay = min(delay * 2, 5)

    def request_task(self):
        assignment = self._request_with_retry("POST", "/tasks/request", {"worker_id": self.id})
        self.assigned_task = assignment["task"]

        if self.assigned_task is not None:
            self.attempt = assignment["attempt"]
            job = assignment["job"]
            if job != self.job:
                self.job = job
                self.renderer = MandelbrotRenderer(job)

        return self.assigned_task

    def get_status(self):
        return self._request_with_retry("GET", "/jobs/status" if self.raft else "/status")

    def render(self):
        return self.renderer.render_tile(self.assigned_task)

    def submit_result(self, result):
        completion = self._request_with_retry(
            "POST", "/tasks/complete", {
                "task_id": self.assigned_task["task_id"],
                "worker_id": self.id,
                "result": result,
                "attempt": self.attempt,
            },
        )
        return completion["accepted"]

    def run_once(self):
        task = self.request_task()

        if task is None:
            print("No task available right now")
            return

        result = self.render()

        if self.submit_result(result):
            print("Completed task", task["task_id"])
        else:
            print("The coordinator did not accept the result")

    def run(self):
        while True:
            task = self.request_task()

            if task is None:
                status = self.get_status()
                counts = status["tasks"] if self.raft else status
                finished = status["finished"] if self.raft else (
                    counts["PENDING"]["count"] == 0 and counts["RUNNING"]["count"] == 0
                )
                if finished:
                    failed_count = counts["FAILED"]["count"]
                    if failed_count > 0:
                        print(f"Job finished with {failed_count} failed tasks")
                    else:
                        print("All tasks completed")
                    return

                print("No task available right now")
                time.sleep(2)
                continue

            result = self.render()

            if self.submit_result(result):
                print("Completed task", task["task_id"])
            else:
                print(f"The coordinator did not accept the result from task {task['task_id']}")
