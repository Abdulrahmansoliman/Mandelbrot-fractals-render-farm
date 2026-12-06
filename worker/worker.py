import random
import time

import requests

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

    def _request_with_retry(self, method, path, payload=None):
        retry_delay = 1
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
                        continue
                    if response.status_code in (502, 503, 504):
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
                    return response.json()
                print(f"{self.id}: coordinators unavailable; retrying {path}", flush=True)
                pause = random.uniform(retry_delay * 0.8, retry_delay)
                time.sleep(pause)
                retry_delay = min(retry_delay * 2, 5)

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
        return completion["accepted"]

    def run_once(self):
        task = self.request_task()

        if task is None:
            return False

        result = self.render()

        if self.submit_result(result):
            print("Completed task", task["task_id"])
        else:
            print(f"The coordinator did not accept the result from task {task['task_id']}")
        return True

    def run(self):
        while True:
            handled_task = self.run_once()
            if handled_task:
                continue

            status = self.get_status()
            if self.raft:
                counts = status["tasks"]
                finished = status["finished"]
            else:
                counts = status
                pending = counts["PENDING"]["count"]
                running = counts["RUNNING"]["count"]
                finished = pending == 0 and running == 0

            if finished:
                failed_count = counts["FAILED"]["count"]
                if failed_count > 0:
                    print(f"Job finished with {failed_count} failed tasks")
                else:
                    print("All tasks completed")
                return

            print("No task available right now")
            time.sleep(2)
