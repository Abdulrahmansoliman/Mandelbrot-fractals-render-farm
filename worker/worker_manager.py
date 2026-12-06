from multiprocessing import Process
from threading import Lock
import time

from worker.worker import Worker


class WorkerManager:
    def __init__(self, worker_count=3, coordinator_url="http://127.0.0.1:8000"):
        if worker_count < 1:
            raise ValueError("Worker count must be at least 1")

        self.worker_count = worker_count
        self.coordinator_url = coordinator_url
        self.workers = {}
        self.lock = Lock()
        self.killed_workers = set()

    def run(self):
        """
        I will add each worker to a seperate process for each one as they
        independent.
        """
        try:
            self.start()
            self.wait()
        finally:
            self.stop()

    def start(self):
        with self.lock:
            if self.workers:
                raise RuntimeError("Workers have already been started")
            for index in range(self.worker_count):
                worker_id = f"worker_{index + 1}"

                worker = Worker(worker_id, self.coordinator_url)
                process = Process(target=worker.run, name=worker_id)
                process.start()
                self.workers[worker_id] = process
                print(f"Started {worker_id} (PID {process.pid})", flush=True)

    def wait(self):
        while True:
            with self.lock:
                all_stopped = True
                for process in self.workers.values():
                    if process.is_alive():
                        all_stopped = False
                        break

                if all_stopped:
                    for process in self.workers.values():
                        process.join()

                    for worker_id, process in self.workers.items():
                        if process.exitcode != 0 and worker_id not in self.killed_workers:
                            raise RuntimeError("A worker stopped with an error")
                    return
            time.sleep(0.1)

    def stop(self):
        for process in self.workers.values():
            if process.is_alive():
                process.terminate()
        """
        Wait till all the processes terminate
        """
        for process in self.workers.values():
            process.join()

    def get_status(self):
        with self.lock:
            workers = {}
            for worker_id, process in self.workers.items():
                workers[worker_id] = {
                    "pid": process.pid,
                    "alive": process.is_alive(),
                    "exit_code": process.exitcode,
                }
            return workers

    def kill(self, worker_id):
        with self.lock:
            if worker_id not in self.workers:
                raise ValueError(f"Worker {worker_id} not found")
            process = self.workers[worker_id]
            if not process.is_alive():
                return False
            process.terminate()
            process.join()
            self.killed_workers.add(worker_id)
            return True

    def restart(self, worker_id):
        with self.lock:
            if worker_id not in self.workers:
                raise ValueError(f"Worker {worker_id} not found")
            process = self.workers[worker_id]
            if process.is_alive():
                return False
            process.join()

            worker = Worker(worker_id, self.coordinator_url)
            new_process = Process(target=worker.run, name=worker_id)
            new_process.start()
            self.workers[worker_id] = new_process
            self.killed_workers.discard(worker_id)
            print(f"Restarted {worker_id} (PID {new_process.pid})", flush=True)
            return True
