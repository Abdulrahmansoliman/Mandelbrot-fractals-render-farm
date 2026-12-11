from multiprocessing import get_context
from threading import Lock
import time

from worker.worker import Worker
from demo_timing import DemoTiming
from events import EventRecorder

# Start a fresh interpreter: fork would copy the dashboard's open HTTP sockets
# and thread locks into workers on older Linux Python versions.
Process = get_context("spawn").Process


def run_worker(worker_id, coordinator_url, event_dir=None, run_id=None, speed_factor=1, network_path=None, coordinator_nodes=None):
    events = EventRecorder(worker_id, directory=event_dir, run_id=run_id)
    try:
        events.record("worker.started", "Worker process started.")
        Worker(worker_id, coordinator_url, events=events, speed_factor=speed_factor,
               network_path=network_path, coordinator_nodes=coordinator_nodes).run()
        events.record("worker.stopped", "Worker stopped normally.")
    except Exception as error:
        events.record("worker.error", f"Worker stopped with an error: {error}", level="ERROR")
        raise
    finally:
        events.close()


class WorkerManager:
    def __init__(self, worker_count=3, coordinator_url="http://127.0.0.1:8000", event_dir=None, run_id=None, events=None, speed_factor=1,
                 network_path=None, coordinator_nodes=None):
        if worker_count < 1:
            raise ValueError("Worker count must be at least 1")

        self.worker_count = worker_count
        self.speed_factor = DemoTiming(speed_factor).speed_factor
        self.coordinator_url = coordinator_url
        self.network_path = network_path
        self.coordinator_nodes = coordinator_nodes
        self.workers = {}
        self.lock = Lock()
        self.snapshot_lock = Lock()
        self.killed_workers = set()
        self.event_dir = event_dir
        self.run_id = run_id
        self.events = events or EventRecorder("worker_manager")
        self.reported_exits = set()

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

                process = Process(target=run_worker,
                                  args=(worker_id, self.coordinator_url, self.event_dir, self.run_id, self.speed_factor,
                                        self.network_path, self.coordinator_nodes), name=worker_id)
                process.start()
                with self.snapshot_lock:
                    self.workers[worker_id] = process
                self.events.record("process.spawned", f"Started {worker_id} (PID {process.pid}).",
                                   process_id=worker_id, process_pid=process.pid, kind="worker")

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
        with self.snapshot_lock:
            processes = self.workers.copy()
        workers = {}
        for worker_id, process in processes.items():
            if not process.is_alive():
                self._record_exit(worker_id, process)
            workers[worker_id] = {
                "pid": process.pid,
                "alive": process.is_alive(),
                "exit_code": process.exitcode,
            }
        return workers

    def _record_exit(self, worker_id, process):
        with self.snapshot_lock:
            if process.pid in self.reported_exits:
                return
            self.reported_exits.add(process.pid)
        self.events.record("process.exit_observed", f"Observed {worker_id} exit with code {process.exitcode}.",
                           process_id=worker_id, process_pid=process.pid, exit_code=process.exitcode, kind="worker")

    def kill(self, worker_id):
        with self.lock:
            if worker_id not in self.workers:
                raise ValueError(f"Worker {worker_id} not found")
            process = self.workers[worker_id]
            if not process.is_alive():
                return False
            self.events.record("process.kill_requested", f"Killing {worker_id}.", process_id=worker_id, process_pid=process.pid)
            process.terminate()
            process.join()
            self._record_exit(worker_id, process)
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

            self._record_exit(worker_id, process)
            self.events.record("process.restart_requested", f"Restarting {worker_id}.", process_id=worker_id)
            new_process = Process(target=run_worker,
                                  args=(worker_id, self.coordinator_url, self.event_dir, self.run_id, self.speed_factor,
                                        self.network_path, self.coordinator_nodes), name=worker_id)
            new_process.start()
            with self.snapshot_lock:
                self.workers[worker_id] = new_process
            self.killed_workers.discard(worker_id)
            self.events.record("process.spawned", f"Restarted {worker_id} (PID {new_process.pid}).",
                               process_id=worker_id, process_pid=new_process.pid, kind="worker")
            return True
