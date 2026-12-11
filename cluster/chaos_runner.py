import time
from datetime import datetime, timezone
from threading import Event, RLock, Thread

from cluster.chaos_actions import ChaosActions


class ChaosRunner:
    def __init__(self, simulation, manager, steps):
        self.simulation = simulation
        self.manager = manager
        self.steps = sorted(steps, key=lambda step: step.after_seconds)
        self.actions = ChaosActions(manager)
        self.lock = RLock()
        self.cancelled = Event()
        self.thread = None
        self.started = None
        self.started_at = None
        self.finished = None
        self.paused_at = None
        self.phase = "waiting" if steps else "idle"
        self.results = [{**step.model_dump(), "status": "pending", "detail": "", "actual_seconds": None}
                        for step in self.steps]

    def start(self):
        if not self.steps:
            return
        with self.lock:
            if self.cancelled.is_set():
                return
            self.started = time.monotonic()
            self.started_at = datetime.now(timezone.utc).isoformat()
            self.phase = "running"
        self.manager.events.record("chaos.started", f"Started chaos plan with {len(self.steps)} actions. Times are seconds after job startup.",
                                   action_count=len(self.steps))
        for index, step in enumerate(self.steps, 1):
            self.manager.events.record("chaos.action_scheduled", f"Chaos step {index}: {step.action} scheduled for +{step.after_seconds:g}s.",
                                       step=index, **step.model_dump())
        self.thread = Thread(target=self._run, name=f"chaos-{self.manager.run_id}", daemon=True)
        self.thread.start()

    def cancel(self):
        with self.lock:
            if self.phase not in ("waiting", "running"):
                return
            self.cancelled.set()
            self.phase = "cancelled"
            self.finished = self.paused_at or time.monotonic()
            for result in self.results:
                if result["status"] == "pending":
                    result.update(status="cancelled", detail="Cancelled before execution")
        self.manager.events.record("chaos.cancelled", "Cancelled pending chaos actions. Existing failures are unchanged; use Restore network or restart stopped processes.")

    def pause(self):
        with self.lock:
            if self.phase == "running" and self.paused_at is None:
                self.paused_at = time.monotonic()

    def resume(self):
        with self.lock:
            if self.paused_at is not None:
                if self.phase == "running":
                    self.started += time.monotonic() - self.paused_at
                self.paused_at = None

    def get_status(self):
        with self.lock:
            elapsed = (self.finished or self.paused_at or time.monotonic()) - self.started if self.started is not None else 0
            return {"phase": self.phase, "started_at": self.started_at, "elapsed_seconds": round(elapsed, 1),
                    "paused": self.paused_at is not None,
                    "steps": [result.copy() for result in self.results]}

    def _run(self):
        for index, step in enumerate(self.steps):
            while not self.cancelled.wait(0.05):
                with self.simulation.access() as current:
                    if self.cancelled.is_set() or current is not self.manager:
                        return
                    with self.lock:
                        waiting = self.paused_at is not None or time.monotonic() < self.started + step.after_seconds
                    if waiting:
                        continue
                    actual = round(time.monotonic() - self.started, 2)
                    with self.lock:
                        if self.cancelled.is_set():
                            return
                        self.results[index].update(status="running", actual_seconds=actual)
                    self.manager.events.record("chaos.action_started", f"Chaos step {index + 1}: {step.action} at +{actual:g}s.",
                                               step=index + 1, scheduled_seconds=step.after_seconds, actual_seconds=actual)
                    try:
                        result = self.actions.execute(step)
                    except Exception as error:
                        result = {"status": "failed", "detail": str(error)}
                    with self.lock:
                        self.results[index].update(result)
                    self.manager.events.record("chaos.action_finished", f"Chaos step {index + 1} {result['status']}: {result['detail']}",
                                               level="WARNING" if result["status"] == "failed" else "INFO", step=index + 1, **result)
                    break

        with self.simulation.access() as current:
            if current is self.manager:
                with self.lock:
                    if self.cancelled.is_set():
                        return
                    self.phase = "finished"
                    self.finished = time.monotonic()
                self.manager.events.record("chaos.finished", "Chaos plan finished. Check the action results and recovery status.")
