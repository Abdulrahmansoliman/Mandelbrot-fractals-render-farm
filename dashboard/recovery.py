import time
from threading import RLock


class RecoveryMonitor:
    def __init__(self, events):
        self.events = events
        self.lock = RLock()
        self.restored_at = None
        self.revision = None
        self.baseline_commit = 0
        self.baseline_completed = 0
        self.job_id = None
        self.unfinished = False
        self.baseline_ready = False
        self.milestones = {}

    def restored(self, revision, before=None):
        with self.lock:
            self.restored_at = time.monotonic()
            self.revision = revision
            self.baseline_ready = False
            self.baseline_commit = 0
            self.baseline_completed = 0
            self.job_id = None
            self.unfinished = None
            if before is not None:
                self._set_baseline(before["nodes"], before.get("preview"))
            self.milestones = dict.fromkeys(("majority_seconds", "commit_seconds", "tile_seconds", "catch_up_seconds"))

    def _set_baseline(self, nodes, preview):
        states = [node["state"] for node in nodes if node["reachable"]]
        if not states:
            return
        self.baseline_commit = max(state["commit_length"] or 0 for state in states)
        self.job_id = preview["job_id"] if preview else None
        self.baseline_completed = preview["counts"]["COMPLETED"] if preview else 0
        self.unfinished = bool(preview and preview["counts"]["PENDING"] + preview["counts"]["RUNNING"])
        self.baseline_ready = True

    def _mark(self, key, elapsed, message):
        if self.milestones[key] is None:
            self.milestones[key] = round(elapsed, 3)
            self.events.record("network.recovery_observed", f"{message} Observed {elapsed:.2f}s after restoring the network.",
                               milestone=key, elapsed_seconds=round(elapsed, 3), rule_revision=self.revision)

    def observe(self, nodes, network, sample_started):
        with self.lock:
            return self._observe(nodes, network, sample_started)

    def _observe(self, nodes, network, sample_started):
        node_ids = {node["node_id"] for node in nodes}
        blocked = {frozenset((link["source"], link["target"])) for link in network["blocked_links"]}
        alive = [node for node in nodes if node["alive"]]
        observed = {node["node_id"]: node["state"] for node in nodes if node["reachable"]}
        majority = len(nodes) // 2 + 1
        possible = any(sum(frozenset((node["node_id"], other["node_id"])) not in blocked
                           for other in alive) >= majority for node in alive)
        tracking = self.restored_at is not None and network["revision"] == self.revision
        elapsed = max(0, time.monotonic() - self.restored_at) if tracking else None
        if tracking and not self.baseline_ready and sample_started >= self.restored_at:
            # A pre-restore or unavailable snapshot cannot establish progress.
            # The first fresh snapshot is a baseline, not a new completion.
            preview = max(observed.values(), key=lambda state: state["applied_length"] or 0, default=None)
            self._set_baseline(nodes, preview)
        leaders = sorted(((node_id, state) for node_id, state in observed.items() if state["role"] == "Leader"),
                         key=lambda item: item[1]["term"], reverse=True)
        leader = None
        for node_id, state in leaders:
            age_limit = 3 * state.get("heartbeat_interval", 1)
            if tracking:
                age_limit = min(age_limit, sample_started - self.restored_at)
            peers = [peer for peer, age in state.get("replication_ack_age", {}).items()
                     if peer in observed and observed[peer]["term"] == state["term"]
                     and frozenset((node_id, peer)) not in blocked and age <= age_limit]
            if 1 + len(peers) >= majority:
                leader = (node_id, state)
                break

        catching_up = []
        if leader:
            node_id, state = leader
            target = state["commit_length"]
            catching_up = [node["node_id"] for node in nodes if not node["reachable"]
                           or node["state"]["term"] != state["term"]
                           or node["state"]["leader_id"] != node_id
                           or node["state"]["job_id"] != state["job_id"]
                           or node["state"]["commit_length"] < target
                           or node["state"]["applied_length"] < target]
            if tracking and sample_started >= self.restored_at:
                self._mark("majority_seconds", elapsed, f"{node_id} received fresh replication acknowledgements from a majority (including itself).")
                if self.baseline_ready and target > self.baseline_commit:
                    self._mark("commit_seconds", elapsed, "New log commitment observed.")
                if self.baseline_ready and state["job_id"] == self.job_id and state["counts"]["COMPLETED"] > self.baseline_completed:
                    self._mark("tile_seconds", elapsed, "A further tile completion was committed and applied.")
                if not catching_up:
                    self._mark("catch_up_seconds", elapsed, "All coordinator snapshots reached the leader's observed committed position.")

        if not possible:
            status, message = "waiting_majority", "Waiting for majority. New assignments and completions cannot commit. Restore links or restart stopped nodes."
        elif not leader:
            status, message = "waiting_leader", "Waiting for leader communication. A Leader label alone does not confirm contact with a majority."
        elif any(link["source"] in node_ids and link["target"] in node_ids for link in network["blocked_links"]):
            status, message = "partitioned", "A majority is communicating. Blocked links remain; disconnected replicas may fall behind."
        elif blocked or network.get("link_faults"):
            status, message = "faults_active", "A coordinator majority is communicating. Network fault rules are still active; workers or messages may be affected."
        elif tracking and catching_up and self.milestones["catch_up_seconds"] is None:
            status, message = "synchronizing", "Synchronizing after recovery. Waiting for committed state on: " + ", ".join(catching_up) + "."
        elif tracking:
            status, message = "recovered", "Recovery observed. A majority is communicating; the first replica catch-up is recorded below."
        else:
            status, message = "communicating", "Recent replication acknowledgements observed from a majority."
        return {"status": status, "message": message, "majority": majority,
                "leader_id": leader[0] if leader else None, "catching_up": catching_up,
                "timing": {"revision": self.revision, "elapsed_seconds": round(elapsed, 3),
                           "unfinished_at_restore": self.unfinished, **self.milestones} if tracking else None}
