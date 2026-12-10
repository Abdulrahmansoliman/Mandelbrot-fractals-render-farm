PARTITION_SCENARIOS = {"leader_partition", "total_partition"}
NETWORK_SCENARIOS = {"network_delay", "request_loss", "response_loss", "worker_disconnect", *PARTITION_SCENARIOS}


class BenchmarkScenario:
    def __init__(self, manager, settings):
        self.manager = manager
        self.settings = settings
        self.target = None
        self.injected = False
        self.restored = False

    def choose_target(self, state):
        if self.settings.scenario in ("worker_crash", "worker_disconnect"):
            tasks = (state.get("preview") or {}).get("tasks", [])
            return next((task["worker_id"] for task in tasks if task["status"] == "RUNNING"), None)
        return state.get("leader_id")

    def inject(self, target):
        manager = self.manager
        scenario = self.settings.scenario
        self.target = target
        if scenario == "worker_crash":
            changed = manager.kill_worker(target)
            description = f"Killed busy worker {target}."
        elif scenario == "coordinator_crash":
            changed = manager.kill_node(target)
            description = f"Killed coordinator {target}."
        else:
            self.injected = True
            changed = True
            if scenario == "leader_partition":
                manager.network.isolate(target)
                description = f"Isolated leader {target} from the other coordinators."
            elif scenario == "total_partition":
                manager.network.partition_all()
                self.target = "all coordinators"
                description = "Blocked every coordinator pair."
            elif scenario == "worker_disconnect":
                manager.network.configure(target, "all", blocked=True)
                description = f"Disconnected {target} from every coordinator."
            else:
                policy = {
                    "network_delay": {"delay_ms": self.settings.delay_ms},
                    "request_loss": {"request_loss_percent": self.settings.loss_percent},
                    "response_loss": {"response_loss_percent": self.settings.loss_percent},
                }[scenario]
                for worker in manager.network.workers:
                    manager.network.configure(worker, "all", **policy)
                self.target = "all worker-coordinator links"
                description = (f"Added {self.settings.delay_ms}ms delay to each request and reply on every worker link."
                               if scenario == "network_delay" else
                               f"Dropping {self.settings.loss_percent}% of {'requests' if scenario == 'request_loss' else 'replies'} on every worker link.")
            manager.events.record("network.rules_changed", description, scenario=scenario,
                                  rule_revision=manager.network.get_status()["revision"])
        if not changed:
            raise RuntimeError("The selected process exited before the benchmark could kill it")
        self.injected = True
        manager.events.record("benchmark.failure_injected", description, scenario=scenario, target=self.target)

    def restore(self):
        if not self.injected or self.restored:
            return
        scenario = self.settings.scenario
        if scenario in NETWORK_SCENARIOS:
            state = self.manager.network.restore()
            self.manager.events.record("network.restored", "Restored benchmark network communication.",
                                       rule_revision=state["revision"])
        elif scenario == "worker_crash":
            self.manager.restart_worker(self.target)
        else:
            self.manager.restart_node(self.target)
        self.restored = True
        self.manager.events.record("benchmark.fault_restored", "Network restored." if scenario in NETWORK_SCENARIOS
                                   else f"Restart requested for {self.target}.", target=self.target)

    def cleanup(self):
        if self.settings.scenario in NETWORK_SCENARIOS and self.injected and not self.restored:
            self.restore()
