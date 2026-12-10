from cluster.network_actions import restore_network
from dashboard.gateway import DashboardGateway


class ChaosActions:
    def __init__(self, manager):
        self.manager = manager
        self.killed_leader = None

    def _leader(self):
        leader = DashboardGateway(self.manager).get_state()["leader_id"]
        if leader is None:
            raise RuntimeError("No reachable leader was observed at the scheduled time")
        return leader

    def execute(self, step):
        manager = self.manager
        action, source = step.action, step.source
        if action in ("kill_leader", "isolate_leader"):
            source = self._leader()
            action = "kill_node" if action == "kill_leader" else "isolate_node"
        if action == "restart_killed_leader":
            if self.killed_leader is None:
                raise RuntimeError("This plan has not killed a leader successfully yet")
            action, source = "restart_node", self.killed_leader
        process_actions = {
            "kill_worker": manager.kill_worker, "restart_worker": manager.restart_worker,
            "kill_node": manager.kill_node, "restart_node": manager.restart_node,
        }
        if action in process_actions:
            changed = process_actions[action](source)
            if step.action == "kill_leader" and changed:
                self.killed_leader = source
            verb = "stopped" if action.startswith("kill") else "restarted"
            return {"status": "completed" if changed else "skipped",
                    "detail": f"{source} {verb}" if changed else f"{source}: no change needed"}

        if action == "restore_network":
            restore_network(manager)
            return {"status": "completed", "detail": "Restored all network connections"}
        if action == "isolate_node":
            result = manager.network.isolate(source)
            detail = f"Isolated {source} from the other coordinators"
        elif action == "block_link":
            result = manager.network.block_link(source, step.target)
            detail = f"Blocked {source} <-> {step.target}"
        elif action == "partition_all":
            result = manager.network.partition_all()
            detail = "Blocked every coordinator pair"
        elif action == "configure_link":
            result = manager.network.configure(source, step.target, delay_ms=step.delay_ms,
                                               request_loss_percent=step.request_loss_percent,
                                               response_loss_percent=step.response_loss_percent,
                                               blocked=step.blocked)
            detail = (f"Updated {source} <-> {step.target}: blocked={step.blocked}, delay={step.delay_ms}ms, "
                      f"request loss={step.request_loss_percent:g}%, response loss={step.response_loss_percent:g}%")
        else:
            raise ValueError(f"Unknown chaos action: {action}")
        manager.events.record("network.rules_changed", detail, rule_revision=result["revision"])
        return {"status": "completed", "detail": detail}
