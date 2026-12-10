from dashboard.gateway import DashboardGateway


def restore_network(manager):
    current = manager.network.get_status()
    if not current["active"]:
        return current
    before = DashboardGateway(manager).get_state()
    result = manager.network.restore()
    manager.recovery.restored(result["revision"], before)
    manager.events.record("network.restored",
                          "Removed all blocks, delays and loss rules for coordinators and workers. Watch replication and worker retries recover.",
                          rule_revision=result["revision"])
    return result
