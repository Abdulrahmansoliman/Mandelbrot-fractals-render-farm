def restore_network(manager):
    current = manager.network.get_status()
    if not current["active"]:
        return current
    result = manager.network.restore()
    # Healing must not wait for Docker inspection or unreachable coordinators.
    # Normal dashboard observations measure recovery after this returns.
    manager.recovery.restored(result["revision"])
    manager.events.record("network.restored",
                          "Removed all blocks, delays and loss rules for coordinators and workers. Watch replication and worker retries recover.",
                          rule_revision=result["revision"])
    return result
