import hashlib
import json


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def audit_state(coordinator, node=None):
    return {
        "ready": node is None or (
            node.current_role == "Leader" and node.commit_length > 0
            and node.logs[node.commit_length - 1]["term"] == node.current_term
            and coordinator.applied_length == node.commit_length
        ),
        "results": {str(task_id): digest(record["result"]) for task_id, record in coordinator.queue.tasks.items()
                    if record["status"] == "COMPLETED" and record["result"] is not None},
        "committed": [digest(entry) for entry in node.logs[:node.commit_length]] if node else None,
    }


def lost_entries(before, after):
    if before is None or after is None:
        return None
    return sum(index >= len(after) or entry != after[index] for index, entry in enumerate(before))
