from datetime import datetime


def log_event(actor, message):
    timestamp = datetime.now().strftime("%H:%M:%S.%f")[:-3]
    print(f"[{timestamp}] [{actor}] {message}", flush=True)


def describe_entries(entries, start=0):
    descriptions = []
    for offset, entry in enumerate(entries):
        command = entry["msg"]
        if isinstance(command, dict):
            if command.get("type") == "SYNC_QUEUE":
                continue
            description = str(command.get("type", "message"))
            for key in ("task_id", "worker_id", "attempt"):
                if key in command:
                    description += f" {key}={command[key]}"
        else:
            description = repr(command)[:80]
        descriptions.append(f"log[{start + offset}] {description}")
    summary = "; ".join(descriptions[:4])
    if len(descriptions) > 4:
        summary += f"; +{len(descriptions) - 4} more entries"
    return summary
