from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ChaosStep(BaseModel):
    model_config = ConfigDict(extra="forbid")

    after_seconds: float = Field(ge=0, le=3600, allow_inf_nan=False)
    action: Literal["kill_worker", "restart_worker", "kill_node", "restart_node",
                    "kill_leader", "restart_killed_leader", "isolate_node", "isolate_leader",
                    "block_link", "partition_all", "configure_link", "restore_network"]
    source: str = ""
    target: str = ""
    delay_ms: int = Field(default=0, ge=0, le=10000, strict=True)
    request_loss_percent: float = Field(default=0, ge=0, le=100, allow_inf_nan=False)
    response_loss_percent: float = Field(default=0, ge=0, le=100, allow_inf_nan=False)
    blocked: bool = Field(default=False, strict=True)


def validate_plan(steps, nodes, worker_count, mode):
    if steps and mode != "raft":
        raise ValueError("Scheduled chaos currently requires Raft mode")
    workers = {f"worker_{index + 1}" for index in range(worker_count)}
    nodes = set(nodes)
    for index, step in enumerate(steps, 1):
        if step.action in ("kill_worker", "restart_worker") and step.source not in workers:
            raise ValueError(f"Chaos step {index}: choose a worker included in the new simulation")
        if step.action in ("kill_node", "restart_node", "isolate_node", "block_link") and step.source not in nodes:
            raise ValueError(f"Chaos step {index}: choose a known coordinator")
        if step.action == "block_link" and (step.target not in nodes or step.target == step.source):
            raise ValueError(f"Chaos step {index}: choose two different coordinators")
        if step.action == "configure_link":
            if step.source not in nodes | workers or step.target not in nodes | {"all"} or step.source == step.target:
                raise ValueError(f"Chaos step {index}: choose a node or worker and a different coordinator (or all)")
