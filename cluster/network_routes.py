import requests
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from cluster.network_actions import restore_network


class NetworkRequest(BaseModel):
    run_id: str


class IsolationRequest(NetworkRequest):
    node_id: str
    expected_term: int | None = Field(default=None, ge=0)


class LinkRequest(NetworkRequest):
    source: str
    target: str


class LinkFaultRequest(LinkRequest):
    delay_ms: int = Field(default=0, ge=0, le=10000, strict=True)
    request_loss_percent: float = Field(default=0, ge=0, le=100, allow_inf_nan=False)
    response_loss_percent: float = Field(default=0, ge=0, le=100, allow_inf_nan=False)
    blocked: bool = Field(default=False, strict=True)


def install_network_routes(app, simulation):
    router = APIRouter(prefix="/network", tags=["Network faults"])

    def check_run(manager, request):
        if manager.run_id != request.run_id:
            raise HTTPException(409, "The simulation changed. Refresh before changing network rules.")
        if manager.mode != "raft":
            raise HTTPException(409, "Network fault controls require Raft mode")

    def check_running(manager, request):
        check_run(manager, request)
        if not manager.running:
            raise HTTPException(409, "Start the simulation before changing network rules")

    @router.get("")
    def status():
        with simulation.access() as manager:
            return {"run_id": manager.run_id, **manager.network.get_status()}

    @router.post("/isolate")
    def isolate(request: IsolationRequest):
        with simulation.access() as manager:
            check_running(manager, request)
            if request.node_id not in manager.nodes:
                raise HTTPException(404, "Unknown coordinator")
            if request.expected_term is not None:
                try:
                    with requests.Session() as client:
                        client.trust_env = False
                        response = client.get(manager.nodes[request.node_id] + "/status", timeout=2)
                        response.raise_for_status()
                        node = response.json()
                except (requests.RequestException, ValueError) as error:
                    raise HTTPException(503, "Could not verify the observed leader; refresh and retry") from error
                if node["current_role"] != "Leader" or node["current_term"] != request.expected_term:
                    raise HTTPException(409, "The observed leadership changed; refresh and retry")
            before = manager.network.get_status()
            result = manager.network.isolate(request.node_id)
            if result["revision"] != before["revision"]:
                manager.events.record("network.partition_created", f"Isolated {request.node_id} from the other coordinators in both directions. Existing worker rules are unchanged.",
                                      process_id=request.node_id, isolated_nodes=result["isolated_nodes"],
                                      blocked_links=result["blocked_links"], rule_revision=result["revision"])
            return {"run_id": manager.run_id, **result}

    @router.post("/block-link")
    def block_link(request: LinkRequest):
        with simulation.access() as manager:
            check_running(manager, request)
            if request.source not in manager.nodes or request.target not in manager.nodes:
                raise HTTPException(404, "Unknown coordinator")
            if request.source == request.target:
                raise HTTPException(422, "Choose two different coordinators")
            before = manager.network.get_status()
            result = manager.network.block_link(request.source, request.target)
            if result["revision"] != before["revision"]:
                manager.events.record("network.partition_created", f"Blocked {request.source} <-> {request.target} in both directions. Other link rules are unchanged.",
                                      sender=request.source, receiver=request.target, blocked_links=result["blocked_links"],
                                      rule_revision=result["revision"])
            return {"run_id": manager.run_id, **result}

    @router.post("/partition-all")
    def partition_all(request: NetworkRequest):
        with simulation.access() as manager:
            check_running(manager, request)
            before = manager.network.get_status()
            result = manager.network.partition_all()
            if result["revision"] != before["revision"]:
                manager.events.record("network.partition_created", "Total partition: blocked every coordinator pair. No new work can commit without a majority. Existing worker rules are unchanged.",
                                      isolated_nodes=result["isolated_nodes"], blocked_links=result["blocked_links"],
                                      rule_revision=result["revision"])
            return {"run_id": manager.run_id, **result}

    @router.post("/configure")
    def configure(request: LinkFaultRequest):
        with simulation.access() as manager:
            check_running(manager, request)
            try:
                result = manager.network.configure(**request.model_dump(exclude={"run_id"}))
            except ValueError as error:
                raise HTTPException(422, str(error)) from error
            target = "all coordinators" if request.target == "all" else request.target
            manager.events.record("network.rules_changed",
                                  f"Updated {request.source} <-> {target}: blocked={request.blocked}, "
                                  f"delay={request.delay_ms}ms, request loss={request.request_loss_percent:g}%, "
                                  f"response loss={request.response_loss_percent:g}%.",
                                  **request.model_dump(exclude={"run_id"}), rule_revision=result["revision"])
            return {"run_id": manager.run_id, **result}

    @router.post("/restore")
    def restore(request: NetworkRequest):
        with simulation.access() as manager:
            check_run(manager, request)
            result = restore_network(manager)
            return {"run_id": manager.run_id, **result}

    app.include_router(router)
