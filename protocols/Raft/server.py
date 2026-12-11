import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException, Path, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field, StrictInt

from coordinator.job import ImageNotReadyError, JobAlreadyExistsError, JobNotFoundError, RenderJob
from demo_timing import DemoTiming
from events import EventRecorder
from dashboard.observer import router as observer_router
from events.context import add_request_tracing, message_fields
from protocols.Raft.message import (
    AppendEntriesMessage,
    AppendEntriesResultMessage,
    BroadcastRequest,
    RequestVoteMessage,
    RequestVoteResultMessage,
)
from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import QUEUE_COMMANDS, RaftCoordinator
from task.errors import InvalidResultError, TaskNotFoundError, TaskRetryConflictError
from task.requests import CompletionResend, FailedTaskRetry
from network.client import NetworkFault
from network.faults import FaultController


class WorkerRequest(BaseModel):
    worker_id: str = Field(min_length=1, pattern=r"\S")


class TaskCompletion(WorkerRequest):
    task_id: int = Field(ge=0, strict=True)
    attempt: int = Field(ge=1, strict=True)
    result: list[list[StrictInt | None]]


def create_app(node_id, database_path, nodes, election_timeout=(3, 5), commit_timeout=5, task_timeout=30, max_attempts=3,
               event_dir=None, run_id=None, network_path=None, speed_factor=1, client_nodes=None):
    client_nodes = nodes if client_nodes is None else client_nodes
    timing = DemoTiming(speed_factor)

    async def check_task_timeouts(coordinator):
        while True:
            await asyncio.sleep(0.5)
            try:
                await coordinator.expire_tasks()
            except (ValueError, RuntimeError, TimeoutError):
                continue

    @asynccontextmanager
    async def lifespan(app):
        node = RaftNode(node_id, database_path, nodes, tuple(timing.scale(value) for value in election_timeout))
        node.events = EventRecorder(node_id, directory=event_dir, run_id=run_id)
        node.transport.events = node.events
        node.transport.network.events = node.events
        node.transport.timing = timing
        node.transport.request_timeout = timing.scale(node.transport.request_timeout)
        if network_path is not None:
            node.transport.network.faults = FaultController(network_path, nodes)
        try:
            coordinator = RaftCoordinator(
                raft_node=node,
                max_attempts=max_attempts,
                commit_timeout=timing.scale(commit_timeout),
                task_timeout=timing.scale(task_timeout),
            )
            coordinator.apply_committed_entries(replay=True)
            node.on_commit = coordinator.apply_committed_entries
            node.events.record("node.state_loaded",
                               f"Started as follower; restored {len(node.logs)} log entries, {node.commit_length} committed, from SQLite.",
                               replay=True, term=node.current_term, log_length=len(node.logs), commit_length=node.commit_length)
            if coordinator.job is not None:
                counts = {status: group["count"] for status, group in coordinator.get_status()["tasks"].items()}
                detail = ", ".join(f"{count} {status.lower()}" for status, count in counts.items())
                node.events.record("queue.restored", f"Rebuilt local queue from committed log: {detail}.",
                                   job_id=coordinator.job_id, counts=counts, applied_length=coordinator.applied_length)
        except Exception:
            node.close()
            node.events.close()
            raise
        app.state.node = node
        app.state.coordinator = coordinator
        app.state.received_requests = 0
        app.state.received_from = set()
        app.state.last_request = None
        app.state.received_results = 0
        app.state.last_result = None
        app.state.received_replications = 0
        app.state.last_replication = None
        app.state.received_replication_results = 0
        app.state.last_replication_result = None
        election_task = asyncio.create_task(node.run())
        timeout_task = asyncio.create_task(check_task_timeouts(coordinator))
        try:
            yield
        finally:
            election_task.cancel()
            timeout_task.cancel()
            try:
                with suppress(asyncio.CancelledError):
                    await timeout_task
                with suppress(asyncio.CancelledError):
                    await election_task
            finally:
                node.close()
                node.events.record("node.stopped", "Node stopped normally.")
                node.events.close()

    app = FastAPI(lifespan=lifespan)
    app.include_router(observer_router)
    add_request_tracing(app)

    @app.get("/health")
    async def health():
        return {"ready": True}

    @app.get("/status")
    async def get_status(include_history: bool = False):
        node = app.state.node
        replication = app.state.last_replication
        if replication is not None and not include_history:
            replication = replication.copy()
            replication["suffix_length"] = len(replication.pop("suffix"))
        status = {
            "node_id": node.node_id,
            "current_term": node.current_term,
            "current_role": node.current_role,
            "current_leader": node.current_leader,
            "voted_for": node.voted_for,
            "votes_received": sorted(node.votes_received),
            "log_length": len(node.logs),
            "commit_length": node.commit_length,
            "storage": node.storage.get_metrics(),
            "event_loop_lag_ms": round(node.event_loop_lag_ms, 3),
            "max_event_loop_lag_ms": round(node.max_event_loop_lag_ms, 3),
            "delivered_count": len(node.delivered_messages),
            "received_requests": app.state.received_requests,
            "received_from": sorted(app.state.received_from),
            "last_request": app.state.last_request,
            "received_results": app.state.received_results,
            "last_result": app.state.last_result,
            "sent_length": node.sent_length,
            "acked_length": node.acked_length,
            "received_replications": app.state.received_replications,
            "last_replication": replication,
            "received_replication_results": app.state.received_replication_results,
            "last_replication_result": app.state.last_replication_result,
            "coordinator": app.state.coordinator.get_status(),
        }
        if include_history:
            status["delivered_messages"] = node.delivered_messages
        return status

    @app.post("/jobs")
    async def create_job(job: RenderJob):
        node = app.state.node
        node.events.record("network.message_received", "Received a job submission.",
                           message_type="CreateJob", receiver=node_id, width=job.width, height=job.height)
        coordinator = app.state.coordinator
        try:
            job_settings = job.model_dump(mode="json")
            result = await coordinator.create_job(job_settings)
        except JobAlreadyExistsError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": client_nodes.get(node.current_leader),
            }) from error
        response = result.copy()
        response["job"] = coordinator.job
        response["task_count"] = len(coordinator.queue.tasks)
        return response

    @app.post("/tasks/request")
    async def request_task(request: WorkerRequest):
        node = app.state.node
        check_worker_link(request.worker_id)
        node.events.record("network.message_received", f"Received a task request from {request.worker_id}.",
                           level="DEBUG", message_type="TaskRequest", sender=request.worker_id, receiver=node_id)
        coordinator = app.state.coordinator
        try:
            return await coordinator.request_task(request.worker_id)
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": client_nodes.get(node.current_leader),
            }) from error

    @app.post("/tasks/complete")
    async def complete_task(request: TaskCompletion):
        node = app.state.node
        check_worker_link(request.worker_id)
        node.events.record("network.message_received", f"Received result for task {request.task_id} from {request.worker_id}.",
                           message_type="TaskCompletion", sender=request.worker_id, receiver=node_id,
                           task_id=request.task_id, attempt=request.attempt)
        coordinator = app.state.coordinator
        try:
            return await coordinator.complete_task(
                task_id=request.task_id,
                worker_id=request.worker_id,
                result=request.result,
                attempt=request.attempt,
            )
        except TaskNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except InvalidResultError as error:
            raise HTTPException(status_code=422, detail=str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": client_nodes.get(node.current_leader),
            }) from error

    @app.post("/tasks/{task_id}/resend-completion")
    async def resend_completion(request: CompletionResend, task_id: int = Path(ge=0)):
        node = app.state.node
        try:
            return await app.state.coordinator.resend_completion(task_id, request.job_id, request.attempt)
        except TaskNotFoundError as error:
            raise HTTPException(404, str(error)) from error
        except TaskRetryConflictError as error:
            raise HTTPException(409, str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(503, {"message": str(error), "leader_id": node.current_leader,
                                      "leader_url": client_nodes.get(node.current_leader)}) from error

    @app.post("/tasks/{task_id}/retry")
    async def retry_failed_task(request: FailedTaskRetry, task_id: int = Path(ge=0)):
        node = app.state.node
        try:
            return await app.state.coordinator.retry_failed_task(task_id, request.job_id, request.attempt)
        except TaskNotFoundError as error:
            raise HTTPException(404, str(error)) from error
        except TaskRetryConflictError as error:
            raise HTTPException(409, str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(503, {"message": str(error), "leader_id": node.current_leader,
                                      "leader_url": client_nodes.get(node.current_leader)}) from error

    @app.get("/jobs/status")
    async def get_job_status(http: Request):
        check_worker_link(http.headers.get("X-Raft-Sender"))
        node = app.state.node
        coordinator = app.state.coordinator
        try:
            return await coordinator.get_job_status()
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": client_nodes.get(node.current_leader),
            }) from error

    def check_worker_link(worker_id):
        try:
            app.state.node.transport.network.check(worker_id, node_id, phase="receive")
        except NetworkFault as error:
            raise HTTPException(503, str(error)) from error

    @app.get("/jobs/image", response_class=Response, responses={200: {"content": {"image/png": {}}}})
    async def get_image(download: bool = False):
        node = app.state.node
        coordinator = app.state.coordinator
        try:
            png = await coordinator.get_image()
        except JobNotFoundError as error:
            raise HTTPException(status_code=404, detail=str(error)) from error
        except ImageNotReadyError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": client_nodes.get(node.current_leader),
            }) from error

        disposition = "attachment" if download else "inline"
        return Response(content=png, media_type="image/png", headers={
            "Content-Disposition": f'{disposition}; filename="mandelbrot.png"',
            "Cache-Control": "no-store",
        })

    @app.post("/raft/broadcast", status_code=202)
    async def broadcast_message(request: BroadcastRequest, http: Request, forwarded: bool = False):
        try:
            app.state.node.transport.network.check(http.headers.get("X-Raft-Sender"), node_id, phase="receive")
        except NetworkFault as error:
            raise HTTPException(503, str(error)) from error
        app.state.node.events.record("network.message_received", "Received a broadcast request.",
                                     level="DEBUG", message_type="Broadcast", receiver=node_id, forwarded=forwarded)
        if isinstance(request.msg, dict) and request.msg.get("type") in QUEUE_COMMANDS:
            raise HTTPException(status_code=400, detail="Queue commands must use the job and task endpoints")
        try:
            return await app.state.node.broadcast_message(request.msg, forwarded)
        except (ValueError, ConnectionError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @app.post("/raft/messages", status_code=202)
    async def receive_message(message: RequestVoteMessage | RequestVoteResultMessage | AppendEntriesMessage | AppendEntriesResultMessage):
        try:
            app.state.node.transport.network.check(message.node_id, node_id, phase="receive", fields=message_fields(message))
        except NetworkFault as error:
            raise HTTPException(503, str(error)) from error
        node = app.state.node
        if message.node_id not in nodes:
            raise HTTPException(status_code=400, detail="Unknown node ID")
        node.events.record("network.message_received", f"Received {message.message_type.value} from {message.node_id}.",
                           level="DEBUG", sender=message.node_id, receiver=node_id, **message_fields(message))
        if isinstance(message, AppendEntriesMessage):
            received_message = message.model_dump(mode="json")
            app.state.received_replications += 1
            app.state.last_replication = received_message
            try:
                await node.receive_log_request(
                    leader_id=message.node_id,
                    term=message.current_term,
                    prefix_length=message.prefix_length,
                    prefix_term=message.prefix_term,
                    leader_commit=message.leader_commit,
                    suffix=received_message["suffix"],
                )
            except ValueError as error:
                raise HTTPException(status_code=400, detail=str(error)) from error
            return {"received": True}
        if isinstance(message, AppendEntriesResultMessage):
            app.state.received_replication_results += 1
            app.state.last_replication_result = message.model_dump(mode="json")
            await node.receive_log_response(
                follower_id=message.node_id,
                term=message.current_term,
                ack=message.ack,
                success=message.success,
                prefix_length=message.prefix_length,
                conflict_term=message.conflict_term,
                conflict_index=message.conflict_index,
            )
            return {"received": True}
        if isinstance(message, RequestVoteMessage):
            app.state.received_requests += 1
            app.state.received_from.add(message.node_id)
            app.state.last_request = message.model_dump(mode="json")
            await node.receive_vote_request(
                candidate_id=message.node_id,
                candidate_term=message.current_term,
                candidate_log_length=message.log_length,
                candidate_log_term=message.last_term,
            )
            return {"received": True, "vote_processed": True}

        app.state.received_results += 1
        app.state.last_result = message.model_dump(mode="json")
        await node.receive_vote_response(
            voter_id=message.node_id,
            term=message.current_term,
            granted=message.vote_granted,
        )
        return {"received": True}

    return app
