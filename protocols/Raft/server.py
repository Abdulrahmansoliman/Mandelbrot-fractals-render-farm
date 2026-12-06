import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from coordinator.job import JobAlreadyExistsError, RenderJob
from protocols.Raft.message import AppendEntriesMessage, AppendEntriesResultMessage, BroadcastRequest, RequestVoteMessage, RequestVoteResultMessage
from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import QUEUE_COMMANDS, RaftCoordinator


class WorkerRequest(BaseModel):
    worker_id: str = Field(min_length=1, pattern=r"\S")


def create_app(node_id, database_path, nodes, election_timeout=(3, 5), commit_timeout=5):
    @asynccontextmanager
    async def lifespan(app):
        node = RaftNode(node_id, database_path, nodes, election_timeout)
        try:
            coordinator = RaftCoordinator(node, commit_timeout=commit_timeout)
            coordinator.apply_committed_entries()
            node.on_commit = coordinator.apply_committed_entries
        except Exception:
            node.close()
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
        try:
            yield
        finally:
            election_task.cancel()
            try:
                with suppress(asyncio.CancelledError):
                    await election_task
            finally:
                node.close()

    app = FastAPI(lifespan=lifespan)

    @app.get("/status")
    async def get_status():
        node = app.state.node
        return {
            "node_id": node.node_id,
            "current_term": node.current_term,
            "current_role": node.current_role,
            "current_leader": node.current_leader,
            "voted_for": node.voted_for,
            "votes_received": sorted(node.votes_received),
            "log_length": len(node.logs),
            "commit_length": node.commit_length,
            "delivered_messages": node.delivered_messages,
            "received_requests": app.state.received_requests,
            "received_from": sorted(app.state.received_from),
            "last_request": app.state.last_request,
            "received_results": app.state.received_results,
            "last_result": app.state.last_result,
            "sent_length": node.sent_length,
            "acked_length": node.acked_length,
            "received_replications": app.state.received_replications,
            "last_replication": app.state.last_replication,
            "received_replication_results": app.state.received_replication_results,
            "last_replication_result": app.state.last_replication_result,
            "coordinator": app.state.coordinator.get_status(),
        }

    @app.post("/jobs")
    async def create_job(job: RenderJob):
        node = app.state.node
        coordinator = app.state.coordinator
        try:
            result = await coordinator.create_job(job.model_dump(mode="json"))
        except JobAlreadyExistsError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": nodes.get(node.current_leader),
            }) from error
        return {
            **result,
            "job": coordinator.job,
            "task_count": len(coordinator.queue.tasks),
        }

    @app.post("/tasks/request")
    async def request_task(request: WorkerRequest):
        node = app.state.node
        try:
            return await app.state.coordinator.request_task(request.worker_id)
        except (ValueError, RuntimeError, TimeoutError) as error:
            raise HTTPException(status_code=503, detail={
                "message": str(error),
                "leader_id": node.current_leader,
                "leader_url": nodes.get(node.current_leader),
            }) from error

    @app.post("/raft/broadcast", status_code=202)
    async def broadcast_message(request: BroadcastRequest, forwarded: bool = False):
        if isinstance(request.msg, dict) and request.msg.get("type") in QUEUE_COMMANDS:
            raise HTTPException(status_code=400, detail="Queue commands must use /jobs or /tasks/request")
        try:
            return await app.state.node.broadcast_message(request.msg, forwarded)
        except (ValueError, ConnectionError) as error:
            raise HTTPException(status_code=503, detail=str(error)) from error

    @app.post("/raft/messages", status_code=202)
    async def receive_message(message: RequestVoteMessage | RequestVoteResultMessage | AppendEntriesMessage | AppendEntriesResultMessage):
        if message.node_id not in nodes:
            raise HTTPException(status_code=400, detail="Unknown node ID")
        if isinstance(message, AppendEntriesMessage):
            app.state.received_replications += 1
            app.state.last_replication = message.model_dump(mode="json")
            try:
                await app.state.node.receive_log_request(
                    message.node_id, message.current_term, message.prefix_length,
                    message.prefix_term, message.leader_commit,
                    message.model_dump(mode="json")["suffix"],
                )
            except ValueError as error:
                raise HTTPException(status_code=400, detail=str(error)) from error
            return {"received": True}
        if isinstance(message, AppendEntriesResultMessage):
            app.state.received_replication_results += 1
            app.state.last_replication_result = message.model_dump(mode="json")
            await app.state.node.receive_log_response(
                message.node_id, message.current_term, message.ack, message.success,
                message.prefix_length, message.conflict_term, message.conflict_index,
            )
            return {"received": True}
        if isinstance(message, RequestVoteMessage):
            app.state.received_requests += 1
            app.state.received_from.add(message.node_id)
            app.state.last_request = message.model_dump(mode="json")
            await app.state.node.receive_vote_request(
                message.node_id, message.current_term, message.log_length, message.last_term
            )
            return {"received": True, "vote_processed": True}

        app.state.received_results += 1
        app.state.last_result = message.model_dump(mode="json")
        await app.state.node.receive_vote_response(
            message.node_id, message.current_term, message.vote_granted
        )
        return {"received": True}

    return app
