import asyncio
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, get_ident
from unittest.mock import patch

from PIL import Image

from coordinator.job import ImageNotReadyError, JobNotFoundError
from protocols.Raft.node import RaftNode
from protocols.raft_coordinator import RaftCoordinator
from renderer.image_assembler import ImageAssembler
from Tests.test_raft_assignment import acknowledge, wait_for_log
from Tests.test_raft_commit import make_leader
from Tests.test_raft_completion import PIXELS, make_queue


async def expect_not_ready(coordinator, message):
    try:
        await coordinator.get_image()
    except ImageNotReadyError as error:
        assert message in str(error)
    else:
        raise AssertionError("An incomplete job must not produce an image")


async def test_image_readiness():
    with TemporaryDirectory() as directory:
        node = make_leader(Path(directory) / "node.sqlite", [], count=1)
        coordinator = RaftCoordinator(node, max_attempts=1)
        node.on_commit = coordinator.apply_committed_entries
        try:
            try:
                await coordinator.get_image()
            except JobNotFoundError:
                pass
            else:
                raise AssertionError("A missing job must be reported")

            await coordinator.create_job({"width": 2, "height": 2, "tile_size": 2})
            await expect_not_ready(coordinator, "every tile")
            assignment = await coordinator.request_task("worker_1")
            await expect_not_ready(coordinator, "every tile")
            with patch("protocols.raft_coordinator.time.time", return_value=assignment["deadline"] + 1):
                await coordinator.expire_tasks()
            assert (await coordinator.get_job_status())["finished"] is True
            await expect_not_ready(coordinator, "failed")
        finally:
            node.close()
    print("Missing jobs, pending tiles, running tiles and finished jobs with failed tiles cannot produce a PNG!")


async def test_image_recovery_and_missing_tile():
    with TemporaryDirectory() as directory:
        path = Path(directory) / "node.sqlite"
        coordinator = await make_queue(path)
        node = coordinator.raft_node
        try:
            await coordinator.complete_task(0, "worker_1", PIXELS, 1)
            original = await coordinator.get_image()
            record = coordinator.queue.tasks.pop(0)
            await expect_not_ready(coordinator, "every tile")
            coordinator.queue.tasks[0] = record
        finally:
            node.close()

        recovered_node = RaftNode("node_1", path, node.nodes)
        recovered = RaftCoordinator(recovered_node)
        try:
            recovered.apply_committed_entries()
            assert recovered.queue.tasks[0]["result"] == PIXELS
            recovered_node.current_role = "Leader"
            recovered_node.current_leader = "node_1"
            recovered_node.acked_length = {"node_1": len(recovered_node.logs)}
            assert await recovered.get_image() == original
        finally:
            recovered_node.close()
    print("Committed results regenerate the same PNG after SQLite replay; a missing tile is rejected!")


async def test_image_waits_for_majority():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite", count=3)
        node = coordinator.raft_node
        try:
            async def replicate():
                await acknowledge(node)

            with patch.object(node, "replicate_to_followers", side_effect=replicate):
                await coordinator.complete_task(0, "worker_1", PIXELS, 1)

            with patch.object(ImageAssembler, "to_png", return_value=b"image") as assemble:
                required = len(node.logs) + 1
                request = asyncio.create_task(coordinator.get_image())
                try:
                    await wait_for_log(node, required)
                    assert not request.done()
                    assemble.assert_not_called()
                    await acknowledge(node)
                    assert await request == b"image"
                finally:
                    request.cancel()
                    await asyncio.gather(request, return_exceptions=True)

            coordinator.commit_timeout = 0.1
            with patch.object(ImageAssembler, "to_png") as assemble:
                try:
                    await coordinator.get_image()
                except TimeoutError:
                    pass
                else:
                    raise AssertionError("A node without a majority must not serve an image")
                assemble.assert_not_called()

            node.current_role = "Follower"
            try:
                await coordinator.get_image()
            except ValueError as error:
                assert "Only the leader" in str(error)
            else:
                raise AssertionError("A follower must not serve an image")
        finally:
            await node.finish_replication()
            node.close()
    print("Image generation waits for fresh majority commitment and rejects followers or quorum loss!")


async def test_image_uses_a_copy_outside_the_lock():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite")
        node = coordinator.raft_node
        started = Event()
        release = Event()
        event_loop_thread = get_ident()
        original_to_png = ImageAssembler.to_png

        def delayed_image(assembler, records):
            assert get_ident() != event_loop_thread
            started.set()
            assert release.wait(5)
            return original_to_png(assembler, records)

        try:
            await coordinator.complete_task(0, "worker_1", PIXELS, 1)
            with patch.object(ImageAssembler, "to_png", new=delayed_image):
                request = asyncio.create_task(coordinator.get_image())
                try:
                    assert await asyncio.wait_for(asyncio.to_thread(started.wait, 3), timeout=4)
                    assert not coordinator.request_lock.locked()
                    async with coordinator.request_lock:
                        coordinator.queue.tasks[0]["result"][0][0] = 9
                        coordinator.job["max_iterations"] = 1
                finally:
                    release.set()
                png = await request
            with Image.open(BytesIO(png)) as image:
                assert image.getpixel((0, 0)) == (0, 0, 255)
                assert image.getpixel((1, 0)) == (0, 0, 0)
                assert image.getpixel((1, 1)) == (56, 40, 198)
        finally:
            release.set()
            node.close()
    print("Image generation runs in another thread, releases the request lock and uses copied job/results!")


if __name__ == "__main__":
    asyncio.run(test_image_readiness())
    asyncio.run(test_image_recovery_and_missing_tile())
    asyncio.run(test_image_waits_for_majority())
    asyncio.run(test_image_uses_a_copy_outside_the_lock())
