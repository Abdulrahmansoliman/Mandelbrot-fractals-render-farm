import asyncio
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from fastapi import HTTPException
from PIL import Image

from dashboard.observer import read_tile, snapshot
from renderer.image_assembler import ImageAssembler
from Tests.test_raft_assignment import acknowledge, wait_for_log
from Tests.test_raft_completion import PIXELS, make_queue


async def test_committed_preview():
    with TemporaryDirectory() as directory:
        coordinator = await make_queue(Path(directory) / "node.sqlite", count=3)
        node = coordinator.raft_node
        completion = asyncio.create_task(coordinator.complete_task(0, "worker_1", PIXELS, 1))
        try:
            await wait_for_log(node, 4)
            await acknowledge(node)
            await wait_for_log(node, 5)
            before = len(node.logs)
            for _ in range(3):
                observed = snapshot(coordinator, node)
                assert observed["tasks"][0]["status"] == "RUNNING"
                assert "result" not in observed["tasks"][0]
                try:
                    read_tile(coordinator, coordinator.job_id, 0, coordinator.job_id)
                except HTTPException as error:
                    assert error.status_code == 409
                else:
                    raise AssertionError("An uncommitted completion must not expose pixels")
            assert len(node.logs) == before
            await acknowledge(node)
            assert (await completion)["accepted"]
            node.current_role = "Follower"
            before = len(node.logs)
            job, record = read_tile(coordinator, coordinator.job_id, 0, coordinator.job_id)
            png = ImageAssembler(job).tile_to_png(record)
            with Image.open(BytesIO(png)) as image:
                assert image.size == (2, 2)
                assert image.getpixel((1, 0)) == (0, 0, 0)
                assert image.getpixel((1, 1)) == (56, 40, 198)
            record["result"][0][0] = 9
            assert coordinator.queue.tasks[0]["result"] == PIXELS
            assert len(node.logs) == before, "Observing committed pixels must not write Raft entries"
            for task_id, job_id, status in [(0, "other-job", 409), (99, coordinator.job_id, 404)]:
                try:
                    read_tile(coordinator, job_id, task_id, coordinator.job_id)
                except HTTPException as error:
                    assert error.status_code == status
                else:
                    raise AssertionError("Invalid tile identity must be rejected")
        finally:
            completion.cancel()
            await asyncio.gather(completion, return_exceptions=True)
            node.close()
    print("Dashboard observations are read-only; only committed completions expose isolated tile pixels!")


if __name__ == "__main__":
    asyncio.run(test_committed_preview())
