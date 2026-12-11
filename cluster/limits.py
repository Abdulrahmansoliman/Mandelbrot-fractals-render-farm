import os


def check_small_vm_limits(worker_count, job):
    if os.environ.get("FARM_SMALL_VM") != "1":
        return
    if not 1 <= worker_count <= 3:
        raise ValueError("This 1 GB demo server allows 1 to 3 workers per simulation.")
    if job is None:
        return
    tiles = ((job.width + job.tile_size - 1) // job.tile_size) * ((job.height + job.tile_size - 1) // job.tile_size)
    if job.width * job.height > 120000 or job.max_iterations > 200 or tiles > 96 or job.tile_size > 100:
        raise ValueError("This 1 GB demo server allows up to 120,000 pixels, 200 iterations, 96 tiles and tile size 100. Try 400 x 300 with tile size 50.")
