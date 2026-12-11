import os
from pathlib import Path

from main import main


def run():
    os.environ["FARM_SMALL_VM"] = "1"
    os.environ.setdefault("FARM_DOCKER_MEMORY", "160m")
    main(
        execution="docker", worker_count=1, host="127.0.0.1", port=8081,
        node_addresses={f"node_{i}": f"http://127.0.0.1:{8110 + i}" for i in range(1, 4)},
        database_dir=Path(os.environ.get("FARM_DATA_DIR", "/var/lib/mandelbrot")) / "raft",
        initial_job={"width": 400, "height": 300, "tile_size": 50, "max_iterations": 100,
                     "real_min": -2, "real_max": 1, "imag_min": -1.125, "imag_max": 1.125},
    )


if __name__ == "__main__":
    run()
