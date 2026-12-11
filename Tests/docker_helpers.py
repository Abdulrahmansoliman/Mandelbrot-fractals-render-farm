import json
from contextlib import contextmanager
from pathlib import Path

from cluster.docker_runtime import DockerCLI
from cluster.docker_storage import DockerStorage


@contextmanager
def temporary_volumes(directory):
    try:
        yield
    finally:
        docker = DockerCLI()
        for manifest in Path(directory).rglob("docker-volumes.json"):
            storage = DockerStorage(docker, "", manifest.parent)
            for node, volume in json.loads(manifest.read_text()).items():
                assert volume == storage.volume_name(node)
                docker.run("volume", "rm", volume)
