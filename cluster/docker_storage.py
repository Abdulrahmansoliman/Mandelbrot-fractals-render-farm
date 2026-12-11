import hashlib
import json
import os


class DockerStorage:
    def __init__(self, docker, image, directory):
        self.docker = docker
        self.image = image
        self.directory = directory.resolve()

    def volume_name(self, node_id):
        identity = os.path.normcase(str(self.directory / node_id))
        digest = hashlib.sha256(identity.encode()).hexdigest()[:24]
        return f"render-farm-data-{digest}"

    def prepare(self, node_id):
        volume = self.volume_name(node_id)
        legacy = self.directory / node_id
        legacy.mkdir(parents=True, exist_ok=True)
        manifest = self.directory / "docker-volumes.json"
        volumes = json.loads(manifest.read_text(encoding="utf-8")) if manifest.exists() else {}
        if node_id in volumes:
            if volumes[node_id] != volume:
                raise RuntimeError("The saved simulation directory moved; restore its recorded Docker volume before starting")
            try:
                self.docker.run("volume", "inspect", volume)
            except RuntimeError as error:
                raise RuntimeError(f"Saved database volume {volume} is unavailable; refusing to replace it with an empty database") from error
        self.docker.run("volume", "create", "--label", "render-farm.storage=true", volume)
        volumes[node_id] = volume
        temporary = manifest.with_suffix(".tmp")
        temporary.write_text(json.dumps(volumes, indent=2), encoding="utf-8")
        temporary.replace(manifest)
        uid = os.getuid() if hasattr(os, "getuid") else 10001
        gid = os.getgid() if hasattr(os, "getgid") else 10001
        self.docker.run(
            "run", "--rm", "--network", "none", "--user", "0:0", "--read-only",
            "--cap-drop", "ALL", "--cap-add", "CHOWN", "--cap-add", "DAC_OVERRIDE",
            "--security-opt", "no-new-privileges",
            "--mount", f"type=volume,source={volume},target=/data",
            "--mount", f"type=bind,source={legacy},target=/legacy,readonly",
            "--env", f"FARM_STORAGE_UID={uid}", "--env", f"FARM_STORAGE_GID={gid}",
            self.image, "python", "-m", "deployment.storage", timeout=120,
        )
        return volume
