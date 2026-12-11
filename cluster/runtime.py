from cluster.manager import ClusterManager


def create_manager(*args, execution="local", **kwargs):
    if execution == "local":
        return ClusterManager(*args, **kwargs)
    if execution == "docker":
        from cluster.docker_manager import DockerClusterManager

        return DockerClusterManager(*args, **kwargs)
    raise ValueError("Execution must be 'local' or 'docker'")
