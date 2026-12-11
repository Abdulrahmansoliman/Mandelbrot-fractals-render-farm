# Coordinators in Docker

This mode runs each coordinator in a separate Linux container. The dashboard,
simulation manager and configurable workers still run as local Python processes.
`python main.py` continues to run the original local mode.

## Start

Set the dashboard username and password first: [Dashboard authentication](AUTH.md).
The launcher requires them and the browser displays a login prompt.

Install Docker Desktop with the Linux engine on Windows, or Docker Engine on
Linux. Start the engine and activate the project's Python environment. Run from
the project directory:

```powershell
docker build -t mandelbrot-coordinator:local .
python docker_main.py
```

Open **http://127.0.0.1:8081/** and start a simulation. The status identifies
Docker coordinators and local workers. Coordinator host ports are 8111–8113,
separate from local mode's 8011–8013. Running both modes simultaneously competes
for resources, so stop other simulations when measuring performance.

Rebuild the image after changing coordinator code or dependencies. The Python
base image is pinned by digest. Direct dependencies are pinned in
`requirements.txt`; container transitive versions are constrained in
`deployment/constraints.txt`.

## How it works

```text
Browser → local dashboard and manager
               ├─ local worker processes
               └─ Docker CLI
                    ├─ node_1 container → its own database volume
                    ├─ node_2 container → its own database volume
                    └─ node_3 container → its own database volume
```

The manager creates a private Docker bridge network for each run. Coordinators
use `http://node_1:8000`, etc. on that network. Workers and the dashboard use
loopback-published host ports. Leader hints returned to workers contain the host
addresses, not container-only DNS names.

Each coordinator mounts a separate Docker-managed volume at `/data`. The database
stays inside Docker's Linux filesystem, avoiding SQLite writes across the Windows
shared-folder interface. Volumes survive container removal and simulation Stop.
The host directory records their names:

```text
data/docker/raft/simulations/<simulation-id>/
  docker-volumes.json
```

Volume names are derived from the simulation directory and node ID. Restart saved
reuses the same volumes; Start new uses different ones. Do not remove a saved
simulation's volumes unless you intend to delete its coordinator databases.
If a recorded volume is missing, startup fails instead of silently creating an
empty replacement. Keep the simulation directory in place; moving it requires
an explicit volume/data migration.

For existing installations, stop the old launcher and run the updated launcher.
Restart saved imports each legacy `node_1/node.sqlite`, etc. into its empty volume
using SQLite backup, including any WAL data. The old host files remain unchanged
as backups; they are no longer the active databases. An existing volume database
is never overwritten by the old host copy. A short-lived initialization container
sets volume ownership, then exits. Coordinators run without root privileges and
hold an exclusive database lock to prevent duplicate writers.

SQLite migrates the old JSON log into `raft_log` rows and stores term, vote and
commit length in `raft_metadata`. Saves only rewrite a changed suffix and changed
metadata in one transaction. WAL and `synchronous=FULL` remain enabled. This avoids
rewriting all tile results for every term/vote/commit update.

`GET /status` and `/dashboard/snapshot` expose storage save count, entries written,
last/mean/maximum save time, and event-loop lag in milliseconds. These metrics
cover the current process lifetime. HTTP round-trip durations remain in events.
Persistence still finishes before the corresponding Raft acknowledgement; it is
not scheduled as an unawaited background write. Timeouts have not been increased.

The run's event directory is shared at `/events` so the existing host event reader
and network-fault controller continue working. Network rules affect protocol
messages through the existing application-level fault injector; they are not
Docker firewall rules. A shared event directory is not a security boundary between
mutually hostile coordinators.

The launcher uses `docker run` through argument lists, without shell interpolation.
It manages containers dynamically because the dashboard creates simulations,
restarts selected nodes and runs comparisons. Docker Compose is not required.
No Docker socket or Docker CLI is exposed inside a coordinator container.

## Controls

- Kill sends a real container kill; peers and workers keep running.
- Restart replaces that stopped container and mounts its existing database.
- Pause uses Docker pause for coordinators and process suspension for local workers.
- Resume unpauses the same containers and resumes the local workers.
- Stop kills/removes only this manager's containers and removes its network.
  It preserves databases and history. Restart saved creates new containers for the
  saved simulation. Start new uses a separate simulation directory.
- Comparisons launched in Docker mode use container coordinators for both the
  single-coordinator baseline and Raft, with local workers in both cases.

Wall-clock deadlines continue during pause. Resume can trigger elections and task
retries. Containers do not automatically restart, so failure demonstrations remain
visible until a restart is requested.

Each coordinator defaults to one CPU and 512 MiB of memory. Adjust before starting
the launcher if a larger experiment needs more memory:

```powershell
$env:FARM_DOCKER_CPUS = "1"
$env:FARM_DOCKER_MEMORY = "1g"
python docker_main.py
```

`FARM_DOCKER_IMAGE` can select an already-built alternative image tag. These are
resource limits, not dedicated CPU reservations. All containers still share the
host machine. A host failure stops this entire demo.

## Tests and troubleshooting

```powershell
python -m Tests.test_docker_runtime
python -m Tests.test_docker_cluster
python -m Tests.test_docker_workload
```

The first tests launch configuration and lifecycle behavior with a fake Docker
client. The second requires the built image and a running engine; it creates
temporary containers and storage, renders a PNG, kills/restarts the leader, checks
duplicate completion handling and replica results, partitions/heals the network,
pauses/resumes and recovers saved work after replacing all containers.
It also runs a small single-versus-Raft comparison using container coordinators.
The workload test runs the actual 800x600 image with and without worker crash,
restart, leader isolation and network restoration; it checks replica results,
matching PNGs, storage timings and stable leadership after healing. These tests
remove only their temporary volumes; ordinary simulation Stop preserves yours.

Validation on the development machine after the storage change: the 800x600,
48-tile normal run finished in about 29 seconds after startup; the same workload
with the four-step chaos plan finished in about 47 seconds. All replicas had 48
completed tiles and the PNGs matched byte for byte. Mean storage save times were
roughly 9-14 ms. These are observed test runs, not controlled cross-machine
benchmark results. The legacy-import and container-restart tests also passed.

Use Docker Desktop or `docker ps -a --filter label=render-farm.run` to inspect
containers. `docker logs <container-id>` shows coordinator output. An unavailable
engine or missing image produces an error in the dashboard. On Linux, run as a
user allowed to access Docker; the launcher uses that user's UID for bind mounts.
This mode requires a local Docker engine with access to the project data paths.

If the host launcher is forcibly killed, its containers may remain. Inspect their
`render-farm.run` label and remove only the containers and network belonging to
that abandoned run before restarting saved work. Do not delete the data directory
or use a global Docker prune as part of routine shutdown.

## Deployment boundary

This is a local container deployment, not a public hosting deployment. Published
ports and the dashboard bind to loopback. Dashboard authentication is implemented;
HTTPS and hosting configuration are still needed for public access. Keep coordinator
ports private. Docker engine access is privileged,
and the dashboard deliberately exposes process and fault controls.

Workers in separate containers and replicas on separate physical hosts are later
steps. Containerization itself does not change Raft's consistency guarantees.
