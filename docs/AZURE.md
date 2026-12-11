# Azure demo on a small VM

## Public dashboard

Open **https://mandelbrot-soliman.swedencentral.cloudapp.azure.com/** directly
in a browser. No SSH tunnel is needed. The existing dashboard login still applies:
username `demo`, password stored in `/etc/mandelbrot.env` on the VM.

The Azure public IP has DNS label `mandelbrot-soliman`. Its `PublicWeb` NSG rule
allows inbound TCP 80 and 443. Caddy redirects HTTP to HTTPS and proxies requests
to the dashboard on `127.0.0.1:8081`. The dashboard and coordinator ports remain
closed to public connections. SSH remains restricted to the administrator's IP.

To reproduce the HTTPS setup after the base installation, point the public DNS
name to the VM, allow ports 80/443, and run:

```bash
sudo bash /opt/mandelbrot/deployment/install_public_https.sh mandelbrot-soliman.swedencentral.cloudapp.azure.com
```

Caddy manages certificate renewal using persistent state under `/var/lib/caddy`.
Keep port 80 available for HTTP redirects and certificate validation.
The proxy preserves the public Host and forwards the HTTPS scheme; Uvicorn trusts
the loopback proxy so the dashboard's same-origin checks continue to work.
See the official [Caddy installation](https://caddyserver.com/docs/install) and
[automatic HTTPS](https://caddyserver.com/docs/automatic-https) documentation.

## VM setup

The target is Ubuntu 24.04 on Standard_B2ats_v2 (2 vCPUs, 1 GiB RAM).
Compute is covered only if the subscription's matching free allowance is active
and has remaining hours. Disk, public IP, traffic and other services have their
own eligibility and charges. Never substitute a larger paid size automatically.

Use a separate resource group, one 32 GiB Standard SSD OS disk, and one Standard
IPv4 address. Allow SSH port 22 only from the administrator's public IP. Keep
dashboard 8081 and coordinator ports 8111-8113 closed to public inbound traffic.

Upload the source into `/opt/mandelbrot` on the dedicated VM, then run:

```bash
sudo bash /opt/mandelbrot/deployment/install_ubuntu.sh
```

The installer installs Python, generates a random dashboard password in root-only
`/etc/mandelbrot.env`, and enables the `mandelbrot` systemd service. Docker is not
required. The dashboard starts separate coordinator and worker processes on the VM.
Set `FARM_EXECUTION=local` in `/etc/mandelbrot.env` for this default runtime.

The small VM launcher uses three coordinator processes, one worker, a 400 x 300
image, 50-pixel tiles and 100 iterations. Processes have separate memory and
SQLite files, but no per-container memory limit or container isolation.
Simulation and comparison requests allow 1 to 3 workers and are limited to 120,000 pixels,
200 iterations, 96 tiles and tile size at most 100. Normal local mode is unaffected.
These are conservative starting settings, not proof that the VM has enough RAM:
validate rendering and leader recovery on the actual VM and check for OOM kills.

## Saved Docker version and storage separation

Git tag `docker-azure-2026-12-11` and branch `archive/docker-azure-2026-12-11`
preserve the complete Docker deployment before the process switch, including the
authentication, storage, network recovery and dashboard responsiveness fixes.
The current process runtime retains those shared fixes; it is not an old-code rollback.

Process databases and their current simulation pointer live in
`/var/lib/mandelbrot/raft-processes`. Existing Docker metadata stays under
`/var/lib/mandelbrot/raft`, and its SQLite databases stay in Docker volumes.
Both runtimes read saved event history from `/var/lib/mandelbrot/events`.
The first process run starts fresh; a Docker saved job is not silently loaded as
an empty process database. Do not copy a live SQLite database with `cp`.

To inspect the archive without changing your checkout:

```bash
git worktree add ../mandelbrot-docker docker-azure-2026-12-11
```

To run Docker again on the existing VM: stop the simulation and dashboard,
start Docker, ensure the service account has Docker access, set
`FARM_EXECUTION=docker` in `/etc/mandelbrot.env`, then start the dashboard.
The retained `mandelbrot-coordinator:local` image and volumes are required.
Only one runtime may use dashboard port 8081 and coordinator ports 8111-8113.
Switching back to `FARM_EXECUTION=local` selects the process data again.
On this VM, Docker's service and socket were stopped and disabled at migration;
its image and volumes were retained. Starting Docker explicitly is required for
rollback. The previous service and environment were also saved as
`/etc/systemd/system/mandelbrot.service.docker-backup` and
`/etc/mandelbrot.env.docker-backup` (the latter remains root-only).

## Process deployment validation

On 11 December 2026, the public process deployment rendered a 400 x 300 image
with three workers while its leader was killed and restarted. The kill HTTP
request completed in 0.048 seconds, a replacement leader was observed after
3.088 seconds, and restart-to-ready completed in 0.424 seconds. All three
replicas reached 48 completed tiles, zero failed, with log/commit/applied length
196. The PNG was 31,043 bytes with SHA-256
`6b73650830d9f9837f401804b8effb8e91191465fc6f51a91462264d636fee72`.
These are measurements from one run, not latency guarantees.

Separate Linux integration tests passed for total partition/healing, worker
reply loss, cancellation, saved-state restart, and pause/resume of the same PIDs.
An initial test run alongside the old Docker cluster hit a node startup timeout;
the test passed after stopping that cluster. Do not run two full clusters
concurrently on this 1 GiB VM.

## Earlier Docker validation on the deployed VM

On 11 December 2026, the B2ats v2 demo rendered all 48 tiles of a 400 x 300
image, including a leader kill/restart and total partition/healing, in about
40 seconds. Commit positions stopped advancing during the partition. All three
replicas recovered all completed tiles. Restarting from SQLite produced the
same PNG bytes; pause/resume also passed. Observed coordinator memory was about
55–59 MiB each, with roughly 323 MiB available on the host during one sample.
No kernel OOM kills were recorded. This validates the small test workload,
not larger jobs or sustained load on a burstable VM.

Two Linux deployment fixes were necessary: let Docker bind published ports
instead of probing ports that may have old TIME_WAIT connections, and start
Python workers/local coordinators with `spawn` so they do not inherit the
dashboard's HTTP sockets, signal handlers and thread locks.

## Optional SSH access and operation

Connect from your computer, replacing the IP and key path:

```powershell
ssh -i "$env:USERPROFILE\.ssh\mandelbrot_azure" -o "UserKnownHostsFile=$env:USERPROFILE\.ssh\mandelbrot_azure_known_hosts" -o StrictHostKeyChecking=yes -N -L 127.0.0.1:8082:127.0.0.1:8081 azureuser@VM_IP
```

Keep that terminal open and visit http://127.0.0.1:8082/. This HTTP endpoint is
local; SSH encrypts the connection to Azure. In another terminal, retrieve the
login privately (do not paste it in chat or commit it):

```powershell
ssh -i "$env:USERPROFILE\.ssh\mandelbrot_azure" -o "UserKnownHostsFile=$env:USERPROFILE\.ssh\mandelbrot_azure_known_hosts" -o StrictHostKeyChecking=yes azureuser@VM_IP "sudo cat /etc/mandelbrot.env"
```

The username is `demo`. The password was generated during installation.
The public HTTPS dashboard stays available when your SSH tunnel closes or your
computer is switched off. The tunnel is only an optional administration path.
The host-key file above must contain the VM's verified public SSH host key.
This deployment verified it through Azure Run Command. Keep the private key local.
If SSH times out after changing networks, update the NSG's `AdminSSH` source IP.
Some networks use different outbound IPs for HTTPS and SSH, so a web IP checker
alone may report the wrong address.

Useful server checks:

```bash
sudo systemctl status mandelbrot
sudo journalctl -u mandelbrot -n 50
free -m
ps -eo pid,ppid,rss,pcpu,comm --sort=-rss | head
```

After testing, stop the simulation and deallocate the VM to stop compute billing:

```powershell
az vm deallocate --resource-group mandelbrot-demo-rg --name mandelbrot-demo
az vm start --resource-group mandelbrot-demo-rg --name mandelbrot-demo
```

The disk and public IP remain allocated and may still incur charges. After VM
startup, the dashboard service starts automatically; use Restart saved to resume
saved work. Avoid accumulating many simulation histories on the small OS disk.
