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

The installer installs Docker and Python, builds the coordinator image, generates
a random dashboard password in root-only `/etc/mandelbrot.env`, and enables the
`mandelbrot` systemd service. State lives under `/var/lib/mandelbrot` and in Docker
volumes on the persistent OS disk. The dedicated service account controls Docker;
its Docker group access is privileged. No cloud registry is required.

The small VM launcher uses three coordinator containers, one worker, a 400 x 300
image, 50-pixel tiles and 100 iterations. Each coordinator is limited to 160 MiB.
Simulation and comparison requests allow 1 to 3 workers and are limited to 120,000 pixels,
200 iterations, 96 tiles and tile size at most 100. Normal local mode is unaffected.
These are conservative starting settings, not proof that the VM has enough RAM:
validate rendering and leader recovery on the actual VM and check for OOM kills.

## Validation on the deployed VM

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
sudo docker stats --no-stream
```

After testing, stop the simulation and deallocate the VM to stop compute billing:

```powershell
az vm deallocate --resource-group mandelbrot-demo-rg --name mandelbrot-demo
az vm start --resource-group mandelbrot-demo-rg --name mandelbrot-demo
```

The disk and public IP remain allocated and may still incur charges. After VM
startup, the dashboard service starts automatically; use Restart saved to resume
saved work. Avoid accumulating many simulation histories on the small OS disk.
