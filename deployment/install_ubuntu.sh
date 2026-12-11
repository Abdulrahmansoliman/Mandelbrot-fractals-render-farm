#!/usr/bin/env bash
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
    echo "Run this installer with sudo on the dedicated Ubuntu VM."
    exit 1
fi
cd /opt/mandelbrot
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y ca-certificates curl python3-venv openssl
if ! id mandelbrot >/dev/null 2>&1; then
    useradd --system --create-home --home-dir /var/lib/mandelbrot --shell /usr/sbin/nologin mandelbrot
fi
install -d -o mandelbrot -g mandelbrot /var/lib/mandelbrot
python3 -m venv .venv
.venv/bin/pip install --no-cache-dir -r requirements.txt -c deployment/constraints.txt
if [ ! -f /etc/mandelbrot.env ]; then
    umask 077
    {
        echo 'FARM_AUTH_USERNAME=demo'
        printf 'FARM_AUTH_PASSWORD=%s\n' "$(openssl rand -hex 24)"
        echo 'FARM_DATA_DIR=/var/lib/mandelbrot'
        echo 'FARM_SMALL_VM=1'
        echo 'FARM_EXECUTION=local'
    } > /etc/mandelbrot.env
fi
chmod 600 /etc/mandelbrot.env
install -m 644 deployment/mandelbrot.service /etc/systemd/system/mandelbrot.service
systemctl daemon-reload
systemctl enable --now mandelbrot
echo 'Dashboard service installed. Credentials are in /etc/mandelbrot.env (root-only).'
