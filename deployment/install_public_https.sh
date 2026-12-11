#!/usr/bin/env bash
set -euo pipefail

# Run on the dedicated Ubuntu VM after install_ubuntu.sh.
domain=${1:?Usage: sudo bash deployment/install_public_https.sh dashboard.example.com}
if [ "$(id -u)" -ne 0 ] || [[ ! "$domain" =~ ^[a-z0-9][a-z0-9.-]+\.[a-z]{2,}$ ]]; then
    echo 'Run as root and supply a public DNS hostname.'
    exit 1
fi
if ! grep -Eq '^FARM_AUTH_USERNAME=.+$' /etc/mandelbrot.env ||
   ! grep -Eq '^FARM_AUTH_PASSWORD=.+$' /etc/mandelbrot.env; then
    echo 'Configure the dashboard login before enabling public access.'
    exit 1
fi
if [ "$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8081/simulation)" != '401' ]; then
    echo 'The dashboard must be running and reject unauthenticated requests.'
    exit 1
fi

export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y debian-keyring debian-archive-keyring apt-transport-https curl gnupg
curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/gpg.key |
    gpg --dearmor --yes -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
curl -fsSL https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt \
    -o /etc/apt/sources.list.d/caddy-stable.list
chmod 644 /usr/share/keyrings/caddy-stable-archive-keyring.gpg /etc/apt/sources.list.d/caddy-stable.list
apt-get update
apt-get install -y caddy

# Only the reverse proxy is public. The dashboard and Raft ports stay local.
printf '%s {\n    reverse_proxy 127.0.0.1:8081\n}\n' "$domain" > /etc/caddy/Caddyfile
caddy fmt --overwrite /etc/caddy/Caddyfile
caddy validate --config /etc/caddy/Caddyfile
systemctl enable --now caddy
systemctl reload caddy
printf 'Public dashboard: https://%s\n' "$domain"
