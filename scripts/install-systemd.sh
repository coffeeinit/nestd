#!/usr/bin/env bash
set -eu
[ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }
id nestd >/dev/null 2>&1 || useradd --system --home /var/lib/nestd --shell /usr/sbin/nologin nestd
install -d -o nestd -g nestd /opt/nestd /var/lib/nestd
cp -r ebin bin assets /opt/nestd/ 2>/dev/null || true
install -d -m 700 /etc/nestd
[ -f /etc/nestd/nestd.env ] || install -m 600 deploy/nestd.env.example /etc/nestd/nestd.env
install -m 644 deploy/nestd.service /etc/systemd/system/nestd.service
systemctl daemon-reload
echo "Edit /etc/nestd/nestd.env secrets, then: systemctl enable --now nestd"
