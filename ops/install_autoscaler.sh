#!/bin/bash
set -euo pipefail

systemctl stop kv-autoscaler.service 2>/dev/null || true

dnf install -y python3 python3-pip

mkdir -p /opt/kv-ops
mkdir -p /etc/kv-ops

python3 -m venv /opt/kv-ops/venv

/opt/kv-ops/venv/bin/python -m pip install --upgrade boto3

if [ ! -f /etc/kv-ops/autoscaler.env ]; then
    cat > /etc/kv-ops/autoscaler.env <<'ENV'
CODE_BUCKET=kv-code-211125386643
AWS_DEFAULT_REGION=us-east-1
AUTOSCALING_ENABLED=false
ENV
fi

chmod 600 /etc/kv-ops/autoscaler.env

cat > /etc/systemd/system/kv-autoscaler.service <<'UNIT'
[Unit]
Description=KV latency-driven autoscaler
After=network-online.target prometheus.service
Wants=network-online.target
Requires=prometheus.service

[Service]
Type=simple
WorkingDirectory=/opt/kv-ops
EnvironmentFile=/etc/kv-ops/autoscaler.env
Environment=PYTHONUNBUFFERED=1
ExecStart=/opt/kv-ops/venv/bin/python /opt/kv-ops/autoscaler.py
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable kv-autoscaler.service
systemctl restart kv-autoscaler.service

sleep 3

systemctl is-active kv-autoscaler.service
journalctl -u kv-autoscaler.service -n 15 --no-pager
