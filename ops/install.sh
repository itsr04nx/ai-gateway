#!/usr/bin/env bash
# Install Firm AI-gateway guardrails on a1-agent (run with sudo).
# Idempotent. Source of truth: ai-gateway repo ops/ (firm-change).
set -euo pipefail
cd "$(dirname "$0")"
install -o root -g root -m 0755 firm_ai_gateway_guard.py /usr/local/bin/firm-ai-gateway-guard
install -o root -g root -m 0644 systemd/firm-ai-gateway-guard.service /etc/systemd/system/
install -o root -g root -m 0644 systemd/firm-ai-gateway-guard.timer /etc/systemd/system/
install -o root -g root -m 0644 systemd/firm-cred-sync-failure.service /etc/systemd/system/
install -d -o root -g root -m 0755 /etc/systemd/system/opencode-cred-sync.service.d
install -o root -g root -m 0644 systemd/opencode-cred-sync.service.d/10-guard.conf \
  /etc/systemd/system/opencode-cred-sync.service.d/
install -d -o root -g root -m 0755 /var/lib/firm-ai-gateway-guard
systemctl daemon-reload
systemctl enable --now firm-ai-gateway-guard.timer
echo "installed; timer:"
systemctl list-timers firm-ai-gateway-guard.timer --no-pager
