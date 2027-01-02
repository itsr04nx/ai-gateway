# Firm AI-gateway guardrails (ops/)

Added 2027-01-02 after the console-credential incident: the synced
OpenCode Console credential was revoked upstream, all real completions
failed with HTTP 502, and `/health` still reported every model healthy.
A second bug had the cred-sync selector picking an inactive credential
row (fixed to `active=1 ORDER BY time_updated DESC`).

## What runs

`firm_ai_gateway_guard.py` (installed as `/usr/local/bin/firm-ai-gateway-guard`
on **a1-agent**, where the Brevo alert egress, the OpenCode credential DB,
the consumer gateway key and the cred-sync unit already live; the probe
exercises the same a1 -> micro-1:4000 path agents use):

- **probe** (every 15 min via `firm-ai-gateway-guard.timer`): one real
  tiny `firm/fast` chat completion (`max_tokens=128`), requires HTTP 200
  + non-empty content, retries once after 20s before declaring failure.
  Failures are classified (`upstream-auth-401`, `upstream-502`,
  `empty-content`, `gateway-unreachable`, ...) from the response, with
  `/health` context in the alert. Gateway container logs/DB are on
  micro-1 and not readable from a1 without new credentials, so
  401/502 detection is response-based.
- **cred-sync check**: extracts the credential selector from
  `/usr/local/bin/opencode-cred-sync.sh`, asserts it contains
  `active=1` + `ORDER BY time_updated DESC`, runs it against a fixture
  DB with inactive-newer/active-older/active-newer rows (must pick
  active-newer), then checks the live DB (exactly one active
  `opencode` row, token present, not expired) and the cred-sync job
  (last `ai-gateway auth sync: 200` within 30 min, no later unit
  failure). Also wired into every cred-sync run via an
  `ExecStartPost` drop-in, with `OnFailure=` alerting if the sync
  unit itself dies.

Alerting: existing Brevo egress (`firm_alert_egress`) with
once-per-incident state in `/var/lib/firm-ai-gateway-guard/state.json`
(one down alert, one recovery notice; repeats suppressed). The unit
also calls `firm-hc-ping ai-gateway-probe` as `ExecStopPost`; that is
a silent no-op until a Healthchecks.io check exists and
`HC_AI_GATEWAY_PROBE=<ping-url>` is added to
`/etc/firm-healthchecks.env` (root-only; creating the check needs the
Healthchecks web UI/API key, the URL is a secret and is never committed).

The gateway client key is read at runtime from `$FIRM_AI_KEY`,
`/etc/firm-ai-gateway-guard.env`, or the existing `firm-gateway`
provider entry in `/home/ubuntu/.config/opencode/opencode.json`.
No secrets in this repo.

## Install / verify

```sh
sudo ops/install.sh
sudo firm-ai-gateway-guard selftest
sudo firm-ai-gateway-guard all --dry-run
sudo firm-ai-gateway-guard probe --dry-run --simulate-failure probe
systemctl list-timers firm-ai-gateway-guard.timer
```

`--dry-run` never sends mail and never mutates state.
Exit code is 1 when a check fails, so systemd/Healthchecks see it.
