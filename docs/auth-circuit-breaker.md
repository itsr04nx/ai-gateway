# Auth circuit breaker and tier rescue fallbacks

Added 2027-01-02 after the OpenCode Console credential was revoked
server-side: every `console-*` provider and `opencode` returned
`401 authentication_error / Invalid credential`, `firm/fast` had no
non-console fallback, and agents died even though the gateway health
endpoint reported all models healthy.

## Failure domains

Providers that share one credential are one failure domain, however many
names they carry:

- `opencode-console`: every `console-*` provider plus `opencode`
  (all use the synced console credential).
- `credential:<ENV_NAME>`: direct providers grouped by their
  `providers.api_key_env` credential (`freeai`, `google-agy`).

## Tier rescue fallbacks (gateway.db, micro-1)

Every tier must keep at least one enabled non-console model. As of
2027-01-02: `firm/auto`, `firm/coding`, `firm/reasoning` and
`firm/vision` already had `freeai` models; `firm/fast` got `freeai`
rescue rows during the incident; `firm/agy` (only `google-agy`) and
`firm/paid` (only `console-cerebras`) got a `freeai/auto` rescue row at
priority 110. Rescue rows carry `manual_override=1` (catalog sync cannot
disable them) and notes starting `rescue fallback`; the router always
sorts rescue rows last in a tier, so they never displace the tier's
normal models and only serve when the normal pool is paused or failing.

## Circuit breaker behaviour

- Any upstream 401 skips the rest of that provider's failure domain for
  the current request: no retrying one revoked credential under five
  provider names before reaching a rescue model.
- A 401 whose body says the shared console credential itself was
  rejected (`invalid credential` / `authentication_error`) also pauses
  every console-domain provider in the DB for
  `AUTH_CIRCUIT_BREAKER_SEC` (default 1800s). `pick_candidates` then
  serves only non-console providers. A downstream provider's own 401
  through the console proxy pauses only that provider.
- The trip is logged (`[circuit-breaker] ...` in container logs),
  recorded in `adaptive_events`, and exposed as
  `auth_circuit_breaker_until` on `GET /health` for external alerting.
  There is no alert egress inside the gateway itself.
- The pause clears early when a console provider next succeeds, or when
  `/internal/sync-auth` receives a *changed* console credential
  (re-login). Re-syncing the same revoked credential does not clear it.

## Verification

`tests/test_circuit_breaker.py` covers domain grouping, 401
classification, domain pause + rescue serving, in-request domain skip,
success clearing, and changed-credential clearing. CI runs it.
After deploying, verify with real completions per tier (including a
tool-call request), not only `/health`.

## Rollback

- Code: redeploy the previous GHCR SHA tag in `docker-compose.yml` on
  micro-1 and recreate `ai-gateway`.
- DB: rescue rows are additive; remove the `firm/agy` / `firm/paid`
  `freeai/auto` rows or restore the pre-change backup
  `data/gateway.db.bak_circuitbreaker_<timestamp>` on micro-1.
