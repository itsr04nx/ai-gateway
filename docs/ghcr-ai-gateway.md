# ai-gateway image via GitHub Actions / GHCR

Phase 2 offload (2026-12-31): the ai-gateway image is built on a
GitHub runner by `.github/workflows/build-ai-gateway.yml` and
published to GHCR, instead of `docker compose build` on micro-1.
This is a public repo, so Actions minutes are unlimited and the
GHCR package is public: micro-1 pulls unauthenticated, no token
stored on the host. Published tags:

- `ghcr.io/itsr04nx/ai-gateway:<commit-sha>`
- `ghcr.io/itsr04nx/ai-gateway:latest`

The image is multi-arch (linux/amd64 + linux/arm64). micro-1 is
x86_64 today; arm64 keeps a move to an Ampere host possible.
Triggers: push to main touching Dockerfile/app/workflow, manual
dispatch, and a weekly Monday 03:47 UTC rebuild for base-image
updates. Permissions are `contents: read` + `packages: write` only;
actions are pinned by commit SHA. No deploy runs from Actions.

## Pull / deploy on micro-1 (manual, health-checked)

```sh
docker pull ghcr.io/itsr04nx/ai-gateway:<sha>
```

Deploy by pointing the compose service at the SHA tag (keep the
local `build: .` route as fallback), recreate only ai-gateway, then
verify the container and the gateway health/models endpoint before
calling it done. Runtime state (`.env`, `data/`) stays on micro-1
via compose env/volumes; it is never baked into the image
(`.dockerignore` excludes it, Dockerfile copies only `app/`).

## Rollback

- Image rollback: pull and run the previous `<sha>` tag, recreate
  the container, verify health. Tags are immutable per commit.
- Full rollback to local builds: restore `build: .` in
  `docker-compose.yml`, `docker compose build ai-gateway`, recreate.
  Disable the workflow in the GitHub Actions tab if needed.
- Nothing in this workflow touches DNS, SSO, provider keys, or
  running containers.

## Production GHCR deploy (2027-01-02)

Rohan approved GHCR production deploy. Compose on micro-1 (and this
repo) pins
`ghcr.io/itsr04nx/ai-gateway:bd586ad055567dd41516556a82534b767927a057`
(digest sha256:091f31a8...) and the `./app:/app` bind mount is
removed, so /app including the dist dashboard comes only from the
image. `data/` volume and `.env` env_file unchanged. Backup of the
previous compose + container inspect (root-only) at
`/root/backups/ghcr-deploy-20270101T190955Z/` on micro-1.
Verified after recreate: /health ok, 62/62 healthy models,
auth_synced true, dashboard / 200, /api/ml/status and
/api/adaptive/status 200, /v1/models still requires Bearer auth,
myai/paperclip/auth/myapps dependents responding.
Rollback: restore the backed-up compose (build: . plus ./app:/app
mount), `docker compose up -d --no-deps ai-gateway` on micro-1,
verify /health. Previous local image ai-gateway-ai-gateway:latest
(8d641696...) was kept on micro-1.

## Circuit-breaker deploy (2027-01-02)

Pin moved to
`ghcr.io/itsr04nx/ai-gateway:f878b231a46f066f0d45f0d1f62d62fcdbfeca45`
(digest sha256:3d5ee05a...) for the 401 auth circuit breaker; see
`docs/auth-circuit-breaker.md`. CI and image build succeeded on push.
Verified after recreate: /health ok with
`auth_circuit_breaker_until: 0`, real completions 200 on
firm/fast, firm/coding, firm/reasoning, firm/auto, firm/vision,
firm/agy and firm/paid (paid via freeai rescue after console-cerebras
402), plus a firm/coding tool-call and a firm/fast stream.
Rollback: pin back to the bd586ad image above (kept on micro-1),
recreate, verify /health; previous compose backed up at
`/root/backups/circuitbreaker-deploy-20270102/` on micro-1.
