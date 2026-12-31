# AI Gateway UI: React + Vite + TypeScript (Wave 3)

The dashboard at `/` is built from `frontend/` (React 19 + Vite + TS).
Markup fragments (`frontend/src/fragments/{header,main,modals}.html`),
styles (`frontend/src/styles.css`) and behaviour (`frontend/src/legacy.ts`)
are verbatim from the legacy `app/static/index.html`, including the
Adaptive Engine tab, so look/content/DOM ids/API calls are identical.
`frontend/tests/content.test.mjs` pins extracted text, DOM ids and API
wiring against the legacy file. API, auth (Bearer virtual key /
Remote-User) and routing in `app/main.py` are unchanged; there is no
websocket. The only backend change is static serving: `GET /` serves
`app/dist/index.html` when present, `GET /assets/*` serves the hashed
Vite assets (immutable cache, traversal-guarded), otherwise the legacy
`app/static/index.html` is served.

## Build / CI
- Local: `cd frontend && npm ci && npm run lint && npm run typecheck && npm test`
- GitHub Actions `ci.yml`: py_compile, lint, typecheck, test/build, secret scan.
- GitHub Actions `build-ai-gateway.yml`: multi-arch GHCR image
  `ghcr.io/itsr04nx/ai-gateway:<sha>` + `latest`; the Dockerfile builds
  the UI in a `node:22-alpine` stage and copies `dist` to `/app/dist`.

## Deploy (micro-1)
Production compose bind-mounts `./app:/app`, which shadows the image's
`/app/dist`. So a deploy must place the built `dist/` into the bind mount
(`~/ai-gateway/app/dist/`, gitignored) as well as updating the source
tree, then restart the container and verify `/health`, `/`, one
`/assets/*` file and `/v1/models` auth behaviour. Never copy
`node_modules/` to micro-1 (the repo mirror syncs the live tree).

## Rollback
Remove `app/dist/` on micro-1 and restart: `/` falls back to the legacy
single-file dashboard with no other change. Full rollback: restore the
previous source tree / previous GHCR SHA tag and restart.
