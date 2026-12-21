import asyncio
import json
import os
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Tuple

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
import struct
import zlib
from fastapi.responses import HTMLResponse, JSONResponse, Response, StreamingResponse

DB_PATH = os.getenv("DB_PATH", "/data/gateway.db")
PROBE_INTERVAL_SEC = int(os.getenv("PROBE_INTERVAL_SEC", "0"))



def infer_provider_domain(provider_id: str, domain: str = "", base_url: str = "") -> str:
    d = (domain or "").strip().lower()
    if d and d != "rohan.run.place":
        return d
    pid = (provider_id or "").lower()
    for key, real_dom in (
        ("groq", "groq.com"),
        ("openrouter", "openrouter.ai"),
        ("cloudflare", "cloudflare.com"),
        ("z-ai", "z.ai"),
        ("zai", "z.ai"),
        ("ollama", "ollama.com"),
        ("deepseek", "deepseek.com"),
        ("google", "ai.google.dev"),
        ("cerebras", "cerebras.ai"),
        ("anthropic", "anthropic.com"),
        ("openai", "openai.com"),
        ("opencode", "opencode.ai"),
    ):
        if key in pid:
            return real_dom
    return d or "rohan.run.place"


def db() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=20, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


def init_db() -> None:
    conn = db()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS providers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        base_url TEXT NOT NULL,
        auth_header TEXT NOT NULL DEFAULT 'x-org-id',
        enabled INTEGER NOT NULL DEFAULT 1,
        rpm_limit INTEGER NOT NULL DEFAULT 30,
        daily_limit INTEGER NOT NULL DEFAULT 1000,
        notes TEXT DEFAULT '',
        domain TEXT DEFAULT 'rohan.run.place',
        is_free INTEGER NOT NULL DEFAULT 1,
        billing_mode TEXT DEFAULT 'free',
        updated_at REAL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS tiers (
        id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        description TEXT DEFAULT '',
        sort_order INTEGER NOT NULL DEFAULT 50
    );
    CREATE TABLE IF NOT EXISTS models (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        provider_id TEXT NOT NULL,
        model_id TEXT NOT NULL,
        tier TEXT NOT NULL,
        priority INTEGER NOT NULL DEFAULT 50,
        enabled INTEGER NOT NULL DEFAULT 1,
        is_free INTEGER NOT NULL DEFAULT 1,
        notes TEXT DEFAULT '',
        cooldown_until REAL NOT NULL DEFAULT 0,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        last_status INTEGER,
        last_error TEXT DEFAULT '',
        last_latency_ms INTEGER,
        last_checked_at REAL DEFAULT 0,
        cost_input REAL DEFAULT 0,
        cost_output REAL DEFAULT 0,
        UNIQUE(provider_id, model_id, tier)
    );
    CREATE TABLE IF NOT EXISTS api_keys (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        owner TEXT NOT NULL,
        role TEXT NOT NULL DEFAULT 'user',
        token TEXT UNIQUE NOT NULL,
        enabled INTEGER NOT NULL DEFAULT 1,
        rpm_limit INTEGER NOT NULL DEFAULT 60,
        created_at REAL NOT NULL,
        last_used_at REAL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS request_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts REAL NOT NULL,
        key_id TEXT,
        caller_name TEXT,
        requested_model TEXT NOT NULL,
        provider_id TEXT,
        upstream_model TEXT,
        status_code INTEGER NOT NULL,
        latency_ms INTEGER NOT NULL,
        prompt_tokens INTEGER DEFAULT 0,
        completion_tokens INTEGER DEFAULT 0,
        total_tokens INTEGER DEFAULT 0,
        fallback_count INTEGER DEFAULT 0,
        error_detail TEXT DEFAULT '',
        request_id TEXT DEFAULT '',
        client_ip TEXT DEFAULT '',
        is_stream INTEGER DEFAULT 0,
        attempt_index INTEGER DEFAULT 0
    );
    CREATE INDEX IF NOT EXISTS idx_logs_ts ON request_logs(ts DESC);
    CREATE INDEX IF NOT EXISTS idx_logs_caller ON request_logs(caller_name, ts DESC);
    CREATE TABLE IF NOT EXISTS settings (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    """)
    for tid, label, desc, order in [
        ("firm/auto", "Firm Auto", "Balanced free-tier pool across all providers", 10),
        ("firm/coding", "Firm Coding", "Code generation & tool calling pool", 20),
        ("firm/fast", "Firm Fast", "Low-latency inference pool", 30),
        ("firm/reasoning", "Firm Reasoning", "Deep reasoning & complex synthesis pool", 40),
        ("firm/vision", "Firm Vision", "Multimodal & image understanding pool", 50),
        ("firm/paid", "Firm Paid", "Pay-as-you-go & subscription models (off by default)", 90),
    ]:
        conn.execute("INSERT OR IGNORE INTO tiers (id, label, description, sort_order) VALUES (?,?,?,?)", (tid, label, desc, order))

    if not conn.execute("SELECT value FROM settings WHERE key='sync_secret'").fetchone():
        conn.execute("INSERT INTO settings (key, value) VALUES ('sync_secret', ?)", (secrets.token_hex(24),))
    cols = [r[1] for r in conn.execute("PRAGMA table_info(providers)").fetchall()]
    if "domain" not in cols:
        conn.execute("ALTER TABLE providers ADD COLUMN domain TEXT DEFAULT 'rohan.run.place'")
    if "updated_at" not in cols:
        conn.execute("ALTER TABLE providers ADD COLUMN updated_at REAL DEFAULT 0")
    if "is_free" not in cols:
        conn.execute("ALTER TABLE providers ADD COLUMN is_free INTEGER NOT NULL DEFAULT 1")
    if "billing_mode" not in cols:
        conn.execute("ALTER TABLE providers ADD COLUMN billing_mode TEXT DEFAULT 'free'")
    mcols = [r[1] for r in conn.execute("PRAGMA table_info(models)").fetchall()]
    if "cost_input" not in mcols:
        conn.execute("ALTER TABLE models ADD COLUMN cost_input REAL DEFAULT 0")
    if "cost_output" not in mcols:
        conn.execute("ALTER TABLE models ADD COLUMN cost_output REAL DEFAULT 0")
    lcols = [r[1] for r in conn.execute("PRAGMA table_info(request_logs)").fetchall()]
    for col_name, col_def in (
        ("request_id", "TEXT DEFAULT ''"),
        ("client_ip", "TEXT DEFAULT ''"),
        ("is_stream", "INTEGER DEFAULT 0"),
        ("attempt_index", "INTEGER DEFAULT 0"),
    ):
        if col_name not in lcols:
            conn.execute(f"ALTER TABLE request_logs ADD COLUMN {col_name} {col_def}")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_logs_reqid ON request_logs(request_id)")
    for prow in conn.execute("SELECT id, domain, base_url FROM providers").fetchall():
        inferred = infer_provider_domain(prow["id"], prow["domain"] or "", prow["base_url"] or "")
        if inferred != (prow["domain"] or ""):
            conn.execute("UPDATE providers SET domain=? WHERE id=?", (inferred, prow["id"]))
    conn.commit()
    conn.close()


_rr_counter = 0
_rpm_buckets: Dict[str, List[float]] = {}
_http: Optional[httpx.AsyncClient] = None
_probe_task: Optional[asyncio.Task] = None


def verify_sync_secret(secret: Optional[str]) -> None:
    conn = db()
    row = conn.execute("SELECT value FROM settings WHERE key='sync_secret'").fetchone()
    conn.close()
    if not row or secret != row["value"]:
        raise HTTPException(status_code=403, detail="Forbidden")


def get_auth_creds() -> Tuple[str, str]:
    conn = db()
    rows = dict(conn.execute("SELECT key, value FROM settings WHERE key IN ('console_access', 'console_org_id')").fetchall())
    conn.close()
    return rows.get("console_access", ""), rows.get("console_org_id", "")


def check_rpm(key_id: str, limit: int) -> bool:
    now = time.time()
    bucket = [t for t in _rpm_buckets.get(key_id, []) if now - t < 60.0]
    if len(bucket) >= limit:
        _rpm_buckets[key_id] = bucket
        return False
    bucket.append(now)
    _rpm_buckets[key_id] = bucket
    return True


def cooldown_seconds_for(status_code: int, failures: int, provider_id: str = "") -> int:
    if status_code == 402:
        return 1800
    if status_code in (404, 410):
        return 3600
    if status_code == 429:
        if provider_id == "console-z-ai":
            return 30  # Z.AI free tier enforces per-second concurrency; recover quickly
        return min(600, 60 * (2 ** min(failures, 3)))
    if status_code in (401, 403):
        return 300
    return min(300, 30 * (2 ** min(failures, 3)))


def pick_candidates(requested_model: str) -> List[Dict[str, Any]]:
    global _rr_counter
    now = time.time()
    conn = db()
    if requested_model.startswith("firm/"):
        free_guard = "" if requested_model == "firm/paid" else "AND m.is_free = 1"
        rows = conn.execute(f"""
            SELECT m.*, p.base_url, p.auth_header, p.enabled AS prov_enabled
            FROM models m
            JOIN providers p ON p.id = m.provider_id
            WHERE m.tier = ? AND m.enabled = 1 AND p.enabled = 1 {free_guard} AND m.cooldown_until <= ?
            ORDER BY m.priority ASC, m.consecutive_failures ASC, COALESCE(m.last_latency_ms, 9999) ASC
        """, (requested_model, now)).fetchall()
        if not rows:
            rows = conn.execute(f"""
                SELECT m.*, p.base_url, p.auth_header, p.enabled AS prov_enabled
                FROM models m
                JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = ? AND m.enabled = 1 AND p.enabled = 1 {free_guard}
                ORDER BY m.cooldown_until ASC, m.priority ASC
            """, (requested_model,)).fetchall()
    else:
        if "/" in requested_model:
            prov, mod = requested_model.split("/", 1)
            direct = conn.execute("""
                SELECT m.*, p.base_url, p.auth_header, p.enabled AS prov_enabled
                FROM models m JOIN providers p ON p.id = m.provider_id
                WHERE m.provider_id = ? AND m.model_id = ? AND p.enabled = 1
                LIMIT 1
            """, (prov, mod)).fetchall()
            if not direct:
                prow = conn.execute("SELECT * FROM providers WHERE id=? AND enabled=1", (prov,)).fetchone()
                if prow:
                    direct = [{
                        "id": None, "provider_id": prov, "model_id": mod, "tier": "direct",
                        "priority": 1, "base_url": prow["base_url"], "auth_header": prow["auth_header"],
                    }]
            fallbacks = conn.execute("""
                SELECT m.*, p.base_url, p.auth_header, p.enabled AS prov_enabled
                FROM models m JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = 'firm/fast' AND m.enabled = 1 AND p.enabled = 1 AND m.cooldown_until <= ?
                ORDER BY m.priority ASC
            """, (now,)).fetchall()
            rows = list(direct) + list(fallbacks)
        else:
            rows = conn.execute("""
                SELECT m.*, p.base_url, p.auth_header, p.enabled AS prov_enabled
                FROM models m JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = 'firm/auto' AND m.enabled = 1 AND p.enabled = 1
                ORDER BY m.priority ASC
            """).fetchall()
    conn.close()

    _rr_counter += 1
    result = [dict(r) for r in rows]
    i = 0
    while i < len(result):
        j = i + 1
        while j < len(result) and result[j].get("priority") == result[i].get("priority"):
            j += 1
        if j - i > 1:
            shift = _rr_counter % (j - i)
            result[i:j] = result[i + shift:j] + result[i:i + shift]
        i = j
    return result


def record_outcome(
    row_id: Optional[int],
    provider_id: str,
    model_id: str,
    key_id: Optional[str],
    caller_name: str,
    requested_model: str,
    status_code: int,
    latency_ms: int,
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    total_tokens: int = 0,
    fallback_count: int = 0,
    error_detail: str = "",
    request_id: str = "",
    client_ip: str = "",
    is_stream: int = 0,
    attempt_index: int = 0,
) -> None:
    now = time.time()
    conn = db()
    conn.execute("""
        INSERT INTO request_logs
        (ts, key_id, caller_name, requested_model, provider_id, upstream_model, status_code, latency_ms,
         prompt_tokens, completion_tokens, total_tokens, fallback_count, error_detail,
         request_id, client_ip, is_stream, attempt_index)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    """, (
        now, key_id, caller_name, requested_model, provider_id, model_id, status_code, latency_ms,
        prompt_tokens, completion_tokens, total_tokens, fallback_count, error_detail[:500],
        request_id, client_ip, is_stream, attempt_index
    ))
    if 200 <= status_code < 300:
        conn.execute("""
            UPDATE models
            SET cooldown_until=0, consecutive_failures=0, last_status=?, last_error='',
                last_latency_ms=?, last_checked_at=?
            WHERE provider_id=? AND model_id=?
        """, (status_code, latency_ms, now, provider_id, model_id))
    else:
        cur = conn.execute("SELECT COALESCE(MAX(consecutive_failures), 0) FROM models WHERE provider_id=? AND model_id=?", (provider_id, model_id)).fetchone()[0]
        cd = 0 if status_code == 400 else cooldown_seconds_for(status_code, cur, provider_id)
        conn.execute("""
            UPDATE models
            SET cooldown_until=CASE WHEN ?>0 THEN ? ELSE cooldown_until END,
                consecutive_failures=CASE WHEN ?=400 THEN consecutive_failures ELSE consecutive_failures+1 END,
                last_status=?, last_error=?, last_latency_ms=?, last_checked_at=?
            WHERE provider_id=? AND model_id=?
        """, (cd, now + cd, status_code, status_code, error_detail[:500], latency_ms, now, provider_id, model_id))
    conn.commit()
    conn.close()


async def probe_single(provider_id: str, model_id: str) -> Dict[str, Any]:
    assert _http is not None
    access, org_id = get_auth_creds()
    if not access or not org_id:
        return {"provider_id": provider_id, "model_id": model_id, "status": 503, "error": "Console auth not synced"}
    conn = db()
    prow = conn.execute("SELECT * FROM providers WHERE id=?", (provider_id,)).fetchone()
    conn.close()
    if not prow:
        return {"provider_id": provider_id, "model_id": model_id, "status": 404, "error": "Unknown provider"}
    url = prow["base_url"].rstrip("/") + "/chat/completions"
    hdrs = {
        "Authorization": f"Bearer {access}",
        prow["auth_header"]: org_id,
        "Content-Type": "application/json",
        "User-Agent": "opencode/2.2.5",
    }
    t0 = time.monotonic()
    try:
        resp = await _http.post(
            url,
            headers=hdrs,
            json={"model": model_id, "messages": [{"role": "user", "content": "OK"}], "max_tokens": 4},
            timeout=15.0,
        )
        lat = int((time.monotonic() - t0) * 1000)
        if resp.status_code == 200:
            record_outcome(None, provider_id, model_id, "probe", "health-prober", f"probe:{provider_id}/{model_id}", 200, lat)
            return {"provider_id": provider_id, "model_id": model_id, "status": 200, "latency_ms": lat}
        err = resp.text[:300]
        record_outcome(None, provider_id, model_id, "probe", "health-prober", f"probe:{provider_id}/{model_id}", resp.status_code, lat, error_detail=err)
        return {"provider_id": provider_id, "model_id": model_id, "status": resp.status_code, "latency_ms": lat, "error": err}
    except Exception as exc:
        lat = int((time.monotonic() - t0) * 1000)
        record_outcome(None, provider_id, model_id, "probe", "health-prober", f"probe:{provider_id}/{model_id}", 504, lat, error_detail=str(exc))
        return {"provider_id": provider_id, "model_id": model_id, "status": 504, "latency_ms": lat, "error": str(exc)}


async def probe_loop() -> None:
    await asyncio.sleep(10)
    while True:
        try:
            conn = db()
            pairs = conn.execute("""
                SELECT DISTINCT m.provider_id, m.model_id
                FROM models m JOIN providers p ON p.id=m.provider_id
                WHERE m.enabled=1 AND p.enabled=1
                ORDER BY m.provider_id, m.priority
            """).fetchall()
            conn.close()
            for r in pairs:
                await probe_single(r["provider_id"], r["model_id"])
                await asyncio.sleep(2.5)  # Gentle spacing avoids triggering per-second concurrency 429s
        except Exception:
            pass
        await asyncio.sleep(PROBE_INTERVAL_SEC)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _http, _probe_task
    init_db()
    _http = httpx.AsyncClient(timeout=httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=10.0))
    _probe_task = asyncio.create_task(probe_loop()) if PROBE_INTERVAL_SEC > 0 else None
    try:
        yield
    finally:
        if _probe_task:
            _probe_task.cancel()
        if _http:
            await _http.aclose()


app = FastAPI(title="Firm AI Gateway", lifespan=lifespan)


def authenticate_v1(authorization: Optional[str], remote_user: Optional[str]) -> Tuple[str, str, int]:
    if authorization and authorization.lower().startswith("bearer "):
        tok = authorization.split(" ", 1)[1].strip()
        conn = db()
        row = conn.execute("SELECT id, name, owner, rpm_limit, enabled FROM api_keys WHERE token=?", (tok,)).fetchone()
        if row:
            if not row["enabled"]:
                conn.close()
                raise HTTPException(status_code=403, detail="API key disabled")
            conn.execute("UPDATE api_keys SET last_used_at=? WHERE id=?", (time.time(), row["id"]))
            conn.commit()
            conn.close()
            return row["id"], row["owner"], row["rpm_limit"]
        conn.close()
        raise HTTPException(status_code=401, detail="Invalid virtual API key")
    if remote_user:
        return f"sso-{remote_user}", remote_user, 120
    raise HTTPException(status_code=401, detail="Missing Authorization Bearer token")


@app.get("/health")
async def health():
    access, org_id = get_auth_creds()
    conn = db()
    now = time.time()
    healthy = conn.execute("SELECT COUNT(DISTINCT m.provider_id || '/' || m.model_id) FROM models m JOIN providers p ON p.id=m.provider_id WHERE m.enabled=1 AND p.enabled=1 AND m.cooldown_until <= ?", (now,)).fetchone()[0]
    total = conn.execute("SELECT COUNT(DISTINCT m.provider_id || '/' || m.model_id) FROM models m JOIN providers p ON p.id=m.provider_id WHERE m.enabled=1 AND p.enabled=1").fetchone()[0]
    conn.close()
    return {
        "status": "ok" if access and org_id else "degraded",
        "auth_synced": bool(access and org_id),
        "healthy_models": healthy,
        "total_models": total,
    }


@app.post("/internal/sync-auth")
async def sync_auth(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json()
    conn = db()
    for k in ("console_access", "console_org_id", "console_expires"):
        if k in body and body[k] is not None:
            conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (k, str(body[k])))
    conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('console_synced_at', ?)", (str(time.time()),))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/internal/sync-catalog")
async def sync_catalog(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json()
    now = time.time()
    conn = db()
    prov_count = 0
    mod_count = 0
    for p in body.get("providers", []):
        conn.execute("""
            INSERT INTO providers (id, name, base_url, auth_header, enabled, rpm_limit, daily_limit, notes, domain, is_free, billing_mode, updated_at)
            VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET
                name=excluded.name,
                base_url=excluded.base_url,
                auth_header=excluded.auth_header,
                domain=excluded.domain,
                is_free=excluded.is_free,
                billing_mode=excluded.billing_mode,
                notes=CASE WHEN excluded.notes != '' THEN excluded.notes ELSE providers.notes END,
                updated_at=excluded.updated_at
        """, (
            p["id"], p["name"], p["base_url"], p.get("auth_header", "x-org-id"),
            int(p.get("enabled", 1)),
            int(p.get("rpm_limit", 30)), int(p.get("daily_limit", 1000)),
            p.get("notes", ""), infer_provider_domain(p["id"], p.get("domain", ""), p["base_url"]),
            int(p.get("is_free", 1)), p.get("billing_mode", "free"), now,
        ))
        prov_count += 1
    for m in body.get("models", []):
        conn.execute("""
            INSERT INTO models (provider_id, model_id, tier, priority, enabled, is_free, notes, cost_input, cost_output)
            VALUES (?,?,?,?,?,?,?,?,?)
            ON CONFLICT(provider_id, model_id, tier) DO UPDATE SET
                is_free=excluded.is_free,
                cost_input=excluded.cost_input,
                cost_output=excluded.cost_output,
                notes=CASE WHEN models.notes='' THEN excluded.notes ELSE models.notes END
        """, (
            m["provider_id"], m["model_id"], m["tier"],
            int(m.get("priority", 50)), int(m.get("enabled", 1)),
            int(m.get("is_free", 1)), m.get("notes", ""),
            float(m.get("cost_input") or 0), float(m.get("cost_output") or 0),
        ))
        mod_count += 1
    conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('catalog_synced_at', ?)", (str(now),))
    conn.commit()
    conn.close()
    return {"ok": True, "providers": prov_count, "models": mod_count}




@app.post("/internal/archive-export")
async def internal_archive_export(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json() if (await request.body()) else {}
    older_than_days = int(body.get("older_than_days", 30))
    snapshot_if_empty = bool(body.get("snapshot_if_empty", False))
    cutoff_ts = time.time() - (older_than_days * 86400) if older_than_days > 0 else time.time() + 1

    conn = db()
    cold_rows = [dict(r) for r in conn.execute(
        "SELECT * FROM request_logs WHERE ts < ? ORDER BY id ASC", (cutoff_ts,)
    ).fetchall()]
    mode = "cold"
    max_prunable_id = max((r["id"] for r in cold_rows), default=0)
    export_rows = cold_rows

    if not cold_rows and snapshot_if_empty:
        mode = "snapshot"
        max_prunable_id = 0
        export_rows = [dict(r) for r in conn.execute("SELECT * FROM request_logs ORDER BY id ASC").fetchall()]

    import csv
    import io
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow([
        "id", "timestamp_iso", "request_id", "caller_name", "client_ip",
        "requested_model", "provider_id", "upstream_model", "attempt_index",
        "fallback_count", "is_stream", "status_code", "latency_ms",
        "prompt_tokens", "completion_tokens", "total_tokens", "error_detail"
    ])
    jsonl_lines = []
    model_agg: Dict[str, Dict[str, Any]] = {}
    for ev in export_rows:
        iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ev["ts"]))
        ev_copy = dict(ev)
        ev_copy["timestamp_iso"] = iso
        jsonl_lines.append(json.dumps(ev_copy, separators=(",", ":")))
        w.writerow([
            ev["id"], iso, ev.get("request_id") or "", ev.get("caller_name") or "",
            ev.get("client_ip") or "", ev.get("requested_model") or "",
            ev.get("provider_id") or "", ev.get("upstream_model") or "",
            ev.get("attempt_index") or 0, ev.get("fallback_count") or 0,
            ev.get("is_stream") or 0, ev.get("status_code") or 0,
            ev.get("latency_ms") or 0, ev.get("prompt_tokens") or 0,
            ev.get("completion_tokens") or 0, ev.get("total_tokens") or 0,
            ev.get("error_detail") or "",
        ])
        mk = f"{ev.get('provider_id')}/{ev.get('upstream_model')}"
        agg = model_agg.setdefault(mk, {"requests": 0, "ok": 0, "err": 0, "tokens": 0})
        agg["requests"] += 1
        if 200 <= int(ev.get("status_code") or 0) < 300:
            agg["ok"] += 1
        else:
            agg["err"] += 1
        agg["tokens"] += int(ev.get("total_tokens") or 0)

    db_size = os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0
    total_rows = conn.execute("SELECT COUNT(*) FROM request_logs").fetchone()[0]
    conn.close()
    return {
        "ok": True,
        "mode": mode,
        "older_than_days": older_than_days,
        "cutoff_ts": cutoff_ts,
        "exported_count": len(export_rows),
        "prunable_count": len(cold_rows),
        "max_prunable_id": max_prunable_id,
        "total_db_rows_before": total_rows,
        "db_size_bytes": db_size,
        "summary": {
            "mode": mode,
            "exported_count": len(export_rows),
            "prunable_count": len(cold_rows),
            "min_ts": min((r["ts"] for r in export_rows), default=None),
            "max_ts": max((r["ts"] for r in export_rows), default=None),
            "by_model": model_agg,
        },
        "events_csv": buf.getvalue(),
        "events_jsonl": "\n".join(jsonl_lines) + ("\n" if jsonl_lines else ""),
    }


@app.post("/internal/archive-prune")
async def internal_archive_prune(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json()
    max_id = int(body.get("max_id") or 0)
    cutoff_ts = float(body.get("cutoff_ts") or 0)
    if max_id <= 0 or cutoff_ts <= 0:
        return {"ok": True, "deleted": 0, "db_size_bytes": os.path.getsize(DB_PATH)}
    conn = db()
    cur = conn.execute("DELETE FROM request_logs WHERE id <= ? AND ts < ?", (max_id, cutoff_ts))
    deleted = cur.rowcount
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    if deleted > 0:
        conn.execute("VACUUM")
    remaining = conn.execute("SELECT COUNT(*) FROM request_logs").fetchone()[0]
    conn.close()
    return {
        "ok": True,
        "deleted": deleted,
        "remaining_rows": remaining,
        "db_size_bytes": os.path.getsize(DB_PATH) if os.path.exists(DB_PATH) else 0,
    }


@app.post("/internal/sync-identities")
async def sync_identities(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json()
    now = time.time()
    conn = db()
    synced = 0
    for ident in body.get("identities", []):
        kid = ident["id"]
        row = conn.execute("SELECT id FROM api_keys WHERE id=?", (kid,)).fetchone()
        if not row and ident.get("owner"):
            row = conn.execute("SELECT id FROM api_keys WHERE owner=? AND role=?", (ident["owner"], ident.get("role", "user"))).fetchone()
            if row:
                kid = row["id"]
        if not row:
            tok = "sk-firm-" + secrets.token_hex(18)
            conn.execute(
                "INSERT INTO api_keys (id, name, owner, role, token, enabled, rpm_limit, created_at) VALUES (?,?,?,?,?,1,?,?)",
                (kid, ident["name"], ident["owner"], ident.get("role", "user"), tok, int(ident.get("rpm_limit", 60)), now),
            )
        else:
            conn.execute(
                "UPDATE api_keys SET name=?, owner=?, role=? WHERE id=?",
                (ident["name"], ident["owner"], ident.get("role", "user"), kid),
            )
        synced += 1
    conn.commit()
    conn.close()
    return {"ok": True, "synced": synced}




@app.get("/v1")
@app.get("/api/guide")
async def api_guide():
    return {
        "service": "Firm AI Gateway",
        "purpose": "OpenAI-compatible firm-wide LLM router with automatic free-tier failover and per-caller audit logging.",
        "endpoints": {
            "public_base_url": "https://ai.rohan.run.place/v1",
            "internal_tailscale_url": "http://100.100.224.19:4000/v1",
            "health": "https://ai.rohan.run.place/health",
            "chat_completions": "https://ai.rohan.run.place/v1/chat/completions",
            "models": "https://ai.rohan.run.place/v1/models",
            "audit_json": "https://ai.rohan.run.place/api/audit?hours=24&include_probes=0",
            "audit_csv": "https://ai.rohan.run.place/api/audit?hours=24&include_probes=0&format=csv",
            "portal_ui": "https://ai.rohan.run.place/",
        },
        "auth": {
            "header": "Authorization: Bearer <YOUR_FIRM_VIRTUAL_KEY>",
            "notes": "No Authelia cookie needed for /v1/* or /health. Use your sk-firm-* virtual key from Virtual Keys & Setup on https://ai.rohan.run.place/.",
        },
        "recommended_models": {
            "firm/fast": "Low-latency general inference & chat ($0 free pool)",
            "firm/coding": "Code generation, refactoring & tool calling ($0 free pool)",
            "firm/reasoning": "Deep reasoning & architecture synthesis ($0 free pool)",
            "firm/vision": "Image & multimodal understanding ($0 free pool)",
            "firm/auto": "Balanced firm-wide default ($0 free pool)",
        },
        "response_audit_headers": [
            "X-Firm-Request-Id",
            "X-Firm-Provider",
            "X-Firm-Model",
            "X-Firm-Fallbacks",
        ],
        "curl_example": "curl -sS https://ai.rohan.run.place/v1/chat/completions -H \"Content-Type: application/json\" -H \"Authorization: Bearer sk-firm-YOUR_KEY\" -d '{\"model\":\"firm/fast\",\"messages\":[{\"role\":\"user\",\"content\":\"Reply with OK\"}],\"max_tokens\":128}'",
    }


@app.get("/v1/models")
async def list_v1_models(authorization: Optional[str] = Header(None), remote_user: Optional[str] = Header(None)):
    authenticate_v1(authorization, remote_user)
    conn = db()
    tiers = [r["id"] for r in conn.execute("SELECT id FROM tiers ORDER BY sort_order, id").fetchall()]
    rows = conn.execute("SELECT DISTINCT provider_id || '/' || model_id AS mid FROM models WHERE enabled=1 ORDER BY mid").fetchall()
    conn.close()
    data = [{"id": t, "object": "model", "owned_by": "firm-ai-gateway"} for t in tiers]
    data.extend([{"id": r["mid"], "object": "model", "owned_by": "opencode-console"} for r in rows])
    return {"object": "list", "data": data}


@app.post("/v1/chat/completions")
async def chat_completions(
    request: Request,
    authorization: Optional[str] = Header(None),
    remote_user: Optional[str] = Header(None),
):
    assert _http is not None
    key_id, caller, rpm_limit = authenticate_v1(authorization, remote_user)
    if not check_rpm(key_id, rpm_limit):
        raise HTTPException(status_code=429, detail="Virtual key RPM limit exceeded")

    payload = await request.json()
    requested_model = payload.get("model") or "firm/auto"
    is_stream = bool(payload.get("stream"))
    req_id = "req-" + secrets.token_hex(6)
    client_ip = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
    access, org_id = get_auth_creds()
    if not access or not org_id:
        raise HTTPException(status_code=503, detail="OpenCode Console auth not synced yet")

    candidates = pick_candidates(requested_model)
    if not candidates:
        raise HTTPException(status_code=503, detail=f"No enabled providers/models for {requested_model}")

    errors = []
    for idx, cand in enumerate(candidates):
        prov = cand["provider_id"]
        mod = cand["model_id"]
        url = cand["base_url"].rstrip("/") + "/chat/completions"
        hdrs = {
            "Authorization": f"Bearer {access}",
            cand["auth_header"]: org_id,
            "Content-Type": "application/json",
            "User-Agent": "opencode/2.2.5",
        }
        up_payload = dict(payload)
        up_payload["model"] = mod
        if prov == "console-groq":
            for tk in ("max_tokens", "max_completion_tokens"):
                if isinstance(up_payload.get(tk), int) and up_payload[tk] > 16384:
                    up_payload[tk] = 16384
        t0 = time.monotonic()

        if not is_stream:
            try:
                resp = await _http.post(url, headers=hdrs, json=up_payload)
                if resp.status_code == 400 and ("max_completion_tokens" in resp.text or "max_tokens" in resp.text):
                    for tk in ("max_tokens", "max_completion_tokens"):
                        if isinstance(up_payload.get(tk), int) and up_payload[tk] > 8192:
                            up_payload[tk] = 8192
                    resp = await _http.post(url, headers=hdrs, json=up_payload)
                lat = int((time.monotonic() - t0) * 1000)
                if resp.status_code == 200:
                    data = resp.json()
                    usage = data.get("usage") or {}
                    record_outcome(
                        cand.get("id"), prov, mod, key_id, caller, requested_model,
                        200, lat,
                        usage.get("prompt_tokens", 0),
                        usage.get("completion_tokens", 0),
                        usage.get("total_tokens", 0),
                        fallback_count=idx,
                        request_id=req_id,
                        client_ip=client_ip,
                        is_stream=0,
                        attempt_index=idx,
                    )
                    data["x_firm_gateway"] = {
                        "request_id": req_id,
                        "provider": prov,
                        "model": mod,
                        "fallbacks": idx,
                        "latency_ms": lat,
                    }
                    return JSONResponse(
                        content=data,
                        headers={
                            "X-Firm-Request-Id": req_id,
                            "X-Firm-Provider": prov,
                            "X-Firm-Model": mod,
                            "X-Firm-Fallbacks": str(idx),
                        },
                    )
                err_txt = resp.text[:350]
                record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    resp.status_code, lat, fallback_count=idx, error_detail=err_txt,
                    request_id=req_id, client_ip=client_ip, is_stream=0, attempt_index=idx,
                )
                errors.append(f"{prov}/{mod}: HTTP {resp.status_code}")
            except Exception as exc:
                lat = int((time.monotonic() - t0) * 1000)
                record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    504, lat, fallback_count=idx, error_detail=str(exc),
                    request_id=req_id, client_ip=client_ip, is_stream=0, attempt_index=idx,
                )
                errors.append(f"{prov}/{mod}: {exc}")
        else:
            try:
                req = _http.build_request("POST", url, headers=hdrs, json=up_payload)
                resp = await _http.send(req, stream=True)
                lat = int((time.monotonic() - t0) * 1000)
                if resp.status_code == 200:
                    async def iter_sse():
                        pt, ct, tt = 0, 0, 0
                        buf = ""
                        def _sanitize_sse_line(raw_line: str) -> bytes:
                            nonlocal pt, ct, tt
                            stripped = raw_line.strip()
                            if not stripped.startswith("data:"):
                                return (raw_line + "\n").encode("utf-8")
                            payload_s = stripped[5:].strip()
                            if not payload_s or payload_s == "[DONE]":
                                return (raw_line + "\n").encode("utf-8")
                            try:
                                obj = json.loads(payload_s)
                            except Exception:
                                return (raw_line + "\n").encode("utf-8")
                            u = obj.get("usage") or {}
                            if isinstance(u, dict) and u:
                                pt = int(u.get("prompt_tokens") or pt)
                                ct = int(u.get("completion_tokens") or ct)
                                tt = int(u.get("total_tokens") or tt)
                            if isinstance(obj.get("choices"), list):
                                for ch in obj["choices"]:
                                    if isinstance(ch, dict) and isinstance(ch.get("delta"), dict):
                                        d = ch["delta"]
                                        if "content" in d and d["content"] is not None and not isinstance(d["content"], str):
                                            d["content"] = "" if (d["content"] == 0 or isinstance(d["content"], bool)) else str(d["content"])
                            return ("data: " + json.dumps(obj, separators=(",", ":")) + "\n").encode("utf-8")

                        try:
                            async for chunk in resp.aiter_bytes():
                                buf += chunk.decode("utf-8", "ignore")
                                while "\n" in buf:
                                    line, buf = buf.split("\n", 1)
                                    yield _sanitize_sse_line(line)
                            if buf:
                                yield _sanitize_sse_line(buf)
                            record_outcome(
                                cand.get("id"), prov, mod, key_id, caller, requested_model,
                                200, int((time.monotonic() - t0) * 1000),
                                prompt_tokens=pt, completion_tokens=ct, total_tokens=tt,
                                fallback_count=idx,
                                request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                            )
                        finally:
                            await resp.aclose()
                    return StreamingResponse(
                        iter_sse(),
                        media_type="text/event-stream",
                        headers={
                            "X-Firm-Request-Id": req_id,
                            "X-Firm-Provider": prov,
                            "X-Firm-Model": mod,
                            "X-Firm-Fallbacks": str(idx),
                        },
                    )
                body = await resp.aread()
                await resp.aclose()
                err_txt = body.decode("utf-8", "ignore")[:350]
                record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    resp.status_code, lat, fallback_count=idx, error_detail=err_txt,
                    request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                )
                errors.append(f"{prov}/{mod}: HTTP {resp.status_code}")
            except Exception as exc:
                lat = int((time.monotonic() - t0) * 1000)
                record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    504, lat, fallback_count=idx, error_detail=str(exc),
                    request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                )
                errors.append(f"{prov}/{mod}: {exc}")

    raise HTTPException(status_code=502, detail={"message": "All upstream free models failed", "attempts": errors})


@app.get("/api/overview")
async def api_overview(remote_user: Optional[str] = Header(None)):
    conn = db()
    now = time.time()
    since_24h = now - 86400
    stats = conn.execute("""
        SELECT
            COUNT(*) AS total,
            SUM(CASE WHEN status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok,
            SUM(CASE WHEN status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS err,
            SUM(CASE WHEN status_code BETWEEN 200 AND 299 AND fallback_count > 0 THEN 1 ELSE 0 END) AS saved_by_fallback,
            COALESCE(ROUND(AVG(CASE WHEN status_code BETWEEN 200 AND 299 THEN latency_ms END)), 0) AS avg_latency_ms,
            COALESCE(SUM(total_tokens), 0) AS total_tokens
        FROM request_logs WHERE ts >= ?
    """, (since_24h,)).fetchone()
    by_caller = [dict(r) for r in conn.execute("""
        SELECT k.name AS caller, k.owner, k.role, k.rpm_limit, k.enabled,
               COUNT(l.id) AS requests,
               SUM(CASE WHEN l.status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok,
               SUM(CASE WHEN l.status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS errors,
               COALESCE(SUM(l.total_tokens), 0) AS tokens
        FROM api_keys k
        LEFT JOIN request_logs l ON l.key_id = k.id AND l.ts >= ?
        GROUP BY k.id ORDER BY requests DESC, k.role, k.name
    """, (since_24h,)).fetchall()]
    probe_stats = dict(conn.execute("""
        SELECT COUNT(*) AS requests,
               SUM(CASE WHEN status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok,
               SUM(CASE WHEN status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS errors
        FROM request_logs WHERE key_id = 'probe' AND ts >= ?
    """, (since_24h,)).fetchone())
    by_provider = [dict(r) for r in conn.execute("""
        SELECT p.id, p.name, p.enabled, p.rpm_limit, p.daily_limit, p.notes, p.domain,
               p.is_free, p.billing_mode,
               COUNT(DISTINCT m.model_id) AS model_count,
               SUM(CASE WHEN m.cooldown_until <= ? AND m.enabled=1 THEN 1 ELSE 0 END) AS ready_routes,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=p.id AND l.ts >= ?) AS req_24h,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=p.id AND l.ts >= ? AND l.status_code >= 400) AS err_24h
        FROM providers p
        LEFT JOIN models m ON m.provider_id = p.id
        GROUP BY p.id ORDER BY p.id
    """, (now, since_24h, since_24h)).fetchall()]
    tiers = [dict(r) for r in conn.execute("SELECT * FROM tiers ORDER BY sort_order, id").fetchall()]
    synced_at = conn.execute("SELECT value FROM settings WHERE key='console_synced_at'").fetchone()
    cat_synced = conn.execute("SELECT value FROM settings WHERE key='catalog_synced_at'").fetchone()
    conn.close()
    return {
        "user": remote_user or "rohan",
        "now": now,
        "synced_at": float(synced_at["value"]) if synced_at else 0,
        "catalog_synced_at": float(cat_synced["value"]) if cat_synced else 0,
        "stats_24h": dict(stats),
        "probe_stats": probe_stats,
        "by_caller": by_caller,
        "by_provider": by_provider,
        "tiers": tiers,
    }


@app.get("/api/models")
async def api_models():
    conn = db()
    since_24h = time.time() - 86400
    rows = [dict(r) for r in conn.execute("""
        SELECT m.*, p.name AS provider_name, p.enabled AS provider_enabled,
               p.is_free AS provider_is_free, p.billing_mode AS provider_billing_mode,
               p.base_url, p.rpm_limit AS provider_rpm, p.daily_limit AS provider_daily,
               p.notes AS provider_notes, p.domain AS provider_domain,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=m.provider_id AND l.upstream_model=m.model_id AND l.ts >= ?) AS req_24h,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=m.provider_id AND l.upstream_model=m.model_id AND l.ts >= ? AND l.status_code >= 400) AS err_24h,
               (SELECT COALESCE(SUM(l.total_tokens), 0) FROM request_logs l WHERE l.provider_id=m.provider_id AND l.upstream_model=m.model_id AND l.ts >= ?) AS tokens_24h
        FROM models m JOIN providers p ON p.id=m.provider_id
        ORDER BY m.tier, m.priority, m.provider_id, m.model_id
    """, (since_24h, since_24h, since_24h)).fetchall()]
    tiers = [dict(r) for r in conn.execute("SELECT * FROM tiers ORDER BY sort_order, id").fetchall()]
    conn.close()
    return {"models": rows, "tiers": tiers, "now": time.time()}


@app.post("/api/models")
async def api_add_model_route(request: Request):
    b = await request.json()
    prov = (b.get("provider_id") or "").strip()
    mod = (b.get("model_id") or "").strip()
    tier = (b.get("tier") or "firm/auto").strip()
    prio = int(b.get("priority") or 50)
    notes = (b.get("notes") or "").strip()
    if not prov or not mod or not tier:
        raise HTTPException(status_code=400, detail="provider_id, model_id, and tier required")
    conn = db()
    conn.execute("INSERT OR IGNORE INTO tiers (id, label) VALUES (?, ?)", (tier, tier))
    conn.execute(
        "INSERT OR REPLACE INTO models (provider_id, model_id, tier, priority, enabled, is_free, notes) VALUES (?,?,?,?,1,1,?)",
        (prov, mod, tier, prio, notes),
    )
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/api/models/{row_id}/priority")
async def api_set_priority(row_id: int, request: Request):
    b = await request.json()
    prio = int(b.get("priority", 50))
    conn = db()
    conn.execute("UPDATE models SET priority=? WHERE id=?", (prio, row_id))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.delete("/api/models/{row_id}")
async def api_delete_model(row_id: int):
    conn = db()
    conn.execute("DELETE FROM models WHERE id=?", (row_id,))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/api/models/{row_id}/toggle")
async def api_toggle_model(row_id: int):
    conn = db()
    conn.execute("UPDATE models SET enabled = 1 - enabled WHERE id=?", (row_id,))
    conn.commit()
    row = conn.execute("SELECT enabled FROM models WHERE id=?", (row_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Model not found")
    return {"id": row_id, "enabled": row["enabled"]}


@app.post("/api/models/{row_id}/clear-cooldown")
async def api_clear_cooldown(row_id: int):
    conn = db()
    conn.execute("UPDATE models SET cooldown_until=0, consecutive_failures=0 WHERE id=?", (row_id,))
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/api/providers/{provider_id}/toggle")
async def api_toggle_provider(provider_id: str):
    conn = db()
    conn.execute("UPDATE providers SET enabled = 1 - enabled WHERE id=?", (provider_id,))
    conn.commit()
    row = conn.execute("SELECT enabled FROM providers WHERE id=?", (provider_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Provider not found")
    return {"id": provider_id, "enabled": row["enabled"]}


@app.post("/api/probe")
async def api_probe(request: Request):
    body = await request.json() if (await request.body()) else {}
    prov = body.get("provider_id")
    mod = body.get("model_id")
    if prov and mod:
        return {"results": [await probe_single(prov, mod)]}
    conn = db()
    q = "SELECT DISTINCT m.provider_id, m.model_id FROM models m JOIN providers p ON p.id=m.provider_id WHERE m.enabled=1 AND p.enabled=1"
    params: Tuple[Any, ...] = ()
    if prov:
        q += " AND m.provider_id=?"
        params = (prov,)
    pairs = conn.execute(q, params).fetchall()
    conn.close()
    res = []
    for r in pairs:
        res.append(await probe_single(r["provider_id"], r["model_id"]))
        await asyncio.sleep(0.5)
    return {"results": res}




@app.get("/api/audit")
async def api_audit(
    hours: int = 24,
    include_probes: int = 0,
    caller: str = "",
    requested_model: str = "",
    upstream_model: str = "",
    limit: int = 500,
    format: str = "json",
):
    conn = db()
    where = ["1=1"]
    params: List[Any] = []
    if hours > 0:
        where.append("l.ts >= ?")
        params.append(time.time() - hours * 3600)
    if not include_probes:
        where.append("l.caller_name != 'health-prober'")
    if caller:
        where.append("l.caller_name = ?")
        params.append(caller)
    if requested_model:
        where.append("l.requested_model = ?")
        params.append(requested_model)
    if upstream_model:
        where.append("l.upstream_model = ?")
        params.append(upstream_model)
    wsql = " AND ".join(where)

    events = [dict(r) for r in conn.execute(f"""
        SELECT l.*, p.domain AS provider_domain, p.name AS provider_name
        FROM request_logs l
        LEFT JOIN providers p ON p.id = l.provider_id
        WHERE {wsql}
        ORDER BY l.id DESC
        LIMIT ?
    """, (*params, min(limit, 2000))).fetchall()]

    if format.lower() == "csv":
        import csv
        import io
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow([
            "id", "timestamp_iso", "request_id", "caller_name", "client_ip",
            "requested_model", "provider_id", "upstream_model", "attempt_index",
            "fallback_count", "is_stream", "status_code", "latency_ms",
            "prompt_tokens", "completion_tokens", "total_tokens", "error_detail"
        ])
        for ev in events:
            iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ev["ts"]))
            w.writerow([
                ev["id"], iso, ev.get("request_id") or "", ev.get("caller_name") or "",
                ev.get("client_ip") or "", ev.get("requested_model") or "",
                ev.get("provider_id") or "", ev.get("upstream_model") or "",
                ev.get("attempt_index") or 0, ev.get("fallback_count") or 0,
                ev.get("is_stream") or 0, ev.get("status_code") or 0,
                ev.get("latency_ms") or 0, ev.get("prompt_tokens") or 0,
                ev.get("completion_tokens") or 0, ev.get("total_tokens") or 0,
                ev.get("error_detail") or "",
            ])
        conn.close()
        return Response(
            content=buf.getvalue(),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="firm-ai-model-audit.csv"'},
        )

    by_model = [dict(r) for r in conn.execute(f"""
        SELECT l.provider_id, l.upstream_model,
               MAX(p.domain) AS provider_domain,
               MAX(p.name) AS provider_name,
               COUNT(*) AS requests,
               SUM(CASE WHEN l.status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok_count,
               SUM(CASE WHEN l.status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS err_count,
               COALESCE(ROUND(AVG(CASE WHEN l.status_code BETWEEN 200 AND 299 THEN l.latency_ms END)), 0) AS avg_latency_ms,
               COALESCE(SUM(l.total_tokens), 0) AS total_tokens,
               GROUP_CONCAT(DISTINCT l.caller_name) AS callers
        FROM request_logs l
        LEFT JOIN providers p ON p.id = l.provider_id
        WHERE {wsql}
        GROUP BY l.provider_id, l.upstream_model
        ORDER BY requests DESC, ok_count DESC
    """, tuple(params)).fetchall()]

    by_caller_model = [dict(r) for r in conn.execute(f"""
        SELECT l.caller_name, l.requested_model, l.provider_id, l.upstream_model,
               COUNT(*) AS requests,
               SUM(CASE WHEN l.status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok_count,
               SUM(CASE WHEN l.status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS err_count,
               COALESCE(SUM(l.total_tokens), 0) AS total_tokens
        FROM request_logs l
        WHERE {wsql}
        GROUP BY l.caller_name, l.requested_model, l.provider_id, l.upstream_model
        ORDER BY requests DESC
    """, tuple(params)).fetchall()]

    totals = conn.execute(f"""
        SELECT COUNT(*) AS total_attempts,
               COUNT(DISTINCT CASE WHEN request_id != '' THEN request_id ELSE CAST(id AS TEXT) END) AS distinct_requests,
               SUM(CASE WHEN status_code BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS ok_count,
               SUM(CASE WHEN status_code NOT BETWEEN 200 AND 299 THEN 1 ELSE 0 END) AS err_count,
               COALESCE(SUM(total_tokens), 0) AS total_tokens
        FROM request_logs l WHERE {wsql}
    """, tuple(params)).fetchone()

    conn.close()
    return {
        "hours": hours,
        "include_probes": bool(include_probes),
        "totals": dict(totals) if totals else {},
        "by_upstream_model": by_model,
        "by_caller_model": by_caller_model,
        "events": events,
    }


@app.get("/api/logs")
async def api_logs(limit: int = 300, errors_only: int = 0):
    conn = db()
    sql = "SELECT * FROM request_logs"
    if errors_only:
        sql += " WHERE status_code >= 400"
    sql += " ORDER BY id DESC LIMIT ?"
    rows = [dict(r) for r in conn.execute(sql, (min(limit, 500),)).fetchall()]
    conn.close()
    return {"logs": rows}


@app.get("/api/keys")
async def api_keys():
    conn = db()
    rows = [dict(r) for r in conn.execute("SELECT * FROM api_keys ORDER BY role, name").fetchall()]
    conn.close()
    return {"keys": rows}


@app.post("/api/keys")
async def api_create_key(request: Request):
    body = await request.json()
    name = (body.get("name") or "").strip()
    owner = (body.get("owner") or "").strip()
    role = (body.get("role") or "user").strip()
    rpm = int(body.get("rpm_limit") or 60)
    if not name or not owner:
        raise HTTPException(status_code=400, detail="name and owner required")
    kid = f"{role[:3]}-{secrets.token_hex(4)}"
    tok = "sk-firm-" + secrets.token_hex(18)
    conn = db()
    conn.execute(
        "INSERT INTO api_keys (id, name, owner, role, token, enabled, rpm_limit, created_at) VALUES (?,?,?,?,?,1,?,?)",
        (kid, name, owner, role, tok, rpm, time.time()),
    )
    conn.commit()
    conn.close()
    return {"id": kid, "token": tok}


@app.post("/api/keys/{key_id}/toggle")
async def api_toggle_key(key_id: str):
    conn = db()
    conn.execute("UPDATE api_keys SET enabled = 1 - enabled WHERE id=?", (key_id,))
    conn.commit()
    conn.close()
    return {"ok": True}



_FAVICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
  <rect width="64" height="64" rx="14" fill="#2563eb"/>
  <path d="M18 44L27 20h6l9 24h-5.4l-1.8-5.4H25.2L23.4 44H18zm8.6-9.8h6.8L30 24.4l-3.4 9.8zM44 20h5v24h-5V20z" fill="#ffffff"/>
</svg>""".encode("utf-8")

def _make_ico_png() -> bytes:
    w, h = 32, 32
    raw = bytearray()
    for y in range(h):
        raw.append(0)
        for x in range(w):
            dx = abs(x - 15.5)
            dy = abs(y - 15.5)
            in_bg = (dx <= 14.5 and dy <= 14.5) and not (dx > 11.5 and dy > 11.5 and (dx - 11.5)**2 + (dy - 11.5)**2 > 9.5)
            if not in_bg:
                raw.extend((0, 0, 0, 0))
            else:
                # Simple white lightning/sparkle bolt inside blue badge
                bolt = (14 <= x <= 20 and 7 <= y <= 16 and x + y <= 31 and x + y >= 22) or (12 <= x <= 18 and 15 <= y <= 24 and x + y <= 39 and x + y >= 30)
                raw.extend((255, 255, 255, 255) if bolt else (37, 99, 235, 255))
    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)
    ihdr = struct.pack(">IIBBBBB", w, h, 8, 6, 0, 0, 0)
    png = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr) + chunk(b"IDAT", zlib.compress(bytes(raw))) + chunk(b"IEND", b"")
    ico_hdr = struct.pack("<HHH", 0, 1, 1) + struct.pack("<BBBBHHII", w, h, 0, 0, 1, 32, len(png), 22)
    return ico_hdr + png

_FAVICON_ICO = _make_ico_png()
_favicon_cache: Dict[str, Tuple[float, bytes, str]] = {}


def _fallback_brand_svg(label: str) -> bytes:
    clean = "".join(c for c in (label or "AI") if c.isalnum())[:2].upper() or "AI"
    palette = ["#2563eb", "#0f766e", "#7c3aed", "#d97706", "#059669", "#dc2626"]
    color = palette[sum(ord(c) for c in clean) % len(palette)]
    svg = f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64"><rect width="64" height="64" rx="14" fill="{color}"/><text x="32" y="40" text-anchor="middle" font-family="Inter,Arial,sans-serif" font-weight="700" font-size="24" fill="#ffffff">{clean}</text></svg>'
    return svg.encode("utf-8")


@app.get("/favicon.svg")
async def favicon_svg():
    return Response(content=_FAVICON_SVG, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/favicon.ico")
async def favicon_ico():
    return Response(content=_FAVICON_ICO, media_type="image/x-icon", headers={"Cache-Control": "public, max-age=86400"})


@app.get("/api/favicon")
async def proxy_favicon(domain: str = "", provider: str = ""):
    dom = infer_provider_domain(provider, domain)
    now = time.time()
    cached = _favicon_cache.get(dom)
    if cached and (now - cached[0]) < 86400:
        return Response(content=cached[1], media_type=cached[2], headers={"Cache-Control": "public, max-age=86400"})
    if _http is not None and dom and "." in dom and dom != "rohan.run.place":
        try:
            url = f"https://t2.gstatic.com/faviconV2?client=SOCIAL&type=FAVICON&fallback_opts=TYPE,SIZE,URL&url=https://{dom}&size=128"
            resp = await _http.get(url, timeout=5.0, follow_redirects=True)
            ct = resp.headers.get("content-type", "image/png").split(";")[0].strip()
            if resp.status_code == 200 and resp.content and ct.startswith("image/"):
                _favicon_cache[dom] = (now, resp.content, ct)
                return Response(content=resp.content, media_type=ct, headers={"Cache-Control": "public, max-age=86400"})
        except Exception:
            pass
    svg = _fallback_brand_svg(provider or dom)
    _favicon_cache[dom] = (now - 82800, svg, "image/svg+xml")  # retry upstream after 1h
    return Response(content=svg, media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=3600"})

@app.get("/", response_class=HTMLResponse)
async def portal_home():
    with open(os.path.join(os.path.dirname(__file__), "static", "index.html")) as f:
        return HTMLResponse(f.read(), headers={"Cache-Control": "no-store, max-age=0"})
