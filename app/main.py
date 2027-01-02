import asyncio
import adaptive_engine
import ml_router
import hashlib
import ipaddress
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional, Set, Tuple
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.gzip import GZipMiddleware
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
        ("parallel", "parallel.ai"),
        ("freeai", "free.ai"),
        ("free-ai", "free.ai"),
    ):
        if key in pid:
            return real_dom
    return d or "rohan.run.place"


# --- Auth circuit breaker (2027-01-02 console credential revocation) ---
# Every console-* provider plus opencode itself authenticate with the one
# synced OpenCode Console credential, so they are ONE failure domain however
# many provider names they carry. When that credential was revoked, each
# request burned an attempt on every console provider before reaching a
# non-console rescue model, and firm/fast had no rescue at all. Providers
# with their own api_key_env credential (freeai, google-agy) are separate
# domains, grouped by that credential name.
CONSOLE_FAILURE_DOMAIN = "opencode-console"
AUTH_CIRCUIT_BREAKER_SEC = int(os.getenv("AUTH_CIRCUIT_BREAKER_SEC", "1800"))
# Error bodies that mean the shared console credential itself was rejected,
# as opposed to a downstream provider rejecting its own key through the
# console proxy. Only these pause the whole domain in the DB; any 401 still
# skips the rest of the domain for the current request.
_CONSOLE_AUTH_MARKERS = ("invalid credential", "authentication_error")


def provider_failure_domain(provider_id: str, api_key_env: str = "", base_url: str = "") -> str:
    pid = (provider_id or "").strip().lower()
    if pid == "opencode" or pid.startswith("console-"):
        return CONSOLE_FAILURE_DOMAIN
    env_name = (api_key_env or "").strip()
    if env_name:
        return f"credential:{env_name}"
    if "opencode.ai" in (base_url or "").lower():
        return CONSOLE_FAILURE_DOMAIN
    return pid or "unknown"


def _is_console_auth_rejection(provider_id: str, error_detail: str) -> bool:
    if provider_failure_domain(provider_id) != CONSOLE_FAILURE_DOMAIN:
        return False
    low = (error_detail or "").lower()
    return any(m in low for m in _CONSOLE_AUTH_MARKERS)


def _is_rescue_candidate(row: Dict[str, Any]) -> bool:
    """Rescue rows are last-resort only, whatever the adaptive score says."""
    return bool(row.get("manual_override")) and str(row.get("notes") or "").startswith("rescue fallback")


def _skip_failure_domain(skip_providers: Set[str], candidates: List[Dict[str, Any]],
                         provider_id: str, cand: Dict[str, Any]) -> str:
    """After a 401, do not retry the same credential under another name."""
    domain = provider_failure_domain(
        provider_id, str(cand.get("prov_api_key_env") or ""), str(cand.get("base_url") or ""))
    for c in candidates:
        if provider_failure_domain(str(c.get("provider_id") or ""),
                                   str(c.get("prov_api_key_env") or ""),
                                   str(c.get("base_url") or "")) == domain:
            skip_providers.add(str(c.get("provider_id")))
    skip_providers.add(provider_id)
    return domain


def db() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=20, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


def _backfill_adaptive_metrics(conn: sqlite3.Connection) -> None:
    """Seed EWMA health and latency metrics from recent real traffic on first migration."""
    pairs = conn.execute("SELECT DISTINCT provider_id, model_id FROM models").fetchall()
    for pr in pairs:
        pid, mid = pr["provider_id"], pr["model_id"]
        logs = conn.execute("""
            SELECT status_code, latency_ms FROM request_logs
            WHERE provider_id=? AND upstream_model=? AND caller_name != 'health-prober'
            ORDER BY ts DESC LIMIT 25
        """, (pid, mid)).fetchall()
        if not logs:
            continue
        ewma_ok = 1.0
        ewma_lat = 0.0
        for r in reversed(logs):
            st = int(r["status_code"] or 0)
            if 200 <= st < 300:
                ewma_ok = 0.75 * ewma_ok + 0.25 * 1.0
                lat = float(r["latency_ms"] or 0)
                if lat > 0:
                    ewma_lat = lat if ewma_lat <= 0 else (0.75 * ewma_lat + 0.25 * lat)
            elif st != 413:
                ewma_ok = 0.75 * ewma_ok
        conn.execute(
            "UPDATE models SET ewma_success=?, ewma_latency_ms=? WHERE provider_id=? AND model_id=?",
            (round(ewma_ok, 4), round(ewma_lat, 1), pid, mid),
        )


def init_db() -> None:
    conn = db()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS providers (
        id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        base_url TEXT NOT NULL,
        auth_header TEXT NOT NULL DEFAULT 'x-org-id',
        api_key_env TEXT DEFAULT '',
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
    CREATE TABLE IF NOT EXISTS adaptive_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        ts REAL NOT NULL,
        provider_id TEXT NOT NULL DEFAULT '',
        model_id TEXT NOT NULL DEFAULT '',
        tier TEXT NOT NULL DEFAULT '',
        event_type TEXT NOT NULL,
        old_val TEXT NOT NULL DEFAULT '',
        new_val TEXT NOT NULL DEFAULT '',
        reason TEXT NOT NULL DEFAULT ''
    );
    CREATE TABLE IF NOT EXISTS search_cache (
        cache_key TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        response_json TEXT NOT NULL,
        created_at REAL NOT NULL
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
    for col_name, col_def in (
        ("domain", "TEXT DEFAULT 'rohan.run.place'"),
        ("updated_at", "REAL DEFAULT 0"),
        ("is_free", "INTEGER NOT NULL DEFAULT 1"),
        ("billing_mode", "TEXT DEFAULT 'free'"),
        ("api_key_env", "TEXT DEFAULT ''"),
        ("cooldown_until", "REAL NOT NULL DEFAULT 0"),
        ("last_error", "TEXT DEFAULT ''"),
        ("last_status", "INTEGER"),
        ("last_checked_at", "REAL DEFAULT 0"),
        ("manual_override", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if col_name not in cols:
            conn.execute(f"ALTER TABLE providers ADD COLUMN {col_name} {col_def}")
    mcols = [r[1] for r in conn.execute("PRAGMA table_info(models)").fetchall()]
    ewma_just_added = "ewma_success" not in mcols
    for col_name, col_def in (
        ("cost_input", "REAL DEFAULT 0"),
        ("cost_output", "REAL DEFAULT 0"),
        ("ewma_success", "REAL NOT NULL DEFAULT 1.0"),
        ("ewma_latency_ms", "REAL NOT NULL DEFAULT 0"),
        ("max_input_tokens", "INTEGER NOT NULL DEFAULT 0"),
        ("auto_disabled", "INTEGER NOT NULL DEFAULT 0"),
        ("disabled_reason", "TEXT DEFAULT ''"),
        ("manual_override", "INTEGER NOT NULL DEFAULT 0"),
    ):
        if col_name not in mcols:
            conn.execute(f"ALTER TABLE models ADD COLUMN {col_name} {col_def}")
    kcols = [r[1] for r in conn.execute("PRAGMA table_info(api_keys)").fetchall()]
    for col_name, col_def in (
        ("persona", "TEXT DEFAULT ''"),
        ("avatar_b64", "TEXT DEFAULT ''"),
    ):
        if col_name not in kcols:
            conn.execute(f"ALTER TABLE api_keys ADD COLUMN {col_name} {col_def}")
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
    if ewma_just_added:
        _backfill_adaptive_metrics(conn)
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


def upstream_request_headers(provider_id: str, auth_header: str, access: str, org_id: str) -> Dict[str, str]:
    """Build per-provider upstream headers. Console-proxied providers use the synced
    OpenCode Console Bearer token + org header; direct providers (e.g. freeai) name an
    environment variable in providers.api_key_env and send that key as a Bearer token."""
    conn = db()
    row = conn.execute("SELECT api_key_env FROM providers WHERE id=?", (provider_id,)).fetchone()
    conn.close()
    env_name = ((row["api_key_env"] if row else "") or "").strip()
    hdrs: Dict[str, str] = {
        "Content-Type": "application/json",
        "User-Agent": "opencode/2.2.5",
    }
    if env_name:
        key = (os.getenv(env_name) or "").strip()
        if not key:
            raise RuntimeError(f"Provider credential {env_name} is not configured on the gateway")
        hdrs["Authorization"] = f"Bearer {key}"
    else:
        hdrs["Authorization"] = f"Bearer {access}"
        hdrs[auth_header or "x-org-id"] = org_id
    return hdrs


def check_rpm(key_id: str, limit: int) -> bool:
    now = time.time()
    bucket = [t for t in _rpm_buckets.get(key_id, []) if now - t < 60.0]
    if len(bucket) >= limit:
        _rpm_buckets[key_id] = bucket
        return False
    bucket.append(now)
    _rpm_buckets[key_id] = bucket
    return True


_NON_CHAT_MARKERS = (
    "required properties at '/' are 'model,state,questions'",
    "required properties at '/' are 'model,fields'",
    "cannot be used with the chat/completions endpoint",
    "is not a chat model",
    "does not support chat",
    "only supported in v1/responses",
)

_PERMANENT_UNAVAILABLE_MARKERS = (
    "was retired",
    "no longer available to new users",
    "not available on the workers free plan",
    "model agreement",
    "must submit the prompt 'agree'",
    "does not exist",
    "unknown model",
)

_PAID_BALANCE_MARKERS = (
    '"code":"1113"',
    '"code": "1113"',
    "insufficient balance",
    "no resource package",
)


def cooldown_seconds_for(status_code: int, failures: int, provider_id: str = "") -> int:
    if status_code == 402:
        return 1800
    if status_code in (404, 410):
        return 3600
    if status_code == 429:
        if provider_id == "console-z-ai":
            return min(180, 30 * (2 ** min(failures, 2)))
        return min(600, 60 * (2 ** min(failures, 3)))
    if status_code in (401, 403):
        return AUTH_CIRCUIT_BREAKER_SEC
    return min(300, 30 * (2 ** min(failures, 3)))


def _adaptive_score(row: Dict[str, Any], now: float, est_tokens: int = 0, explore: bool = False) -> float:
    """Compute real-time routing cost combining EWMA reliability, latency, and priority."""
    prio = float(row.get("priority") or 50)
    ewma_ok = float(row.get("ewma_success") if row.get("ewma_success") is not None else 1.0)
    last_ts = float(row.get("last_checked_at") or 0)
    age = max(0.0, now - last_ts) if last_ts > 0 else 0.0
    if age > 1800 and ewma_ok < 0.85:
        recovery = min(1.0, (age - 1800.0) / 14400.0)
        ewma_ok = ewma_ok + (0.85 - ewma_ok) * recovery
    lat = float(row.get("ewma_latency_ms") or row.get("last_latency_ms") or 3000.0)
    fails = int(row.get("consecutive_failures") or 0)
    # Blend learned current-UTC-hour reliability from historical request_logs (O(1) cached)
    hr_pen = 0.0
    try:
        hr_ok, hr_n = adaptive_engine.get_hour_ok_rate(str(row.get("provider_id") or ""), str(row.get("model_id") or ""))
        if hr_n >= 4:
            hr_pen = (1.0 - hr_ok) * 38.0
    except Exception:
        pass
    # Blend Random Forest P(200 OK) + Contextual Thompson Sampling RL reward (zero DB overhead)
    ml_cost = (1.0 - ewma_ok) * 70.0
    try:
        rf_rl_cost, _, _ = ml_router.combined_ml_rl_score(
            str(row.get("provider_id") or ""),
            str(row.get("model_id") or ""),
            est_tokens=est_tokens,
            ewma_ok=ewma_ok,
            ewma_lat_ms=lat,
            explore=explore,
            fail_streak=fails,
            mins_since_ok=max(0.0, age / 60.0),
        )
        ml_cost = 0.55 * rf_rl_cost + 0.45 * ((1.0 - ewma_ok) * 70.0)
    except Exception:
        pass
    return prio * 0.65 + ml_cost + hr_pen * 0.6 + fails * 24.0 + min(22.0, lat / 900.0)


def _round_robin_score_bands(items: List[Dict[str, Any]], rr_seed: int) -> List[Dict[str, Any]]:
    i = 0
    while i < len(items):
        band = int(items[i].get("_score", 50) // 5)
        j = i + 1
        while j < len(items) and int(items[j].get("_score", 50) // 5) == band:
            j += 1
        if j - i > 1:
            shift = rr_seed % (j - i)
            items[i:j] = items[i + shift:j] + items[i:i + shift]
        i = j
    return items


def _payload_has_images(payload: dict) -> bool:
    for msg in payload.get("messages") or []:
        if not isinstance(msg, dict):
            continue
        c = msg.get("content")
        if isinstance(c, list):
            for part in c:
                if isinstance(part, dict) and str(part.get("type") or "").lower() in ("image_url", "input_image", "image"):
                    return True
    return False


def _estimate_payload_tokens(payload: dict) -> int:
    try:
        raw = json.dumps(payload, separators=(",", ":"))
        raw = re.sub(r"data:[^;\"']+;base64,[A-Za-z0-9+/=]{512,}", "data:image/inline;base64,PLACEHOLDER", raw)
        return max(1, len(raw) // 3)
    except Exception:
        return 0


def _is_vision_model_id(model_id: str) -> bool:
    low = (model_id or "").lower()
    return any(k in low for k in ("4.6v", "-vl", "vision", "gemma-4", "llama-4", "moondream", "pixtral", "llava"))


def pick_candidates(requested_model: str, est_tokens: int = 0, has_tools: bool = True, has_image: bool = False) -> List[Dict[str, Any]]:
    global _rr_counter
    now = time.time()
    conn = db()
    is_direct = False
    direct: List[Dict[str, Any]] = []
    if requested_model.startswith("firm/"):
        free_guard = "" if requested_model == "firm/paid" else "AND m.is_free = 1"
        rows = conn.execute(f"""
            SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                   COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
            FROM models m
            JOIN providers p ON p.id = m.provider_id
            WHERE m.tier = ? AND m.enabled = 1 AND p.enabled = 1 {free_guard}
              AND COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ?
              AND (? = 0 OR COALESCE(m.max_input_tokens, 0) = 0 OR m.max_input_tokens >= ?)
        """, (requested_model, now, now, est_tokens, est_tokens)).fetchall()
        if not rows:
            rows = conn.execute(f"""
                SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                       COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
                FROM models m
                JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = ? AND m.enabled = 1 AND p.enabled = 1 {free_guard}
                  AND COALESCE(p.cooldown_until, 0) <= ?
                  AND (? = 0 OR COALESCE(m.max_input_tokens, 0) = 0 OR m.max_input_tokens >= ?)
                ORDER BY m.cooldown_until ASC, m.priority ASC
            """, (requested_model, now, est_tokens, est_tokens)).fetchall()
        if not rows:
            rows = conn.execute(f"""
                SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                       COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
                FROM models m
                JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = ? AND m.enabled = 1 AND p.enabled = 1 {free_guard}
                ORDER BY COALESCE(p.cooldown_until, 0) ASC, m.cooldown_until ASC, m.priority ASC
            """, (requested_model,)).fetchall()
        pool = [dict(r) for r in rows]
        # Universal cross-tier rescue: if any free tier has <3 healthy uncooled models, borrow from ALL other healthy free tiers
        if requested_model != "firm/paid" and len(pool) < 3:
            xrows = conn.execute("""
                SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                       COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
                FROM models m
                JOIN providers p ON p.id = m.provider_id
                WHERE m.tier IN ('firm/fast','firm/auto','firm/coding','firm/reasoning')
                  AND m.tier != ? AND m.enabled = 1 AND m.is_free = 1 AND p.enabled = 1
                  AND COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ?
                  AND (? = 0 OR COALESCE(m.max_input_tokens, 0) = 0 OR m.max_input_tokens >= ?)
                ORDER BY m.priority ASC
            """, (requested_model, now, now, est_tokens, est_tokens)).fetchall()
            seen_pm_x = {(r["provider_id"], r["model_id"]) for r in pool}
            for xr in xrows:
                xd = dict(xr)
                if (xd["provider_id"], xd["model_id"]) not in seen_pm_x:
                    pool.append(xd)
                    seen_pm_x.add((xd["provider_id"], xd["model_id"]))
        if has_image and requested_model not in ("firm/vision", "firm/paid"):
            vrows = conn.execute("""
                SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                       COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
                FROM models m
                JOIN providers p ON p.id = m.provider_id
                WHERE m.tier = 'firm/vision' AND m.enabled = 1 AND m.is_free = 1 AND p.enabled = 1
                  AND COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ?
                ORDER BY m.priority ASC
            """, (now, now)).fetchall()
            seen_pm = {(r["provider_id"], r["model_id"]) for r in pool}
            for vr in vrows:
                d = dict(vr)
                if (d["provider_id"], d["model_id"]) not in seen_pm:
                    pool.insert(0, d)
                    seen_pm.add((d["provider_id"], d["model_id"]))
    elif "/" in requested_model:
        is_direct = True
        prov, mod = requested_model.split("/", 1)
        drows = conn.execute("""
            SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled
            FROM models m JOIN providers p ON p.id = m.provider_id
            WHERE m.provider_id = ? AND m.model_id = ? AND p.enabled = 1
            LIMIT 1
        """, (prov, mod)).fetchall()
        if drows:
            direct = [dict(drows[0])]
        else:
            prow = conn.execute("SELECT * FROM providers WHERE id=? AND enabled=1", (prov,)).fetchone()
            if prow:
                direct = [{
                    "id": None, "provider_id": prov, "model_id": mod, "tier": "direct",
                    "priority": 1, "base_url": prow["base_url"], "auth_header": prow["auth_header"],
                    "prov_api_key_env": prow["api_key_env"] if "api_key_env" in prow.keys() else "",
                }]
        frows = conn.execute("""
            SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                   COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
            FROM models m JOIN providers p ON p.id = m.provider_id
            WHERE m.tier = 'firm/fast' AND m.enabled = 1 AND m.is_free = 1 AND p.enabled = 1
              AND COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ?
              AND (? = 0 OR COALESCE(m.max_input_tokens, 0) = 0 OR m.max_input_tokens >= ?)
        """, (now, now, est_tokens, est_tokens)).fetchall()
        pool = [dict(r) for r in frows]
    else:
        rows = conn.execute("""
            SELECT m.*, p.base_url, p.auth_header, p.api_key_env AS prov_api_key_env, p.enabled AS prov_enabled,
                   COALESCE(p.cooldown_until, 0) AS prov_cooldown_until
            FROM models m JOIN providers p ON p.id = m.provider_id
            WHERE m.tier = 'firm/auto' AND m.enabled = 1 AND m.is_free = 1 AND p.enabled = 1
              AND COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ?
              AND (? = 0 OR COALESCE(m.max_input_tokens, 0) = 0 OR m.max_input_tokens >= ?)
        """, (now, now, est_tokens, est_tokens)).fetchall()
        pool = [dict(r) for r in rows]
    conn.close()

    if not has_tools and len(pool) > 1:
        filtered = [r for r in pool if "toolcall" not in (r.get("model_id") or "").lower()]
        if filtered:
            pool = filtered

    import random as _rnd_ml
    _explore = (len(pool) > 1 and _rnd_ml.random() < 0.08)
    for r in pool:
        r["_score"] = _adaptive_score(r, now, est_tokens=est_tokens, explore=_explore)
    if all(float(r.get("cooldown_until") or 0) <= now for r in pool):
        pool.sort(key=lambda r: r["_score"])
        _rr_counter += 1
        pool = _round_robin_score_bands(pool, _rr_counter)

    if has_image and len(pool) > 1:
        vis = [r for r in pool if r.get("tier") == "firm/vision" or _is_vision_model_id(r.get("model_id") or "")]
        non_vis = [r for r in pool if r not in vis]
        if vis:
            pool = vis + non_vis

    if len(pool) > 1:
        pool = [r for r in pool if not _is_rescue_candidate(r)] + [r for r in pool if _is_rescue_candidate(r)]

    return (direct + pool) if is_direct else pool


def _classify_upstream_outcome(
    provider_id: str,
    model_id: str,
    status_code: int,
    error_detail: str,
    failures: int,
    now: float,
    requested_model: str = "",
    est_tokens: int = 0,
) -> Dict[str, Any]:
    """Classify non-200 outcomes so the gateway self-quarantines or cools down dynamically."""
    low = (error_detail or "").lower()
    is_paid_req = requested_model == "firm/paid"

    if status_code == 400:
        if any(m in low for m in _NON_CHAT_MARKERS) or (
            "is unavailable" in low and not is_paid_req
        ) or (
            "requires a non-empty 'tools' array" in low and "toolcall" in model_id.lower()
        ):
            return {
                "disable_model": True, "demote_paid": False, "provider_cd": 0,
                "skip_provider": False, "model_cd": 0, "bump_failures": False,
                "update_ewma": True, "max_tokens_learned": 0,
                "reason": "Auto-disabled: non-chat / incompatible endpoint",
            }
        return {
            "disable_model": False, "demote_paid": False, "provider_cd": 0,
            "skip_provider": False, "model_cd": 0, "bump_failures": False,
            "update_ewma": False, "max_tokens_learned": 0, "reason": "",
        }

    if status_code == 413:
        m = re.search(r"limit\s+(\d+)", low)
        learned = int(int(m.group(1)) * 0.85) if m else (max(1000, int(est_tokens * 0.75)) if est_tokens > 0 else 0)
        return {
            "disable_model": False, "demote_paid": False, "provider_cd": 0,
            "skip_provider": False, "model_cd": 15, "bump_failures": False,
            "update_ewma": False, "max_tokens_learned": learned,
            "reason": f"Learned ITPM cap ({learned} tok)",
        }

    if status_code == 402 or "add usage credits" in low or "no tokens remaining" in low:
        return {
            "disable_model": False, "demote_paid": not is_paid_req,
            "provider_cd": 86400, "skip_provider": True, "model_cd": 86400,
            "bump_failures": True, "update_ewma": True, "max_tokens_learned": 0,
            "reason": "Auto-paused 24h: credits/tokens exhausted (HTTP 402)",
        }

    if status_code in (403, 404, 410) and (status_code == 410 or any(m in low for m in _PERMANENT_UNAVAILABLE_MARKERS)):
        return {
            "disable_model": not is_paid_req, "demote_paid": False, "provider_cd": 0,
            "skip_provider": False, "model_cd": 3600, "bump_failures": True,
            "update_ewma": True, "max_tokens_learned": 0,
            "reason": f"Auto-disabled: unavailable/plan-restricted (HTTP {status_code})",
        }

    if status_code == 429 and any(m in low for m in _PAID_BALANCE_MARKERS):
        return {
            "disable_model": not is_paid_req, "demote_paid": not is_paid_req, "provider_cd": 0,
            "skip_provider": False, "model_cd": 3600, "bump_failures": True,
            "update_ewma": True, "max_tokens_learned": 0,
            "reason": "Auto-disabled from free tiers: paid / insufficient balance",
        }

    if status_code == 429 and ("10,000 neurons" in low or "daily free allocation" in low or '"code":4006' in low or '"code": 4006' in low):
        secs_to_midnight = max(300, 86400 - (int(now) % 86400) + 60)
        return {
            "disable_model": False, "demote_paid": False,
            "provider_cd": secs_to_midnight, "skip_provider": True, "model_cd": secs_to_midnight,
            "bump_failures": True, "update_ewma": False, "max_tokens_learned": 0,
            "reason": "Daily free allocation exhausted; resting until UTC reset",
        }

    if status_code == 429 and ("freeusagelimiterror" in low or "free usage limit reached" in low):
        return {
            "disable_model": False, "demote_paid": False,
            "provider_cd": 21600, "skip_provider": True, "model_cd": 21600,
            "bump_failures": True, "update_ewma": True, "max_tokens_learned": 0,
            "reason": "Free usage limit reached (paused 6h)",
        }

    if "individual quota reached" in low or "upgrade your subscription to increase" in low:
        return {
            "disable_model": False, "demote_paid": False,
            "provider_cd": 3600, "skip_provider": True, "model_cd": 3600,
            "bump_failures": True, "update_ewma": True, "max_tokens_learned": 0,
            "reason": "Individual quota reached (paused 1h)",
        }

    if status_code == 429 and "free-models-per-day" in low:
        secs_to_midnight = max(300, 86400 - (int(now) % 86400) + 60)
        return {
            "disable_model": False, "demote_paid": False,
            "provider_cd": secs_to_midnight, "skip_provider": True, "model_cd": secs_to_midnight,
            "bump_failures": True, "update_ewma": False, "max_tokens_learned": 0,
            "reason": "OpenRouter daily free limit exhausted; resting until UTC reset",
        }

    if status_code == 401:
        pause_domain = _is_console_auth_rejection(provider_id, error_detail)
        mins = max(1, AUTH_CIRCUIT_BREAKER_SEC // 60)
        return {
            "disable_model": False, "demote_paid": False,
            "provider_cd": AUTH_CIRCUIT_BREAKER_SEC, "skip_provider": True,
            "skip_failure_domain": True, "pause_failure_domain": pause_domain,
            "model_cd": AUTH_CIRCUIT_BREAKER_SEC,
            "bump_failures": True, "update_ewma": True, "max_tokens_learned": 0,
            "reason": (
                f"Auth rejected (HTTP 401); console credential rejected, "
                f"whole {CONSOLE_FAILURE_DOMAIN} domain paused {mins}m"
                if pause_domain else
                f"Auth rejected (HTTP 401); provider paused {mins}m"
            ),
        }

    return {
        "disable_model": False, "demote_paid": False, "provider_cd": 0,
        "skip_provider": False, "model_cd": cooldown_seconds_for(status_code, failures, provider_id),
        "bump_failures": True, "update_ewma": True, "max_tokens_learned": 0, "reason": "",
    }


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
    est_tokens: int = 0,
) -> bool:
    now = time.time()
    skip_provider = False
    prompt_tokens = int(prompt_tokens or 0)
    completion_tokens = int(completion_tokens or 0)
    total_tokens = max(int(total_tokens or 0), prompt_tokens + completion_tokens)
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
                last_latency_ms=?, last_checked_at=?,
                ewma_success=ROUND(0.75 * COALESCE(ewma_success, 1.0) + 0.25, 4),
                ewma_latency_ms=ROUND(CASE WHEN COALESCE(ewma_latency_ms, 0) <= 0 THEN ? ELSE 0.75 * ewma_latency_ms + 0.25 * ? END, 1)
            WHERE provider_id=? AND model_id=?
        """, (status_code, latency_ms, now, float(latency_ms), float(latency_ms), provider_id, model_id))
        conn.execute("""
            UPDATE providers SET cooldown_until=0, last_status=?, last_error='', last_checked_at=?
            WHERE id=?
        """, (status_code, now, provider_id))
        if provider_failure_domain(provider_id) == CONSOLE_FAILURE_DOMAIN:
            # The shared credential just worked: a domain pause from an
            # earlier 401 is stale. Only clear rows paused for that 401,
            # never a 402/429 cooldown on another console provider.
            conn.execute("""
                UPDATE providers SET cooldown_until=0, last_error=''
                WHERE (id='opencode' OR id LIKE 'console-%') AND last_status=401
            """)
            conn.execute("""
                UPDATE models SET cooldown_until=0
                WHERE (provider_id='opencode' OR provider_id LIKE 'console-%')
                  AND last_status=401 AND cooldown_until > ?
            """, (now,))
            conn.execute(
                "INSERT OR REPLACE INTO settings (key, value) VALUES ('auth_circuit_breaker_until', '0')")
    else:
        cur = conn.execute(
            "SELECT COALESCE(MAX(consecutive_failures), 0) FROM models WHERE provider_id=? AND model_id=?",
            (provider_id, model_id),
        ).fetchone()[0]
        act = _classify_upstream_outcome(provider_id, model_id, status_code, error_detail, cur, now, requested_model, est_tokens)
        skip_provider = bool(act["skip_provider"])
        cd = int(act["model_cd"])
        bump = 1 if act["bump_failures"] else 0
        ewma_mult = 0.75 if act["update_ewma"] else 1.0
        conn.execute("""
            UPDATE models
            SET cooldown_until=CASE WHEN ?>0 THEN MAX(cooldown_until, ?) ELSE cooldown_until END,
                consecutive_failures=consecutive_failures + ?,
                ewma_success=ROUND(COALESCE(ewma_success, 1.0) * ?, 4),
                last_status=?, last_error=?, last_latency_ms=?, last_checked_at=?
            WHERE provider_id=? AND model_id=?
        """, (cd, now + cd, bump, ewma_mult, status_code, error_detail[:500], latency_ms, now, provider_id, model_id))

        if act["max_tokens_learned"]:
            ltok = int(act["max_tokens_learned"])
            conn.execute("""
                UPDATE models
                SET max_input_tokens=CASE WHEN COALESCE(max_input_tokens, 0)=0 OR ? < max_input_tokens THEN ? ELSE max_input_tokens END
                WHERE provider_id=? AND model_id=?
            """, (ltok, ltok, provider_id, model_id))

        if act["disable_model"]:
            conn.execute("""
                UPDATE models
                SET enabled=0, auto_disabled=1, disabled_reason=?,
                    is_free=CASE WHEN ? THEN 0 ELSE is_free END
                WHERE provider_id=? AND model_id=? AND tier != 'firm/paid'
            """, (act["reason"][:200], 1 if act["demote_paid"] else 0, provider_id, model_id))
        elif act["demote_paid"]:
            conn.execute("""
                UPDATE models SET is_free=0, enabled=0, auto_disabled=1, disabled_reason=?
                WHERE provider_id=? AND model_id=? AND tier != 'firm/paid'
            """, (act["reason"][:200], provider_id, model_id))

        if act["provider_cd"]:
            pcd = int(act["provider_cd"])
            conn.execute("""
                UPDATE providers
                SET cooldown_until=MAX(COALESCE(cooldown_until, 0), ?), last_status=?, last_error=?, last_checked_at=?
                WHERE id=?
            """, (now + pcd, status_code, (act["reason"] or error_detail)[:300], now, provider_id))
            if act.get("pause_failure_domain"):
                # One revoked credential must not be retried under every
                # console-* name. Pause the whole domain; pick_candidates
                # then serves only non-console (rescue) providers until the
                # pause expires, a console success, or a changed credential
                # is synced (see sync_auth).
                until = now + pcd
                conn.execute("""
                    UPDATE providers
                    SET cooldown_until=MAX(COALESCE(cooldown_until, 0), ?),
                        last_status=401, last_error=?, last_checked_at=?
                    WHERE id='opencode' OR id LIKE 'console-%'
                """, (until, act["reason"][:300], now))
                conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES ('auth_circuit_breaker_until', ?)",
                    (str(until),))
                conn.execute(
                    "INSERT OR REPLACE INTO settings (key, value) VALUES ('auth_circuit_breaker_provider', ?)",
                    (provider_id,))
                if conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='adaptive_events'"
                ).fetchone():
                    conn.execute("""
                        INSERT INTO adaptive_events
                            (ts, provider_id, model_id, tier, event_type, old_val, new_val, reason)
                        VALUES (?, ?, ?, '', 'auth_circuit_breaker', '', ?, ?)
                    """, (now, provider_id, model_id, str(until), act["reason"][:300]))
                print(f"[circuit-breaker] {act['reason']} (trigger: {provider_id}/{model_id})",
                      flush=True)
        else:
            conn.execute("UPDATE providers SET last_status=?, last_checked_at=? WHERE id=?", (status_code, now, provider_id))
    conn.commit()
    conn.close()
    if not str(requested_model or "").startswith("probe:"):
        try:
            ml_router.rl_update_online(db, provider_id, model_id, status_code, latency_ms, est_tokens=est_tokens)
        except Exception:
            pass
    return skip_provider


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
    t0 = time.monotonic()
    try:
        hdrs = upstream_request_headers(provider_id, prow["auth_header"], access, org_id)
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
                  AND COALESCE(p.cooldown_until, 0) <= ?
                  AND m.cooldown_until <= ?
                ORDER BY m.provider_id, m.priority
            """, (time.time(), time.time())).fetchall()
            conn.close()
            for r in pairs:
                await probe_single(r["provider_id"], r["model_id"])
                await asyncio.sleep(2.5)  # Gentle spacing avoids triggering per-second concurrency 429s
        except Exception:
            pass
        await asyncio.sleep(PROBE_INTERVAL_SEC)


_adaptive_task: Optional[asyncio.Task] = None


async def _run_canary_one(provider_id: str, model_id: str) -> Dict[str, Any]:
    assert _http is not None
    access, org_id = get_auth_creds()
    if not access or not org_id:
        return {"recovered": False, "provider_id": provider_id, "error": "Console auth not synced"}
    conn = db()
    prow = conn.execute("SELECT * FROM providers WHERE id=?", (provider_id,)).fetchone()
    conn.close()
    if not prow:
        return {"recovered": False, "provider_id": provider_id, "error": "Unknown provider"}
    url = prow["base_url"].rstrip("/") + "/chat/completions"
    t0 = time.monotonic()
    try:
        hdrs = upstream_request_headers(provider_id, prow["auth_header"], access, org_id)
        resp = await _http.post(
            url,
            headers=hdrs,
            json={"model": model_id, "messages": [{"role": "user", "content": "OK"}], "max_tokens": 4},
            timeout=15.0,
        )
        lat = int((time.monotonic() - t0) * 1000)
        return adaptive_engine.record_canary_result(db, provider_id, model_id, resp.status_code, lat, resp.text[:200] if resp.status_code != 200 else "")
    except Exception as exc:
        lat = int((time.monotonic() - t0) * 1000)
        return adaptive_engine.record_canary_result(db, provider_id, model_id, 504, lat, str(exc)[:200])


async def adaptive_loop() -> None:
    await asyncio.sleep(4)
    while True:
        try:
            await asyncio.to_thread(adaptive_engine.run_learning_cycle, db, 14)
        except Exception:
            pass
        try:
            if not ml_router._RL_CACHE:
                await asyncio.to_thread(ml_router.rl_bootstrap_from_logs, db, 14)
            if ml_router.should_retrain(min_new_samples=250, max_age_sec=1800):
                await asyncio.to_thread(ml_router.train_random_forest, db, 25, 5, 12000)
        except Exception:
            pass
        try:
            canaries = await asyncio.to_thread(adaptive_engine.get_canary_candidates, db)
            for c in canaries:
                await _run_canary_one(c["provider_id"], c["model_id"])
                await asyncio.sleep(2.0)
        except Exception:
            pass
        await asyncio.sleep(600)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global _http, _probe_task
    init_db()
    try:
        ml_router.load_rf_artifact(db)
    except Exception:
        pass
    _http = httpx.AsyncClient(timeout=httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=10.0))
    global _adaptive_task
    _probe_task = asyncio.create_task(probe_loop()) if PROBE_INTERVAL_SEC > 0 else None
    _adaptive_task = asyncio.create_task(adaptive_loop())
    try:
        yield
    finally:
        if _adaptive_task:
            _adaptive_task.cancel()
        if _probe_task:
            _probe_task.cancel()
        if _http:
            await _http.aclose()


app = FastAPI(title="Firm AI Gateway", lifespan=lifespan)
app.add_middleware(GZipMiddleware, minimum_size=1024)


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
    breaker_row = conn.execute(
        "SELECT value FROM settings WHERE key='auth_circuit_breaker_until'").fetchone()
    conn.close()
    try:
        breaker_until = float(breaker_row["value"]) if breaker_row else 0.0
    except (TypeError, ValueError):
        breaker_until = 0.0
    return {
        "status": "ok" if access and org_id else "degraded",
        "auth_synced": bool(access and org_id),
        "healthy_models": healthy,
        "total_models": total,
        "auth_circuit_breaker_until": breaker_until if breaker_until > now else 0,
    }


@app.post("/internal/sync-auth")
async def sync_auth(request: Request, x_sync_secret: Optional[str] = Header(None)):
    verify_sync_secret(x_sync_secret)
    body = await request.json()
    conn = db()
    old_row = conn.execute("SELECT value FROM settings WHERE key='console_access'").fetchone()
    old_access = old_row["value"] if old_row else ""
    for k in ("console_access", "console_org_id", "console_expires"):
        if k in body and body[k] is not None:
            conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (k, str(body[k])))
    conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('console_synced_at', ?)", (str(time.time()),))
    cleared = False
    new_access = str(body.get("console_access") or "")
    if new_access and new_access != old_access:
        # Fresh credential after a re-login: lift the 401 domain pause so
        # console providers are tried again immediately instead of waiting
        # out the breaker. Same-credential re-syncs deliberately do not.
        conn.execute("""
            UPDATE providers SET cooldown_until=0, last_error=''
            WHERE (id='opencode' OR id LIKE 'console-%') AND last_status=401
        """)
        conn.execute("""
            UPDATE models SET cooldown_until=0
            WHERE (provider_id='opencode' OR provider_id LIKE 'console-%')
              AND last_status=401
        """)
        conn.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('auth_circuit_breaker_until', '0')")
        cleared = True
    conn.commit()
    conn.close()
    return {"ok": True, "circuit_breaker_cleared": cleared}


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
                enabled=CASE WHEN COALESCE(providers.manual_override, 0)=1 THEN providers.enabled ELSE excluded.enabled END,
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
                enabled=CASE
                    WHEN COALESCE(models.auto_disabled, 0)=1 OR COALESCE(models.manual_override, 0)=1 THEN models.enabled
                    ELSE excluded.enabled
                END,
                notes=CASE WHEN models.notes='' THEN excluded.notes ELSE models.notes END
        """, (
            m["provider_id"], m["model_id"], m["tier"],
            int(m.get("priority", 50)), int(m.get("enabled", 1)),
            int(m.get("is_free", 1)), m.get("notes", ""),
            float(m.get("cost_input") or 0), float(m.get("cost_output") or 0),
        ))
        mod_count += 1
    for ex in body.get("excluded_models", []):
        conn.execute("""
            UPDATE models SET enabled=0, auto_disabled=1, disabled_reason='Excluded by catalog sync'
            WHERE model_id=? AND tier != 'firm/paid' AND COALESCE(manual_override, 0)=0
        """, (ex,))
    conn.execute("""
        UPDATE models SET enabled=0, auto_disabled=1, disabled_reason='Excluded non-chat / paid pattern'
        WHERE tier != 'firm/paid' AND COALESCE(manual_override, 0)=0
          AND (lower(model_id) LIKE '%clef%' OR lower(model_id) LIKE '%clairic%' OR lower(model_id) LIKE '%decider%'
               OR lower(model_id) LIKE '%decision%' OR lower(model_id) LIKE '%llama-guard%' OR lower(model_id) LIKE '%prompt-guard%'
               OR lower(model_id) LIKE '%safeguard%' OR lower(model_id) LIKE '%-flashx%' OR lower(model_id) LIKE '%glm-5.3%'
               OR lower(model_id) LIKE '%toolcall%')
    """)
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
                "INSERT INTO api_keys (id, name, owner, role, token, enabled, rpm_limit, created_at, persona, avatar_b64) VALUES (?,?,?,?,?,1,?,?,?,?)",
                (
                    kid, ident["name"], ident["owner"], ident.get("role", "user"), tok,
                    int(ident.get("rpm_limit", 60)), now,
                    ident.get("persona", "") or "", ident.get("avatar_b64", "") or "",
                ),
            )
        else:
            conn.execute(
                """
                UPDATE api_keys
                SET name=?, owner=?, role=?,
                    persona=CASE WHEN ?!='' THEN ? ELSE COALESCE(persona,'') END,
                    avatar_b64=CASE WHEN ?!='' THEN ? ELSE COALESCE(avatar_b64,'') END
                WHERE id=?
                """,
                (
                    ident["name"], ident["owner"], ident.get("role", "user"),
                    ident.get("persona", "") or "", ident.get("persona", "") or "",
                    ident.get("avatar_b64", "") or "", ident.get("avatar_b64", "") or "",
                    kid,
                ),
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
        "purpose": "OpenAI-compatible firm-wide LLM router with automatic free-tier failover, native web_search (Parallel Search MCP), and per-caller audit logging.",
        "endpoints": {
            "public_base_url": "https://ai.rohan.run.place/v1",
            "internal_tailscale_url": "http://100.100.224.19:4000/v1",
            "health": "https://ai.rohan.run.place/health",
            "chat_completions": "https://ai.rohan.run.place/v1/chat/completions",
            "responses": "https://ai.rohan.run.place/v1/responses",
            "models": "https://ai.rohan.run.place/v1/models",
            "web_search_public": "https://ai.rohan.run.place/v1/tools/search",
            "web_search_alias": "https://ai.rohan.run.place/v1/tools/web_search",
            "web_search_internal": "http://100.100.224.19:4000/v1/tools/search",
            "web_fetch_public": "https://ai.rohan.run.place/v1/tools/fetch",
            "web_fetch_internal": "http://100.100.224.19:4000/v1/tools/fetch",
            "internal_hub_search": "http://internal/api/search",
            "internal_hub_fetch": "http://internal/api/fetch",
            "audit_json": "https://ai.rohan.run.place/api/audit?hours=24&include_probes=0",
            "audit_csv": "https://ai.rohan.run.place/api/audit?hours=24&include_probes=0&format=csv",
            "portal_ui": "https://ai.rohan.run.place/",
        },
        "auth": {
            "header": "Authorization: Bearer <YOUR_FIRM_VIRTUAL_KEY>",
            "notes": "No Authelia cookie needed for /v1/* or /health. Use your sk-firm-* virtual key externally; /v1/tools/* is also accessible keyless from internal/Tailscale networks.",
        },
        "web_search_tool": {
            "driver": "Parallel Search MCP (https://search.parallel.ai/mcp, $0 primary) -> DeepSeek Tools API (https://api.deepseek.com/v1/tools, automatic rate-limit/error rollover)",
            "openai_chat_completions": "Pass tools=[{\"type\":\"web_search\"}] (or web_search_options={}) in POST /v1/chat/completions",
            "openai_responses": "Pass tools=[{\"type\":\"web_search\"}] in POST /v1/responses",
            "rest_endpoints": "GET/POST /v1/tools/search, /v1/tools/web_search, /v1/web_search, /v1/tools/fetch",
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
        "curl_example": "curl -sS https://ai.rohan.run.place/v1/chat/completions -H \"Content-Type: application/json\" -H \"Authorization: Bearer sk-firm-YOUR_KEY\" -d '{\"model\":\"firm/fast\",\"tools\":[{\"type\":\"web_search\"}],\"messages\":[{\"role\":\"user\",\"content\":\"What is the latest Python release?\"}],\"max_tokens\":512}'",
    }



SEARCH_CACHE_TTL_SEC = int(os.getenv("SEARCH_CACHE_TTL_SEC", "900"))
PARALLEL_MCP_URL = os.getenv("PARALLEL_MCP_URL", "https://search.parallel.ai/mcp")
DEEPSEEK_TOOLS_BASE = "https://api.deepseek.com/v1/tools"
_PARALLEL_SESSION_TTL_SEC = int(os.getenv("PARALLEL_SESSION_TTL_SEC", "1200"))
_PARALLEL_SESSION_LOCK = asyncio.Lock()
_parallel_mcp_session: Dict[str, Any] = {"id": "", "created_at": 0.0}
_parallel_search_health: Dict[str, Any] = {"cooldown_until": 0.0, "failures": 0, "last_error": ""}
_INTERNAL_NETS = (
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("::1/128"),
)


def _is_internal_ip(ip_str: str) -> bool:
    s = (ip_str or "").split(",")[0].strip()
    if not s:
        return False
    try:
        addr = ipaddress.ip_address(s)
        return any(addr in net for net in _INTERNAL_NETS)
    except ValueError:
        return False


def _resolve_tools_caller(request: Request, authorization: Optional[str], remote_user: Optional[str]) -> Tuple[str, str, int, str]:
    """Allow keyless access from internal/Tailscale/Docker networks; require key or SSO externally."""
    if authorization and authorization.lower().startswith("bearer "):
        kid, owner, rpm = authenticate_v1(authorization, remote_user)
        cip = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
        return kid, owner, rpm, cip
    if remote_user:
        cip = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
        return f"sso-{remote_user}", remote_user, 60, cip
    fwd = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
    peer = request.client.host if request.client else ""
    if _is_internal_ip(peer) and (not fwd or _is_internal_ip(fwd)):
        caller = (request.headers.get("x-caller-name") or "").strip() or (fwd or peer or "internal")
        return f"internal-{caller}", caller, 60, (fwd or peer)
    raise HTTPException(status_code=401, detail="Internal network, Authelia SSO, or Firm virtual key required")


def _log_tool_call(
    key_id: str,
    caller_name: str,
    tool_name: str,
    upstream_model: str,
    status_code: int,
    latency_ms: int,
    client_ip: str,
    error_detail: str = "",
    provider_id: str = "parallel-search",
    fallback_count: int = 0,
) -> None:
    try:
        conn = db()
        conn.execute(
            """INSERT INTO request_logs
               (ts, key_id, caller_name, requested_model, provider_id, upstream_model,
                status_code, latency_ms, prompt_tokens, completion_tokens, total_tokens,
                fallback_count, error_detail, request_id, client_ip, is_stream, attempt_index)
               VALUES (?,?,?,?,?,?,?,?,0,0,0,?,?,?,?,0,?)""",
            (
                time.time(), key_id, caller_name, tool_name, provider_id, upstream_model,
                status_code, latency_ms, fallback_count, error_detail[:400],
                f"tool-{secrets.token_hex(6)}", client_ip, fallback_count,
            ),
        )
        conn.commit()
        conn.close()
    except Exception:
        pass


def _parallel_session_id_for(caller_id: str, explicit_sid: str = "") -> str:
    s = (explicit_sid or "").strip()
    if len(s) >= 8:
        return s[:100]
    day_bucket = time.strftime("%Y-%m-%d", time.gmtime())
    return hashlib.sha256(f"firm-gw:{caller_id}:{day_bucket}".encode()).hexdigest()[:32]


def _parse_mcp_jsonrpc(resp: httpx.Response) -> dict:
    ct = (resp.headers.get("content-type") or "").lower()
    if "text/event-stream" in ct:
        last_obj: Dict[str, Any] = {}
        for line in resp.text.splitlines():
            s = line.strip()
            if s.startswith("data:"):
                payload = s[5:].strip()
                if payload and payload != "[DONE]":
                    try:
                        obj = json.loads(payload)
                        if isinstance(obj, dict):
                            last_obj = obj
                    except Exception:
                        pass
        return last_obj
    return resp.json()


async def _parallel_init_session(force: bool = False) -> str:
    assert _http is not None
    async with _PARALLEL_SESSION_LOCK:
        now = time.time()
        if (
            not force
            and _parallel_mcp_session["id"]
            and (now - float(_parallel_mcp_session["created_at"])) < _PARALLEL_SESSION_TTL_SEC
        ):
            return _parallel_mcp_session["id"]
        resp = await _http.post(
            PARALLEL_MCP_URL,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json, text/event-stream",
            },
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2024-11-05",
                    "capabilities": {},
                    "clientInfo": {"name": "firm-ai-gateway", "version": "1.0"},
                },
            },
            timeout=20.0,
        )
        if resp.status_code != 200:
            raise HTTPException(status_code=502, detail=f"Parallel MCP init failed: HTTP {resp.status_code} {resp.text[:250]}")
        sid = (resp.headers.get("mcp-session-id") or "").strip()
        if not sid:
            raise HTTPException(status_code=502, detail="Parallel MCP init returned no Mcp-Session-Id")
        _parallel_mcp_session["id"] = sid
        _parallel_mcp_session["created_at"] = now
        return sid


async def _parallel_mcp_call(tool_name: str, arguments: dict) -> dict:
    assert _http is not None
    sid = await _parallel_init_session(force=False)
    for attempt in range(2):
        hdrs = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
            "Mcp-Session-Id": sid,
        }
        rpc_body = {
            "jsonrpc": "2.0",
            "id": int(time.time() * 1000) % 1000000 + 1,
            "method": "tools/call",
            "params": {"name": tool_name, "arguments": arguments},
        }
        resp = await _http.post(PARALLEL_MCP_URL, headers=hdrs, json=rpc_body, timeout=35.0)
        if resp.status_code in (400, 401, 404) and attempt == 0:
            sid = await _parallel_init_session(force=True)
            continue
        if resp.status_code == 429:
            raise HTTPException(status_code=429, detail=f"Parallel MCP rate limit: {resp.text[:300]}")
        if resp.status_code != 200:
            raise HTTPException(status_code=resp.status_code, detail=f"Parallel MCP {tool_name} failed: {resp.text[:350]}")
        rpc = _parse_mcp_jsonrpc(resp)
        if "error" in rpc and rpc["error"]:
            err = rpc["error"]
            msg = err.get("message") if isinstance(err, dict) else str(err)
            if attempt == 0 and "session" in str(msg).lower():
                sid = await _parallel_init_session(force=True)
                continue
            raise HTTPException(status_code=502, detail=f"Parallel MCP error: {msg}")
        res = rpc.get("result") or {}
        if res.get("isError"):
            txt = ""
            for c in res.get("content") or []:
                if isinstance(c, dict) and c.get("text"):
                    txt += c["text"]
            raise HTTPException(status_code=502, detail=f"Parallel MCP tool error: {txt[:350]}")
        if isinstance(res.get("structuredContent"), dict):
            return res["structuredContent"]
        for c in res.get("content") or []:
            if isinstance(c, dict) and c.get("type") == "text" and c.get("text"):
                try:
                    parsed = json.loads(c["text"])
                    if isinstance(parsed, dict):
                        return parsed
                except Exception:
                    return {"text": c["text"], "results": []}
        return {"results": []}
    raise HTTPException(status_code=502, detail=f"Parallel MCP {tool_name} failed after session refresh")


def _normalize_parallel_search_result(
    raw: dict,
    query: str,
    objective: str,
    count: int,
    need_content: bool,
    lat: int,
    caller: str,
) -> dict:
    items = raw.get("results") or []
    normalized: List[Dict[str, Any]] = []
    for idx, item in enumerate(items[:count]):
        if not isinstance(item, dict):
            continue
        url_str = str(item.get("url") or "")
        host = urlparse(url_str).netloc.lower() if url_str else ""
        if host.startswith("www."):
            host = host[4:]
        excerpts = [str(e).strip() for e in (item.get("excerpts") or []) if str(e).strip()]
        joined = "\n\n".join(excerpts)
        snippet = (excerpts[0][:320] if excerpts else "")
        pub_date = item.get("publish_date")
        normalized.append({
            "title": str(item.get("title") or ""),
            "url": url_str,
            "site_name": host,
            "date": pub_date,
            "publish_date": pub_date,
            "rerank_score": round(max(0.5, 2.5 - 0.15 * idx), 2),
            "snippet": snippet,
            "summary": joined,
            "excerpts": excerpts,
            "content": joined if need_content else "",
        })
    search_id = str(raw.get("search_id") or "")
    return {
        "query": query,
        "objective": objective,
        "search_id": search_id,
        "results": normalized,
        "x_firm_search": {
            "cached": False,
            "provider": "parallel-search",
            "latency_ms": lat,
            "caller": caller,
            "search_id": search_id,
        },
    }


def _normalize_parallel_fetch_result(raw: dict, url: str, lat: int, caller: str) -> dict:
    items = raw.get("results") or []
    first = items[0] if items and isinstance(items[0], dict) else {}
    excerpts = [str(e).strip() for e in (first.get("excerpts") or []) if str(e).strip()]
    full_c = str(first.get("full_content") or "").strip()
    content = full_c or "\n\n".join(excerpts)
    extract_id = str(raw.get("extract_id") or "")
    return {
        "url": str(first.get("url") or url),
        "title": str(first.get("title") or ""),
        "publish_date": first.get("publish_date"),
        "content": content,
        "excerpts": excerpts,
        "extract_id": extract_id,
        "results": items,
        "errors": raw.get("errors") or [],
        "x_firm_search": {
            "cached": False,
            "provider": "parallel-search",
            "latency_ms": lat,
            "caller": caller,
            "extract_id": extract_id,
        },
    }


def _normalize_deepseek_search_result(
    raw: dict,
    query: str,
    objective: str,
    count: int,
    need_content: bool,
    lat: int,
    caller: str,
    fallback_from: str = "parallel-search",
) -> dict:
    items = raw.get("results") or []
    normalized: List[Dict[str, Any]] = []
    for item in items[:count]:
        if not isinstance(item, dict):
            continue
        summary = str(item.get("summary") or "").strip()
        snippet = str(item.get("snippet") or "").strip()
        content = str(item.get("content") or "").strip()
        excerpts = [x for x in (summary or snippet, content[:1500] if content and content != summary else "") if x]
        d_item = dict(item)
        d_item.setdefault("publish_date", item.get("date"))
        d_item.setdefault("excerpts", excerpts)
        if not need_content and "content" not in d_item:
            d_item["content"] = ""
        normalized.append(d_item)
    return {
        "query": query,
        "objective": objective,
        "results": normalized,
        "x_firm_search": {
            "cached": False,
            "provider": "deepseek",
            "fallback": True,
            "fallback_from": fallback_from,
            "latency_ms": lat,
            "caller": caller,
        },
    }


def _normalize_deepseek_fetch_items(
    raw_items: List[Tuple[str, dict]],
    lat: int,
    caller: str,
    fallback_from: str = "parallel-search",
) -> dict:
    items: List[Dict[str, Any]] = []
    for url, raw in raw_items:
        content = str(raw.get("content") or "").strip()
        title = str(raw.get("title") or "").strip()
        excerpts = [content[:2000]] if content else []
        items.append({
            "url": str(raw.get("url") or url),
            "title": title,
            "publish_date": raw.get("date"),
            "excerpts": excerpts,
            "full_content": content,
        })
    first = items[0] if items else {}
    return {
        "url": str(first.get("url") or (raw_items[0][0] if raw_items else "")),
        "title": str(first.get("title") or ""),
        "publish_date": first.get("publish_date"),
        "content": str(first.get("full_content") or ""),
        "excerpts": first.get("excerpts") or [],
        "results": items,
        "errors": [],
        "x_firm_search": {
            "cached": False,
            "provider": "deepseek",
            "fallback": True,
            "fallback_from": fallback_from,
            "latency_ms": lat,
            "caller": caller,
        },
    }


async def _deepseek_tool_fallback(
    kind: str,
    mcp_args: dict,
    norm_meta: dict,
    key_id: str,
    caller: str,
    client_ip: str,
    fallback_count: int = 1,
) -> dict:
    assert _http is not None
    ds_key = (os.getenv("DEEPSEEK_API_KEY") or "").strip()
    if not ds_key:
        raise HTTPException(status_code=503, detail="DeepSeek fallback key not configured on gateway")

    hdrs = {
        "Authorization": f"Bearer {ds_key}",
        "Content-Type": "application/json",
        "Accept": "application/json",
    }
    t0 = time.monotonic()
    if kind == "search":
        q_raw = str(norm_meta.get("query") or "").strip()
        sq = mcp_args.get("search_queries") or []
        if not q_raw and sq:
            q_raw = str(sq[0]).strip()
        ds_payload: Dict[str, Any] = {
            "query": q_raw[:128],
            "count": max(1, min(50, int(norm_meta.get("count") or 10))),
            "need_content": bool(norm_meta.get("need_content", False)),
        }
        obj = str(mcp_args.get("objective") or "").strip()
        if obj and obj != q_raw:
            ds_payload["ori_question"] = obj[:128]
        try:
            resp = await _http.post(f"{DEEPSEEK_TOOLS_BASE}/search", headers=hdrs, json=ds_payload, timeout=30.0)
        except Exception as exc:
            lat = int((time.monotonic() - t0) * 1000)
            _log_tool_call(key_id, caller, "firm/search", "deepseek-tools-search", 504, lat, client_ip, str(exc), provider_id="console-deepseek", fallback_count=fallback_count)
            raise HTTPException(status_code=504, detail=f"DeepSeek search fallback failed: {exc}")
        lat = int((time.monotonic() - t0) * 1000)
        if resp.status_code != 200:
            err = resp.text[:400]
            _log_tool_call(key_id, caller, "firm/search", "deepseek-tools-search", resp.status_code, lat, client_ip, err, provider_id="console-deepseek", fallback_count=fallback_count)
            raise HTTPException(status_code=resp.status_code, detail=err)
        _log_tool_call(key_id, caller, "firm/search", "deepseek-tools-search", 200, lat, client_ip, provider_id="console-deepseek", fallback_count=fallback_count)
        return _normalize_deepseek_search_result(
            resp.json(),
            query=q_raw,
            objective=obj or q_raw,
            count=ds_payload["count"],
            need_content=ds_payload["need_content"],
            lat=lat,
            caller=caller,
        )

    urls = [str(u).strip()[:8192] for u in (mcp_args.get("urls") or []) if str(u).strip().startswith(("http://", "https://"))][:3]
    if not urls and norm_meta.get("url"):
        urls = [str(norm_meta["url"])[:8192]]
    if not urls:
        raise HTTPException(status_code=400, detail="Valid http/https url required")

    async def _fetch_one(u: str) -> Tuple[str, Optional[dict], int, str]:
        try:
            r = await _http.post(f"{DEEPSEEK_TOOLS_BASE}/fetch", headers=hdrs, json={"url": u}, timeout=30.0)
            if r.status_code == 200:
                return u, r.json(), 200, ""
            return u, None, r.status_code, r.text[:400]
        except Exception as exc:
            return u, None, 504, str(exc)

    fetched = await asyncio.gather(*[_fetch_one(u) for u in urls])
    lat = int((time.monotonic() - t0) * 1000)
    ok_items = [(u, d) for (u, d, sc, _e) in fetched if sc == 200 and isinstance(d, dict)]
    if not ok_items:
        _u0, _d0, sc0, err0 = fetched[0]
        _log_tool_call(key_id, caller, "firm/fetch", "deepseek-tools-fetch", sc0, lat, client_ip, err0, provider_id="console-deepseek", fallback_count=fallback_count)
        raise HTTPException(status_code=sc0, detail=err0)
    _log_tool_call(key_id, caller, "firm/fetch", "deepseek-tools-fetch", 200, lat, client_ip, provider_id="console-deepseek", fallback_count=fallback_count)
    return _normalize_deepseek_fetch_items(ok_items, lat=lat, caller=caller)


async def _parallel_tool_cached(
    kind: str,
    mcp_args: dict,
    norm_meta: dict,
    key_id: str,
    caller: str,
    client_ip: str,
) -> Tuple[dict, bool]:
    cache_input = {"kind": kind, "args": {k: v for k, v in mcp_args.items() if k != "session_id"}, "meta": norm_meta}
    ckey = hashlib.sha256(json.dumps(cache_input, sort_keys=True).encode()).hexdigest()
    now = time.time()
    conn = db()
    row = conn.execute("SELECT response_json, created_at FROM search_cache WHERE cache_key=?", (ckey,)).fetchone()
    conn.close()
    if row and (now - float(row["created_at"])) <= SEARCH_CACHE_TTL_SEC:
        data = json.loads(row["response_json"])
        if isinstance(data, dict):
            data.setdefault("x_firm_search", {})
            if isinstance(data["x_firm_search"], dict):
                data["x_firm_search"].setdefault("provider", "parallel-search")
                data["x_firm_search"].update({"cached": True, "latency_ms": 1, "caller": caller})
        return data, True

    mcp_tool = "web_search" if kind == "search" else "web_fetch"
    ds_key = (os.getenv("DEEPSEEK_API_KEY") or "").strip()
    in_cooldown = now < float(_parallel_search_health.get("cooldown_until") or 0.0)
    data: Optional[dict] = None
    cache_kind = f"parallel_{kind}"

    if not in_cooldown or not ds_key:
        t0 = time.monotonic()
        try:
            raw = await _parallel_mcp_call(mcp_tool, mcp_args)
            lat = int((time.monotonic() - t0) * 1000)
            _parallel_search_health["failures"] = 0
            _parallel_search_health["cooldown_until"] = 0.0
            _parallel_search_health["last_error"] = ""
            _log_tool_call(key_id, caller, f"firm/{kind}", f"parallel-mcp-{mcp_tool}", 200, lat, client_ip, provider_id="parallel-search")
            if kind == "search":
                data = _normalize_parallel_search_result(
                    raw,
                    query=norm_meta.get("query", ""),
                    objective=mcp_args.get("objective", ""),
                    count=int(norm_meta.get("count", 10)),
                    need_content=bool(norm_meta.get("need_content", False)),
                    lat=lat,
                    caller=caller,
                )
            else:
                data = _normalize_parallel_fetch_result(raw, url=norm_meta.get("url", ""), lat=lat, caller=caller)
        except HTTPException as exc:
            lat = int((time.monotonic() - t0) * 1000)
            fails = int(_parallel_search_health.get("failures") or 0) + 1
            _parallel_search_health["failures"] = fails
            _parallel_search_health["last_error"] = f"HTTP {exc.status_code}: {exc.detail}"[:250]
            if exc.status_code == 429:
                cd = min(600, 120 * (2 ** min(fails - 1, 2)))
                _parallel_search_health["cooldown_until"] = time.time() + cd
            elif exc.status_code >= 500:
                _parallel_search_health["cooldown_until"] = time.time() + min(120, 30 * fails)
            _log_tool_call(key_id, caller, f"firm/{kind}", f"parallel-mcp-{mcp_tool}", exc.status_code, lat, client_ip, str(exc.detail), provider_id="parallel-search")
            if not ds_key:
                raise
            data = await _deepseek_tool_fallback(kind, mcp_args, norm_meta, key_id, caller, client_ip, fallback_count=1)
            cache_kind = f"deepseek_{kind}"
        except Exception as exc:
            lat = int((time.monotonic() - t0) * 1000)
            fails = int(_parallel_search_health.get("failures") or 0) + 1
            _parallel_search_health["failures"] = fails
            _parallel_search_health["last_error"] = str(exc)[:250]
            _parallel_search_health["cooldown_until"] = time.time() + min(120, 30 * fails)
            _log_tool_call(key_id, caller, f"firm/{kind}", f"parallel-mcp-{mcp_tool}", 504, lat, client_ip, str(exc), provider_id="parallel-search")
            if not ds_key:
                raise HTTPException(status_code=504, detail=f"Parallel {kind} failed: {exc}")
            data = await _deepseek_tool_fallback(kind, mcp_args, norm_meta, key_id, caller, client_ip, fallback_count=1)
            cache_kind = f"deepseek_{kind}"
    else:
        data = await _deepseek_tool_fallback(kind, mcp_args, norm_meta, key_id, caller, client_ip, fallback_count=1)
        cache_kind = f"deepseek_{kind}"

    try:
        conn = db()
        conn.execute(
            "INSERT OR REPLACE INTO search_cache (cache_key, kind, response_json, created_at) VALUES (?,?,?,?)",
            (ckey, cache_kind, json.dumps(data), time.time()),
        )
        conn.execute("DELETE FROM search_cache WHERE created_at < ?", (time.time() - SEARCH_CACHE_TTL_SEC * 4,))
        conn.commit()
        conn.close()
    except Exception:
        pass
    return data, False


async def _parallel_tool_proxy(
    kind: str,
    mcp_args: dict,
    norm_meta: dict,
    request: Request,
    authorization: Optional[str],
    remote_user: Optional[str],
) -> JSONResponse:
    key_id, caller, rpm, client_ip = _resolve_tools_caller(request, authorization, remote_user)
    if not check_rpm(f"tool:{key_id}", min(rpm, 60)):
        raise HTTPException(status_code=429, detail="Search rate limit exceeded (60 RPM)")
    mcp_args["session_id"] = _parallel_session_id_for(key_id, str(mcp_args.get("session_id") or ""))
    data, cached = await _parallel_tool_cached(kind, mcp_args, norm_meta, key_id, caller, client_ip)
    s_meta = (data.get("x_firm_search") or {}) if isinstance(data, dict) else {}
    s_prov = str(s_meta.get("provider") or "parallel-search")
    s_fb = "1" if s_meta.get("fallback") else "0"
    return JSONResponse(
        data,
        headers={
            "X-Firm-Cache": "HIT" if cached else "MISS",
            "X-Firm-Caller": caller,
            "X-Firm-Search-Provider": s_prov,
            "X-Firm-Search-Fallbacks": s_fb,
        },
    )


def _build_search_args_from_body(body: dict) -> Tuple[dict, dict]:
    raw_sq = body.get("search_queries")
    search_queries: List[str] = []
    if isinstance(raw_sq, list):
        search_queries = [str(x).strip()[:200] for x in raw_sq if str(x).strip()][:5]
    query = str(body.get("query") or body.get("q") or "").strip()
    if not search_queries:
        if not query:
            raise HTTPException(status_code=400, detail="Missing query or search_queries")
        search_queries = [query[:200]]
    elif not query:
        query = search_queries[0]
    objective = str(body.get("objective") or body.get("ori_question") or query).strip()[:500]
    count = max(1, min(50, int(body.get("count") or 10)))
    need_content = bool(body.get("need_content", False))
    mcp_args: Dict[str, Any] = {
        "objective": objective,
        "search_queries": search_queries,
    }
    if body.get("session_id"):
        mcp_args["session_id"] = str(body["session_id"])
    if body.get("model_name"):
        mcp_args["model_name"] = str(body["model_name"])[:100]
    return mcp_args, {"query": query[:200], "count": count, "need_content": need_content}


@app.post("/v1/tools/search")
@app.post("/v1/tools/web_search")
@app.post("/v1/web_search")
async def tools_search_post(request: Request, authorization: Optional[str] = Header(None), remote_user: Optional[str] = Header(None)):
    body = await request.json()
    mcp_args, norm_meta = _build_search_args_from_body(body if isinstance(body, dict) else {})
    return await _parallel_tool_proxy("search", mcp_args, norm_meta, request, authorization, remote_user)


@app.get("/v1/tools/search")
@app.get("/v1/tools/web_search")
@app.get("/v1/web_search")
async def tools_search_get(
    request: Request,
    q: str = "",
    query: str = "",
    objective: str = "",
    count: int = 10,
    need_content: bool = False,
    ori_question: str = "",
    authorization: Optional[str] = Header(None),
    remote_user: Optional[str] = Header(None),
):
    text = (q or query or "").strip()
    if not text:
        raise HTTPException(status_code=400, detail="Missing query parameter 'q'")
    mcp_args, norm_meta = _build_search_args_from_body({
        "query": text,
        "objective": objective or ori_question or text,
        "count": count,
        "need_content": need_content,
    })
    return await _parallel_tool_proxy("search", mcp_args, norm_meta, request, authorization, remote_user)


@app.post("/v1/tools/fetch")
@app.post("/v1/tools/web_fetch")
async def tools_fetch_post(request: Request, authorization: Optional[str] = Header(None), remote_user: Optional[str] = Header(None)):
    body = await request.json()
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="Invalid JSON body")
    raw_urls = body.get("urls")
    urls: List[str] = []
    if isinstance(raw_urls, list):
        urls = [str(u).strip()[:8192] for u in raw_urls if str(u).strip().startswith(("http://", "https://"))][:20]
    url = str(body.get("url") or "").strip()
    if not urls:
        if not url.startswith(("http://", "https://")):
            raise HTTPException(status_code=400, detail="Valid http/https url required")
        urls = [url[:8192]]
    elif not url:
        url = urls[0]
    mcp_args: Dict[str, Any] = {
        "urls": urls,
        "full_content": bool(body.get("full_content", True)),
        "allow_live_fetch": bool(body.get("allow_live_fetch", True)),
    }
    if body.get("objective"):
        mcp_args["objective"] = str(body["objective"])[:200]
    if isinstance(body.get("search_queries"), list):
        sq = [str(x).strip()[:200] for x in body["search_queries"] if str(x).strip()][:5]
        if sq:
            mcp_args["search_queries"] = sq
    if body.get("session_id"):
        mcp_args["session_id"] = str(body["session_id"])
    return await _parallel_tool_proxy("fetch", mcp_args, {"url": url[:8192]}, request, authorization, remote_user)


@app.get("/v1/tools/fetch")
@app.get("/v1/tools/web_fetch")
async def tools_fetch_get(
    request: Request,
    url: str = "",
    objective: str = "",
    full_content: bool = True,
    authorization: Optional[str] = Header(None),
    remote_user: Optional[str] = Header(None),
):
    u = (url or "").strip()
    if not u.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="Valid http/https url required")
    mcp_args: Dict[str, Any] = {
        "urls": [u[:8192]],
        "full_content": bool(full_content),
        "allow_live_fetch": True,
    }
    if objective:
        mcp_args["objective"] = objective[:200]
    return await _parallel_tool_proxy("fetch", mcp_args, {"url": u[:8192]}, request, authorization, remote_user)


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


_REASONING_KEYS = ("reasoning_content", "reasoning_details", "reasoning")
_STRIP_REASONING_PROVS: Set[str] = {"console-groq", "console-cloudflare-workers-ai", "console-z-ai"}
_FLATTEN_CONTENT_PROVS: Set[str] = {"console-cloudflare-workers-ai"}


def _cloudflare_text(content: Any) -> Tuple[str, bool]:
    """Flatten AI-SDK content parts or null content into plain strings."""
    if content is None:
        return "", True
    if isinstance(content, str):
        return content, False
    if isinstance(content, list):
        texts = []
        for part in content:
            if isinstance(part, dict):
                ptype = str(part.get("type") or "")
                if ptype in ("text", "input_text", "output_text"):
                    texts.append(str(part.get("text") or ""))
                elif ptype in ("image_url", "input_image", "image"):
                    texts.append("[image attachment]")
                elif ptype == "tool-result":
                    texts.append(str(part.get("result") or ""))
                elif "text" in part:
                    texts.append(str(part.get("text") or ""))
            elif isinstance(part, str):
                texts.append(part)
        return "\n".join(t for t in texts if t), True
    return str(content), True


def _sanitize_upstream_payload(
    prov: str,
    payload: dict,
    force_strip_reasoning: bool = False,
    force_flatten_content: bool = False,
    force_strip_images: bool = False,
) -> dict:
    """Normalize known provider schema quirks proactively and via learned quirks."""
    strip_r = force_strip_reasoning or (prov in _STRIP_REASONING_PROVS)
    flatten_c = force_flatten_content or (prov in _FLATTEN_CONTENT_PROVS)
    mod_name = str(payload.get("model") or "")
    strip_img = force_strip_images or (prov == "console-z-ai" and not _is_vision_model_id(mod_name))
    out = dict(payload)
    changed = False

    if prov == "console-groq":
        for tk in ("max_tokens", "max_completion_tokens"):
            if isinstance(out.get(tk), int) and out[tk] > 16384:
                out[tk] = 16384
                changed = True

    messages = out.get("messages")
    if isinstance(messages, list):
        clean = []
        msg_changed = False
        for msg in messages:
            if not isinstance(msg, dict):
                clean.append(msg)
                continue
            m = dict(msg)
            if strip_r:
                for k in _REASONING_KEYS:
                    if k in m:
                        m.pop(k, None)
                        msg_changed = True
            if flatten_c:
                # Workers AI schemas validate content as a required string (never list or null)
                content, coerced = _cloudflare_text(m.get("content"))
                if coerced or "content" not in m:
                    m["content"] = content
                    msg_changed = True
            elif isinstance(m.get("content"), list):
                new_parts = []
                parts_changed = False
                for part in m["content"]:
                    if isinstance(part, dict):
                        ptype = str(part.get("type") or "")
                        if ptype in ("input_text", "output_text"):
                            p2 = dict(part)
                            p2["type"] = "text"
                            new_parts.append(p2)
                            parts_changed = True
                        elif strip_img and ptype in ("image_url", "input_image", "image"):
                            new_parts.append({"type": "text", "text": "[image attachment]"})
                            parts_changed = True
                        else:
                            new_parts.append(part)
                    else:
                        new_parts.append(part)
                if parts_changed:
                    m["content"] = new_parts
                    msg_changed = True
            clean.append(m)
        if msg_changed:
            out["messages"] = clean
            changed = True

    return out if changed else payload


def _adapt_payload_from_400(prov: str, err_text: str, up_payload: dict) -> Optional[dict]:
    """Adapt payload on reversible HTTP 400 schema rejections and learn the quirk."""
    low = (err_text or "").lower()
    if "max_completion_tokens" in low or "max_tokens" in low:
        match = re.search(r"(?:<=|less than or equal to)\s*(\d+)", low)
        cap = int(match.group(1)) if match else 8192
        cap = max(256, min(cap, 16384))
        patched = dict(up_payload)
        touched = False
        for tk in ("max_tokens", "max_completion_tokens"):
            cur = patched.get(tk)
            if isinstance(cur, int) and cur > cap:
                patched[tk] = cap
                touched = True
            elif isinstance(cur, int) and cap == 8192 and cur > 4096 and not match:
                patched[tk] = 4096
                touched = True
        if touched:
            return patched

    if any(k in low for k in ("reasoning_content", "reasoning_details")) or (
        "unsupported" in low and "reasoning" in low
    ):
        _STRIP_REASONING_PROVS.add(prov)
        return _sanitize_upstream_payload(prov, up_payload, force_strip_reasoning=True)

    if (
        "messages.content.type is invalid" in low
        or "allowed values: ['text']" in low
        or ("image" in low and ("not support" in low or "invalid" in low or "text only" in low))
    ):
        return _sanitize_upstream_payload(prov, up_payload, force_flatten_content=True, force_strip_images=True)

    if (
        "'array' not in 'string'" in low
        or "'string' not in 'null'" in low
        or "required properties at '/messages" in low
        or ("content" in low and "must be a string" in low)
    ):
        _FLATTEN_CONTENT_PROVS.add(prov)
        return _sanitize_upstream_payload(prov, up_payload, force_flatten_content=True)

    return None


async def _send_attempt(url: str, hdrs: dict, prov: str, up_payload: dict, is_stream: bool):
    """Execute one upstream HTTP attempt with a single adaptive 400 retry if fixable."""
    assert _http is not None
    if not is_stream:
        resp = await _http.post(url, headers=hdrs, json=up_payload)
        if resp.status_code == 400:
            adapted = _adapt_payload_from_400(prov, resp.text, up_payload)
            if adapted is not None:
                resp = await _http.post(url, headers=hdrs, json=adapted)
        return resp

    req = _http.build_request("POST", url, headers=hdrs, json=up_payload)
    resp = await _http.send(req, stream=True)
    if resp.status_code == 400:
        err_bytes = await resp.aread()
        await resp.aclose()
        err_txt = err_bytes.decode("utf-8", "ignore")
        adapted = _adapt_payload_from_400(prov, err_txt, up_payload)
        if adapted is not None:
            req2 = _http.build_request("POST", url, headers=hdrs, json=adapted)
            return await _http.send(req2, stream=True), None
        return None, (400, err_txt[:350])
    return resp, None


_WEB_SEARCH_TOOL_TYPES: Set[str] = {
    "web_search",
    "web_search_preview",
    "web_search_preview_2025_03_11",
    "web_search_2025_08_26",
}


def _extract_web_search_request(payload: dict, request: Request) -> Tuple[bool, dict, List[dict]]:
    """Detect OpenAI built-in web_search tools or web_search_options; preserve user function tools."""
    raw_tools = payload.get("tools")
    user_tools: List[dict] = []
    search_cfg: dict = {}
    has_builtin_ws = False

    if isinstance(raw_tools, list):
        for t in raw_tools:
            if not isinstance(t, dict):
                continue
            ttype = str(t.get("type") or "").strip().lower()
            if ttype in _WEB_SEARCH_TOOL_TYPES:
                has_builtin_ws = True
                if not search_cfg:
                    search_cfg = dict(t)
            else:
                user_tools.append(t)

    ws_opts = payload.get("web_search_options")
    if isinstance(ws_opts, dict) or ws_opts is True:
        has_builtin_ws = True
        if isinstance(ws_opts, dict):
            search_cfg.update(ws_opts)

    hdr_ws = (request.headers.get("x-firm-web-search") or "").strip().lower()
    if (
        payload.get("enable_web_search")
        or payload.get("web_search") is True
        or isinstance(payload.get("web_search"), dict)
        or payload.get("use_web_search") is True
        or hdr_ws in ("1", "true", "yes")
    ):
        has_builtin_ws = True

    return has_builtin_ws, search_cfg, user_tools


async def _execute_internal_parallel_tool(
    fn_name: str,
    raw_args: Any,
    ws_tool_name: str,
    wf_tool_name: str,
    key_id: str,
    caller: str,
    client_ip: str,
) -> Tuple[dict, List[Dict[str, str]], List[str]]:
    """Execute one server-side web_search or web_fetch call against Parallel Search MCP."""
    if isinstance(raw_args, str):
        try:
            args = json.loads(raw_args) if raw_args.strip() else {}
        except Exception:
            args = {"query": raw_args.strip()}
    elif isinstance(raw_args, dict):
        args = raw_args
    else:
        args = {}

    sid = _parallel_session_id_for(key_id)
    citations: List[Dict[str, str]] = []
    queries_used: List[str] = []

    if fn_name == ws_tool_name:
        sq_raw = args.get("search_queries")
        sq: List[str] = []
        if isinstance(sq_raw, list):
            sq = [str(x).strip()[:200] for x in sq_raw if str(x).strip()][:5]
        q_str = str(args.get("query") or args.get("q") or "").strip()
        if not sq and q_str:
            sq = [q_str[:200]]
        obj = str(args.get("objective") or q_str or (sq[0] if sq else "")).strip()[:500]
        if not sq and obj:
            sq = [obj[:200]]
        if not sq:
            return {"error": "Missing search_queries or objective"}, citations, queries_used
        queries_used.extend(sq)
        mcp_args = {"objective": obj, "search_queries": sq, "session_id": sid}
        try:
            data, _ = await _parallel_tool_cached(
                "search",
                mcp_args,
                {"query": sq[0], "count": 8, "need_content": False},
                key_id,
                caller,
                client_ip,
            )
            results = []
            for r in (data.get("results") or [])[:5]:
                u = str(r.get("url") or "")
                t = str(r.get("title") or "")
                if u:
                    citations.append({"url": u, "title": t})
                results.append({
                    "title": t,
                    "url": u,
                    "publish_date": r.get("publish_date"),
                    "excerpts": [str(e)[:450] for e in (r.get("excerpts") or [])[:2]],
                })
            s_meta = (data.get("x_firm_search") or {}) if isinstance(data, dict) else {}
            s_prov = str(s_meta.get("provider") or "parallel-search")
            return {
                "provider": s_prov,
                "fallback": bool(s_meta.get("fallback")),
                "search_id": data.get("search_id") or "",
                "results": results,
            }, citations, queries_used
        except HTTPException as exc:
            return {"error": str(exc.detail)}, citations, queries_used
        except Exception as exc:
            return {"error": str(exc)}, citations, queries_used

    # wf_tool_name
    urls_raw = args.get("urls")
    urls: List[str] = []
    if isinstance(urls_raw, list):
        urls = [str(u).strip()[:8192] for u in urls_raw if str(u).strip().startswith(("http://", "https://"))][:5]
    single_u = str(args.get("url") or "").strip()
    if not urls and single_u.startswith(("http://", "https://")):
        urls = [single_u[:8192]]
    if not urls:
        return {"error": "Missing valid http/https urls"}, citations, queries_used
    mcp_args = {
        "urls": urls,
        "full_content": bool(args.get("full_content", False)),
        "allow_live_fetch": True,
        "session_id": sid,
    }
    if args.get("objective"):
        mcp_args["objective"] = str(args["objective"])[:200]
    try:
        data, _ = await _parallel_tool_cached(
            "fetch",
            mcp_args,
            {"url": urls[0]},
            key_id,
            caller,
            client_ip,
        )
        out_items = []
        for item in (data.get("results") or [])[:5]:
            if not isinstance(item, dict):
                continue
            u = str(item.get("url") or "")
            t = str(item.get("title") or "")
            if u:
                citations.append({"url": u, "title": t})
            out_items.append({
                "url": u,
                "title": t,
                "excerpts": (item.get("excerpts") or [])[:5],
                "content": str(item.get("full_content") or "")[:6000],
            })
        if not out_items and data.get("content"):
            citations.append({"url": urls[0], "title": str(data.get("title") or "")})
            out_items.append({"url": urls[0], "title": data.get("title") or "", "content": str(data.get("content") or "")[:6000]})
        s_meta = (data.get("x_firm_search") or {}) if isinstance(data, dict) else {}
        s_prov = str(s_meta.get("provider") or "parallel-search")
        return {
            "provider": s_prov,
            "fallback": bool(s_meta.get("fallback")),
            "results": out_items,
        }, citations, queries_used
    except HTTPException as exc:
        return {"error": str(exc.detail)}, citations, queries_used
    except Exception as exc:
        return {"error": str(exc)}, citations, queries_used


async def _call_upstream_chat_once(
    candidates: List[Dict[str, Any]],
    base_payload: dict,
    access: str,
    org_id: str,
    key_id: str,
    caller: str,
    requested_model: str,
    req_id: str,
    client_ip: str,
    est_tokens: int,
    skip_providers: Set[str],
    attempt_start: int = 0,
) -> Tuple[dict, dict, int, int, int, List[str]]:
    """Run one non-streaming chat completion turn across healthy candidates with failover."""
    errors: List[str] = []
    attempt_num = attempt_start
    for cand in candidates:
        prov = cand["provider_id"]
        if prov in skip_providers:
            continue
        mod = cand["model_id"]
        idx = attempt_num
        attempt_num += 1
        url = cand["base_url"].rstrip("/") + "/chat/completions"
        up_payload = dict(base_payload)
        up_payload["model"] = mod
        up_payload["stream"] = False
        up_payload = _sanitize_upstream_payload(prov, up_payload)
        t0 = time.monotonic()
        try:
            hdrs = upstream_request_headers(prov, cand.get("auth_header") or "x-org-id", access, org_id)
            resp = await _send_attempt(url, hdrs, prov, up_payload, is_stream=False)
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
                    est_tokens=est_tokens,
                )
                return data, cand, idx, lat, attempt_num, errors
            err_txt = resp.text[:350]
            if record_outcome(
                cand.get("id"), prov, mod, key_id, caller, requested_model,
                resp.status_code, lat, fallback_count=idx, error_detail=err_txt,
                request_id=req_id, client_ip=client_ip, is_stream=0, attempt_index=idx,
                est_tokens=est_tokens,
            ):
                skip_providers.add(prov)
                if resp.status_code == 401:
                    _skip_failure_domain(skip_providers, candidates, prov, cand)
            errors.append(f"{prov}/{mod}: HTTP {resp.status_code}")
        except Exception as exc:
            lat = int((time.monotonic() - t0) * 1000)
            if record_outcome(
                cand.get("id"), prov, mod, key_id, caller, requested_model,
                504, lat, fallback_count=idx, error_detail=str(exc),
                request_id=req_id, client_ip=client_ip, is_stream=0, attempt_index=idx,
                est_tokens=est_tokens,
            ):
                skip_providers.add(prov)
            errors.append(f"{prov}/{mod}: {exc}")

    raise HTTPException(status_code=502, detail={"message": "All upstream free models failed", "attempts": errors})


def _stream_synthetic_chat_completion(data: dict, headers: Dict[str, str]) -> StreamingResponse:
    """Emit valid OpenAI SSE chunks from a completed non-streaming chat completion payload."""
    choices = data.get("choices") or [{}]
    msg = (choices[0].get("message") or {}) if choices else {}
    content = str(msg.get("content") or "")
    tool_calls = msg.get("tool_calls")
    finish_reason = choices[0].get("finish_reason") or ("tool_calls" if tool_calls else "stop")
    cid = data.get("id") or f"chatcmpl-{secrets.token_hex(8)}"
    created = int(data.get("created") or time.time())
    model_name = data.get("model") or "firm/auto"

    async def iter_sse():
        first_delta: Dict[str, Any] = {"role": "assistant"}
        if not content and not tool_calls:
            first_delta["content"] = ""
        first_chunk = {
            "id": cid, "object": "chat.completion.chunk", "created": created, "model": model_name,
            "choices": [{"index": 0, "delta": first_delta, "finish_reason": None}],
        }
        yield ("data: " + json.dumps(first_chunk, separators=(",", ":")) + "\n\n").encode("utf-8")

        if tool_calls:
            tc_deltas = []
            for ti, tc in enumerate(tool_calls):
                tc_deltas.append({"index": ti, **tc})
            tc_chunk = {
                "id": cid, "object": "chat.completion.chunk", "created": created, "model": model_name,
                "choices": [{"index": 0, "delta": {"tool_calls": tc_deltas}, "finish_reason": None}],
            }
            yield ("data: " + json.dumps(tc_chunk, separators=(",", ":")) + "\n\n").encode("utf-8")
        elif content:
            step = 160
            for pos in range(0, len(content), step):
                part = content[pos:pos + step]
                c_chunk = {
                    "id": cid, "object": "chat.completion.chunk", "created": created, "model": model_name,
                    "choices": [{"index": 0, "delta": {"content": part}, "finish_reason": None}],
                }
                yield ("data: " + json.dumps(c_chunk, separators=(",", ":")) + "\n\n").encode("utf-8")

        end_chunk: Dict[str, Any] = {
            "id": cid, "object": "chat.completion.chunk", "created": created, "model": model_name,
            "choices": [{"index": 0, "delta": {}, "finish_reason": finish_reason}],
        }
        if data.get("usage"):
            end_chunk["usage"] = data["usage"]
        yield ("data: " + json.dumps(end_chunk, separators=(",", ":")) + "\n\n").encode("utf-8")
        yield b"data: [DONE]\n\n"

    return StreamingResponse(iter_sse(), media_type="text/event-stream", headers=headers)


def _format_web_search_citations(content: str, citations: List[Dict[str, str]]) -> Tuple[str, List[dict]]:
    """Convert Harmony `【...†...】` markers into clickable Markdown links and build url_citation annotations."""
    text = str(content or "")
    if not citations:
        text = re.sub(r"【[^】]*†[^】]*】", "", text).strip()
        return text, []

    def _label_for(c: Dict[str, str]) -> str:
        u = str(c.get("url") or "")
        host = urlparse(u).netloc.lower() if u else ""
        if host.startswith("www."):
            host = host[4:]
        if host:
            return host
        t = str(c.get("title") or "").strip()
        return (t[:32] or "source")

    used_indices: List[int] = []

    def _md_for_idx(idx: int) -> str:
        if 0 <= idx < len(citations):
            if idx not in used_indices:
                used_indices.append(idx)
            c = citations[idx]
            return f" [{_label_for(c)}]({c['url']})"
        return ""

    # Handle grouped consecutive markers e.g. 【web_search†results†0†1】【web_search†results†1†1】
    text = re.sub(r"【[^】]*†results†(\d+)[^】]*】", lambda m: _md_for_idx(int(m.group(1))), text)
    text = re.sub(r"【(\d+)†[^】]*】", lambda m: _md_for_idx(int(m.group(1)) - 1), text)
    text = re.sub(r"【[^】]*†[^】]*】", "", text)
    # Clean up whitespace like "outlets [a](u1) [b](u2)." -> "outlets ([a](u1), [b](u2))."
    text = re.sub(r"\s{2,}", " ", text)
    text = re.sub(r"(\]\([^)]+\))\s+(\[[^\]]+\]\([^)]+\))", r"\1, \2", text)
    text = re.sub(r"\s+([.,;:!?])", r"\1", text).strip()

    has_urls = bool(re.search(r"https?://", text))
    has_sources_sec = bool(re.search(r"(?im)^(#+\s*|\*\*)?sources\b", text))
    if not has_sources_sec or not has_urls:
        chosen = [citations[i] for i in used_indices if 0 <= i < len(citations)]
        for c in citations:
            if len(chosen) >= 5:
                break
            if c not in chosen:
                chosen.append(c)
        if chosen:
            lines = ["", "**Sources:**"]
            for c in chosen[:6]:
                title = (str(c.get("title") or "").strip() or _label_for(c)).replace("[", "(").replace("]", ")")
                lines.append(f"- [{title}]({c['url']})")
            text = (text + "\n" + "\n".join(lines)).strip()

    annotations: List[dict] = []
    for c in citations[:15]:
        u = c["url"]
        pos = text.find(u)
        annotations.append({
            "type": "url_citation",
            "url_citation": {
                "url": u,
                "title": c.get("title") or "",
                "start_index": pos if pos >= 0 else 0,
                "end_index": (pos + len(u)) if pos >= 0 else 0,
            },
        })
    return text, annotations


async def _run_chat_with_web_search(
    payload: dict,
    search_cfg: dict,
    user_tools: List[dict],
    candidates: List[Dict[str, Any]],
    access: str,
    org_id: str,
    key_id: str,
    caller: str,
    requested_model: str,
    req_id: str,
    client_ip: str,
    est_tokens: int,
    is_stream: bool,
):
    """Run an agentic tool-calling loop executing built-in web_search via Parallel Search MCP."""
    user_fn_names = {
        str((t.get("function") or {}).get("name") or "").strip()
        for t in user_tools
        if isinstance(t, dict) and t.get("type") == "function"
    }
    ws_tool_name = "__firm_web_search" if "web_search" in user_fn_names else "web_search"
    wf_tool_name = "__firm_web_fetch" if "web_fetch" in user_fn_names else "web_fetch"

    ws_tool_def = {
        "type": "function",
        "function": {
            "name": ws_tool_name,
            "description": (
                "Search the live web using Parallel Search for current information, facts, documentation, "
                "news, releases, prices, or verification. Provide an atomic objective and 1-3 concise keyword search_queries."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "objective": {
                        "type": "string",
                        "description": "Natural-language description of what the web search is trying to find.",
                    },
                    "search_queries": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "1-3 concise keyword search queries (3-6 words each, no quotes or URL paths after site:).",
                    },
                },
                "required": ["objective", "search_queries"],
            },
        },
    }
    wf_tool_def = {
        "type": "function",
        "function": {
            "name": wf_tool_name,
            "description": "Fetch and read full excerpts or content from specific HTTP/HTTPS URLs returned by web_search.",
            "parameters": {
                "type": "object",
                "properties": {
                    "urls": {
                        "type": "array",
                        "items": {"type": "string"},
                        "description": "HTTP/HTTPS URLs to extract content from.",
                    },
                    "objective": {
                        "type": "string",
                        "description": "What information to extract from the URLs.",
                    },
                    "full_content": {
                        "type": "boolean",
                        "description": "Set true only when full page markdown is needed.",
                    },
                },
                "required": ["urls"],
            },
        },
    }

    working_messages = [dict(m) for m in (payload.get("messages") or []) if isinstance(m, dict)]
    loc_hint = ""
    ul = search_cfg.get("user_location")
    if isinstance(ul, dict):
        loc_parts = [str(ul.get(k) or "").strip() for k in ("city", "region", "country") if ul.get(k)]
        if loc_parts:
            loc_hint = f" User location context: {', '.join(loc_parts)}."

    sys_note = (
        f"You have live web access via `{ws_tool_name}` and `{wf_tool_name}` (powered by Parallel Search). "
        f"When answering questions requiring current facts, live documentation, dates, releases, news, or verification, "
        f"call `{ws_tool_name}` first. Cite sources inline as clickable Markdown links [Source Name](https://...) "
        f"using exact URLs from tool results; never output internal markers like 【...】 or †.{loc_hint}"
    )
    if working_messages and working_messages[0].get("role") == "system":
        c0 = working_messages[0].get("content")
        if isinstance(c0, str):
            working_messages[0]["content"] = c0 + "\n\n" + sys_note
    else:
        working_messages.insert(0, {"role": "system", "content": sys_note})

    base_clean = dict(payload)
    for k in ("web_search_options", "enable_web_search", "web_search", "use_web_search", "stream_options"):
        base_clean.pop(k, None)

    raw_tc = base_clean.get("tool_choice")
    round0_tc: Any = raw_tc
    if isinstance(raw_tc, dict) and str(raw_tc.get("type") or "").lower() in _WEB_SEARCH_TOOL_TYPES:
        round0_tc = {"type": "function", "function": {"name": ws_tool_name}}

    skip_providers: Set[str] = set()
    attempt_cursor = 0
    all_citations: List[Dict[str, str]] = []
    seen_urls: Set[str] = set()
    queries_used: List[str] = []
    tot_pt, tot_ct, tot_tt = 0, 0, 0
    total_ws_calls = 0
    search_fallbacks = 0
    search_providers_used: List[str] = []
    t_start = time.monotonic()
    last_data: dict = {}
    last_cand: dict = candidates[0]
    last_idx = 0

    max_rounds = 4
    for r_idx in range(max_rounds + 1):
        turn_payload = dict(base_clean)
        turn_payload["messages"] = working_messages
        if r_idx < max_rounds:
            turn_payload["tools"] = user_tools + [ws_tool_def, wf_tool_def]
            if r_idx == 0 and round0_tc is not None:
                turn_payload["tool_choice"] = round0_tc
            elif "tool_choice" in turn_payload and r_idx > 0:
                turn_payload["tool_choice"] = "auto"
        else:
            if user_tools:
                turn_payload["tools"] = user_tools
                turn_payload["tool_choice"] = "auto"
            else:
                turn_payload.pop("tools", None)
                turn_payload.pop("tool_choice", None)

        turn_est = _estimate_payload_tokens(turn_payload)
        turn_cands = [
            c for c in candidates
            if not (turn_est and int(c.get("max_input_tokens") or 0) > 0 and int(c.get("max_input_tokens") or 0) < turn_est)
        ] or candidates
        data, cand, idx, _lat, attempt_cursor, _errs = await _call_upstream_chat_once(
            turn_cands, turn_payload, access, org_id, key_id, caller,
            requested_model, req_id, client_ip, turn_est, skip_providers, attempt_start=attempt_cursor,
        )
        last_data, last_cand, last_idx = data, cand, idx
        u = data.get("usage") or {}
        tot_pt += int(u.get("prompt_tokens") or 0)
        tot_ct += int(u.get("completion_tokens") or 0)
        tot_tt += int(u.get("total_tokens") or 0)

        choices = data.get("choices") or []
        msg = (choices[0].get("message") or {}) if choices else {}
        tool_calls = msg.get("tool_calls") or []
        internal_calls = [
            tc for tc in tool_calls
            if isinstance(tc, dict) and ((tc.get("function") or {}).get("name") in (ws_tool_name, wf_tool_name))
        ]
        external_calls = [
            tc for tc in tool_calls
            if isinstance(tc, dict) and ((tc.get("function") or {}).get("name") not in (ws_tool_name, wf_tool_name))
        ]

        if not internal_calls or r_idx >= max_rounds:
            if external_calls and internal_calls:
                msg["tool_calls"] = external_calls
            break

        assistant_msg = dict(msg)
        if assistant_msg.get("content") is None:
            assistant_msg["content"] = ""
        working_messages.append(assistant_msg)

        async def _run_one(tc: dict):
            fn = tc.get("function") or {}
            fn_name = str(fn.get("name") or "")
            return tc, fn_name, await _execute_internal_parallel_tool(
                fn_name, fn.get("arguments"), ws_tool_name, wf_tool_name, key_id, caller, client_ip,
            )

        results_list = await asyncio.gather(*[_run_one(tc) for tc in internal_calls])
        for tc, fn_name, (tool_res, cites, qs) in results_list:
            total_ws_calls += 1
            sp = str(tool_res.get("provider") or "")
            if sp and sp not in search_providers_used:
                search_providers_used.append(sp)
            if tool_res.get("fallback"):
                search_fallbacks += 1
            queries_used.extend(qs)
            for c in cites:
                u_url = c.get("url") or ""
                if u_url and u_url not in seen_urls:
                    seen_urls.add(u_url)
                    all_citations.append(c)
            working_messages.append({
                "role": "tool",
                "tool_call_id": tc.get("id") or f"call_{secrets.token_hex(6)}",
                "name": fn_name,
                "content": json.dumps(tool_res, ensure_ascii=False)[:8000],
            })

    total_lat = int((time.monotonic() - t_start) * 1000)
    if isinstance(last_data.get("choices"), list) and last_data["choices"]:
        msg_out = last_data["choices"][0].get("message")
        if isinstance(msg_out, dict):
            clean_txt, annots = _format_web_search_citations(str(msg_out.get("content") or ""), all_citations)
            msg_out["content"] = clean_txt
            if annots:
                msg_out["annotations"] = annots

    if tot_tt or tot_pt or tot_ct:
        last_data["usage"] = {
            "prompt_tokens": tot_pt,
            "completion_tokens": tot_ct,
            "total_tokens": tot_tt or (tot_pt + tot_ct),
        }

    last_data["x_firm_gateway"] = {
        "request_id": req_id,
        "provider": last_cand["provider_id"],
        "model": last_cand["model_id"],
        "fallbacks": last_idx,
        "latency_ms": total_lat,
    }
    effective_search_prov = ",".join(search_providers_used) if search_providers_used else "parallel-search"
    last_data["x_firm_search"] = {
        "provider": effective_search_prov,
        "fallbacks": search_fallbacks,
        "tool_calls": total_ws_calls,
        "queries": queries_used,
        "sources": all_citations[:15],
    }
    resp_headers = {
        "X-Firm-Request-Id": req_id,
        "X-Firm-Provider": last_cand["provider_id"],
        "X-Firm-Model": last_cand["model_id"],
        "X-Firm-Fallbacks": str(last_idx),
        "X-Firm-Search-Provider": effective_search_prov,
        "X-Firm-Search-Fallbacks": str(search_fallbacks),
    }
    if is_stream:
        return _stream_synthetic_chat_completion(last_data, resp_headers)
    return JSONResponse(content=last_data, headers=resp_headers)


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
    est_tokens = _estimate_payload_tokens(payload)
    has_image = _payload_has_images(payload)
    ws_enabled, search_cfg, user_tools = _extract_web_search_request(payload, request)
    has_tools = bool(payload.get("tools")) or ws_enabled
    req_id = "req-" + secrets.token_hex(6)
    client_ip = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
    access, org_id = get_auth_creds()
    if not access or not org_id:
        raise HTTPException(status_code=503, detail="OpenCode Console auth not synced yet")

    candidates = pick_candidates(requested_model, est_tokens=est_tokens, has_tools=has_tools, has_image=has_image)
    if not candidates:
        raise HTTPException(status_code=503, detail=f"No enabled providers/models for {requested_model}")

    if ws_enabled:
        return await _run_chat_with_web_search(
            payload, search_cfg, user_tools, candidates, access, org_id,
            key_id, caller, requested_model, req_id, client_ip, est_tokens, is_stream,
        )

    if not is_stream:
        data, cand, idx, lat, _attempt_cursor, _errs = await _call_upstream_chat_once(
            candidates, payload, access, org_id, key_id, caller,
            requested_model, req_id, client_ip, est_tokens, set(), attempt_start=0,
        )
        data["x_firm_gateway"] = {
            "request_id": req_id,
            "provider": cand["provider_id"],
            "model": cand["model_id"],
            "fallbacks": idx,
            "latency_ms": lat,
        }
        return JSONResponse(
            content=data,
            headers={
                "X-Firm-Request-Id": req_id,
                "X-Firm-Provider": cand["provider_id"],
                "X-Firm-Model": cand["model_id"],
                "X-Firm-Fallbacks": str(idx),
            },
        )

    errors = []
    skip_providers: Set[str] = set()
    attempt_num = 0
    for cand in candidates:
        prov = cand["provider_id"]
        if prov in skip_providers:
            continue
        mod = cand["model_id"]
        idx = attempt_num
        attempt_num += 1
        url = cand["base_url"].rstrip("/") + "/chat/completions"
        up_payload = dict(payload)
        up_payload["model"] = mod
        up_payload = _sanitize_upstream_payload(prov, up_payload)
        t0 = time.monotonic()

        if True:
            try:
                hdrs = upstream_request_headers(prov, cand.get("auth_header") or "x-org-id", access, org_id)
                resp, cached_err = await _send_attempt(url, hdrs, prov, up_payload, is_stream=True)
                lat = int((time.monotonic() - t0) * 1000)
                if resp is not None and resp.status_code == 200:
                    async def iter_sse():
                        pt, ct, tt = 0, 0, 0
                        buf = ""
                        recorded = False
                        def _record_stream_success():
                            nonlocal recorded
                            if recorded:
                                return
                            record_outcome(
                                cand.get("id"), prov, mod, key_id, caller, requested_model,
                                200, int((time.monotonic() - t0) * 1000),
                                prompt_tokens=pt, completion_tokens=ct, total_tokens=tt,
                                fallback_count=idx,
                                request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                                est_tokens=est_tokens,
                            )
                            recorded = True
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
                                    stripped = line.strip()
                                    is_done = stripped in ("data: [DONE]", "data:[DONE]")
                                    if is_done:
                                        _record_stream_success()
                                    yield _sanitize_sse_line(line)
                                    if is_done:
                                        return
                            # Upstream closed cleanly: success is final before yielding any trailing buffered line.
                            _record_stream_success()
                            if buf:
                                yield _sanitize_sse_line(buf)
                        finally:
                            if not recorded:
                                record_outcome(
                                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                                    504, int((time.monotonic() - t0) * 1000),
                                    prompt_tokens=pt, completion_tokens=ct, total_tokens=tt,
                                    fallback_count=idx, error_detail="Stream aborted before completion",
                                    request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                                    est_tokens=est_tokens,
                                )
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
                if cached_err is not None:
                    err_code, err_txt = cached_err
                else:
                    body = await resp.aread()
                    await resp.aclose()
                    err_code = resp.status_code
                    err_txt = body.decode("utf-8", "ignore")[:350]
                if record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    err_code, lat, fallback_count=idx, error_detail=err_txt,
                    request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                    est_tokens=est_tokens,
                ):
                    skip_providers.add(prov)
                    if err_code == 401:
                        _skip_failure_domain(skip_providers, candidates, prov, cand)
                errors.append(f"{prov}/{mod}: HTTP {err_code}")
            except Exception as exc:
                lat = int((time.monotonic() - t0) * 1000)
                if record_outcome(
                    cand.get("id"), prov, mod, key_id, caller, requested_model,
                    504, lat, fallback_count=idx, error_detail=str(exc),
                    request_id=req_id, client_ip=client_ip, is_stream=1, attempt_index=idx,
                    est_tokens=est_tokens,
                ):
                    skip_providers.add(prov)
                errors.append(f"{prov}/{mod}: {exc}")

    raise HTTPException(status_code=502, detail={"message": "All upstream free models failed", "attempts": errors})


def _responses_input_to_messages(raw_input: Any, instructions: str = "") -> List[dict]:
    msgs: List[dict] = []
    if instructions:
        msgs.append({"role": "system", "content": str(instructions)})
    if isinstance(raw_input, str):
        msgs.append({"role": "user", "content": raw_input})
        return msgs
    if isinstance(raw_input, list):
        for item in raw_input:
            if isinstance(item, str):
                msgs.append({"role": "user", "content": item})
            elif isinstance(item, dict):
                role = str(item.get("role") or "user")
                content = item.get("content")
                if isinstance(content, list):
                    parts = []
                    for c in content:
                        if isinstance(c, dict) and c.get("type") in ("input_text", "output_text", "text"):
                            parts.append(str(c.get("text") or ""))
                        elif isinstance(c, str):
                            parts.append(c)
                    content = "\n".join(parts)
                msgs.append({"role": role, "content": "" if content is None else str(content)})
    if not msgs:
        msgs.append({"role": "user", "content": ""})
    return msgs


@app.post("/v1/responses")
async def create_response(
    request: Request,
    authorization: Optional[str] = Header(None),
    remote_user: Optional[str] = Header(None),
):
    """Minimal OpenAI Responses API adapter supporting built-in web_search via Parallel Search MCP."""
    assert _http is not None
    key_id, caller, rpm_limit = authenticate_v1(authorization, remote_user)
    if not check_rpm(key_id, rpm_limit):
        raise HTTPException(status_code=429, detail="Virtual key RPM limit exceeded")

    body = await request.json()
    requested_model = body.get("model") or "firm/auto"
    is_stream = bool(body.get("stream"))
    messages = _responses_input_to_messages(body.get("input"), str(body.get("instructions") or ""))

    chat_tools: List[dict] = []
    for t in (body.get("tools") or []):
        if not isinstance(t, dict):
            continue
        ttype = str(t.get("type") or "").strip().lower()
        if ttype in _WEB_SEARCH_TOOL_TYPES:
            chat_tools.append(t)
        elif ttype == "function":
            if "function" in t:
                chat_tools.append(t)
            elif t.get("name"):
                chat_tools.append({
                    "type": "function",
                    "function": {
                        "name": t["name"],
                        "description": t.get("description") or "",
                        "parameters": t.get("parameters") or {"type": "object", "properties": {}},
                    },
                })

    chat_payload: Dict[str, Any] = {"model": requested_model, "messages": messages}
    if chat_tools:
        chat_payload["tools"] = chat_tools
    if body.get("max_output_tokens") is not None:
        chat_payload["max_tokens"] = int(body["max_output_tokens"])
    if body.get("temperature") is not None:
        chat_payload["temperature"] = body["temperature"]
    if body.get("tool_choice") is not None:
        chat_payload["tool_choice"] = body["tool_choice"]

    est_tokens = _estimate_payload_tokens(chat_payload)
    has_image = _payload_has_images(chat_payload)
    ws_enabled, search_cfg, user_tools = _extract_web_search_request(chat_payload, request)
    req_id = "resp-" + secrets.token_hex(6)
    client_ip = (request.headers.get("x-real-ip") or request.headers.get("x-forwarded-for") or (request.client.host if request.client else "")).split(",")[0].strip()
    access, org_id = get_auth_creds()
    if not access or not org_id:
        raise HTTPException(status_code=503, detail="OpenCode Console auth not synced yet")

    candidates = pick_candidates(requested_model, est_tokens=est_tokens, has_tools=bool(chat_tools or ws_enabled), has_image=has_image)
    if not candidates:
        raise HTTPException(status_code=503, detail=f"No enabled providers/models for {requested_model}")

    if ws_enabled:
        res_obj = await _run_chat_with_web_search(
            chat_payload, search_cfg, user_tools, candidates, access, org_id,
            key_id, caller, requested_model, req_id, client_ip, est_tokens, is_stream=False,
        )
        chat_data = json.loads(res_obj.body.decode("utf-8"))
        resp_hdrs = {
            k: v for k, v in res_obj.headers.items()
            if k.lower().startswith("x-firm-")
        }
    else:
        chat_data, cand, idx, lat, _ac, _errs = await _call_upstream_chat_once(
            candidates, chat_payload, access, org_id, key_id, caller,
            requested_model, req_id, client_ip, est_tokens, set(), attempt_start=0,
        )
        chat_data["x_firm_gateway"] = {
            "request_id": req_id, "provider": cand["provider_id"], "model": cand["model_id"],
            "fallbacks": idx, "latency_ms": lat,
        }
        resp_hdrs = {
            "X-Firm-Request-Id": req_id,
            "X-Firm-Provider": cand["provider_id"],
            "X-Firm-Model": cand["model_id"],
            "X-Firm-Fallbacks": str(idx),
        }

    msg = ((chat_data.get("choices") or [{}])[0].get("message") or {})
    out_text = str(msg.get("content") or "")
    annotations = msg.get("annotations") or []
    usage = chat_data.get("usage") or {}
    output_items: List[dict] = []
    search_meta = chat_data.get("x_firm_search") or {}
    for qi, q_str in enumerate(search_meta.get("queries") or []):
        output_items.append({
            "id": f"ws_{secrets.token_hex(6)}",
            "type": "web_search_call",
            "status": "completed",
            "action": {"type": "search", "query": q_str},
        })
    output_items.append({
        "id": f"msg_{secrets.token_hex(6)}",
        "type": "message",
        "status": "completed",
        "role": "assistant",
        "content": [{
            "type": "output_text",
            "text": out_text,
            "annotations": annotations,
        }],
    })
    resp_body = {
        "id": req_id,
        "object": "response",
        "created_at": int(time.time()),
        "status": "completed",
        "model": requested_model,
        "output": output_items,
        "output_text": out_text,
        "usage": {
            "input_tokens": int(usage.get("prompt_tokens") or 0),
            "output_tokens": int(usage.get("completion_tokens") or 0),
            "total_tokens": int(usage.get("total_tokens") or 0),
        },
        "x_firm_gateway": chat_data.get("x_firm_gateway"),
    }
    if search_meta:
        resp_body["x_firm_search"] = search_meta

    if is_stream:
        async def iter_resp_sse():
            yield f"event: response.created\ndata: {json.dumps({'type':'response.created','response':{'id':req_id,'object':'response','status':'in_progress','model':requested_model}})}\n\n".encode("utf-8")
            step = 160
            for pos in range(0, len(out_text), step):
                delta = out_text[pos:pos + step]
                yield f"event: response.output_text.delta\ndata: {json.dumps({'type':'response.output_text.delta','delta':delta})}\n\n".encode("utf-8")
            yield f"event: response.completed\ndata: {json.dumps({'type':'response.completed','response':resp_body})}\n\n".encode("utf-8")
            yield b"data: [DONE]\n\n"
        return StreamingResponse(iter_resp_sse(), media_type="text/event-stream", headers=resp_hdrs)

    return JSONResponse(content=resp_body, headers=resp_hdrs)


@app.get("/api/ml/status")
async def api_ml_status():
    return await asyncio.to_thread(ml_router.get_ml_status, db)


@app.post("/api/ml/train")
async def api_ml_train():
    rl_arms = await asyncio.to_thread(ml_router.rl_bootstrap_from_logs, db, 14)
    rf_res = await asyncio.to_thread(ml_router.train_random_forest, db, 25, 5, 12000)
    return {"ok": rf_res.get("ok", False), "rl_arms_bootstrapped": rl_arms, "rf": rf_res, "status": await asyncio.to_thread(ml_router.get_ml_status, db)}


@app.get("/api/adaptive/status")
async def api_adaptive_status():
    return await asyncio.to_thread(adaptive_engine.get_status_snapshot, db)


@app.post("/api/adaptive/run")
async def api_adaptive_run():
    res = await asyncio.to_thread(adaptive_engine.run_learning_cycle, db, 14)
    return {"result": res, "status": await asyncio.to_thread(adaptive_engine.get_status_snapshot, db)}


@app.post("/api/adaptive/canary/{provider_id}")
async def api_adaptive_canary(provider_id: str):
    conn = db()
    best_m = conn.execute(
        "SELECT model_id FROM models WHERE provider_id=? AND enabled=1 AND is_free=1 ORDER BY priority ASC LIMIT 1",
        (provider_id,),
    ).fetchone()
    conn.close()
    if not best_m:
        raise HTTPException(status_code=404, detail=f"No enabled free model for {provider_id}")
    res = await _run_canary_one(provider_id, str(best_m["model_id"]))
    return res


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
        SELECT k.id AS key_id, k.name AS caller, k.owner, k.role, k.rpm_limit, k.enabled,
               COALESCE(k.persona, '') AS persona,
               CASE WHEN COALESCE(k.avatar_b64, '') != '' THEN 1 ELSE 0 END AS has_avatar,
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
               p.is_free, p.billing_mode, COALESCE(p.cooldown_until, 0) AS cooldown_until,
               COALESCE(p.last_error, '') AS last_error, p.last_status,
               COUNT(DISTINCT m.model_id) AS model_count,
               SUM(CASE WHEN COALESCE(p.cooldown_until, 0) <= ? AND m.cooldown_until <= ? AND m.enabled=1 THEN 1 ELSE 0 END) AS ready_routes,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=p.id AND l.ts >= ?) AS req_24h,
               (SELECT COUNT(*) FROM request_logs l WHERE l.provider_id=p.id AND l.ts >= ? AND l.status_code >= 400) AS err_24h
        FROM providers p
        LEFT JOIN models m ON m.provider_id = p.id
        GROUP BY p.id ORDER BY p.id
    """, (now, now, since_24h, since_24h)).fetchall()]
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
async def api_models(include_paid_disabled: int = 1):
    conn = db()
    now = time.time()
    since_24h = now - 86400
    where_clause = "" if include_paid_disabled else "WHERE NOT (m.tier = 'firm/paid' AND m.enabled = 0)"
    rows = [dict(r) for r in conn.execute(f"""
        SELECT m.*, p.name AS provider_name, p.enabled AS provider_enabled,
               p.is_free AS provider_is_free, p.billing_mode AS provider_billing_mode,
               COALESCE(p.cooldown_until, 0) AS provider_cooldown_until,
               COALESCE(p.last_error, '') AS provider_last_error,
               p.base_url, p.rpm_limit AS provider_rpm, p.daily_limit AS provider_daily,
               p.notes AS provider_notes, p.domain AS provider_domain,
               COALESCE(ls.req_24h, 0) AS req_24h,
               COALESCE(ls.err_24h, 0) AS err_24h,
               COALESCE(ls.tokens_24h, 0) AS tokens_24h
        FROM models m
        JOIN providers p ON p.id = m.provider_id
        LEFT JOIN (
            SELECT provider_id, upstream_model,
                   COUNT(*) AS req_24h,
                   SUM(CASE WHEN status_code >= 400 THEN 1 ELSE 0 END) AS err_24h,
                   COALESCE(SUM(total_tokens), 0) AS tokens_24h
            FROM request_logs
            WHERE ts >= ?
            GROUP BY provider_id, upstream_model
        ) ls ON ls.provider_id = m.provider_id AND ls.upstream_model = m.model_id
        {where_clause}
        ORDER BY m.tier, m.priority, m.provider_id, m.model_id
    """, (since_24h,)).fetchall()]
    for r in rows:
        r["adaptive_score"] = round(_adaptive_score(r, now), 1)
    tiers = [dict(r) for r in conn.execute("SELECT * FROM tiers ORDER BY sort_order, id").fetchall()]
    conn.close()
    return {"models": rows, "tiers": tiers, "now": now}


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
        "INSERT OR REPLACE INTO models (provider_id, model_id, tier, priority, enabled, is_free, notes, manual_override) VALUES (?,?,?,?,1,1,?,1)",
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
    conn.execute("UPDATE models SET priority=?, manual_override=1 WHERE id=?", (prio, row_id))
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
    conn.execute("""
        UPDATE models
        SET enabled = 1 - enabled,
            manual_override = 1,
            auto_disabled = CASE WHEN enabled = 0 THEN 0 ELSE auto_disabled END,
            disabled_reason = CASE WHEN enabled = 0 THEN '' ELSE disabled_reason END,
            cooldown_until = CASE WHEN enabled = 0 THEN 0 ELSE cooldown_until END,
            consecutive_failures = CASE WHEN enabled = 0 THEN 0 ELSE consecutive_failures END
        WHERE id=?
    """, (row_id,))
    conn.commit()
    row = conn.execute("SELECT enabled FROM models WHERE id=?", (row_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Model not found")
    return {"id": row_id, "enabled": row["enabled"]}


@app.post("/api/models/{row_id}/clear-cooldown")
async def api_clear_cooldown(row_id: int):
    conn = db()
    conn.execute(
        "UPDATE models SET cooldown_until=0, consecutive_failures=0, ewma_success=MAX(COALESCE(ewma_success, 1.0), 0.85), max_input_tokens=0 WHERE id=?",
        (row_id,),
    )
    conn.commit()
    conn.close()
    return {"ok": True}


@app.post("/api/providers/{provider_id}/toggle")
async def api_toggle_provider(provider_id: str):
    conn = db()
    conn.execute("""
        UPDATE providers
        SET enabled = 1 - enabled,
            manual_override = 1,
            cooldown_until = CASE WHEN enabled = 0 THEN 0 ELSE cooldown_until END,
            last_error = CASE WHEN enabled = 0 THEN '' ELSE last_error END
        WHERE id=?
    """, (provider_id,))
    conn.commit()
    row = conn.execute("SELECT enabled FROM providers WHERE id=?", (provider_id,)).fetchone()
    conn.close()
    if not row:
        raise HTTPException(status_code=404, detail="Provider not found")
    return {"id": provider_id, "enabled": row["enabled"]}


@app.post("/api/providers/{provider_id}/clear-cooldown")
async def api_clear_provider_cooldown(provider_id: str):
    conn = db()
    conn.execute("UPDATE providers SET cooldown_until=0, last_error='' WHERE id=?", (provider_id,))
    conn.execute("UPDATE models SET cooldown_until=0, consecutive_failures=0 WHERE provider_id=?", (provider_id,))
    conn.commit()
    conn.close()
    return {"ok": True}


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
    rows = [dict(r) for r in conn.execute(
        "SELECT id, name, owner, role, token, enabled, rpm_limit, created_at, last_used_at, COALESCE(persona,'') AS persona, CASE WHEN COALESCE(avatar_b64,'')!='' THEN 1 ELSE 0 END AS has_avatar FROM api_keys ORDER BY role, name"
    ).fetchall()]
    conn.close()
    return {"keys": rows}


@app.get("/api/avatar/{key_id}")
async def get_caller_avatar(key_id: str):
    import base64
    conn = db()
    row = conn.execute("SELECT avatar_b64, name FROM api_keys WHERE id=?", (key_id,)).fetchone()
    conn.close()
    if row and row["avatar_b64"]:
        try:
            raw = base64.b64decode(row["avatar_b64"])
            return Response(content=raw, media_type="image/jpeg", headers={"Cache-Control": "public, max-age=3600"})
        except Exception:
            pass
    label = (row["name"] if row else key_id) or "AI"
    return Response(content=_fallback_brand_svg(label), media_type="image/svg+xml", headers={"Cache-Control": "public, max-age=3600"})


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

@app.get("/assets/{asset_path:path}")
async def portal_asset(asset_path: str):
    """Vite build assets (app/dist/assets). Same exposure as the dashboard
    index itself; API/auth routes are unchanged. Rollback = remove app/dist."""
    base = os.path.join(os.path.dirname(__file__), "dist", "assets")
    path = os.path.normpath(os.path.join(base, asset_path))
    if not path.startswith(base + os.sep) or not os.path.isfile(path):
        raise HTTPException(status_code=404, detail="Not found")
    media = {
        ".js": "text/javascript", ".css": "text/css", ".map": "application/json",
        ".svg": "image/svg+xml", ".png": "image/png", ".ico": "image/x-icon",
        ".woff2": "font/woff2",
    }.get(os.path.splitext(path)[1].lower(), "application/octet-stream")
    with open(path, "rb") as f:
        return Response(content=f.read(), media_type=media,
                        headers={"Cache-Control": "public, max-age=31536000, immutable"})


@app.get("/", response_class=HTMLResponse)
async def portal_home():
    # React+Vite build when present (app/dist, built from frontend/ in the
    # Dockerfile or placed in the micro-1 bind mount); legacy single-file
    # dashboard remains the fallback/rollback.
    dist_idx = os.path.join(os.path.dirname(__file__), "dist", "index.html")
    idx = dist_idx if os.path.isfile(dist_idx) else os.path.join(
        os.path.dirname(__file__), "static", "index.html")
    with open(idx) as f:
        return HTMLResponse(f.read(), headers={"Cache-Control": "no-store, max-age=0"})
