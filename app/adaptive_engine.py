"""Self-adaptive free-tier learning, reset-window detection, canary recovery & dynamic priority engine for Firm AI Gateway."""
from __future__ import annotations

import datetime
import math
import statistics
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple

_LOCK = threading.Lock()
_CACHE: Dict[str, Any] = {
    "hour_rates": {},      # (provider_id, model_id, hour_utc) -> (rate, samples)
    "prov_patterns": {},   # provider_id -> dict
    "last_run_at": 0.0,
    "logs_scanned": 0,
    "adjustments_last": 0,
}

# Known hard reset hints blended gently with empirical request_logs learning
_KNOWN_RESET_TYPES = {
    "console-cloudflare-workers-ai": ("utc_midnight", 0),
    "console-openrouter": ("utc_midnight", 0),
    "opencode": ("rolling_6h", None),
    "console-z-ai": ("short_burst", None),
    "console-groq": ("rolling_tpm", None),
    "google-agy": ("rolling_quota", None),
}


def ensure_schema(conn) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS model_hourly_stats (
            provider_id TEXT NOT NULL,
            model_id TEXT NOT NULL,
            hour_utc INTEGER NOT NULL,
            ok_count INTEGER NOT NULL DEFAULT 0,
            fail_429 INTEGER NOT NULL DEFAULT 0,
            fail_5xx INTEGER NOT NULL DEFAULT 0,
            fail_other INTEGER NOT NULL DEFAULT 0,
            avg_latency_ms REAL NOT NULL DEFAULT 0.0,
            ok_rate REAL NOT NULL DEFAULT 0.8,
            updated_at REAL NOT NULL DEFAULT 0.0,
            PRIMARY KEY (provider_id, model_id, hour_utc)
        );

        CREATE TABLE IF NOT EXISTS provider_reset_patterns (
            provider_id TEXT PRIMARY KEY,
            reset_type TEXT NOT NULL DEFAULT 'unknown',
            learned_reset_utc_hour INTEGER,
            median_outage_sec INTEGER NOT NULL DEFAULT 0,
            outage_samples INTEGER NOT NULL DEFAULT 0,
            suggested_cooldown_sec INTEGER NOT NULL DEFAULT 300,
            confidence REAL NOT NULL DEFAULT 0.0,
            last_failure_at REAL NOT NULL DEFAULT 0.0,
            last_recovery_at REAL NOT NULL DEFAULT 0.0,
            canary_next_at REAL NOT NULL DEFAULT 0.0,
            canary_attempts INTEGER NOT NULL DEFAULT 0,
            hourly_rates_json TEXT NOT NULL DEFAULT '[]',
            updated_at REAL NOT NULL DEFAULT 0.0
        );

        CREATE TABLE IF NOT EXISTS model_adaptive_meta (
            row_id INTEGER PRIMARY KEY,
            base_priority INTEGER NOT NULL,
            adaptive_priority INTEGER NOT NULL,
            recent_ok_rate REAL NOT NULL DEFAULT 1.0,
            hour_ok_rate REAL NOT NULL DEFAULT 1.0,
            avg_latency_ms REAL NOT NULL DEFAULT 0.0,
            composite_score REAL NOT NULL DEFAULT 50.0,
            sample_count INTEGER NOT NULL DEFAULT 0,
            reason TEXT NOT NULL DEFAULT '',
            updated_at REAL NOT NULL DEFAULT 0.0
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
        CREATE INDEX IF NOT EXISTS idx_adaptive_events_ts ON adaptive_events(ts DESC);
        """
    )


def _log_event(conn, provider_id: str, model_id: str, tier: str, event_type: str, old_val: Any, new_val: Any, reason: str, now: float) -> None:
    conn.execute(
        "INSERT INTO adaptive_events (ts, provider_id, model_id, tier, event_type, old_val, new_val, reason) VALUES (?,?,?,?,?,?,?,?)",
        (now, provider_id, model_id, tier, event_type, str(old_val), str(new_val), reason[:240]),
    )


def _next_utc_hour_ts(target_hour: int, now: float) -> float:
    dt = datetime.datetime.fromtimestamp(now, tz=datetime.timezone.utc)
    cand = dt.replace(hour=int(target_hour) % 24, minute=1, second=0, microsecond=0)
    if cand.timestamp() <= now:
        cand += datetime.timedelta(days=1)
    return cand.timestamp()


def get_hour_ok_rate(provider_id: str, model_id: str, hour_utc: Optional[int] = None) -> Tuple[float, int]:
    if hour_utc is None:
        hour_utc = datetime.datetime.now(datetime.timezone.utc).hour
    with _LOCK:
        val = _CACHE["hour_rates"].get((provider_id, model_id, int(hour_utc) % 24))
    if val is not None:
        return val
    return 0.8, 0


def _detect_reset_hour(hourly_counts: List[Tuple[int, int]]) -> Tuple[Optional[int], float]:
    """Detect UTC hour where provider success rate jumps sharply from exhausted -> healthy."""
    best_jump = 0.0
    best_hr: Optional[int] = None
    rates: List[Optional[float]] = []
    for n, ok in hourly_counts:
        rates.append((ok / n) if n >= 3 else None)
    for h in range(24):
        prev_r = rates[(h - 1) % 24]
        prev2_r = rates[(h - 2) % 24]
        cur_r = rates[h]
        if cur_r is None or cur_r < 0.72:
            continue
        baseline_candidates = [x for x in (prev_r, prev2_r) if x is not None]
        if not baseline_candidates:
            continue
        base = min(baseline_candidates)
        jump = cur_r - base
        if jump > best_jump and jump >= 0.30:
            best_jump = jump
            best_hr = h
    conf = min(1.0, best_jump / 0.75) if best_hr is not None else 0.0
    return best_hr, round(conf, 2)


def _compute_outage_durations(conn, provider_id: str, since_ts: float) -> Tuple[int, int, float, float]:
    """Compute (median_outage_sec, sample_count, last_failure_at, last_recovery_at) from real transitions."""
    rows = conn.execute(
        "SELECT ts, status_code FROM request_logs WHERE provider_id=? AND ts>=? ORDER BY ts ASC",
        (provider_id, since_ts),
    ).fetchall()
    durations: List[float] = []
    in_fail_since: Optional[float] = None
    fail_streak = 0
    last_fail = 0.0
    last_rec = 0.0
    for r in rows:
        ts = float(r[0])
        sc = int(r[1] or 0)
        if sc == 200:
            if in_fail_since is not None and fail_streak >= 2:
                dur = ts - in_fail_since
                if 20.0 <= dur <= 90000.0:
                    durations.append(dur)
                last_rec = ts
            in_fail_since = None
            fail_streak = 0
        elif sc in (429, 500, 502, 503, 504):
            last_fail = ts
            if in_fail_since is None:
                in_fail_since = ts
            fail_streak += 1
    if not durations:
        return 0, 0, last_fail, last_rec
    return int(statistics.median(durations)), len(durations), last_fail, last_rec


def _weighted_rate(ok: int, total: int, prior_rate: float = 0.78, prior_weight: float = 3.0) -> float:
    return (ok + prior_rate * prior_weight) / (total + prior_weight)


def run_learning_cycle(db_fn: Callable[[], Any], lookback_days: int = 14) -> Dict[str, Any]:
    """Re-learn hourly curves, quota reset windows, outage durations, and auto-adjust model priorities."""
    import json
    now = time.time()
    since_ts = now - lookback_days * 86400
    now_hr = datetime.datetime.fromtimestamp(now, tz=datetime.timezone.utc).hour
    conn = db_fn()
    try:
        ensure_schema(conn)

        # 1. Aggregate model_hourly_stats from request_logs
        hrows = conn.execute(
            """
            SELECT provider_id, upstream_model AS model_id,
                   CAST(strftime('%H', ts, 'unixepoch') AS INTEGER) AS hr,
                   SUM(CASE WHEN status_code = 200 THEN 1 ELSE 0 END) AS ok_c,
                   SUM(CASE WHEN status_code = 429 THEN 1 ELSE 0 END) AS f429,
                   SUM(CASE WHEN status_code >= 500 THEN 1 ELSE 0 END) AS f5xx,
                   SUM(CASE WHEN status_code != 200 AND status_code != 429 AND status_code < 500 THEN 1 ELSE 0 END) AS foth,
                   AVG(CASE WHEN status_code = 200 THEN latency_ms END) AS avg_lat
            FROM request_logs
            WHERE ts >= ? AND provider_id IS NOT NULL AND upstream_model IS NOT NULL
              AND requested_model NOT LIKE 'probe:%'
            GROUP BY provider_id, upstream_model, hr
            """,
            (since_ts,),
        ).fetchall()

        # Also count total scanned
        logs_scanned = int(conn.execute("SELECT COUNT(*) FROM request_logs WHERE ts >= ?", (since_ts,)).fetchone()[0] or 0)

        # Map provider -> 24h aggregate
        prov_hour_agg: Dict[str, List[List[int]]] = {}
        new_hour_cache: Dict[Tuple[str, str, int], Tuple[float, int]] = {}
        conn.execute("DELETE FROM model_hourly_stats")
        for r in hrows:
            pid, mid, hr = str(r[0]), str(r[1]), int(r[2])
            ok_c, f429, f5xx, foth = int(r[3] or 0), int(r[4] or 0), int(r[5] or 0), int(r[6] or 0)
            avg_lat = float(r[7] or 0.0)
            tot = ok_c + f429 + f5xx + foth
            rate = _weighted_rate(ok_c, tot, prior_rate=0.75, prior_weight=2.0)
            conn.execute(
                """
                INSERT OR REPLACE INTO model_hourly_stats
                (provider_id, model_id, hour_utc, ok_count, fail_429, fail_5xx, fail_other, avg_latency_ms, ok_rate, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (pid, mid, hr, ok_c, f429, f5xx, foth, round(avg_lat, 1), round(rate, 4), now),
            )
            new_hour_cache[(pid, mid, hr)] = (round(rate, 4), tot)
            if pid not in prov_hour_agg:
                prov_hour_agg[pid] = [[0, 0] for _ in range(24)]
            prov_hour_agg[pid][hr][0] += tot
            prov_hour_agg[pid][hr][1] += ok_c

        # 2. Learn provider reset windows & outage durations
        existing_provs = {
            r["provider_id"]: dict(r)
            for r in conn.execute("SELECT * FROM provider_reset_patterns").fetchall()
        }
        prov_ids = [r[0] for r in conn.execute("SELECT id FROM providers").fetchall()]
        new_prov_cache: Dict[str, Dict[str, Any]] = {}
        for pid in prov_ids:
            hc = [(x[0], x[1]) for x in prov_hour_agg.get(pid, [[0, 0] for _ in range(24)])]
            det_hr, conf = _detect_reset_hour(hc)
            known_type, known_hr = _KNOWN_RESET_TYPES.get(pid, ("unknown", None))
            med_out, n_out, last_fail, last_rec = _compute_outage_durations(conn, pid, since_ts)
            eff_hr = det_hr if (det_hr is not None and conf >= 0.45) else known_hr
            reset_type = known_type if known_type != "unknown" else ("utc_daily" if eff_hr is not None else ("rolling_window" if med_out >= 1800 else ("short_burst" if med_out > 0 else "unknown")))

            if reset_type == "utc_midnight" and eff_hr is not None:
                sugg_cd = int(max(300, min(86400, _next_utc_hour_ts(eff_hr, now) - now)))
            elif med_out > 0:
                sugg_cd = int(max(120, min(21600, med_out)))
            elif reset_type == "rolling_6h":
                sugg_cd = 21600
            elif reset_type == "rolling_quota":
                sugg_cd = 3600
            elif reset_type == "short_burst":
                sugg_cd = 90
            else:
                sugg_cd = 300

            prev = existing_provs.get(pid, {})
            canary_next = float(prev.get("canary_next_at") or 0.0)
            canary_att = int(prev.get("canary_attempts") or 0)
            hourly_rates_list = [round((ok / n) * 100.0, 1) if n >= 2 else None for n, ok in hc]

            conn.execute(
                """
                INSERT OR REPLACE INTO provider_reset_patterns
                (provider_id, reset_type, learned_reset_utc_hour, median_outage_sec, outage_samples,
                 suggested_cooldown_sec, confidence, last_failure_at, last_recovery_at,
                 canary_next_at, canary_attempts, hourly_rates_json, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    pid, reset_type, eff_hr, med_out, n_out,
                    sugg_cd, round(max(conf, 0.7 if known_hr is not None else 0.0), 2),
                    last_fail, last_rec, canary_next, canary_att,
                    json.dumps(hourly_rates_list), now,
                ),
            )
            new_prov_cache[pid] = {
                "provider_id": pid,
                "reset_type": reset_type,
                "learned_reset_utc_hour": eff_hr,
                "median_outage_sec": med_out,
                "outage_samples": n_out,
                "suggested_cooldown_sec": sugg_cd,
                "confidence": round(max(conf, 0.7 if known_hr is not None else 0.0), 2),
                "hourly_rates": hourly_rates_list,
            }

        # 3. Compute recent 1h / 6h / 24h model stats for adaptive priority re-ranking
        def _win_stats(win_sec: float) -> Dict[Tuple[str, str], Tuple[int, int, float]]:
            out: Dict[Tuple[str, str], Tuple[int, int, float]] = {}
            for r in conn.execute(
                """
                SELECT provider_id, upstream_model AS model_id,
                       COUNT(*), SUM(CASE WHEN status_code=200 THEN 1 ELSE 0 END),
                       AVG(CASE WHEN status_code=200 THEN latency_ms END)
                FROM request_logs
                WHERE ts >= ? AND provider_id IS NOT NULL AND upstream_model IS NOT NULL
                GROUP BY provider_id, upstream_model
                """,
                (now - win_sec,),
            ).fetchall():
                out[(str(r[0]), str(r[1]))] = (int(r[2] or 0), int(r[3] or 0), float(r[4] or 0.0))
            return out

        w1 = _win_stats(3600)
        w6 = _win_stats(21600)
        w24 = _win_stats(86400)

        mrows = conn.execute(
            """
            SELECT m.id, m.provider_id, m.model_id, m.tier, m.priority, m.manual_override,
                   m.is_free, m.enabled, m.cooldown_until, m.ewma_success, m.ewma_latency_ms,
                   COALESCE(p.cooldown_until, 0) AS prov_cd
            FROM models m
            JOIN providers p ON p.id = m.provider_id
            WHERE m.enabled = 1 AND p.enabled = 1 AND m.tier != 'firm/paid'
            """
        ).fetchall()

        meta_map = {
            r["row_id"]: dict(r)
            for r in conn.execute("SELECT * FROM model_adaptive_meta").fetchall()
        }

        adjustments = 0
        for m in mrows:
            rid = int(m["id"])
            pid, mid, tier = str(m["provider_id"]), str(m["model_id"]), str(m["tier"])
            cur_prio = int(m["priority"] or 50)
            base_prio = int((meta_map.get(rid) or {}).get("base_priority") or cur_prio)

            n1, ok1, lat1 = w1.get((pid, mid), (0, 0, 0.0))
            n6, ok6, lat6 = w6.get((pid, mid), (0, 0, 0.0))
            n24, ok24, lat24 = w24.get((pid, mid), (0, 0, 0.0))

            r1 = _weighted_rate(ok1, n1, 0.75, 2.0)
            r6 = _weighted_rate(ok6, n6, 0.75, 3.0)
            r24 = _weighted_rate(ok24, n24, 0.75, 4.0)
            recent_ok = round(0.45 * r1 + 0.35 * r6 + 0.20 * r24, 4)

            hr_ok, hr_n = new_hour_cache.get((pid, mid, now_hr), (0.78, 0))
            avg_lat = lat1 or lat6 or lat24 or float(m["ewma_latency_ms"] or 3500.0)
            is_cooling = (float(m["cooldown_until"] or 0) > now) or (float(m["prov_cd"] or 0) > now)

            # Composite score: lower is better (10 = best, 95 = worst)
            # 60% reliability (recent + current UTC hour), 25% latency, 15% base_prio anchor
            eff_ok = (0.65 * recent_ok + 0.35 * hr_ok) if hr_n >= 4 else recent_ok
            lat_pen = min(22.0, max(0.0, (avg_lat - 600.0) / 1100.0))
            ok_pen = (1.0 - eff_ok) * 68.0
            cd_pen = 22.0 if is_cooling else 0.0
            anchor = (base_prio - 30.0) * 0.22
            raw_prio = 10.0 + ok_pen + lat_pen + cd_pen + anchor
            new_prio = int(max(10, min(95, round(raw_prio))))

            reason_parts = [f"ok={int(eff_ok*100)}%"]
            if hr_n >= 4:
                reason_parts.append(f"h{now_hr:02d}={int(hr_ok*100)}%")
            reason_parts.append(f"lat={int(avg_lat)}ms")
            if is_cooling:
                reason_parts.append("cooling")
            reason_s = ", ".join(reason_parts)

            conn.execute(
                """
                INSERT OR REPLACE INTO model_adaptive_meta
                (row_id, base_priority, adaptive_priority, recent_ok_rate, hour_ok_rate,
                 avg_latency_ms, composite_score, sample_count, reason, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (rid, base_prio, new_prio, recent_ok, hr_ok, round(avg_lat, 1), round(raw_prio, 2), n24, reason_s, now),
            )

            if not int(m["manual_override"] or 0) and abs(new_prio - cur_prio) >= 4:
                conn.execute("UPDATE models SET priority=? WHERE id=?", (new_prio, rid))
                _log_event(conn, pid, mid, tier, "priority_adjusted", cur_prio, new_prio, reason_s, now)
                adjustments += 1

        # Trim old adaptive_events (>1000 rows)
        conn.execute("DELETE FROM adaptive_events WHERE id NOT IN (SELECT id FROM adaptive_events ORDER BY id DESC LIMIT 1000)")
        conn.commit()

        with _LOCK:
            _CACHE["hour_rates"] = new_hour_cache
            _CACHE["prov_patterns"] = new_prov_cache
            _CACHE["last_run_at"] = now
            _CACHE["logs_scanned"] = logs_scanned
            _CACHE["adjustments_last"] = adjustments

        return {
            "ok": True,
            "logs_scanned": logs_scanned,
            "models_evaluated": len(mrows),
            "adjustments": adjustments,
            "providers_tracked": len(new_prov_cache),
            "hour_utc": now_hr,
            "ran_at": now,
        }
    finally:
        conn.close()


def get_canary_candidates(db_fn: Callable[[], Any], now: Optional[float] = None) -> List[Dict[str, Any]]:
    """Return at most 1 best model per cooling provider that is ready for a gentle recovery canary probe."""
    if now is None:
        now = time.time()
    conn = db_fn()
    try:
        ensure_schema(conn)
        cooling_provs = conn.execute(
            """
            SELECT p.id, p.cooldown_until, p.last_checked_at, p.last_error,
                   r.reset_type, r.learned_reset_utc_hour, r.median_outage_sec,
                   r.canary_next_at, r.canary_attempts
            FROM providers p
            LEFT JOIN provider_reset_patterns r ON r.provider_id = p.id
            WHERE p.enabled = 1 AND COALESCE(p.cooldown_until, 0) > ?
              AND p.id NOT IN ('console-google', 'console-deepseek', 'console-ollama-cloud-1', 'console-ollama-cloud-2-its-r04nx')
            """,
            (now,),
        ).fetchall()
        out: List[Dict[str, Any]] = []
        for cp in cooling_provs:
            pid = str(cp["id"])
            c_next = float(cp["canary_next_at"] or 0.0)
            last_chk = float(cp["last_checked_at"] or 0.0)
            # Only canary if we haven't checked recently (min 15 min between gentle canaries)
            if c_next > now:
                continue
            if last_chk > 0 and (now - last_chk) < 900:
                continue
            best_m = conn.execute(
                """
                SELECT model_id FROM models
                WHERE provider_id=? AND enabled=1 AND is_free=1 AND tier != 'firm/paid'
                ORDER BY priority ASC LIMIT 1
                """,
                (pid,),
            ).fetchone()
            if not best_m:
                continue
            out.append({
                "provider_id": pid,
                "model_id": str(best_m["model_id"]),
                "attempts": int(cp["canary_attempts"] or 0),
                "reset_type": str(cp["reset_type"] or "unknown"),
            })
        return out
    finally:
        conn.close()


def record_canary_result(
    db_fn: Callable[[], Any],
    provider_id: str,
    model_id: str,
    status_code: int,
    latency_ms: int,
    error: str = "",
) -> Dict[str, Any]:
    now = time.time()
    conn = db_fn()
    try:
        ensure_schema(conn)
        if status_code == 200:
            conn.execute(
                "UPDATE providers SET cooldown_until=0, last_status=200, last_error='', last_checked_at=? WHERE id=?",
                (now, provider_id),
            )
            conn.execute(
                "UPDATE models SET cooldown_until=0, consecutive_failures=0, last_status=200, last_error='', last_latency_ms=?, last_checked_at=? WHERE provider_id=? AND enabled=1",
                (latency_ms, now, provider_id),
            )
            conn.execute(
                "UPDATE provider_reset_patterns SET last_recovery_at=?, canary_attempts=0, canary_next_at=0 WHERE provider_id=?",
                (now, provider_id),
            )
            _log_event(conn, provider_id, model_id, "canary", "canary_recovered", "cooling", "healthy", f"Canary 200 OK in {latency_ms}ms — provider restored early", now)
            conn.commit()
            return {"recovered": True, "provider_id": provider_id, "model_id": model_id, "latency_ms": latency_ms}
        # Still failing: exponential canary backoff (15m -> 30m -> 60m -> 120m)
        row = conn.execute("SELECT canary_attempts FROM provider_reset_patterns WHERE provider_id=?", (provider_id,)).fetchone()
        att = int(row[0] or 0) + 1 if row else 1
        backoff = min(7200, 900 * (2 ** min(att - 1, 3)))
        conn.execute(
            "UPDATE provider_reset_patterns SET canary_attempts=?, canary_next_at=?, updated_at=? WHERE provider_id=?",
            (att, now + backoff, now, provider_id),
        )
        _log_event(conn, provider_id, model_id, "canary", "canary_failed", f"HTTP {status_code}", f"next_in_{backoff}s", (error or "")[:140], now)
        conn.commit()
        return {"recovered": False, "provider_id": provider_id, "model_id": model_id, "status": status_code, "next_canary_in_sec": backoff}
    finally:
        conn.close()


def get_status_snapshot(db_fn: Callable[[], Any]) -> Dict[str, Any]:
    import json
    now = time.time()
    now_hr = datetime.datetime.fromtimestamp(now, tz=datetime.timezone.utc).hour
    conn = db_fn()
    try:
        ensure_schema(conn)
        provs = []
        healthy_models = 0
        cooling_models = 0
        for r in conn.execute(
            """
            SELECT p.id, p.enabled, p.cooldown_until, p.last_status, p.last_error,
                   rp.reset_type, rp.learned_reset_utc_hour, rp.median_outage_sec,
                   rp.outage_samples, rp.suggested_cooldown_sec, rp.confidence,
                   rp.canary_next_at, rp.canary_attempts, rp.hourly_rates_json,
                   rp.last_recovery_at,
                   (SELECT COUNT(*) FROM models m WHERE m.provider_id=p.id AND m.enabled=1 AND m.is_free=1) AS en_free,
                   (SELECT COUNT(*) FROM models m WHERE m.provider_id=p.id AND m.enabled=1 AND m.is_free=1 AND m.cooldown_until <= ? AND COALESCE(p.cooldown_until,0) <= ?) AS avail_now
            FROM providers p
            LEFT JOIN provider_reset_patterns rp ON rp.provider_id = p.id
            WHERE p.enabled = 1
            ORDER BY avail_now DESC, en_free DESC, p.id ASC
            """,
            (now, now),
        ).fetchall():
            en_f = int(r["en_free"] or 0)
            av = int(r["avail_now"] or 0)
            healthy_models += av
            cooling_models += max(0, en_f - av)
            cd_rem = max(0, int((r["cooldown_until"] or 0) - now))
            cn_rem = max(0, int((r["canary_next_at"] or 0) - now))
            try:
                hr_arr = json.loads(r["hourly_rates_json"] or "[]")
            except Exception:
                hr_arr = []
            provs.append({
                "provider_id": r["id"],
                "enabled_free_models": en_f,
                "available_now": av,
                "cooldown_remaining_sec": cd_rem,
                "last_status": r["last_status"],
                "last_error": (r["last_error"] or "")[:140],
                "reset_type": r["reset_type"] or "unknown",
                "learned_reset_utc_hour": r["learned_reset_utc_hour"],
                "median_outage_sec": int(r["median_outage_sec"] or 0),
                "outage_samples": int(r["outage_samples"] or 0),
                "confidence": float(r["confidence"] or 0.0),
                "canary_in_sec": cn_rem,
                "canary_attempts": int(r["canary_attempts"] or 0),
                "hourly_rates": hr_arr,
                "current_hour_rate": hr_arr[now_hr] if len(hr_arr) == 24 else None,
            })

        tiers_out: Dict[str, List[Dict[str, Any]]] = {}
        for r in conn.execute(
            """
            SELECT m.provider_id, m.model_id, m.tier, m.priority, m.manual_override,
                   m.last_status, m.cooldown_until, COALESCE(p.cooldown_until,0) AS pcd,
                   ma.base_priority, ma.recent_ok_rate, ma.hour_ok_rate, ma.avg_latency_ms,
                   ma.composite_score, ma.sample_count, ma.reason
            FROM models m
            JOIN providers p ON p.id = m.provider_id
            LEFT JOIN model_adaptive_meta ma ON ma.row_id = m.id
            WHERE m.enabled = 1 AND p.enabled = 1 AND m.tier IN ('firm/auto','firm/coding','firm/fast','firm/reasoning')
            ORDER BY m.tier ASC, m.priority ASC
            """
        ).fetchall():
            t = str(r["tier"])
            tiers_out.setdefault(t, []).append({
                "provider_id": r["provider_id"],
                "model_id": r["model_id"],
                "priority": int(r["priority"] or 50),
                "base_priority": int(r["base_priority"] or r["priority"] or 50),
                "manual_override": bool(r["manual_override"]),
                "cooling": (float(r["cooldown_until"] or 0) > now) or (float(r["pcd"] or 0) > now),
                "recent_ok_pct": round(float(r["recent_ok_rate"] or 0) * 100.0, 1),
                "hour_ok_pct": round(float(r["hour_ok_rate"] or 0) * 100.0, 1),
                "avg_latency_ms": round(float(r["avg_latency_ms"] or 0), 0),
                "score": round(float(r["composite_score"] or 50), 1),
                "samples_24h": int(r["sample_count"] or 0),
                "reason": r["reason"] or "",
            })

        events = [
            {
                "ts": float(r["ts"]),
                "provider_id": r["provider_id"],
                "model_id": r["model_id"],
                "tier": r["tier"],
                "event_type": r["event_type"],
                "old_val": r["old_val"],
                "new_val": r["new_val"],
                "reason": r["reason"],
            }
            for r in conn.execute("SELECT * FROM adaptive_events ORDER BY id DESC LIMIT 45").fetchall()
        ]

        with _LOCK:
            last_run = _CACHE["last_run_at"]
            logs_sc = _CACHE["logs_scanned"]
            adj_last = _CACHE["adjustments_last"]

        return {
            "ok": True,
            "summary": {
                "hour_utc": now_hr,
                "last_run_at": last_run,
                "logs_scanned": logs_sc,
                "adjustments_last": adj_last,
                "available_free_models": healthy_models,
                "cooling_free_models": cooling_models,
                "providers_available": sum(1 for p in provs if p["available_now"] > 0),
                "providers_total": len(provs),
            },
            "providers": provs,
            "tiers": tiers_out,
            "events": events,
        }
    finally:
        conn.close()
