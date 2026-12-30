"""Pure-Python RL (Contextual Thompson Sampling Bandit) + Supervised ML (Random Forest Classifier)
for Firm AI Gateway self-improving routing.

Zero external dependencies — runs inside the 256MB container in <10MB RAM.
STRICTLY LEAK-FREE pre-call features only (no post-hoc prompt_tokens!).
- Online RL: Discounted Beta-Bernoulli Contextual Bandit updated after EVERY live LLM request.
- Supervised ML: Bootstrapped Random Forest (25 trees, depth 5) trained on causal pre-call features
  with strict temporal 80/20 holdout evaluation (Accuracy, AUC-ROC, Brier, F1).
"""
from __future__ import annotations

import datetime
import json
import math
import os
import random
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

RF_PATH = Path(os.getenv("RF_MODEL_PATH", "/data/rf_router.json"))
_NON_LLM_PROVIDERS = ("parallel-search",)

# ALL features strictly known BEFORE calling the upstream LLM! (Zero target leakage)
FEATURES = [
    "hour_sin",
    "hour_cos",
    "dow_norm",
    "is_stream",
    "prov_rate",
    "model_rate",
    "model_lat_norm",
    "model_fail_streak",
    "recent_429_rate",
    "mins_since_ok_norm",
]

_LOCK = threading.Lock()
_RF_STATE: Dict[str, Any] = {
    "trees": [],
    "prov_enc": {},
    "model_enc": {},
    "model_lat": {},
    "model_429": {},
    "metrics": {},
    "version": 0,
    "trained_at": 0.0,
    "feat_imp": {},
    "train_rows": 0,
    "test_rows": 0,
}
_RL_CACHE: Dict[Tuple[str, str, str], Tuple[float, float, int, float]] = {}
_NEW_SAMPLES_SINCE_TRAIN = 0
_RNG = random.Random()


def ensure_schema(conn) -> None:
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS rl_bandit_arms (
            provider_id TEXT NOT NULL,
            model_id TEXT NOT NULL,
            context_key TEXT NOT NULL,
            alpha REAL NOT NULL DEFAULT 2.0,
            beta REAL NOT NULL DEFAULT 1.0,
            pulls INTEGER NOT NULL DEFAULT 0,
            total_reward REAL NOT NULL DEFAULT 0.0,
            avg_reward REAL NOT NULL DEFAULT 0.67,
            last_reward REAL NOT NULL DEFAULT 0.0,
            updated_at REAL NOT NULL DEFAULT 0.0,
            PRIMARY KEY (provider_id, model_id, context_key)
        );

        CREATE TABLE IF NOT EXISTS ml_training_runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ts REAL NOT NULL,
            version INTEGER NOT NULL,
            algo TEXT NOT NULL,
            train_samples INTEGER NOT NULL,
            test_samples INTEGER NOT NULL,
            accuracy REAL NOT NULL,
            auc_roc REAL NOT NULL,
            brier REAL NOT NULL,
            f1 REAL NOT NULL,
            duration_ms INTEGER NOT NULL,
            feature_imp_json TEXT NOT NULL DEFAULT '{}'
        );
        CREATE INDEX IF NOT EXISTS idx_ml_runs_ts ON ml_training_runs(ts DESC);
        """
    )


def context_key(hour_utc: Optional[int] = None, is_stream: bool = False) -> str:
    if hour_utc is None:
        hour_utc = datetime.datetime.now(datetime.timezone.utc).hour
    hb = int(hour_utc) // 4  # 0..5 (4h UTC windows)
    return f"h{hb}_{'str' if is_stream else 'std'}"


def _reward_from_outcome(status_code: int, latency_ms: int) -> float:
    if status_code == 200:
        speed = max(0.0, min(1.0, 1.0 - (float(latency_ms or 3000) / 16000.0)))
        return round(0.55 + 0.45 * speed, 4)
    if status_code == 429:
        return 0.0
    if status_code >= 500:
        return 0.0
    return 0.1


# ==================== ONLINE RL: CONTEXTUAL THOMPSON SAMPLING ====================

def rl_bootstrap_from_logs(db_fn: Callable[[], Any], lookback_days: int = 14) -> int:
    """Seed RL bandit posteriors from historical LLM request_logs (with recency decay)."""
    now = time.time()
    since_ts = now - lookback_days * 86400
    conn = db_fn()
    try:
        ensure_schema(conn)
        rows = conn.execute(
            """
            SELECT provider_id, upstream_model, ts, status_code, latency_ms, is_stream
            FROM request_logs
            WHERE ts >= ? AND provider_id IS NOT NULL AND upstream_model IS NOT NULL
              AND provider_id NOT IN ('parallel-search')
              AND upstream_model NOT LIKE '%tools-search%'
              AND requested_model NOT LIKE 'probe:%'
            ORDER BY ts ASC
            """,
            (since_ts,),
        ).fetchall()

        arms: Dict[Tuple[str, str, str], List[float]] = {}
        decay = 0.992
        for pid, mid, ts, sc, lat, is_str in rows:
            dt = datetime.datetime.fromtimestamp(float(ts), tz=datetime.timezone.utc)
            ck = context_key(dt.hour, bool(int(is_str or 0)))
            r = _reward_from_outcome(int(sc or 0), int(lat or 0))
            for key in ((str(pid), str(mid), ck), (str(pid), str(mid), "global")):
                st = arms.get(key)
                if st is None:
                    st = [2.0, 1.0, 0.0, 0.0, 0.0, 0.0]
                    arms[key] = st
                st[0] = max(0.5, st[0] * decay) + r
                st[1] = max(0.5, st[1] * decay) + (1.0 - r)
                st[2] += 1.0
                st[3] += r
                st[4] = r
                st[5] = float(ts)

        conn.execute("DELETE FROM rl_bandit_arms")
        new_cache: Dict[Tuple[str, str, str], Tuple[float, float, int, float]] = {}
        for (pid, mid, ck), st in arms.items():
            pulls = int(st[2])
            avg_r = st[3] / max(1.0, st[2])
            conn.execute(
                """
                INSERT OR REPLACE INTO rl_bandit_arms
                (provider_id, model_id, context_key, alpha, beta, pulls, total_reward, avg_reward, last_reward, updated_at)
                VALUES (?,?,?,?,?,?,?,?,?,?)
                """,
                (pid, mid, ck, round(st[0], 4), round(st[1], 4), pulls, round(st[3], 3), round(avg_r, 4), round(st[4], 4), st[5] or now),
            )
            new_cache[(pid, mid, ck)] = (st[0], st[1], pulls, avg_r)
        conn.commit()
        with _LOCK:
            _RL_CACHE.clear()
            _RL_CACHE.update(new_cache)
        return len(new_cache)
    finally:
        conn.close()


def rl_update_online(
    db_fn: Callable[[], Any],
    provider_id: str,
    model_id: str,
    status_code: int,
    latency_ms: int,
    est_tokens: int = 0,
    is_stream: bool = False,
) -> None:
    """Fast O(1) online bandit update triggered right after every live LLM request."""
    global _NEW_SAMPLES_SINCE_TRAIN
    if not provider_id or not model_id or provider_id in _NON_LLM_PROVIDERS:
        return
    if "tools-search" in model_id:
        return
    now = time.time()
    ck = context_key(None, is_stream)
    r = _reward_from_outcome(status_code, latency_ms)
    decay = 0.992
    keys = [(provider_id, model_id, ck), (provider_id, model_id, "global")]
    with _LOCK:
        _NEW_SAMPLES_SINCE_TRAIN += 1
        updated = []
        for k in keys:
            a, b, pulls, avg_r = _RL_CACHE.get(k, (2.0, 1.0, 0, 0.67))
            a_new = max(0.5, a * decay) + r
            b_new = max(0.5, b * decay) + (1.0 - r)
            pulls_new = pulls + 1
            avg_new = (avg_r * pulls + r) / pulls_new
            _RL_CACHE[k] = (a_new, b_new, pulls_new, avg_new)
            updated.append((k[0], k[1], k[2], a_new, b_new, pulls_new, avg_new))
    try:
        conn = db_fn()
        try:
            ensure_schema(conn)
            for pid, mid, ckey, a_new, b_new, pulls_new, avg_new in updated:
                conn.execute(
                    """
                    INSERT INTO rl_bandit_arms (provider_id, model_id, context_key, alpha, beta, pulls, total_reward, avg_reward, last_reward, updated_at)
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(provider_id, model_id, context_key) DO UPDATE SET
                      alpha=excluded.alpha, beta=excluded.beta, pulls=excluded.pulls,
                      total_reward=total_reward + ?, avg_reward=excluded.avg_reward,
                      last_reward=excluded.last_reward, updated_at=excluded.updated_at
                    """,
                    (pid, mid, ckey, round(a_new, 4), round(b_new, 4), pulls_new, round(r, 4), round(avg_new, 4), r, now, round(r, 4)),
                )
            conn.commit()
        finally:
            conn.close()
    except Exception:
        pass


def rl_score_arm(provider_id: str, model_id: str, est_tokens: int = 0, is_stream: bool = False, explore: bool = False) -> Tuple[float, float]:
    ck = context_key(None, is_stream)
    with _LOCK:
        ctx_arm = _RL_CACHE.get((provider_id, model_id, ck))
        glb_arm = _RL_CACHE.get((provider_id, model_id, "global"))
    if ctx_arm and ctx_arm[2] >= 3:
        a, b = ctx_arm[0], ctx_arm[1]
        if glb_arm:
            a = a * 0.7 + glb_arm[0] * 0.3
            b = b * 0.7 + glb_arm[1] * 0.3
    elif glb_arm:
        a, b = glb_arm[0], glb_arm[1]
    else:
        a, b = 2.0, 1.0
    mean = a / (a + b)
    if explore:
        try:
            g1 = _RNG.gammavariate(max(0.1, a), 1.0)
            g2 = _RNG.gammavariate(max(0.1, b), 1.0)
            return g1 / (g1 + g2), mean
        except Exception:
            pass
    return mean, mean


# ==================== SUPERVISED ML: LEAK-FREE RANDOM FOREST ====================

def _gini(n_pos: int, n_tot: int) -> float:
    if n_tot <= 0:
        return 0.0
    p = n_pos / n_tot
    return 1.0 - (p * p + (1.0 - p) * (1.0 - p))


def _fit_tree(
    X: List[List[float]],
    y: List[int],
    idxs: List[int],
    depth: int,
    max_depth: int,
    min_leaf: int,
    mtry: int,
    imp_acc: List[float],
    rng: random.Random,
) -> Dict[str, Any]:
    n = len(idxs)
    pos = sum(y[i] for i in idxs)
    p_leaf = pos / n if n else 0.5
    if depth >= max_depth or n < min_leaf * 2 or pos == 0 or pos == n:
        return {"leaf": True, "p": round(p_leaf, 4), "n": n}

    parent_g = _gini(pos, n)
    n_feat = len(FEATURES)
    feat_subset = rng.sample(range(n_feat), min(mtry, n_feat))
    best_gain = 0.0
    best_f = -1
    best_thr = 0.0
    best_l: List[int] = []
    best_r: List[int] = []

    for f in feat_subset:
        vals = sorted(set(X[i][f] for i in idxs))
        if len(vals) <= 1:
            continue
        if len(vals) > 10:
            step = len(vals) / 10.0
            cands = [vals[min(len(vals) - 1, int(k * step))] for k in range(1, 10)]
        else:
            cands = [(vals[k] + vals[k + 1]) * 0.5 for k in range(len(vals) - 1)]
        for thr in cands:
            l_idx = [i for i in idxs if X[i][f] <= thr]
            nl = len(l_idx)
            nr = n - nl
            if nl < min_leaf or nr < min_leaf:
                continue
            lp = sum(y[i] for i in l_idx)
            rp = pos - lp
            g_split = (nl / n) * _gini(lp, nl) + (nr / n) * _gini(rp, nr)
            gain = parent_g - g_split
            if gain > best_gain:
                best_gain = gain
                best_f = f
                best_thr = thr
                best_l = l_idx
                best_r = [i for i in idxs if X[i][f] > thr]

    if best_f == -1 or best_gain < 1e-4:
        return {"leaf": True, "p": round(p_leaf, 4), "n": n}

    imp_acc[best_f] += best_gain * n
    return {
        "leaf": False,
        "f": best_f,
        "t": round(best_thr, 5),
        "l": _fit_tree(X, y, best_l, depth + 1, max_depth, min_leaf, mtry, imp_acc, rng),
        "r": _fit_tree(X, y, best_r, depth + 1, max_depth, min_leaf, mtry, imp_acc, rng),
    }


def _eval_tree(node: Dict[str, Any], fv: List[float]) -> float:
    cur = node
    while not cur["leaf"]:
        cur = cur["l"] if fv[cur["f"]] <= cur["t"] else cur["r"]
    return cur["p"]


def _auc_roc(y_true: List[int], probs: List[float]) -> float:
    pairs = sorted(zip(probs, y_true), key=lambda x: x[0])
    pos = sum(y_true)
    neg = len(y_true) - pos
    if pos == 0 or neg == 0:
        return 0.5
    rank_sum = 0.0
    for idx, (_, label) in enumerate(pairs, 1):
        if label == 1:
            rank_sum += idx
    return (rank_sum - pos * (pos + 1) / 2.0) / (pos * neg)


def train_random_forest(db_fn: Callable[[], Any], n_trees: int = 25, max_depth: int = 5, max_rows: int = 12000) -> Dict[str, Any]:
    """Train leak-free Random Forest on causal pre-call features with strict temporal 80/20 holdout."""
    global _NEW_SAMPLES_SINCE_TRAIN
    t0 = time.perf_counter()
    conn = db_fn()
    try:
        ensure_schema(conn)
        rows = conn.execute(
            """
            SELECT ts, provider_id, upstream_model, status_code, latency_ms, is_stream
            FROM request_logs
            WHERE provider_id IS NOT NULL AND upstream_model IS NOT NULL
              AND provider_id NOT IN ('parallel-search')
              AND upstream_model NOT LIKE '%tools-search%'
              AND requested_model NOT LIKE 'probe:%'
            ORDER BY ts DESC
            LIMIT ?
            """,
            (max_rows,),
        ).fetchall()
        rows = list(reversed(rows))  # Chronological oldest -> newest
        if len(rows) < 60:
            return {"ok": False, "error": f"Need at least 60 LLM rows to train RF (got {len(rows)})"}

        # Causal running statistics — EVERY feature is strictly computed BEFORE observing the row's label!
        p_ok: Dict[str, int] = {}
        p_n: Dict[str, int] = {}
        m_ok: Dict[Tuple[str, str], int] = {}
        m_n: Dict[Tuple[str, str], int] = {}
        m_429: Dict[Tuple[str, str], float] = {}
        m_streak: Dict[Tuple[str, str], int] = {}
        m_last_ok_ts: Dict[Tuple[str, str], float] = {}
        m_lat_ewma: Dict[Tuple[str, str], float] = {}

        X: List[List[float]] = []
        y: List[int] = []
        prior = 0.72
        for ts, pid, mid, sc, lat, is_str in rows:
            ts_f = float(ts)
            sc_i = int(sc or 0)
            pid_s, mid_s = str(pid), str(mid)
            key = (pid_s, mid_s)
            dt = datetime.datetime.fromtimestamp(ts_f, tz=datetime.timezone.utc)
            ang = 2.0 * math.pi * (dt.hour + dt.minute / 60.0) / 24.0

            pr = (p_ok.get(pid_s, 0) + prior * 5.0) / (p_n.get(pid_s, 0) + 5.0)
            mr = (m_ok.get(key, 0) + prior * 5.0) / (m_n.get(key, 0) + 5.0)
            ml = m_lat_ewma.get(key, 4500.0)
            streak = min(10.0, float(m_streak.get(key, 0))) / 10.0
            r429 = m_429.get(key, 0.1)
            last_ok = m_last_ok_ts.get(key, 0.0)
            mins_since_ok = min(1.0, ((ts_f - last_ok) / 60.0) / 180.0) if last_ok > 0 else 0.5

            fv = [
                round(math.sin(ang), 4),
                round(math.cos(ang), 4),
                round(dt.weekday() / 6.0, 4),
                1.0 if int(is_str or 0) else 0.0,
                round(pr, 4),
                round(mr, 4),
                round(min(1.0, ml / 20000.0), 4),
                round(streak, 4),
                round(r429, 4),
                round(mins_since_ok, 4),
            ]
            label = 1 if sc_i == 200 else 0
            X.append(fv)
            y.append(label)

            # Causal update AFTER emitting features
            p_n[pid_s] = p_n.get(pid_s, 0) + 1
            p_ok[pid_s] = p_ok.get(pid_s, 0) + label
            m_n[key] = m_n.get(key, 0) + 1
            m_ok[key] = m_ok.get(key, 0) + label
            m_429[key] = 0.88 * m_429.get(key, 0.1) + 0.12 * (1.0 if sc_i == 429 else 0.0)
            if label == 1:
                m_streak[key] = 0
                m_last_ok_ts[key] = ts_f
                if int(lat or 0) > 0:
                    m_lat_ewma[key] = 0.8 * m_lat_ewma.get(key, float(lat)) + 0.2 * float(lat)
            else:
                m_streak[key] = m_streak.get(key, 0) + 1

        split = int(len(X) * 0.8)
        X_tr, y_tr = X[:split], y[:split]
        X_te, y_te = X[split:], y[split:]

        rng = random.Random(42 + int(time.time()) % 1000)
        imp_acc = [0.0] * len(FEATURES)
        mtry = max(3, int(round(math.sqrt(len(FEATURES)))))
        min_leaf = max(14, len(X_tr) // 180)
        trees: List[Dict[str, Any]] = []
        n_tr = len(X_tr)
        boot_n = min(n_tr, 2400)
        for _ in range(n_trees):
            boot_idx = [rng.randrange(n_tr) for _ in range(boot_n)]
            trees.append(_fit_tree(X_tr, y_tr, boot_idx, 0, max_depth, min_leaf, mtry, imp_acc, rng))

        probs = [sum(_eval_tree(t, fv) for t in trees) / len(trees) for fv in X_te]
        preds = [1 if p >= 0.5 else 0 for p in probs]
        tp = sum(1 for yt, yp in zip(y_te, preds) if yt == 1 and yp == 1)
        fp = sum(1 for yt, yp in zip(y_te, preds) if yt == 0 and yp == 1)
        fn = sum(1 for yt, yp in zip(y_te, preds) if yt == 1 and yp == 0)
        acc = sum(1 for yt, yp in zip(y_te, preds) if yt == yp) / max(1, len(y_te))
        brier = sum((p - yt) ** 2 for p, yt in zip(probs, y_te)) / max(1, len(y_te))
        prec = tp / max(1, tp + fp)
        rec = tp / max(1, tp + fn)
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) > 0 else 0.0
        auc = _auc_roc(y_te, probs)

        tot_imp = sum(imp_acc) or 1.0
        feat_imp = {FEATURES[i]: round(imp_acc[i] / tot_imp, 4) for i in range(len(FEATURES))}

        prov_enc = {pid: round((p_ok.get(pid, 0) + prior * 5.0) / (p_n.get(pid, 0) + 5.0), 4) for pid in p_n}
        model_enc = {f"{k[0]}::{k[1]}": round((m_ok.get(k, 0) + prior * 5.0) / (m_n.get(k, 0) + 5.0), 4) for k in m_n}
        model_lat = {f"{k[0]}::{k[1]}": round(m_lat_ewma[k], 1) for k in m_lat_ewma}
        model_429 = {f"{k[0]}::{k[1]}": round(m_429[k], 4) for k in m_429}

        ver_row = conn.execute("SELECT COALESCE(MAX(version), 0) FROM ml_training_runs").fetchone()
        version = int(ver_row[0] or 0) + 1
        dur_ms = int((time.perf_counter() - t0) * 1000)
        now = time.time()
        metrics = {
            "accuracy": round(acc, 4),
            "auc_roc": round(auc, 4),
            "brier": round(brier, 4),
            "f1": round(f1, 4),
            "n_trees": n_trees,
            "max_depth": max_depth,
            "duration_ms": dur_ms,
            "leak_free": True,
        }

        conn.execute(
            """
            INSERT INTO ml_training_runs
            (ts, version, algo, train_samples, test_samples, accuracy, auc_roc, brier, f1, duration_ms, feature_imp_json)
            VALUES (?,?,?,?,?,?,?,?,?,?,?)
            """,
            (now, version, "RandomForest-LeakFree+ThompsonBandit", len(X_tr), len(X_te), metrics["accuracy"], metrics["auc_roc"], metrics["brier"], metrics["f1"], dur_ms, json.dumps(feat_imp)),
        )
        conn.execute("DELETE FROM ml_training_runs WHERE id NOT IN (SELECT id FROM ml_training_runs ORDER BY id DESC LIMIT 100)")
        conn.commit()

        artifact = {
            "version": version,
            "trained_at": now,
            "trees": trees,
            "prov_enc": prov_enc,
            "model_enc": model_enc,
            "model_lat": model_lat,
            "model_429": model_429,
            "metrics": metrics,
            "feat_imp": feat_imp,
            "train_rows": len(X_tr),
            "test_rows": len(X_te),
        }
        try:
            RF_PATH.parent.mkdir(parents=True, exist_ok=True)
            tmp = RF_PATH.with_suffix(".tmp")
            tmp.write_text(json.dumps(artifact, separators=(",", ":")))
            tmp.replace(RF_PATH)
        except Exception:
            pass

        with _LOCK:
            _RF_STATE.update(artifact)
            _NEW_SAMPLES_SINCE_TRAIN = 0

        return {
            "ok": True,
            "version": version,
            "metrics": metrics,
            "feat_imp": feat_imp,
            "train_rows": len(X_tr),
            "test_rows": len(X_te),
        }
    finally:
        conn.close()


def load_rf_artifact(db_fn: Callable[[], Any]) -> bool:
    loaded = False
    try:
        if RF_PATH.is_file():
            art = json.loads(RF_PATH.read_text())
            if art.get("trees") and (art.get("metrics") or {}).get("leak_free"):
                with _LOCK:
                    _RF_STATE.update(art)
                loaded = True
    except Exception:
        pass
    try:
        conn = db_fn()
        try:
            ensure_schema(conn)
            rows = conn.execute("SELECT provider_id, model_id, context_key, alpha, beta, pulls, avg_reward FROM rl_bandit_arms").fetchall()
            if rows:
                with _LOCK:
                    _RL_CACHE.clear()
                    for pid, mid, ck, a, b, pulls, avgr in rows:
                        _RL_CACHE[(str(pid), str(mid), str(ck))] = (float(a), float(b), int(pulls), float(avgr))
        finally:
            conn.close()
    except Exception:
        pass
    return loaded


def predict_success_prob(
    provider_id: str,
    model_id: str,
    est_tokens: int = 0,
    is_stream: bool = False,
    ewma_ok: Optional[float] = None,
    ewma_lat_ms: Optional[float] = None,
    fail_streak: int = 0,
    mins_since_ok: float = 10.0,
) -> float:
    with _LOCK:
        trees = _RF_STATE.get("trees") or []
        if not trees:
            return float(ewma_ok if ewma_ok is not None else 0.75)
        pe = _RF_STATE["prov_enc"]
        me = _RF_STATE["model_enc"]
        ml = _RF_STATE["model_lat"]
        m4 = _RF_STATE.get("model_429") or {}
    dt = datetime.datetime.now(datetime.timezone.utc)
    ang = 2.0 * math.pi * (dt.hour + dt.minute / 60.0) / 24.0
    key = f"{provider_id}::{model_id}"
    pr = pe.get(provider_id, 0.72)
    mr = me.get(key, float(ewma_ok if ewma_ok is not None else pr))
    lat = float(ewma_lat_ms or ml.get(key, 4500.0))
    r429 = m4.get(key, 0.1)
    fv = [
        math.sin(ang),
        math.cos(ang),
        dt.weekday() / 6.0,
        1.0 if is_stream else 0.0,
        pr,
        mr,
        min(1.0, lat / 20000.0),
        min(10.0, float(fail_streak or 0)) / 10.0,
        r429,
        min(1.0, max(0.0, mins_since_ok / 180.0)),
    ]
    return sum(_eval_tree(t, fv) for t in trees) / len(trees)


def combined_ml_rl_score(
    provider_id: str,
    model_id: str,
    est_tokens: int = 0,
    is_stream: bool = False,
    ewma_ok: Optional[float] = None,
    ewma_lat_ms: Optional[float] = None,
    explore: bool = False,
    fail_streak: int = 0,
    mins_since_ok: float = 10.0,
) -> Tuple[float, float, float]:
    p_rf = predict_success_prob(provider_id, model_id, est_tokens, is_stream, ewma_ok, ewma_lat_ms, fail_streak=fail_streak, mins_since_ok=mins_since_ok)
    r_rl, _ = rl_score_arm(provider_id, model_id, est_tokens, is_stream, explore=explore)
    combined = 0.55 * p_rf + 0.45 * r_rl
    return (1.0 - combined) * 90.0, p_rf, r_rl


def should_retrain(min_new_samples: int = 250, max_age_sec: int = 1800) -> bool:
    with _LOCK:
        if not _RF_STATE.get("trees"):
            return True
        if _NEW_SAMPLES_SINCE_TRAIN >= min_new_samples:
            return True
        if (time.time() - float(_RF_STATE.get("trained_at") or 0)) >= max_age_sec:
            return True
    return False


def get_ml_status(db_fn: Callable[[], Any]) -> Dict[str, Any]:
    with _LOCK:
        state_snap = {
            "version": _RF_STATE.get("version", 0),
            "trained_at": _RF_STATE.get("trained_at", 0.0),
            "metrics": dict(_RF_STATE.get("metrics") or {}),
            "feat_imp": dict(_RF_STATE.get("feat_imp") or {}),
            "train_rows": _RF_STATE.get("train_rows", 0),
            "test_rows": _RF_STATE.get("test_rows", 0),
            "n_trees": len(_RF_STATE.get("trees") or []),
            "new_samples_pending": _NEW_SAMPLES_SINCE_TRAIN,
            "rl_arms_cached": len(_RL_CACHE),
        }
    conn = db_fn()
    try:
        ensure_schema(conn)
        runs = [
            {
                "version": int(r["version"]),
                "ts": float(r["ts"]),
                "algo": r["algo"],
                "train_samples": int(r["train_samples"]),
                "test_samples": int(r["test_samples"]),
                "accuracy": float(r["accuracy"]),
                "auc_roc": float(r["auc_roc"]),
                "brier": float(r["brier"]),
                "f1": float(r["f1"]),
                "duration_ms": int(r["duration_ms"]),
            }
            for r in conn.execute("SELECT * FROM ml_training_runs ORDER BY id DESC LIMIT 12").fetchall()
        ]
        top_arms = []
        for r in conn.execute(
            """
            SELECT provider_id, model_id, context_key, alpha, beta, pulls, avg_reward, last_reward
            FROM rl_bandit_arms
            WHERE context_key != 'global' AND pulls >= 3
              AND provider_id NOT IN ('parallel-search')
              AND model_id NOT LIKE '%tools-search%'
            ORDER BY avg_reward DESC, pulls DESC
            LIMIT 20
            """
        ).fetchall():
            top_arms.append({
                "provider_id": r["provider_id"],
                "model_id": r["model_id"],
                "context_key": r["context_key"],
                "alpha": round(float(r["alpha"]), 2),
                "beta": round(float(r["beta"]), 2),
                "pulls": int(r["pulls"]),
                "avg_reward": round(float(r["avg_reward"]), 3),
                "last_reward": round(float(r["last_reward"]), 3),
                "rf_prob": round(predict_success_prob(r["provider_id"], r["model_id"]), 3),
            })
        return {
            "ok": True,
            "rf": state_snap,
            "runs": runs,
            "top_rl_arms": top_arms,
        }
    finally:
        conn.close()
