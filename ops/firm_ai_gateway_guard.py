#!/usr/bin/env python3
"""Firm AI-gateway guardrails: synthetic completion probe + cred-sync checks.

Why this exists (2027-01-02 incident): the synced OpenCode Console
credential was revoked upstream, every real completion through the
gateway failed (129/129 HTTP 502), yet /health reported 62/62 models
healthy. A health endpoint is not health. This guard runs a real
tiny `firm/fast` chat completion every 15 minutes and alerts through
the existing Brevo egress (firm_alert_egress) once per incident, with
a recovery notice. It also regression-checks the credential selector
in opencode-cred-sync.sh (must pick the active, latest `opencode`
row; a second bug selected an inactive row) and watches the live
credential table + cred-sync job for ambiguity/failure.

Runs on a1-agent: that is where the Brevo egress, the OpenCode
credential DB, the consumer API key (opencode.json) and the
cred-sync unit already live, and it exercises the same
a1 -> micro-1:4000 path Paperclip agents use. Gateway container
logs/DB live on micro-1 and are not readable from a1 without new
credentials, so upstream 401/502 detection is done on the probe
response itself (status + error-body classification) plus /health
context in the alert.

No secrets are stored here. The gateway client key is read at
runtime from $FIRM_AI_KEY, /etc/firm-ai-gateway-guard.env, or the
existing firm-gateway provider entry in
/home/ubuntu/.config/opencode/opencode.json (so key rotation there
is picked up automatically).

Usage:
  firm-ai-gateway-guard all|probe|cred-check [--dry-run]
                        [--simulate-failure probe|cred]
                        [--from-cred-sync] [--sync-failed]
  firm-ai-gateway-guard selftest

Exit code: 0 = all checks passed, 1 = a check failed (so systemd
and the Healthchecks ExecStopPost ping see the failure), 2 = usage.
--dry-run never sends mail and never mutates the real state file.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

GATEWAY = os.environ.get("FIRM_GATEWAY_URL", "http://100.100.224.19:4000")
MODEL = os.environ.get("FIRM_GUARD_MODEL", "firm/fast")
STATE_PATH = os.environ.get(
    "FIRM_GUARD_STATE", "/var/lib/firm-ai-gateway-guard/state.json")
CRED_DB = os.environ.get(
    "FIRM_CRED_DB", "/home/ubuntu/.local/share/opencode/opencode.db")
CRED_SYNC_SCRIPT = os.environ.get(
    "FIRM_CRED_SYNC_SCRIPT", "/usr/local/bin/opencode-cred-sync.sh")
OPENCODE_CONFIG = os.environ.get(
    "FIRM_OPENCODE_CONFIG", "/home/ubuntu/.config/opencode/opencode.json")
GUARD_ENV_FILE = "/etc/firm-ai-gateway-guard.env"
SYNC_STALE_SEC = 30 * 60  # cred-sync timer is 10min; 30 = clearly stuck


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"[{ts}] {msg}", flush=True)


def sanitize(text: str, limit: int = 300) -> str:
    text = re.sub(r"(?i)(bearer\s+|sk-[A-Za-z0-9_-]{6,}|api[-_ ]?key[\"':= ]+)"
                  r"[A-Za-z0-9._\-]+", r"\1<redacted>", text or "")
    return " ".join(text.split())[:limit]


# ---------------------------------------------------------------- alerting
class Alerter:
    """Once-per-incident alerting on top of firm_alert_egress (Brevo).

    The egress module has its own 1h per-key cooldown; our state
    machine is stricter (one down + one recovery per incident), so
    the per-call cooldown is set to 0 to avoid a recovery or a rapid
    recurrence being swallowed. The egress daily cap / token bucket
    still apply.
    """

    def __init__(self, dry_run: bool = False, sender=None):
        self.dry_run = dry_run
        self.sender = sender  # injectable for selftest
        self.sent: list[tuple[str, str]] = []

    def send(self, subject: str, body: str, dedupe_key: str) -> str:
        if self.sender is not None:
            self.sent.append((subject, dedupe_key))
            return self.sender(subject, body, dedupe_key)
        if self.dry_run:
            log(f"DRY-RUN would alert [{dedupe_key}]: {subject}")
            self.sent.append((subject, dedupe_key))
            return "dry-run"
        sys.path.insert(0, "/usr/local/lib")
        import firm_alert_egress as egress  # type: ignore

        env = dict(os.environ, ALERT_COOLDOWN_SEC="0")
        result = egress.send_alert_email(subject, body,
                                         dedupe_key=dedupe_key, env=env)
        log(f"alert egress {result.get('status')}: {subject}")
        return str(result.get("status"))


def load_state(path: str) -> dict:
    try:
        with open(path, encoding="utf-8") as fh:
            state = json.load(fh)
            return state if isinstance(state, dict) else {}
    except (OSError, ValueError):
        return {}


def save_state(path: str, state: dict) -> None:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(state, fh, indent=1)
    os.replace(tmp, path)


def apply_result(state: dict, check: str, ok: bool, detail: str,
                 alerter: Alerter, now: float | None = None) -> str:
    """State machine: alert once on ok->fail, recovery on fail->ok."""
    now = time.time() if now is None else now
    prev = state.get(check) or {}
    prev_status = prev.get("status", "ok")
    action = "none"
    if not ok and prev_status != "fail":
        subject = f"[ALERT] Firm AI gateway guard: {check} failing"
        body = (f"The {check} guardrail check started failing at "
                f"{datetime.fromtimestamp(now, timezone.utc).isoformat()}.\n\n"
                f"{detail}\n\n"
                "This alert fires once per incident; a recovery notice "
                "follows when the check passes again. "
                "Unit: firm-ai-gateway-guard.service on a1-agent.")
        alerter.send(subject, body, dedupe_key=f"ai-gateway-guard-{check}-down")
        action = "alerted-down"
        state[check] = {"status": "fail", "since": now,
                        "last_alert_at": now, "detail": detail[:500]}
    elif not ok:
        action = "suppressed-repeat"
        prev["detail"] = detail[:500]
        prev["last_seen_fail_at"] = now
        state[check] = prev
    elif ok and prev_status == "fail":
        since = float(prev.get("since") or now)
        mins = max(0, int((now - since) / 60))
        subject = f"[RECOVERED] Firm AI gateway guard: {check} passing again"
        body = (f"The {check} guardrail check is passing again after "
                f"~{mins} min.\n\n{detail}")
        alerter.send(subject, body,
                     dedupe_key=f"ai-gateway-guard-{check}-recovery")
        action = "alerted-recovery"
        state[check] = {"status": "ok", "since": now, "detail": detail[:500]}
    else:
        state[check] = {"status": "ok", "since": prev.get("since", now),
                        "detail": detail[:500]}
    return action


# ------------------------------------------------------------------- probe
def gateway_key() -> str:
    if os.environ.get("FIRM_AI_KEY"):
        return os.environ["FIRM_AI_KEY"].strip()
    try:
        with open(GUARD_ENV_FILE, encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("FIRM_AI_KEY="):
                    return line.partition("=")[2].strip().strip("\"'")
    except OSError:
        pass
    try:
        with open(OPENCODE_CONFIG, encoding="utf-8") as fh:
            cfg = json.load(fh)
        key = (cfg.get("providers", {}).get("firm-gateway", {})
               .get("settings", {}).get("apiKey", ""))
        if key and not key.startswith("{env:"):
            return key.strip()
    except (OSError, ValueError):
        pass
    return ""


def classify(status: int, body_text: str, content: str) -> str:
    low = (body_text or "").lower()
    if status == 200 and content.strip():
        return "ok"
    if status == 200:
        return "empty-content"
    if status == 401 or "401" in low or "unauthorized" in low \
            or "invalid api key" in low or "authentication" in low:
        return "upstream-auth-401"
    if status == 502 or "502" in low or "bad gateway" in low:
        return "upstream-502"
    if status == 0:
        return "gateway-unreachable"
    return f"http-{status}"


def probe_once(key: str, timeout: int = 60) -> tuple[bool, str, str]:
    """One real completion. Returns (ok, classification, detail)."""
    payload = json.dumps({
        "model": MODEL,
        "messages": [{"role": "user", "content": "Reply with exactly: ok"}],
        "max_tokens": 128,
        "temperature": 0,
    }).encode()
    req = urllib.request.Request(
        f"{GATEWAY}/v1/chat/completions", data=payload, method="POST",
        headers={"Content-Type": "application/json",
                 "Authorization": f"Bearer {key}",
                 "User-Agent": "firm-ai-gateway-guard/1.0"})
    started = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status, raw = resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        status, raw = exc.code, exc.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001 - connection/timeout = failure
        return False, "gateway-unreachable", \
            f"POST /v1/chat/completions model={MODEL}: {sanitize(str(exc))}"
    latency = round(time.time() - started, 1)
    content, model_seen = "", ""
    try:
        doc = json.loads(raw)
        model_seen = str(doc.get("model") or "")
        msg = (doc.get("choices") or [{}])[0].get("message") or {}
        content = msg.get("content") or ""
        if not content and msg.get("reasoning_content"):
            content = ""  # reasoning-only still counts as no answer
    except ValueError:
        pass
    cls = classify(status, raw, content)
    if cls == "ok":
        return True, cls, (f"model={MODEL} served_by={model_seen or '?'} "
                           f"http=200 latency={latency}s "
                           f"content={sanitize(content, 40)!r}")
    return False, cls, (f"model={MODEL} http={status} class={cls} "
                        f"latency={latency}s body={sanitize(raw)}")


def health_context() -> str:
    try:
        with urllib.request.urlopen(f"{GATEWAY}/health", timeout=8) as resp:
            return f"/health http={resp.status} {sanitize(resp.read().decode('utf-8', 'replace'), 160)}"
    except Exception as exc:  # noqa: BLE001
        return f"/health unreachable: {sanitize(str(exc), 120)}"


def run_probe(simulate: bool = False, retry: bool = True) -> tuple[bool, str]:
    if simulate:
        return False, ("SIMULATED failure (test mode, no real request): "
                       "model=firm/fast http=502 class=upstream-502 "
                       "body=simulated upstream 401/502 pattern")
    key = gateway_key()
    if not key:
        return False, ("no gateway client key found ($FIRM_AI_KEY, "
                       f"{GUARD_ENV_FILE}, or firm-gateway apiKey in "
                       f"{OPENCODE_CONFIG})")
    ok, cls, detail = probe_once(key)
    if not ok and retry:
        log(f"probe first attempt failed ({cls}); retrying once in 20s")
        time.sleep(20)
        ok2, cls2, detail2 = probe_once(key)
        if ok2:
            return True, f"recovered on retry; first: {detail}; retry: {detail2}"
        return False, f"attempt1: {detail} | attempt2: {detail2} | {health_context()}"
    if not ok:
        detail = f"{detail} | {health_context()}"
    return ok, detail


# -------------------------------------------------------------- cred-check
SELECTOR_RE = re.compile(
    r"select\s+value\s+from\s+credential\s+where\s+[^\"']*?"
    r"integration_id\s*=\s*'opencode'[^\"']*?limit\s+1",
    re.IGNORECASE | re.DOTALL)


def extract_selector(script_text: str) -> str:
    m = SELECTOR_RE.search(script_text)
    if not m:
        raise ValueError("opencode credential selector not found in "
                         "cred-sync script")
    sql = " ".join(m.group(0).split())
    low = sql.lower()
    if "active=1" not in low.replace(" ", ""):
        raise ValueError(f"selector missing active=1 (inactive-row bug): {sql}")
    if "order by time_updated desc" not in low:
        raise ValueError(f"selector missing ORDER BY time_updated DESC: {sql}")
    return sql


def fixture_selector_test(sql: str) -> str:
    """Multiple opencode rows: selector must pick active + latest."""
    fd, path = tempfile.mkstemp(prefix="cred-fixture-", suffix=".db")
    os.close(fd)
    try:
        db = sqlite3.connect(path)
        db.execute("create table credential (id text, integration_id text, "
                   "label text, value text, connector_id text, "
                   "method_id text, active integer, time_created integer, "
                   "time_updated integer)")
        rows = [
            # inactive but newest: the 2027-01-02 bug picked this shape
            ("cred_inactive_new", "opencode", "", '{"marker":"inactive-new"}',
             "", "", 0, 100, 9999),
            ("cred_active_old", "opencode", "", '{"marker":"active-old"}',
             "", "", 1, 100, 1000),
            ("cred_active_new", "opencode", "", '{"marker":"active-new"}',
             "", "", 1, 100, 5000),
            ("cred_other", "other", "", '{"marker":"other"}',
             "", "", 1, 100, 99999),
        ]
        db.executemany("insert into credential values (?,?,?,?,?,?,?,?,?)", rows)
        db.commit()
        row = db.execute(sql).fetchone()
        db.close()
        marker = json.loads(row[0]).get("marker") if row else None
        if marker != "active-new":
            raise AssertionError(
                f"selector picked {marker!r}, expected 'active-new'")
        return "fixture selector picks active latest row (inactive-newer ignored)"
    finally:
        os.unlink(path)


def live_credential_check() -> tuple[bool, str]:
    db = sqlite3.connect(f"file:{CRED_DB}?mode=ro", uri=True, timeout=10)
    try:
        rows = db.execute(
            "select active, count(*) from credential "
            "where integration_id='opencode' group by active").fetchall()
        counts = {int(a): int(n) for a, n in rows}
        active_n = counts.get(1, 0)
        if active_n != 1:
            return False, (f"ambiguous opencode credential rows: "
                           f"active={active_n} inactive={counts.get(0, 0)} "
                           f"(expected exactly 1 active)")
        row = db.execute(
            "select value from credential where integration_id='opencode' "
            "and active=1 order by time_updated desc limit 1").fetchone()
    finally:
        db.close()
    detail = f"exactly 1 active opencode row (inactive={counts.get(0, 0)})"
    try:
        cred = json.loads(row[0])
        expires = float(cred.get("expires") or 0)
        if expires > 1e12:  # ms epoch
            expires /= 1000.0
        if expires and expires < time.time():
            return False, detail + "; selected credential EXPIRED at " + \
                datetime.fromtimestamp(expires, timezone.utc).isoformat()
        if expires:
            detail += "; expires " + datetime.fromtimestamp(
                expires, timezone.utc).strftime("%Y-%m-%d")
        if not cred.get("access"):
            return False, detail + "; selected credential has no access token"
    except (ValueError, TypeError, IndexError) as exc:
        return False, detail + f"; selected credential unparsable: {exc}"
    return True, detail


def sync_job_check() -> tuple[bool, str]:
    """Last cred-sync run: unit success + auth-sync endpoint returned 200."""
    try:
        out = subprocess.run(
            ["journalctl", "-u", "opencode-cred-sync.service",
             "-n", "80", "--no-pager", "-o", "short-unix"],
            capture_output=True, text=True, timeout=20).stdout
    except Exception as exc:  # noqa: BLE001
        return False, f"cannot read cred-sync journal: {exc}"
    last_sync, last_fail = None, None
    for line in out.splitlines():
        m = re.match(r"(\d+(?:\.\d+)?)\s+\S+\s+.*ai-gateway auth sync:\s*(\d+)",
                     line)
        if m:
            last_sync = (float(m.group(1)), int(m.group(2)))
        if "opencode-cred-sync.service: Failed" in line or \
                "Failed with result" in line and "cred-sync" in line:
            m2 = re.match(r"(\d+(?:\.\d+)?)\s", line)
            if m2:
                last_fail = float(m2.group(1))
    if last_sync is None:
        return False, "no 'ai-gateway auth sync' line in recent cred-sync journal"
    at, status = last_sync
    age = int(time.time() - at)
    if status != 200:
        return False, f"auth-sync endpoint returned {status} ({age}s ago)"
    if age > SYNC_STALE_SEC:
        return False, (f"last successful auth-sync {age}s ago "
                       f"(> {SYNC_STALE_SEC}s; cred-sync timer stuck?)")
    if last_fail and last_fail > at:
        return False, "cred-sync unit failed after last successful auth-sync"
    return True, f"auth-sync 200 {age}s ago, no later unit failure"


def run_cred_check(simulate: bool = False, from_cred_sync: bool = False,
                   sync_failed: bool = False) -> tuple[bool, str]:
    if simulate:
        return False, ("SIMULATED failure (test mode): ambiguous opencode "
                       "credential rows: active=2 (expected exactly 1)")
    parts, ok = [], True
    try:
        with open(CRED_SYNC_SCRIPT, encoding="utf-8") as fh:
            sql = extract_selector(fh.read())
        parts.append("selector: " + fixture_selector_test(sql))
    except Exception as exc:  # noqa: BLE001 - regression = failure
        ok = False
        parts.append(f"selector regression: {exc}")
    try:
        live_ok, live_detail = live_credential_check()
        ok = ok and live_ok
        parts.append("live: " + live_detail)
    except Exception as exc:  # noqa: BLE001
        ok = False
        parts.append(f"live credential check error: {exc}")
    if sync_failed:
        ok = False
        parts.append("sync job: opencode-cred-sync.service FAILED "
                     "(OnFailure hook)")
    elif not from_cred_sync:
        sync_ok, sync_detail = sync_job_check()
        ok = ok and sync_ok
        parts.append("sync job: " + sync_detail)
    return ok, "; ".join(parts)


# ---------------------------------------------------------------- selftest
def selftest() -> int:
    failures = []

    def check(name: str, fn) -> None:
        try:
            fn()
            print(f"PASS {name}")
        except Exception as exc:  # noqa: BLE001
            failures.append(name)
            print(f"FAIL {name}: {exc}")

    good = ("row = c.execute(\"select value from credential where "
            "integration_id='opencode' and active=1 "
            "order by time_updated desc limit 1\")")
    check("selector extraction accepts fixed selector",
          lambda: extract_selector(good))
    check("fixture picks active latest",
          lambda: fixture_selector_test(extract_selector(good)))

    def rejects_inactive_selector():
        bad = ("select value from credential where "
               "integration_id='opencode' order by time_updated desc limit 1")
        try:
            extract_selector(bad)
        except ValueError:
            return
        raise AssertionError("selector without active=1 was accepted")
    check("selector extraction rejects inactive-row bug shape",
          rejects_inactive_selector)

    def dedupe_machine():
        sent = []
        alerter = Alerter(sender=lambda s, b, k: sent.append(k) or "fake")
        state: dict = {}
        seq = [apply_result(state, "probe", ok, "d", alerter, now=1000 + i)
               for i, ok in enumerate([True, False, False, True, True, False])]
        assert seq == ["none", "alerted-down", "suppressed-repeat",
                       "alerted-recovery", "none", "alerted-down"], seq
        assert sent == ["ai-gateway-guard-probe-down",
                        "ai-gateway-guard-probe-recovery",
                        "ai-gateway-guard-probe-down"], sent
    check("dedupe: once per incident + recovery", dedupe_machine)

    def classification():
        assert classify(200, "{}", "ok") == "ok"
        assert classify(200, "{}", "  ") == "empty-content"
        assert classify(502, "upstream 401 unauthorized", "") == \
            "upstream-auth-401"
        assert classify(502, "bad gateway", "") == "upstream-502"
        assert classify(0, "", "") == "gateway-unreachable"
    check("401/502/empty classification", classification)

    print("SELFTEST " + ("FAILED: " + ", ".join(failures)
                         if failures else "ALL PASS"))
    return 1 if failures else 0


# -------------------------------------------------------------------- main
def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="firm-ai-gateway-guard")
    parser.add_argument("command",
                        choices=["all", "probe", "cred-check", "selftest"])
    parser.add_argument("--dry-run", action="store_true",
                        help="never send mail, never mutate real state")
    parser.add_argument("--simulate-failure", choices=["probe", "cred"],
                        help="force that check to fail (test mode)")
    parser.add_argument("--from-cred-sync", action="store_true",
                        help="skip journal check (ExecStartPost context)")
    parser.add_argument("--sync-failed", action="store_true",
                        help="cred-sync unit failed (OnFailure context)")
    parser.add_argument("--state", default=STATE_PATH)
    args = parser.parse_args(argv)

    if args.command == "selftest":
        return selftest()

    state = load_state(args.state)
    alerter = Alerter(dry_run=args.dry_run)
    results: list[tuple[str, bool, str]] = []

    if args.command in ("all", "probe"):
        ok, detail = run_probe(simulate=args.simulate_failure == "probe")
        results.append(("probe", ok, detail))
    if args.command in ("all", "cred-check"):
        ok, detail = run_cred_check(
            simulate=args.simulate_failure == "cred",
            from_cred_sync=args.from_cred_sync,
            sync_failed=args.sync_failed)
        results.append(("cred-sync", ok, detail))

    all_ok = True
    for check, ok, detail in results:
        all_ok = all_ok and ok
        action = apply_result(state, check, ok, detail, alerter)
        log(f"{check}: {'OK' if ok else 'FAIL'} ({action}) {detail}")
    if not args.dry_run:
        save_state(args.state, state)
    else:
        log("dry-run: state not saved, no mail sent")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
