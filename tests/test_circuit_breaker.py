"""Auth circuit-breaker tests (2027-01-02 console credential revocation).

Run: DB_PATH=/tmp/test-gateway.db python3 -m unittest tests.test_circuit_breaker
or inside the gateway image where fastapi/httpx are installed.
"""
import asyncio
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
os.environ.setdefault("DB_PATH", os.path.join(tempfile.mkdtemp(), "gateway.db"))

import main  # noqa: E402

CONSOLE_401 = '{"error":{"type":"authentication_error","message":"Invalid credential"}}'


def seed():
    main.init_db()
    conn = main.db()
    conn.execute("DELETE FROM models")
    conn.execute("DELETE FROM providers")
    conn.execute("DELETE FROM settings WHERE key LIKE 'auth_circuit_breaker%'")
    for pid, env in [
        ("console-groq", ""), ("console-openrouter", ""), ("opencode", ""),
        ("freeai", "FREEAI_API_KEY"), ("google-agy", "AGY_BRIDGE_API_KEY"),
    ]:
        conn.execute(
            "INSERT INTO providers (id, name, base_url, api_key_env, enabled) VALUES (?,?,?,?,1)",
            (pid, pid, "https://opencode.ai/zen/v1" if not env else "https://example.invalid/v1", env),
        )
    rows = [
        ("console-groq", "m1", "firm/fast", 10, ""),
        ("console-openrouter", "m2", "firm/fast", 20, ""),
        ("opencode", "m3", "firm/fast", 30, ""),
        ("freeai", "auto", "firm/fast", 5, "rescue fallback added 2027-01-02 console 401"),
    ]
    for pid, mid, tier, prio, notes in rows:
        conn.execute(
            "INSERT INTO models (provider_id, model_id, tier, priority, enabled, is_free, notes, manual_override)"
            " VALUES (?,?,?,?,1,1,?,?)",
            (pid, mid, tier, prio, notes, 1 if notes else 0),
        )
    conn.commit()
    conn.close()


class FailureDomainTest(unittest.TestCase):
    def test_console_providers_are_one_domain(self):
        for pid in ("console-groq", "console-openrouter", "opencode"):
            self.assertEqual(main.provider_failure_domain(pid), main.CONSOLE_FAILURE_DOMAIN)

    def test_direct_providers_are_separate_domains(self):
        self.assertNotEqual(
            main.provider_failure_domain("freeai", "FREEAI_API_KEY"),
            main.provider_failure_domain("google-agy", "AGY_BRIDGE_API_KEY"),
        )
        self.assertNotEqual(
            main.provider_failure_domain("freeai", "FREEAI_API_KEY"),
            main.CONSOLE_FAILURE_DOMAIN,
        )

    def test_classify_console_401_pauses_domain(self):
        act = main._classify_upstream_outcome(
            "console-groq", "m1", 401, CONSOLE_401, 0, time.time(), "firm/fast")
        self.assertTrue(act["pause_failure_domain"])
        self.assertTrue(act["skip_failure_domain"])
        self.assertEqual(act["provider_cd"], main.AUTH_CIRCUIT_BREAKER_SEC)

    def test_classify_downstream_401_pauses_only_provider(self):
        act = main._classify_upstream_outcome(
            "console-groq", "m1", 401, '{"error":"bad groq key"}', 0, time.time(), "firm/fast")
        self.assertFalse(act["pause_failure_domain"])
        self.assertTrue(act["skip_failure_domain"])

    def test_classify_freeai_401_never_pauses_console(self):
        act = main._classify_upstream_outcome(
            "freeai", "auto", 401, CONSOLE_401, 0, time.time(), "firm/fast")
        self.assertFalse(act["pause_failure_domain"])


class BreakerIntegrationTest(unittest.TestCase):
    def setUp(self):
        seed()

    def test_rescue_candidate_sorts_last_despite_priority(self):
        cands = main.pick_candidates("firm/fast")
        self.assertEqual(cands[-1]["provider_id"], "freeai")
        self.assertEqual({c["provider_id"] for c in cands[:3]},
                         {"console-groq", "console-openrouter", "opencode"})

    def test_401_pauses_whole_console_domain_and_rescue_serves(self):
        skip = main.record_outcome(
            None, "console-groq", "m1", None, "test", "firm/fast",
            401, 10, error_detail=CONSOLE_401)
        self.assertTrue(skip)
        conn = main.db()
        cooled = {r[0]: r[1] for r in conn.execute(
            "SELECT id, cooldown_until FROM providers")}
        conn.close()
        now = time.time()
        for pid in ("console-groq", "console-openrouter", "opencode"):
            self.assertGreater(cooled[pid], now + 60, pid)
        self.assertLessEqual(cooled["freeai"], now)
        cands = main.pick_candidates("firm/fast")
        self.assertEqual([c["provider_id"] for c in cands], ["freeai"])

    def test_in_request_skip_covers_domain(self):
        cands = main.pick_candidates("firm/fast")
        skip = set()
        main._skip_failure_domain(skip, cands, "console-groq", cands[0])
        remaining = [c["provider_id"] for c in cands if c["provider_id"] not in skip]
        self.assertEqual(remaining, ["freeai"])

    def test_console_success_clears_domain_pause(self):
        main.record_outcome(None, "console-groq", "m1", None, "test", "firm/fast",
                            401, 10, error_detail=CONSOLE_401)
        main.record_outcome(None, "console-openrouter", "m2", None, "test", "firm/fast",
                            200, 10)
        conn = main.db()
        cooled = {r[0]: r[1] for r in conn.execute(
            "SELECT id, cooldown_until FROM providers")}
        conn.close()
        for pid in ("console-groq", "console-openrouter", "opencode"):
            self.assertEqual(cooled[pid], 0, pid)

    def test_sync_auth_clears_only_on_changed_credential(self):
        conn = main.db()
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('console_access', 'old-cred')")
        conn.execute("INSERT OR REPLACE INTO settings (key, value) VALUES ('sync_secret', 's3cret-test')")
        conn.commit()
        conn.close()
        main.record_outcome(None, "console-groq", "m1", None, "test", "firm/fast",
                            401, 10, error_detail=CONSOLE_401)

        class Req:
            def __init__(self, body):
                self._body = body

            async def json(self):
                return self._body

        # Same credential re-synced: breaker stays.
        out = asyncio.run(main.sync_auth(Req({"console_access": "old-cred"}), "s3cret-test"))
        self.assertFalse(out["circuit_breaker_cleared"])
        cands = main.pick_candidates("firm/fast")
        self.assertEqual([c["provider_id"] for c in cands], ["freeai"])

        # Changed credential (re-login): breaker clears.
        out = asyncio.run(main.sync_auth(Req({"console_access": "new-cred"}), "s3cret-test"))
        self.assertTrue(out["circuit_breaker_cleared"])
        cands = main.pick_candidates("firm/fast")
        self.assertIn("console-groq", {c["provider_id"] for c in cands})


if __name__ == "__main__":
    unittest.main()
