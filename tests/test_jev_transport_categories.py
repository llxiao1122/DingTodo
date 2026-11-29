from __future__ import annotations

import io
import json
import socket
import ssl
import unittest
import urllib.error
from contextlib import redirect_stdout
from unittest.mock import patch

from event_worker import _safe_resolver_failure, summary_result
from jev_v2 import JevV2Resolver
from listener_engine import safe_log
from llm_adapter import LlmError


class JevTransportCategoryTests(unittest.TestCase):
    def test_transport_errors_reduce_to_fixed_categories(self):
        cases = (
            (urllib.error.URLError(socket.gaierror(8, "private DNS detail")), "dns"),
            (urllib.error.URLError(ssl.SSLError("private TLS detail")), "tls"),
            (TimeoutError("private timeout detail"), "timeout"),
            (ConnectionResetError("private connection detail"), "connection"),
            (urllib.error.HTTPError("https://private.example/path", 503, "private response", {}, io.BytesIO()), "http_status"),
            (urllib.error.URLError("private network detail"), "network"),
        )

        for error, expected in cases:
            with self.subTest(category=expected), patch("urllib.request.urlopen", side_effect=error):
                resolver = JevV2Resolver(api_key="test-only")
                with self.assertRaises(LlmError) as caught:
                    resolver._post({"text": "safe fixture"})
                self.assertEqual(str(caught.exception), f"jev_transport_failed:{expected}")

    def test_event_failure_keeps_existing_decision_code_and_coarse_stage(self):
        failure = _safe_resolver_failure(LlmError("jev_transport_failed:dns"))

        self.assertEqual(failure, {
            "code": "jev_transport_failed",
            "stage": "transport",
            "transport_category": "dns",
        })
        self.assertEqual(
            _safe_resolver_failure(LlmError("jev_transport_failed:private URL detail")),
            {"code": "jev_transport_failed", "stage": "transport"},
        )

    def test_summary_and_safe_log_only_keep_fixed_category_counts(self):
        summary = summary_result({
            "status": "REVIEW",
            "stats": {
                "jev_error_counts": {"jev_transport_failed:transport": 2},
                "jev_transport_error_counts": {"dns": 1, "tls": 2, "private-url": 99},
            },
        })
        self.assertEqual(summary["stats"]["jev_transport_error_counts"], {"dns": 1, "tls": 2})

        output = io.StringIO()
        with redirect_stdout(output):
            safe_log({"status": "REVIEW", "stats": summary["stats"]})
        logged = json.loads(output.getvalue())
        self.assertEqual(logged["stats"]["jev_transport_error_counts"], {"dns": 1, "tls": 2})
        self.assertNotIn("private-url", output.getvalue())


if __name__ == "__main__":
    unittest.main()
