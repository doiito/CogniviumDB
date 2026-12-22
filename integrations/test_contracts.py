"""Offline checks for the read-only example boundary and workflow budgets."""
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import memory_tool as bridge


class Contracts(unittest.TestCase):
    def call(self, **arguments):
        return bridge.dispatch({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                "params": {"name": "search_memory", "arguments": arguments}})

    def test_invalid_arguments_never_reach_database(self):
        for args in ({}, {"query": ""}, {"query": " "}, {"query": 3},
                     {"query": "a" * 129}, {"query": "aurora", "limit": 999}):
            with self.subTest(args=args), patch.object(bridge, "search") as search:
                result = self.call(**args)
                self.assertEqual(result["error"]["code"], -32602)
                search.assert_not_called()

    def test_budget_is_explicit_and_fixed(self):
        with patch.object(bridge, "request", return_value=(200, {})) as request:
            bridge.search("demo-token", "aurora")
        request.assert_called_once_with("/v1/memories/search", "demo-token", {
            "agent_id": "demo-dev", "text": "aurora", "limit": 3,
            "max_candidates": 64, "deadline_ms": 1500})

    def test_database_errors_are_tool_errors(self):
        with patch.dict(bridge.os.environ, COGNIVIUM_DEMO_TOKEN="demo-token"):
            with patch.object(bridge, "search", return_value=(401, None)):
                result = self.call(query="aurora")["result"]
                self.assertTrue(result["isError"])
                self.assertEqual(result["content"][0]["text"], "HTTP 401")
            with patch.object(bridge, "search", side_effect=OSError("private server detail")):
                result = self.call(query="aurora")["result"]
                self.assertTrue(result["isError"])
                self.assertNotIn("private server detail", str(result))

    def test_no_write_tool_or_notification_reply(self):
        result = bridge.dispatch({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        self.assertEqual([t["name"] for t in result["result"]["tools"]], ["search_memory"])
        self.assertTrue(result["result"]["tools"][0]["annotations"]["readOnlyHint"])
        self.assertIsNone(bridge.dispatch({"jsonrpc": "2.0", "method": "notifications/initialized"}))

    def test_n8n_uses_http_node_and_no_embedded_credential(self):
        workflow = json.loads(Path(__file__).with_name("n8n").joinpath("search.json").read_text())
        node = workflow["nodes"][2]
        self.assertEqual(node["type"], "n8n-nodes-base.httpRequest")
        self.assertNotIn("credentials", node)
        self.assertEqual(node["parameters"]["authentication"], "genericCredentialType")
        for value in ("limit: 3", "max_candidates: 64", "deadline_ms: 1500"):
            self.assertIn(value, node["parameters"]["jsonBody"])


if __name__ == "__main__":
    unittest.main()
