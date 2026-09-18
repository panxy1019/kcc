"""Exercise the production async proxy method without Ray or model dependencies."""
import ast
import asyncio
import json
import pathlib
import time
import unittest
import urllib.error

ROOT = pathlib.Path(__file__).resolve().parents[1]
tree = ast.parse((ROOT / "src/clean_qa/k12_clean_qa_pipeline/autoscale_nojudge/qwen_pool.py").read_text())
endpoint = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "QwenTP1Endpoint")
method = next(n for n in endpoint.body if isinstance(n, ast.AsyncFunctionDef) and n.name == "request")
namespace = {"asyncio": asyncio, "json": json, "time": time, "urllib": urllib,
             "Any": object, "json_from_content": json.loads}
exec(compile(ast.Module(body=[method], type_ignores=[]), "qwen_request", "exec"), namespace)


class Proxy:
    request = namespace["request"]

    def __init__(self, payloads):
        self.gate = asyncio.Semaphore(1)
        self.max_retries = 2
        self.stats = {"requests": 0, "retries": 0, "errors": 0, "input_tokens": 0,
                      "output_tokens": 0, "active": 0, "max_active": 0,
                      "truncated_responses": 0, "last_error": None, "latencies": []}
        self.active_assignments = {}
        self.first_request_at = None
        self.last_request_at = None
        for key in ("endpoint_id", "pod_name", "serve_id", "actor_id", "chip_id", "logical_id"):
            setattr(self, key, "test")
        self.payloads = iter(payloads)
        self.budgets = []

    def _post(self, messages, max_tokens):
        self.budgets.append(max_tokens)
        return next(self.payloads)


def payload(reason):
    return {"choices": [{"finish_reason": reason, "message": {"content": '{"results":[]}'}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 20}}


class OutputRetryTests(unittest.IsolatedAsyncioTestCase):
    async def test_length_response_is_retried_even_when_json_is_parseable(self):
        proxy = Proxy([payload("length"), payload("stop")])
        result = await proxy.request([], 1200)
        self.assertEqual(proxy.budgets, [1200, 2400])
        self.assertEqual(result["attempts"], 2)
        self.assertEqual(proxy.stats["truncated_responses"], 1)
        self.assertEqual(proxy.stats["output_tokens"], 40)
        self.assertEqual(proxy.stats["active"], 0)
        self.assertFalse(proxy.active_assignments)

    async def test_retry_budget_is_bounded_and_failure_is_not_success(self):
        proxy = Proxy([payload("length")] * 3)
        with self.assertRaisesRegex(RuntimeError, "exhausted retries"):
            await proxy.request([], 2400)
        self.assertEqual(proxy.budgets, [2400, 4800, 4800])
        self.assertEqual(proxy.stats["requests"], 0)
        self.assertEqual(proxy.stats["errors"], 3)
        self.assertEqual(proxy.stats["active"], 0)
