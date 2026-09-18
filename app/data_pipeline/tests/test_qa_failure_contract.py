"""Exercise production control paths with deterministic Ray/S3 doubles."""
import ast
import json
import pathlib
import time
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
PACKAGE = ROOT / "src/clean_qa/k12_clean_qa_pipeline"


def production_function(path, name, namespace):
    tree = ast.parse(path.read_text())
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    node.decorator_list = []
    module = ast.Module(body=[ast.ImportFrom(module="__future__", names=[ast.alias(name="annotations")], level=0), node], type_ignores=[])
    exec(compile(ast.fix_missing_locations(module), str(path), "exec"), namespace)
    return namespace[name]


class FakeStore:
    def __init__(self):
        self.writes = []
        self.block = {"block_id": "b1", "block_type": "definition", "clean_text": "A supported definition.", "chapter_path": [], "merged_block_count": 1}

    def read_json(self, *args):
        return {"artifact_sha256": {"blocks.jsonl": "sha"}}

    def read_bytes(self, bucket, key):
        if key.endswith("blocks.jsonl"):
            return (json.dumps(self.block) + "\n").encode()
        if key.endswith(("exercises.jsonl", "quarantine.jsonl")):
            return b""
        return b"{}"


class QAFailureTests(unittest.TestCase):
    def run_document(self, error=None):
        store = FakeStore()
        def get(_):
            if error:
                raise error
            return {"data": {"results": []}}
        namespace = {
            "json": json, "time": time, "ObjectStore": lambda: store,
            "STAGE2_VERSION": "stage2-v1.1.0", "PROMPT_VERSION": "k12-qa-zh-v1.2",
            "canonical_sha256": lambda _: "hash", "stable_id": lambda *a, **k: "item",
            "parse_jsonl": lambda b: [json.loads(l) for l in b.splitlines() if l.strip()],
            "rule_prefilter": lambda *a: None,
            "merge_adjacent_blocks": lambda rows, **k: rows,
            "select_units_by_chapter": lambda rows, **k: rows,
            "generation_messages": lambda rows: [],
            "deduplicate": lambda rows: (rows, []),
            "validate_qa": lambda *a: [], "validate_mcq": lambda *a: [],
            "jsonl_bytes": lambda rows: b"\n".join(json.dumps(r).encode() for r in rows),
            "ray": types.SimpleNamespace(wait=lambda refs, **k: ([refs[0]], []), get=get),
            "atomic_write_json": lambda s, b, k, v: s.writes.append((k, v)),
            "atomic_write_bytes": lambda s, b, k, v, *a: s.writes.append((k, v)),
            "_write_jsonl": lambda s, b, k, v: s.writes.append((k, v)),
        }
        process = production_function(PACKAGE / "stage2_qa/core.py", "process_document", namespace)
        coordinator = types.SimpleNamespace(request=types.SimpleNamespace(remote=lambda *a: "ref"))
        with self.assertRaises(RuntimeError):
            process("doc1", "bucket", "input", "bucket", "output", coordinator,
                    "model", 1, 1, 0, 3200, 8, 12, 48, 8, False, False, True)
        self.assertFalse(any(k.endswith("/_SUCCESS.json") for k, _ in store.writes))
        self.assertTrue(any(k.endswith("/_FAILED.json") for k, _ in store.writes))
        return store

    def test_transport_failure_is_not_source_rejection_or_success(self):
        store = self.run_document(RuntimeError("Actor RPC connection refused"))
        rejects = next(v for k, v in store.writes if k.endswith("rejected.jsonl"))
        self.assertEqual(rejects[0]["rejection_reason"], "qwen_request_failed")
        observation = [v for k, v in store.writes if k.endswith("_OBSERVABILITY.json")][-1]
        self.assertEqual(observation["stages"]["qa_mcq"]["status"], "failed")

    def test_empty_generation_cannot_publish_success(self):
        self.run_document()

    def test_terminal_ray_success_cannot_wait_forever(self):
        statuses = types.SimpleNamespace(SUCCEEDED="SUCCEEDED", FAILED="FAILED", STOPPED="STOPPED")
        namespace = {"JobStatus": statuses}
        check = production_function(PACKAGE / "dagster_defs/autoscale_nojudge_job.py", "_check_ray_running", namespace)
        context = types.SimpleNamespace(resources=types.SimpleNamespace(ray_jobs=types.SimpleNamespace(
            status=lambda _: "SUCCEEDED", logs=lambda _: "driver finished")))
        with self.assertRaisesRegex(RuntimeError, "SUCCEEDED"):
            check(context, {"ray_job_id": "job1"}, "missing stage")


if __name__ == "__main__":
    unittest.main()
