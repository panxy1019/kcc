"""Standard-library tests; no Kubernetes credentials or NPU required."""
import copy
import importlib.util
import pathlib
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


life = load("lifecycle", ROOT / "src/clean_qa/k12_clean_qa_pipeline/autoscale_nojudge/lifecycle.py")
worker = load("npu_worker", ROOT / "helm/k12-clean-qa-pipeline/files/npu_worker.py")
mapping = load("mapping", ROOT / "src/clean_qa/k12_clean_qa_pipeline/autoscale_nojudge/device_mapping.py")


class FakeAPI:
    def __init__(self):
        self.lease = None
        self.pods = []
        self.patches = []
        self.deployments = {}
        for role, cpu, memory in (("mineru", "64", "256Gi"), ("qwen", "40", "224Gi")):
            self.deployments[role] = {"spec": {"replicas": 0, "template": {
                "metadata": {"annotations": {}}, "spec": {
                    "schedulerName": "volcano", "nodeSelector": {"accelerator-type": "module-a3-16"},
                    "containers": [{"resources": {"requests": {"cpu": cpu, "memory": memory, life.NPU: "2"}}}]}}}}

    def call(self, method, path, body=None):
        if "leases" in path:
            if method == "POST":
                if self.lease:
                    raise RuntimeError("Lease already exists")
                self.lease = copy.deepcopy(body)
                self.lease["metadata"]["uid"] = "test-uid"
            elif method == "PUT":
                self.lease = copy.deepcopy(body)
            elif method == "DELETE":
                self.lease = None
                return {}
            return copy.deepcopy(self.lease)
        if "nodes?" in path:
            return {"items": [{"metadata": {"name": "a3"}, "spec": {}, "status": {
                "conditions": [{"type": "Ready", "status": "True"}],
                "allocatable": {"cpu": "640", "memory": "2013Gi", life.NPU: "16"}}}]}
        if path == "/api/v1/pods":
            return {"items": copy.deepcopy(self.pods)}
        role = path.split("/deployments/")[1].split("/")[0]
        if method == "PATCH":
            self.patches.append((role, body["spec"]["replicas"]))
            self.deployments[role]["spec"]["replicas"] = body["spec"]["replicas"]
        return copy.deepcopy(self.deployments[role])


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.api = FakeAPI()
        self.controller = life.WorkerLifecycle("run-1", "k12", "mineru", "qwen", self.api)

    def tearDown(self):
        self.controller.close()

    def test_full_cap(self):
        self.controller.acquire()
        self.assertEqual(self.controller.resize("mineru", 99), 2)
        self.assertEqual(self.controller.resize("qwen", 99), 6)
        self.controller.close()
        self.assertIsNone(self.api.lease)
        self.assertEqual(self.api.patches[-2:], [("mineru", 0), ("qwen", 0)])

    def independent_deployments(self):
        for role, count in (("mineru", 2), ("qwen", 6)):
            root = self.api.deployments[role]
            root["metadata"] = {"annotations": {"k12.ai/independent-worker-count": str(count)}}
            for i in range(1, count):
                self.api.deployments[f"{role}-{i}"] = copy.deepcopy(root)

    def test_independent_workers_are_single_replica_and_released(self):
        self.independent_deployments()
        self.controller.acquire()
        self.assertEqual(self.controller.resize("mineru", 2), 2)
        self.assertEqual(self.controller.resize("qwen", 6), 6)
        self.assertEqual(len(self.api.patches), 8)
        self.assertTrue(all(replicas == 1 for _, replicas in self.api.patches))
        self.controller.close()
        self.assertTrue(all(d["spec"]["replicas"] == 0 for d in self.api.deployments.values()))
        self.assertIsNone(self.api.lease)

    def test_independent_child_is_not_adopted(self):
        self.independent_deployments()
        self.api.deployments["qwen-5"]["spec"]["replicas"] = 1
        with self.assertRaisesRegex(RuntimeError, "refusing to adopt"):
            self.controller.acquire()
        self.assertFalse(self.api.patches)
        self.assertIsNone(self.api.lease)

    def test_partial_independent_scale_is_cleaned_up(self):
        self.independent_deployments()
        self.controller.acquire()
        call = self.api.call
        def fail(method, path, body=None):
            if method == "PATCH" and path.endswith("mineru-1/scale") and body["spec"]["replicas"]:
                raise RuntimeError("Injected scale failure")
            return call(method, path, body)
        self.api.call = fail
        with self.assertRaisesRegex(RuntimeError, "Injected scale failure"):
            self.controller.resize("mineru", 2)
        self.assertEqual(self.controller.targets["mineru"], 1)
        self.controller.close()
        self.assertEqual(self.api.deployments["mineru"]["spec"]["replicas"], 0)
        self.assertIsNone(self.api.lease)

    def test_device_plugin_assignment_must_match(self):
        self.assertEqual(worker.verify_assignment("Ascend910-4,Ascend910-5", "Ascend910-5,Ascend910-4"),
                         "Ascend910-5,Ascend910-4")
        for real in ("", "Ascend910-12,Ascend910-13", "Ascend910-4"):
            with self.assertRaisesRegex(RuntimeError, "refusing model startup"):
                worker.verify_assignment("Ascend910-4,Ascend910-5", real)

    def test_external_resources_limit_capacity(self):
        self.api.pods = [{"metadata": {"namespace": "other"}, "status": {"phase": "Running"},
                          "spec": {"nodeName": "a3", "containers": [{"resources": {
                              "requests": {"cpu": "100", "memory": "100Gi", life.NPU: "8"}}}]}}]
        self.controller.acquire()
        self.assertEqual(self.controller.resize("mineru", 2), 2)
        self.assertEqual(self.controller.resize("qwen", 6), 2)
        self.api.pods[0]["spec"]["containers"][0]["resources"]["requests"][life.NPU] = "12"
        self.assertEqual(self.controller.resize("qwen", 6), 2)  # Do not evict active Pods.

    def test_do_not_adopt_existing_worker(self):
        self.api.deployments["mineru"]["spec"]["replicas"] = 1
        with self.assertRaisesRegex(RuntimeError, "refusing to adopt"):
            self.controller.acquire()
        self.assertFalse(self.api.patches)
        self.assertIsNone(self.api.lease)

    def test_reject_fixed_devices(self):
        self.api.deployments["mineru"]["spec"]["template"]["metadata"]["annotations"][life.NPU] = "Ascend910-14,Ascend910-15"
        with self.assertRaisesRegex(RuntimeError, "fixed devices"):
            self.controller.acquire()
        self.assertIsNone(self.api.lease)

    def test_existing_lease_not_stolen(self):
        self.api.lease = {"metadata": {"uid": "other"}, "spec": {"holderIdentity": "other-run"}}
        with self.assertRaisesRegex(RuntimeError, "already exists"):
            self.controller.acquire()
        self.assertEqual(self.api.lease["spec"]["holderIdentity"], "other-run")

    def test_restartable_init_accounting(self):
        spec = {"containers": [{"resources": {"requests": {"cpu": "2"}}}],
                "initContainers": [{"restartPolicy": "Always", "resources": {"requests": {"cpu": "3"}}}]}
        self.assertEqual(life.pod_requests(spec)["cpu"], 5)

    def test_failed_heartbeat_cleanup_verifies_owner(self):
        self.controller.acquire()
        self.controller.resize("mineru", 1)
        self.controller.failure = "TimeoutError"
        self.controller.close()
        self.assertIsNone(self.api.lease)
        self.assertEqual(self.api.patches[-1], ("mineru", 0))

    def test_changed_holder_is_not_cleaned_up(self):
        self.controller.acquire()
        self.api.lease["spec"]["holderIdentity"] = "someone-else"
        with self.assertRaisesRegex(RuntimeError, "refusing cleanup"):
            self.controller.close()
        self.assertFalse(self.api.patches)
        self.api.lease["spec"]["holderIdentity"] = "run-1"


class MappingTests(unittest.TestCase):
    SMI = "0 0 0 14 Ascend910\n0 1 1 15 Ascend910\n1 0 2 4 Ascend910\n"

    def test_physical_is_not_assumed_logical(self):
        rows = worker.discover("Ascend910-14,Ascend910-15", self.SMI, lambda _: True)
        self.assertEqual([r["logical_id"] for r in rows], [0, 1])
        self.assertEqual([r["physical_id"] for r in rows], [14, 15])

    def test_missing_assignment_is_fail_closed(self):
        for value in ("", "Ascend910-14", "Ascend910-14,Ascend910-14"):
            with self.assertRaises(ValueError):
                worker.discover(value, self.SMI)

    def test_missing_device_rejected(self):
        with self.assertRaises(RuntimeError):
            worker.discover("Ascend910-14,Ascend910-15", self.SMI, lambda _: False)

    def test_shared_manifest(self):
        import json
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "assigned.json"
            path.write_text(json.dumps({"devices": [{"physical_id": 14, "logical_id": 0},
                                                      {"physical_id": 15, "logical_id": 1}]}))
            self.assertEqual(mapping.service_device(1, path)["logical_id"], 1)
            with self.assertRaises(ValueError):
                mapping.service_device(2, path)


if __name__ == "__main__":
    unittest.main()
