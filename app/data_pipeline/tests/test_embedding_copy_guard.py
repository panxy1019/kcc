import hashlib
import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("embedding_guard", ROOT / "helm/k12-clean-qa-pipeline/files/embedding_copy_guard.py")
guard = importlib.util.module_from_spec(spec)
spec.loader.exec_module(guard)


class GuardTests(unittest.TestCase):
    def test_audited_source_and_idempotence(self):
        source = "class Loader:\n    def load(self, param, loaded_weight):\n" + guard.ANCHOR
        sha = hashlib.sha256(source.encode()).hexdigest()
        modified, status = guard.guarded_source(source, sha)
        self.assertEqual(status, "applied")
        self.assertIn('loaded_weight.device.type == "cpu"', modified)
        self.assertIn("loaded_weight.clone()", modified)
        self.assertEqual(guard.guarded_source(modified, sha), (modified, "already_applied"))

    def test_unknown_source_is_fail_closed(self):
        with self.assertRaisesRegex(RuntimeError, "Unaudited"):
            guard.guarded_source("different runtime\n")

    def test_only_unaligned_cpu_tensor_is_cloned(self):
        class Tensor:
            def __init__(self, device, address):
                self.device = type("Device", (), {"type": device})()
                self.address = address
                self.cloned = False

            def data_ptr(self):
                return self.address

            def clone(self):
                self.cloned = True
                return self

        lines = guard.GUARDED.splitlines()[1:3]
        code = "\n".join(line[8:] for line in lines)
        for device, address, cloned in (("cpu", 8, True), ("cpu", 64, False), ("npu", 8, False)):
            tensor = Tensor(device, address)
            exec(code, {"loaded_weight": tensor})
            self.assertEqual(tensor.cloned, cloned)
