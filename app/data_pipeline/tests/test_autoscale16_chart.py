import json
import os
import pathlib
import shutil
import subprocess
import unittest

import yaml

CHART = pathlib.Path(__file__).resolve().parents[1] / "helm/k12-clean-qa-pipeline"
HELM = shutil.which(os.environ.get("HELM_BIN", "helm"))


@unittest.skipUnless(HELM, "Helm is not installed")
class ChartTests(unittest.TestCase):
    def test_profiles_and_dynamic_contracts(self):
        for site in (False, True):
            command = [HELM, "template", "k12-platform-cpu", str(CHART), "-n", "k12",
                       "-f", str(CHART / "values-autoscale16.yaml")]
            if site:
                command += ["-f", str(CHART / "values-autoscale16-site-example.yaml")]
            objects = [o for o in yaml.safe_load_all(subprocess.check_output(command)) if o]
            workers = [o for o in objects if o["kind"] == "Deployment"
                       and "k12.ai/independent-worker-count" in o["metadata"].get("annotations", {})]
            self.assertEqual(len(workers), 8)
            components = set()
            for deployment in workers:
                self.assertEqual(deployment["spec"]["replicas"], 0)
                template = deployment["spec"]["template"]
                self.assertNotIn("huawei.com/Ascend910", template["metadata"].get("annotations", {}))
                self.assertEqual(template["spec"]["schedulerName"], "volcano")
                self.assertEqual(template["spec"]["nodeSelector"]["accelerator-type"], "module-a3-16")
                npu = sum(int(c["resources"]["requests"].get("huawei.com/Ascend910", 0))
                          for c in template["spec"]["containers"])
                self.assertEqual(npu, 2)
                component = template["metadata"]["labels"]["app.kubernetes.io/component"]
                self.assertNotIn(component, components)
                components.add(component)
                self.assertEqual(deployment["spec"]["selector"]["matchLabels"]["app.kubernetes.io/component"], component)
                volumes = {v["name"] for v in template["spec"]["volumes"]}
                for container in template["spec"]["containers"]:
                    self.assertTrue(all(m["name"] in volumes for m in container["volumeMounts"]))
                    if container["name"] == "vllm-ascend":
                        probe = container["readinessProbe"]
                        self.assertEqual(probe["exec"]["command"][:2], ["/bin/sh", "-c"])
                        self.assertEqual(probe["timeoutSeconds"], 5)
                    if any(int(v) for k, v in container["resources"]["requests"].items() if k == "huawei.com/Ascend910"):
                        env = {e["name"]: e for e in container["env"]}
                        self.assertEqual(env["ASCEND_VISIBLE_DEVICES"]["valueFrom"]["fieldRef"]["fieldPath"],
                                         "metadata.annotations['huawei.com/Ascend910']")
                        self.assertIn("ASSIGNED_NPU_REAL_DEVICES", env)
            role = next(o for o in objects if o["kind"] == "Role")
            scales = next(r for r in role["rules"] if r["resources"] == ["deployments/scale"])
            self.assertEqual(set(scales["resourceNames"]), {d["metadata"]["name"] for d in workers})
            cluster = next(o for o in objects if o["kind"] == "RayCluster")
            network = next(o for o in objects if o["kind"] == "NetworkPolicy")
            ingress = network["spec"]["ingress"][0]
            self.assertEqual(ingress["from"][0]["podSelector"]["matchLabels"]["ray.io/cluster"], cluster["metadata"]["name"])
            self.assertEqual(ingress["ports"], [{"protocol": "TCP", "port": 1, "endPort": 65535}])
            self.assertTrue(all("namespaceSelector" not in peer and "ipBlock" not in peer for peer in ingress["from"]))
            self.assertFalse(cluster["spec"]["enableInTreeAutoscaling"])
            self.assertEqual(len(cluster["spec"]["workerGroupSpecs"]), 1)
            self.assertTrue(cluster["spec"]["headGroupSpec"]["template"]["spec"]["automountServiceAccountToken"])
            launchers = [o for o in objects if o["kind"] == "ConfigMap" and "runtime.json" in o.get("data", {})]
            self.assertEqual(len(launchers), 2)
            for launcher in launchers:
                config = json.loads(launcher["data"]["runtime.json"])
                self.assertEqual(len(config["commands"]), 2)
                if launcher["metadata"]["name"].endswith("-qwen-launcher"):
                    self.assertTrue(config["guardEmbeddingCopy"])
                    self.assertIn("embedding_copy_guard.py", launcher["data"])
                    for command in config["commands"]:
                        self.assertEqual(command[command.index("--tensor-parallel-size") + 1], "1")
                else:
                    self.assertFalse(config["guardEmbeddingCopy"])


if __name__ == "__main__":
    unittest.main()
