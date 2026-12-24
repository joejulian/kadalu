"""Verify a real serial upgrade, disruption budget and operator restart."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time


NAMESPACE = sys.argv[1]
ROOT = Path(__file__).resolve().parents[2]
TAINT = "kadalu.io/csi-upgrade-pending"
OWNER = "kadalu.io/csi-rollout"


def kubectl(*args, body=None):
    """Use the disposable kind cluster's explicit kubeconfig environment."""
    result = subprocess.run(
        ["kubectl", *args], input=json.dumps(body) if body else None,
        check=True, capture_output=True, text=True, timeout=30,
    )
    return result.stdout


def get(resource, namespace=None):
    """Read current objects without depending on stored kubectl output."""
    args = ["get", resource, "-o", "json"]
    if namespace:
        args.extend(["-n", namespace])
    return json.loads(kubectl(*args))


def apply(obj):
    """Apply generic fixture resources through the Kubernetes API."""
    kubectl("apply", "-f", "-", body=obj)


def wait_for(predicate, description, timeout=300):
    """Bound each wait on an observable transition."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.25)
    raise RuntimeError(f"Timed out waiting for {description}")


def journal():
    """Return the persisted rollout phases."""
    try:
        return json.loads(get("configmap/kadalu-csi-rollout", NAMESPACE)["data"]["state"])
    except subprocess.CalledProcessError:
        return {}


def plugins():
    """Retain pod UIDs to distinguish a restart from a template update."""
    return {pod["spec"]["nodeName"]: pod["metadata"]["uid"]
            for pod in get("pods", NAMESPACE)["items"]
            if pod["metadata"].get("labels", {}).get("app.kubernetes.io/name")
            == "kadalu-csi-nodeplugin"}


def main():
    """Keep a real mounted database-style consumer on each worker."""
    nodes = get("nodes")["items"]
    workers = sorted(node["metadata"]["name"] for node in nodes
                     if "node-role.kubernetes.io/control-plane"
                     not in node["metadata"].get("labels", {}))
    assert len(workers) == 2
    for index, node in enumerate(workers):
        name = f"mounted-consumer-{index}"
        apply({
            "apiVersion": "apps/v1", "kind": "Deployment",
            "metadata": {"name": name, "namespace": "default"},
            "spec": {"replicas": 1, "selector": {"matchLabels": {"app": name}},
                     "template": {"metadata": {"labels": {"app": name}}, "spec": {
                         "nodeSelector": {"kubernetes.io/hostname": node},
                         "containers": [{
                             "name": "reader", "image": os.environ["BUSYBOX_IMAGE"],
                             "command": ["sleep", "3600"],
                             "readinessProbe": {"exec": {"command": [
                                 "grep", "-Fx", "Heist Movie: Bellagio vault intact",
                                 "/vault/loot.txt"]}, "periodSeconds": 2},
                             "volumeMounts": [{"name": "data", "mountPath": "/vault"}],
                         }],
                         "volumes": [{"name": "data", "persistentVolumeClaim": {
                             "claimName": "bellagio-loot"}}],
                     }}},
        })
        kubectl("rollout", "status", "deployment/" + name, "--timeout=180s")
    apply({
        "apiVersion": "policy/v1", "kind": "PodDisruptionBudget",
        "metadata": {"name": "hold-first-worker", "namespace": "default"},
        "spec": {"minAvailable": 1, "selector": {
            "matchLabels": {"app": "mounted-consumer-0"}}},
    })
    wait_for(lambda: get("pdb/hold-first-worker").get("status", {}).get(
        "disruptionsAllowed") == 0, "budget reconciliation")
    before = plugins()
    assert len(before) == 3
    apply({
        "apiVersion": "v1", "kind": "ConfigMap",
        "metadata": {"name": "kadalu-csi-config", "namespace": NAMESPACE},
        "data": {"version": os.environ["IMAGE_TAG"], "verbose": "yes",
                 "driverImage": os.environ["CSI_IMAGE"]},
    })
    subprocess.run([
        "helm", "upgrade", "kadalu", str(ROOT / "helm/kadalu"),
        "--namespace", NAMESPACE, "--reuse-values",
        "--set", "operator.automaticNodeRollout=true",
    ], check=True, timeout=60)

    def all_preferred():
        return all(any(taint["key"] == TAINT and taint["effect"] == "PreferNoSchedule"
                       for taint in node["spec"].get("taints", []))
                   for node in get("nodes")["items"])

    wait_for(all_preferred, "preference on every pending node")
    assert plugins() == before, "Client replaced before preference barrier"

    def blocked():
        state = journal()
        return any(entry["name"] == workers[0] and entry["phase"] == "drain"
                   for entry in state.get("nodes", [])) and get(
                       "node/" + workers[0])["spec"].get("unschedulable")

    wait_for(blocked, "first worker blocked by disruption budget")
    assert plugins()[workers[0]] == before[workers[0]]
    assert plugins()[workers[1]] == before[workers[1]]
    old_holder = journal()["holder"]
    operator = next(p for p in get("pods", NAMESPACE)["items"]
                    if p["metadata"].get("labels", {}).get("name") == "kadalu")
    kubectl("delete", "pod", operator["metadata"]["name"], "-n", NAMESPACE,
            "--wait=true", "--timeout=60s")
    wait_for(lambda: journal().get("holder") not in (None, "", old_holder),
             "restart acquires the persisted rollout")
    assert plugins()[workers[0]] == before[workers[0]]
    assert plugins()[workers[1]] == before[workers[1]]
    kubectl("delete", "pdb/hold-first-worker", "--wait=true")

    def complete():
        state = journal()
        return len(state.get("nodes", [])) == 3 and all(
            entry["phase"] == "done" for entry in state["nodes"])

    wait_for(complete, "all nodes verified and restored", timeout=600)
    after = plugins()
    assert all(after[node] != uid for node, uid in before.items())
    for node in get("nodes")["items"]:
        assert not node["spec"].get("unschedulable")
        assert OWNER not in node["metadata"].get("annotations", {})
        assert not any(taint["key"] == TAINT for taint in node["spec"].get("taints", []))
    for index in range(2):
        kubectl("rollout", "status", f"deployment/mounted-consumer-{index}", "--timeout=180s")
    kubectl("rollout", "status", "deployment/operator", "-n", NAMESPACE, "--timeout=180s")
    for index in range(2):
        kubectl("delete", f"deployment/mounted-consumer-{index}", "--wait=true")
    print("Serial CSI rollout, preference barrier, PDB and restart recovery passed")


if __name__ == "__main__":
    main()
