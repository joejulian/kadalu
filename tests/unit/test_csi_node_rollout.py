"""Exercise serial maintenance through a resource-versioned fake API server."""

import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from kadalu_operator.node_rollout import (
    CORDON, OWNER, TAINT, KubernetesAPI, Rollout, namespaced, published_mounts,
)


NS = "storage-example"
DS = "client-example"
DS_PATH = f"/apis/apps/v1/namespaces/{NS}/daemonsets/{DS}"
ROOT_MOUNT = "20 1 8:1 / / rw - ext4 /dev/example rw\n"
PVC_MOUNT = (
    "21 20 0:40 / /var/lib/kubelet/pods/example/volumes/"
    "kubernetes.io~csi/example/mount rw - fuse.glusterfs kadalu:example rw\n"
)


@pytest.mark.parametrize("status", [200, 201, 202])
def test_adapter_deserializes_with_installed_kubernetes_client(monkeypatch, status):
    api = KubernetesAPI()
    requests = []

    def transport(method, url, **kwargs):
        requests.append((method, url, kwargs))
        return SimpleNamespace(status=status, data=b'{"metadata":{"uid":"example"}}',
                               getheader=lambda _name: "application/json")

    monkeypatch.setattr(api.client, "request", transport)
    try:
        assert api.request("GET", "/api/v1/nodes/example") == {
            "metadata": {"uid": "example"}}
        assert requests[0][0] == "GET"
        assert requests[0][2]["_request_timeout"] == (5, 15)
    finally:
        api.client.close()


class APIError(Exception):
    """Expose Kubernetes status codes without transport dependencies."""

    def __init__(self, status):
        super().__init__(str(status))
        self.status = status


def ready_condition():
    return [{"type": "Ready", "status": "True"}]


class Server:
    """Model pod eviction, replacement and controller recovery separately."""

    def __init__(self):
        self.objects = {}
        self.events = []
        self.pdb_blocked = False
        self.mounts = {}
        self.replacement_ready = True
        self.recover_workloads = True
        self.block_health = False
        self.plugin_generation = 0
        self.evicted = {}
        self.now = 1000
        template = {"metadata": {"labels": {"app": "example"}},
                    "spec": {"containers": [{"name": "driver", "image": "example:v2"}]}}
        self.objects[DS_PATH] = {
            "metadata": {"name": DS, "uid": "ds-uid", "generation": 2},
            "spec": {"template": template},
            "status": {"observedGeneration": 2, "desiredNumberScheduled": 2},
        }
        for index in (1, 2):
            name = f"worker-{index}"
            self.objects[f"/api/v1/nodes/{name}"] = {
                "metadata": {"name": name, "uid": f"node-{index}",
                             "resourceVersion": "1", "annotations": {}},
                "spec": {"taints": [{"key": "example.invalid/existing",
                                      "effect": "PreferNoSchedule"}]},
                "status": {"conditions": ready_condition()},
            }
            self.add_plugin(name, "old")
            self.objects[namespaced("apps-example", "pods", f"app-{name}")] = {
                "metadata": {"name": f"app-{name}", "namespace": "apps-example",
                             "uid": f"app-{name}-old", "ownerReferences": [{
                                 "controller": True, "kind": "Deployment",
                                 "apiVersion": "apps/v1", "name": f"app-{name}",
                                 "uid": f"deployment-{name}"}]},
                "spec": {"nodeName": name, "volumes": [{
                    "persistentVolumeClaim": {"claimName": f"data-{name}"}}]},
                "status": {"conditions": ready_condition()},
            }
            self.objects[f"/apis/apps/v1/namespaces/apps-example/deployments/app-{name}"] = {
                "metadata": {"uid": f"deployment-{name}", "generation": 1},
                "spec": {"replicas": 1},
                "status": {"observedGeneration": 1, "readyReplicas": 1},
            }
            self.objects[namespaced("apps-example", "persistentvolumeclaims", f"data-{name}")] = {
                "metadata": {"name": f"data-{name}", "namespace": "apps-example"},
                "spec": {"volumeName": f"volume-{name}"},
            }
            self.objects[f"/api/v1/persistentvolumes/volume-{name}"] = {
                "metadata": {"name": f"volume-{name}"},
                "spec": {"csi": {"driver": "kadalu"}},
            }
            self.objects[f"/apis/storage.k8s.io/v1/csinodes/{name}"] = {
                "spec": {"drivers": [{"name": "kadalu"}]},
            }
        self.revisions = [{"metadata": {
            "name": DS + "-new", "ownerReferences": [{"uid": "ds-uid"}]},
            "revision": 2, "data": {"spec": {"template": deepcopy(template)}}}]

    def add_plugin(self, node, revision):
        self.plugin_generation += 1
        name = f"client-{node}-{self.plugin_generation}"
        pod = {
            "metadata": {"name": name, "namespace": NS,
                         "uid": f"plugin-{self.plugin_generation}",
                         "labels": {"controller-revision-hash": revision},
                         "ownerReferences": [{"uid": "ds-uid", "controller": True}]},
            "spec": {"nodeName": node},
            "status": {"conditions": ready_condition()
                       if self.replacement_ready else []},
        }
        self.objects[namespaced(NS, "pods", name)] = pod

    def list_objects(self, prefix):
        return [deepcopy(value) for path, value in self.objects.items()
                if path.startswith(prefix + "/") and "/" not in path[len(prefix) + 1:]]

    def request(self, method, path, body=None):
        if method == "GET":
            if path.endswith("/controllerrevisions"):
                return {"items": deepcopy(self.revisions)}
            if path == "/api/v1/pods?fieldSelector=spec.nodeName%3Dworker-1":
                return {"items": self.node_pods("worker-1")}
            if path == "/api/v1/pods?fieldSelector=spec.nodeName%3Dworker-2":
                return {"items": self.node_pods("worker-2")}
            if path in ("/api/v1/persistentvolumes", namespaced(NS, "pods"),
                        namespaced("apps-example", "pods")):
                return {"items": self.list_objects(path)}
            if path == "/api/v1/persistentvolumeclaims":
                return {"items": self.list_objects(namespaced("apps-example", "persistentvolumeclaims"))}
            if path not in self.objects:
                raise APIError(404)
            return deepcopy(self.objects[path])
        self.events.append((method, path, deepcopy(body)))
        if path.endswith("/eviction"):
            if self.pdb_blocked:
                raise APIError(429)
            pod = self.objects[path[:-9]]
            assert body["deleteOptions"]["preconditions"]["uid"] == pod["metadata"]["uid"]
            node = pod["spec"]["nodeName"]
            self.evicted[node] = deepcopy(pod)
            self.objects[f"/apis/apps/v1/namespaces/apps-example/deployments/app-{node}"]["status"]["readyReplicas"] = 0
            del self.objects[path[:-9]]
            return {}
        if method == "POST":
            path += "/" + body["metadata"]["name"]
            if path in self.objects:
                raise APIError(409)
            body = deepcopy(body)
            body["metadata"]["resourceVersion"] = "1"
        elif method == "PUT":
            if body["metadata"].get("resourceVersion") != self.objects[path]["metadata"].get("resourceVersion"):
                raise APIError(409)
            body = deepcopy(body)
            body["metadata"]["resourceVersion"] = str(int(body["metadata"]["resourceVersion"]) + 1)
            if path.startswith("/api/v1/nodes/") and not body["spec"].get("unschedulable"):
                node = body["metadata"]["name"]
                if self.recover_workloads:
                    self.objects[f"/apis/apps/v1/namespaces/apps-example/deployments/app-{node}"]["status"]["readyReplicas"] = 1
                    if node in self.evicted:
                        pod = deepcopy(self.evicted[node])
                        pod["metadata"]["uid"] += "-replacement"
                        self.objects[namespaced("apps-example", "pods", f"app-{node}")] = pod
        elif method == "DELETE":
            pod = self.objects[path]
            assert body["preconditions"]["uid"] == pod["metadata"]["uid"]
            node = pod["spec"]["nodeName"]
            del self.objects[path]
            self.add_plugin(node, "new")
            return {}
        self.objects[path] = body
        return deepcopy(body)

    def node_pods(self, node):
        return [deepcopy(obj) for path, obj in self.objects.items()
                if "/pods/" in path and obj["spec"].get("nodeName") == node]

    def mount_table(self, pod):
        return ROOT_MOUNT + self.mounts.get(pod["spec"]["nodeName"], "")

    def health(self):
        if self.block_health:
            raise RuntimeError("Example storage health gate failed")

    def rollout(self):
        rollout = Rollout(self, NS, DS, "/var/lib/kubelet", self.health)
        rollout.clock = lambda: self.now
        return rollout


def advance(rollout, limit=40):
    for _ in range(limit):
        if rollout.step():
            return
    pytest.fail("Rollout did not complete")


def preferences(server):
    return [[t for t in server.objects[f"/api/v1/nodes/worker-{i}"]["spec"]["taints"]
             if t["key"] == TAINT] for i in (1, 2)]


def database_fixture(server):
    """Model CNPG's direct pod ownership and asynchronous health status."""
    path = "/apis/postgresql.cnpg.io/v1/namespaces/apps-example/clusters/database-example"
    cluster = {
        "metadata": {"uid": "database-uid", "generation": 1},
        "spec": {"instances": 2},
        "status": {"instances": 2, "readyInstances": 2,
                   "conditions": ready_condition(),
                   "currentPrimary": "app-worker-1", "targetPrimary": "app-worker-1"},
    }
    server.objects[path] = cluster
    for index in (1, 2):
        pod = server.objects[namespaced("apps-example", "pods", f"app-worker-{index}")]
        pod["metadata"]["ownerReferences"] = [{
            "controller": True, "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Cluster", "name": "database-example", "uid": "database-uid"}]
    return cluster


def test_database_eviction_honors_budget_and_resumes_after_restart():
    server = Server()
    database_fixture(server)
    server.pdb_blocked = True
    rollout = server.rollout()
    for _ in range(4):
        assert rollout.step() is False
    assert all(preferences(server))
    assert not any(event[0] == "DELETE" for event in server.events)
    server.now += 61
    server.pdb_blocked = False
    advance(server.rollout())
    assert preferences(server) == [[], []]
    assert len([event for event in server.events if event[0] == "DELETE"]) == 2
    assert not any(event[1].startswith("/apis/postgresql.cnpg.io/")
                   for event in server.events)


@pytest.mark.parametrize("fault", ["counts", "condition", "switching", "missing-primary", "pod"])
def test_database_recovery_requires_controller_and_actual_pod_health(fault):
    server = Server()
    cluster = database_fixture(server)
    rollout = server.rollout()
    pod = server.objects[namespaced("apps-example", "pods", "app-worker-1")]
    workload = rollout.workload(pod)
    assert rollout.workloads_ready([workload])
    if fault == "counts":
        cluster["status"]["readyInstances"] = 1
    elif fault == "condition":
        cluster["status"]["conditions"] = []
    elif fault == "switching":
        cluster["status"]["targetPrimary"] = "app-worker-2"
    elif fault == "missing-primary":
        cluster["status"].update(currentPrimary="missing", targetPrimary="missing")
    else:
        pod["status"]["conditions"] = []
    assert not rollout.workloads_ready([workload])


@pytest.mark.parametrize("field", ["uid", "generation"])
def test_database_identity_or_spec_change_stops_maintenance(field):
    server = Server()
    cluster = database_fixture(server)
    rollout = server.rollout()
    workload = rollout.workload(server.objects[namespaced(
        "apps-example", "pods", "app-worker-1")])
    cluster["metadata"][field] = "replacement" if field == "uid" else 2
    with pytest.raises(RuntimeError, match="replaced|specification changed"):
        rollout.workloads_ready([workload])


@pytest.mark.parametrize("kind,version", [
    ("Cluster", "database.example.invalid/v1"), ("Job", "batch/v1"),
    ("DaemonSet", "apps/v1"),
])
def test_current_clients_do_not_plan_evictions_for_custom_consumers(kind, version):
    server = Server()
    for pod in server.objects.values():
        if pod.get("metadata", {}).get("labels", {}).get("controller-revision-hash"):
            pod["metadata"]["labels"]["controller-revision-hash"] = "new"
        if pod.get("spec", {}).get("volumes"):
            owner = pod["metadata"]["ownerReferences"][0]
            owner.update(kind=kind, apiVersion=version)
    advance(server.rollout())
    assert preferences(server) == [[], []]
    assert not any(e[0] == "DELETE" or e[1].endswith("/eviction")
                   for e in server.events)
    assert not any(e[0] == "PUT" and e[2].get("spec", {}).get("unschedulable")
                   for e in server.events)


def test_current_client_waits_for_consumer_readiness():
    server = Server()
    for pod in server.objects.values():
        if pod.get("metadata", {}).get("labels", {}).get("controller-revision-hash"):
            pod["metadata"]["labels"]["controller-revision-hash"] = "new"
    consumer = server.objects[namespaced("apps-example", "pods", "app-worker-1")]
    consumer["status"]["conditions"] = []
    rollout = server.rollout()
    for _ in range(3):
        assert rollout.step() is False
    assert rollout.state["nodes"][0]["phase"] == "pending"
    consumer["status"]["conditions"] = ready_condition()
    rollout.step()
    consumer["status"]["conditions"] = []
    assert rollout.step() is False
    assert all(preferences(server))
    consumer["status"]["conditions"] = ready_condition()
    advance(rollout)


def test_preferences_on_all_nodes_precede_eviction_and_survive_restart():
    server = Server()
    rollout = server.rollout()
    assert rollout.step() is False
    assert all(preferences(server))
    assert not any(e[1].endswith("/eviction") for e in server.events)
    assert rollout.step() is False
    assert server.objects["/api/v1/nodes/worker-1"]["spec"]["unschedulable"]
    server.now += 61
    resumed = server.rollout()
    advance(resumed)
    assert preferences(server) == [[], []]
    deleted = [e for e in server.events if e[0] == "DELETE"]
    assert len(deleted) == 2
    first_delete, second_delete = (server.events.index(event) for event in deleted)
    assert any(e[0] == "PUT" and e[1] == "/api/v1/nodes/worker-1"
               and OWNER not in e[2]["metadata"]["annotations"]
               for e in server.events[first_delete:second_delete])
    for index in (1, 2):
        node = server.objects[f"/api/v1/nodes/worker-{index}"]
        assert node["spec"]["unschedulable"] is False
        assert node["spec"]["taints"] == [{"key": "example.invalid/existing", "effect": "PreferNoSchedule"}]
        assert OWNER not in node["metadata"]["annotations"]
        assert CORDON not in node["metadata"]["annotations"]


def test_pdb_rejection_preserves_old_client_and_preferences():
    server = Server()
    server.pdb_blocked = True
    rollout = server.rollout()
    for _ in range(5):
        assert rollout.step() is False
    assert not any(e[0] == "DELETE" for e in server.events)
    rollout.release()
    assert all(preferences(server))
    assert not server.objects["/api/v1/nodes/worker-1"]["spec"]["unschedulable"]


def test_published_mount_blocks_client_deletion_after_pod_disappears():
    server = Server()
    server.mounts["worker-1"] = PVC_MOUNT
    rollout = server.rollout()
    for _ in range(6):
        assert rollout.step() is False
    assert not any(e[0] == "DELETE" for e in server.events)
    server.mounts.clear()
    advance(rollout)


def test_mount_reappears_before_delete_returns_to_drain():
    server = Server()
    rollout = server.rollout()
    for _ in range(3):
        rollout.step()
    assert rollout.state["nodes"][0]["phase"] == "replace"
    server.mounts["worker-1"] = PVC_MOUNT
    rollout.step()
    assert rollout.state["nodes"][0]["phase"] == "drain"
    assert not any(e[0] == "DELETE" for e in server.events)


def test_second_controller_waits_for_journal_lease():
    server = Server()
    first, second = server.rollout(), server.rollout()
    first.step()
    count = len(server.events)
    assert second.step() is False
    assert len(server.events) == count


def test_expired_controller_cannot_delete_or_release_new_owner_cordon():
    server = Server()
    first = server.rollout()
    first.step()
    server.now += 61
    second = server.rollout()
    second.step()
    with pytest.raises(RuntimeError, match="lease"):
        first.release()
    assert server.objects["/api/v1/nodes/worker-1"]["spec"]["unschedulable"]


def test_unready_replacement_blocks_next_node_and_taint_removal():
    server = Server()
    server.replacement_ready = False
    rollout = server.rollout()
    for _ in range(10):
        rollout.step()
    assert len([e for e in server.events if e[0] == "DELETE"]) == 1
    assert all(preferences(server))
    assert rollout.state["nodes"][1]["phase"] == "pending"


def test_application_recovery_blocks_next_node():
    server = Server()
    server.recover_workloads = False
    rollout = server.rollout()
    for _ in range(10):
        rollout.step()
    assert rollout.state["nodes"][0]["phase"] == "restore"
    assert all(preferences(server))
    assert not server.objects["/api/v1/nodes/worker-1"]["spec"]["unschedulable"]
    assert len([e for e in server.events if e[0] == "DELETE"]) == 1


@pytest.mark.parametrize("change,match", [
    ("cordon", "already cordoned"), ("taint", "another owner"),
    ("identity", "identity changed"), ("controller", "recreating controller"),
])
def test_external_ownership_and_identity_changes_block_maintenance(change, match):
    server = Server()
    rollout = server.rollout()
    node = server.objects["/api/v1/nodes/worker-1"]
    if change == "taint":
        node["spec"]["taints"].append({"key": TAINT, "value": "external", "effect": "PreferNoSchedule"})
    elif change == "cordon":
        node["spec"]["unschedulable"] = True
    elif change == "controller":
        server.objects[namespaced("apps-example", "pods", "app-worker-1")]["metadata"]["ownerReferences"] = []
    else:
        rollout.step()
        server.objects["/api/v1/nodes/worker-1"]["metadata"]["uid"] = "replacement-node"
    with pytest.raises(RuntimeError, match=match):
        rollout.step()
        rollout.step()
    assert not any(e[0] == "DELETE" for e in server.events)


def test_template_change_stops_active_rollout():
    server = Server()
    rollout = server.rollout()
    rollout.step()
    server.objects[DS_PATH]["spec"]["template"]["spec"]["containers"][0]["image"] = "example:v3"
    with pytest.raises(RuntimeError, match="template changed"):
        rollout.step()


def test_node_and_driver_registration_must_be_ready():
    server = Server()
    rollout = server.rollout()
    for _ in range(5):
        rollout.step()
    server.objects["/apis/storage.k8s.io/v1/csinodes/worker-1"]["spec"]["drivers"] = []
    for _ in range(3):
        rollout.step()
    assert all(preferences(server))
    assert len([e for e in server.events if e[0] == "DELETE"]) == 1


def test_health_failure_retains_preferences_and_stops_evictions():
    server = Server()
    server.block_health = True
    rollout = server.rollout()
    with pytest.raises(RuntimeError, match="health gate"):
        rollout.step()
    assert all(preferences(server))
    assert not any(e[1].endswith("/eviction") for e in server.events)


@pytest.mark.parametrize("table", ["", "incomplete\n", "1 2 3 4 5 -\n"])
def test_uncertain_mount_inspection_fails_closed(table):
    with pytest.raises(ValueError):
        published_mounts(table, "/var/lib/kubelet")


def test_mount_scan_keeps_pool_root_and_rejects_unknown_fuse_references():
    pool = "21 20 0:40 / /mnt/example rw - fuse.glusterfs kadalu:example rw\n"
    assert published_mounts(ROOT_MOUNT + pool, "/var/lib/kubelet") == []
    assert published_mounts(ROOT_MOUNT + PVC_MOUNT, "/var/lib/kubelet")
    assert published_mounts(ROOT_MOUNT + pool.replace("/mnt/example", "/unexpected"), "/var/lib/kubelet")


def test_persisted_journal_conflict_cannot_overwrite_newer_progress():
    server = Server()
    first = server.rollout()
    first.step()
    server.objects[first.state_path]["metadata"]["resourceVersion"] = "1000"
    with pytest.raises(APIError) as result:
        first.save()
    assert result.value.status == 409


def test_stale_controller_counts_do_not_mask_missing_application_pods():
    server = Server()
    rollout = server.rollout()
    for _ in range(5):
        rollout.step()
    server.recover_workloads = False
    deployment = server.objects["/apis/apps/v1/namespaces/apps-example/deployments/app-worker-1"]
    deployment["status"]["readyReplicas"] = 1
    assert rollout.step() is False
    assert rollout.state["nodes"][0]["phase"] == "restore"
    assert all(preferences(server))


def test_release_keeps_unready_client_node_in_maintenance():
    server = Server()
    server.replacement_ready = False
    rollout = server.rollout()
    for _ in range(6):
        rollout.step()
    rollout.release()
    assert server.objects["/api/v1/nodes/worker-1"]["spec"]["unschedulable"]
    assert all(preferences(server))


def test_unrelated_csi_gluster_mount_does_not_block_kadalu_maintenance():
    other = PVC_MOUNT.replace("kadalu:example", "other.invalid:/volume")
    assert published_mounts(ROOT_MOUNT + other, "/var/lib/kubelet") == []
    assert published_mounts(ROOT_MOUNT + other, "/var/lib/kubelet", ["example"])


def test_mount_scan_decodes_escaped_kubelet_directory():
    table = PVC_MOUNT.replace("/var/lib/kubelet", "/var/lib/kubelet\\040example")
    assert published_mounts(ROOT_MOUNT + table, "/var/lib/kubelet example")


def test_deployment_replica_set_ownership_recovers_actual_ready_pods():
    server = Server()
    pod = server.objects[namespaced("apps-example", "pods", "app-worker-1")]
    parent = deepcopy(pod["metadata"]["ownerReferences"])
    pod["metadata"]["ownerReferences"] = [{
        "controller": True, "kind": "ReplicaSet", "apiVersion": "apps/v1",
        "name": "example-replica-set", "uid": "example-replica-set-uid"}]
    server.objects["/apis/apps/v1/namespaces/apps-example/replicasets/example-replica-set"] = {
        "metadata": {"uid": "example-replica-set-uid", "ownerReferences": parent},
    }
    advance(server.rollout())
    assert preferences(server) == [[], []]


@pytest.mark.parametrize("kind", ["DaemonSet", "Job"])
def test_non_recreating_consumers_require_manual_maintenance(kind):
    server = Server()
    pod = server.objects[namespaced("apps-example", "pods", "app-worker-1")]
    pod["metadata"]["ownerReferences"][0]["kind"] = kind
    with pytest.raises(RuntimeError, match="manual maintenance"):
        server.rollout().step()
    assert not any(e[1].endswith("/eviction") for e in server.events)


def test_replica_set_owner_cycle_stops_before_eviction():
    server = Server()
    pod = server.objects[namespaced("apps-example", "pods", "app-worker-1")]
    owner = {"controller": True, "kind": "ReplicaSet", "apiVersion": "apps/v1",
             "name": "example-replica-set", "uid": "example-replica-set-uid"}
    pod["metadata"]["ownerReferences"] = [owner]
    server.objects["/apis/apps/v1/namespaces/apps-example/replicasets/example-replica-set"] = {
        "metadata": {"uid": owner["uid"], "ownerReferences": [owner]},
    }
    with pytest.raises(RuntimeError, match="manual maintenance"):
        server.rollout().step()
    assert not any(e[1].endswith("/eviction") for e in server.events)
