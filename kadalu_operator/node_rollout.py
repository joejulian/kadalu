"""Persist and serialize maintenance of CSI clients that own FUSE mounts."""

import hashlib
import json
import re
import time
import uuid
from copy import deepcopy
from urllib.parse import quote


TAINT = "kadalu.io/csi-upgrade-pending"
OWNER = "kadalu.io/csi-rollout"
CORDON = "kadalu.io/csi-rollout-cordon"
STATE = "kadalu-csi-rollout"
LEASE_SECONDS = 60


def namespaced(namespace, resource, name=""):
    """Build a core API path from separately escaped components."""
    path = f"/api/v1/namespaces/{quote(namespace, safe='')}/{resource}"
    return path + (f"/{quote(name, safe='')}" if name else "")


def pod_ready(pod):
    """Require a live pod with the Ready condition."""
    return not pod["metadata"].get("deletionTimestamp") and any(
        c["type"] == "Ready" and c["status"] == "True"
        for c in pod.get("status", {}).get("conditions", [])
    )


def _mount_entries(text):
    """Decode a complete mount table without resolving filesystem paths."""
    entries = []
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 10 or "-" not in fields:
            raise ValueError("Incomplete mount table; keep the CSI client")
        separator = fields.index("-")
        if separator < 6 or len(fields) <= separator + 2:
            raise ValueError("Invalid mount table; keep the CSI client")
        target = re.sub(r"\\([0-7]{3})",
                        lambda match: chr(int(match[1], 8)), fields[4])
        entries.append((fields[2], target, fields[separator + 1],
                        fields[separator + 2]))
    if not text.strip():
        raise ValueError("Empty mount table; keep the CSI client")
    return entries


def _published_target(entry, devices, kubelet_dir, volume_names):
    """Identify references to pool clients and published Kadalu volumes."""
    device, target, _filesystem, source = entry
    if device in devices:
        return not target.startswith("/mnt/")
    if not target.startswith(kubelet_dir.rstrip("/") + "/"):
        return False
    if any(f"/kubernetes.io~csi/{name}/" in target + "/" for name in volume_names):
        return True
    return ("/plugins/kubernetes.io/csi/kadalu/" in target
            or ("/kubernetes.io~csi/" in target and source.startswith("/dev/loop")))


def published_mounts(text, kubelet_dir, volume_names=()):
    """Read mount tables without resolving paths through unhealthy FUSE."""
    entries = _mount_entries(text)
    devices = {device for device, target, filesystem, source in entries
               if source.startswith("kadalu:") or (
                   filesystem == "fuse.glusterfs" and target.startswith("/mnt/"))}
    return [entry[1] for entry in entries
            if _published_target(entry, devices, kubelet_dir, volume_names)]


class KubernetesAPI:
    """Bound API calls and use a separate client for streaming mount reads."""

    def __init__(self):
        from kubernetes import client  # pylint: disable=import-outside-toplevel
        self.client = client.ApiClient()

    def request(self, method, path, body=None):
        """Return JSON while preserving API error status for reconciliation."""
        return self.client.call_api(
            path, method, body=body,
            response_types_map={200: "object", 201: "object", 202: "object"},
            auth_settings=["BearerToken"],
            header_params={"Content-Type": "application/json"},
            _return_http_data_only=True, _request_timeout=(5, 15),
        )

    def mount_table(self, pod):
        """Read the old client's namespace without changing its mounts."""
        from kubernetes import client  # pylint: disable=import-outside-toplevel
        from kubernetes.stream import stream  # pylint: disable=import-outside-toplevel
        with client.ApiClient() as api_client:
            core = client.CoreV1Api(api_client)
            response = stream(
                core.connect_get_namespaced_pod_exec,
                pod["metadata"]["name"], pod["metadata"]["namespace"],
                container="kadalu-nodeplugin",
                command=["cat", "/proc/self/mountinfo"],
                stderr=True, stdin=False, stdout=True, tty=False,
                _preload_content=False,
            )
            try:
                response.run_forever(timeout=15)
                output = response.read_stdout()
                if response.is_open() or response.returncode != 0:
                    raise RuntimeError("CSI mount inspection did not complete")
                return output
            finally:
                response.close()


class Rollout:  # pylint: disable=too-many-instance-attributes
    """Advance one durable transition while holding a renewable API lease."""

    def __init__(self, api, namespace, daemonset, kubelet_dir, health_check):
        self.api = api
        self.namespace = namespace
        self.daemonset = daemonset
        self.kubelet_dir = kubelet_dir
        self.health_check = health_check
        if not kubelet_dir.startswith("/") or kubelet_dir == "/":
            raise ValueError("An absolute non-root kubelet directory is required")
        self.clock = time.time
        self.holder = str(uuid.uuid4())
        self.record = None
        self.state = None

    @property
    def state_path(self):
        """Locate the journal and lease in the operator namespace."""
        return namespaced(self.namespace, "configmaps", STATE)

    def get(self, path):
        """Keep read requests distinct from mutations in the adapter."""
        return self.api.request("GET", path)

    def save(self):
        """Use resourceVersion to reject concurrent journal updates."""
        record = deepcopy(self.record)
        record["data"] = {"state": json.dumps(self.state, sort_keys=True)}
        self.record = self.api.request("PUT", self.state_path, record)

    def guard(self):
        """Recheck ownership immediately before each external mutation."""
        record = self.get(self.state_path)
        state = json.loads(record["data"]["state"])
        if (state.get("holder") != self.holder
                or self.clock() - state["renewed"] >= LEASE_SECONDS):
            raise RuntimeError("CSI rollout lease expired or changed")

    def mutate(self, method, path, body):
        """Gate changes on the current lease."""
        self.guard()
        return self.api.request(method, path, body)

    def acquire(self):
        """Create or renew the journal lease with optimistic concurrency."""
        try:
            self.record = self.get(self.state_path)
        except Exception as error:  # pylint: disable=broad-exception-caught
            if getattr(error, "status", None) != 404:
                raise
            self.api.request("POST", namespaced(
                self.namespace, "configmaps"), {
                    "apiVersion": "v1", "kind": "ConfigMap",
                    "metadata": {"name": STATE, "namespace": self.namespace},
                    "data": {"state": "{}"},
                })
            self.record = self.get(self.state_path)
        self.state = json.loads(self.record["data"]["state"])
        holder = self.state.get("holder")
        if (holder and holder != self.holder
                and self.clock() - self.state["renewed"] < LEASE_SECONDS):
            return False
        self.state.update(holder=self.holder, renewed=self.clock())
        self.save()
        return True

    def node(self, entry):
        """Reject replacement nodes that reuse a recorded name."""
        node = self.get("/api/v1/nodes/" + quote(entry["name"], safe=""))
        if node["metadata"]["uid"] != entry["uid"]:
            raise RuntimeError("Node identity changed during CSI rollout")
        return node

    def put_node(self, node):
        """Preserve unrelated fields and reject conflicting node updates."""
        return self.mutate(
            "PUT", "/api/v1/nodes/" + quote(node["metadata"]["name"], safe=""),
            node,
        )

    def taint(self, entry):
        """Mark every pending node before the first workload eviction."""
        node = self.node(entry)
        annotations = node["metadata"].setdefault("annotations", {})
        taints = node["spec"].setdefault("taints", [])
        existing = [taint for taint in taints if taint["key"] == TAINT]
        expected = {"key": TAINT, "value": self.state["target"][:16],
                    "effect": "PreferNoSchedule"}
        if existing and (annotations.get(OWNER) != self.state["target"]
                         or existing != [expected]):
            raise RuntimeError("Pending-upgrade taint belongs to another owner")
        if annotations.get(OWNER) not in (None, self.state["target"]):
            raise RuntimeError("Node belongs to another CSI rollout")
        if not existing:
            taints.append(expected)
            annotations[OWNER] = self.state["target"]
            self.put_node(node)

    def cordon(self, entry):
        """Own a cordon atomically, preserving administrator maintenance."""
        node = self.node(entry)
        annotations = node["metadata"].setdefault("annotations", {})
        owner = annotations.get(CORDON)
        if node["spec"].get("unschedulable") and owner != self.state["target"]:
            raise RuntimeError("Node is already cordoned by another owner")
        if owner not in (None, self.state["target"]):
            raise RuntimeError("Node cordon belongs to another rollout")
        if not node["spec"].get("unschedulable"):
            annotations[CORDON] = self.state["target"]
            node["spec"]["unschedulable"] = True
            self.put_node(node)

    def uncordon(self, entry):
        """Release a cordon created by this rollout."""
        node = self.node(entry)
        annotations = node["metadata"].get("annotations", {})
        if annotations.get(CORDON) == self.state["target"]:
            del annotations[CORDON]
            node["spec"]["unschedulable"] = False
            self.put_node(node)

    def finish(self, entry):
        """Release the preference after storage and application checks pass."""
        node = self.node(entry)
        annotations = node["metadata"].get("annotations", {})
        if annotations.get(OWNER) == self.state["target"]:
            expected = {"key": TAINT, "value": self.state["target"][:16],
                        "effect": "PreferNoSchedule"}
            node["spec"]["taints"] = [
                taint for taint in node["spec"].get("taints", [])
                if taint != expected
            ]
            del annotations[OWNER]
            self.put_node(node)
        entry["phase"] = "done"
        self.save()

    def plugins(self):
        """Select pods by their DaemonSet UID, rather than a name prefix."""
        items = self.get(namespaced(self.namespace, "pods"))["items"]
        return [pod for pod in items if any(
            ref.get("controller") and ref["uid"] == self.state["daemonsetUID"]
            for ref in pod["metadata"].get("ownerReferences", [])
        )]

    def consumers(self, node_name):
        """Resolve bound claims against the actual CSI driver on each PV."""
        volumes = {pv["metadata"]["name"]: pv
                   for pv in self.get("/api/v1/persistentvolumes")["items"]}
        claims = {(pvc["metadata"]["namespace"], pvc["metadata"]["name"]): pvc
                  for pvc in self.get("/api/v1/persistentvolumeclaims")["items"]}
        pods = self.get("/api/v1/pods?fieldSelector=" + quote(
            "spec.nodeName=" + node_name, safe=""))["items"]
        result = []
        for pod in pods:
            if pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
                continue
            for volume in pod["spec"].get("volumes", []):
                claim = volume.get("persistentVolumeClaim")
                if claim:
                    pvc = claims[(pod["metadata"]["namespace"], claim["claimName"])]
                    pv = volumes[pvc["spec"]["volumeName"]]
                    if pv["spec"].get("csi", {}).get("driver") == "kadalu":
                        result.append(pod)
                        break
        return result

    def _mounted_volumes(self, plugin):
        """Attribute published mounts to this driver rather than other CSI pods."""
        volumes = self.get("/api/v1/persistentvolumes")["items"]
        names = [pv["metadata"]["name"] for pv in volumes
                 if pv["spec"].get("csi", {}).get("driver") == "kadalu"]
        return published_mounts(self.api.mount_table(plugin), self.kubelet_dir, names)

    def workload(self, pod):
        """Require a recreating controller and preserve its UID for recovery."""
        namespace = pod["metadata"]["namespace"]
        owners = [ref for ref in pod["metadata"].get("ownerReferences", [])
                  if ref.get("controller")]
        if len(owners) != 1:
            raise RuntimeError("Kadalu consumer needs a recreating controller")
        owner = owners[0]
        if (owner["apiVersion"] == "postgresql.cnpg.io/v1"
                and owner["kind"] == "Cluster"):
            path = (f"/apis/postgresql.cnpg.io/v1/namespaces/{quote(namespace, safe='')}/"
                    f"clusters/{quote(owner['name'], safe='')}")
            cluster = self.get(path)
            if cluster["metadata"]["uid"] != owner["uid"]:
                raise RuntimeError("Consumer controller identity changed")
            return {"path": path, "uid": owner["uid"], "namespace": namespace,
                    "kind": "Cluster", "generation": cluster["metadata"]["generation"]}
        plurals = {"Deployment": "deployments", "ReplicaSet": "replicasets",
                   "StatefulSet": "statefulsets"}
        if owner["kind"] not in plurals or owner["apiVersion"] != "apps/v1":
            raise RuntimeError("Kadalu consumer controller needs manual maintenance")
        path = (f"/apis/apps/v1/namespaces/{quote(namespace, safe='')}/"
                f"{plurals[owner['kind']]}/{quote(owner['name'], safe='')}")
        controller = self.get(path)
        if controller["metadata"]["uid"] != owner["uid"]:
            raise RuntimeError("Consumer controller identity changed")
        if owner["kind"] == "ReplicaSet":
            parents = controller["metadata"].get("ownerReferences", [])
            parent_controllers = [ref for ref in parents if ref.get("controller")]
            if parent_controllers:
                if (len(parent_controllers) != 1
                        or parent_controllers[0]["kind"] != "Deployment"):
                    raise RuntimeError("ReplicaSet needs a Deployment owner or manual maintenance")
                return self.workload({"metadata": {
                    "namespace": namespace, "ownerReferences": parents}})
        return {"path": path, "uid": owner["uid"], "namespace": namespace}

    def owned_ready_pods(self, workload):
        """Count actual Ready pods as well as asynchronous controller status."""
        pods = self.get(namespaced(workload["namespace"], "pods"))["items"]
        ready = 0
        for pod in pods:
            if not pod_ready(pod):
                continue
            owners = [ref for ref in pod["metadata"].get("ownerReferences", [])
                      if ref.get("controller")]
            if len(owners) != 1:
                continue
            owner = owners[0]
            if owner["uid"] == workload["uid"]:
                ready += 1
            elif owner["kind"] == "ReplicaSet" and owner["apiVersion"] == "apps/v1":
                path = (f"/apis/apps/v1/namespaces/{quote(workload['namespace'], safe='')}/"
                        f"replicasets/{quote(owner['name'], safe='')}")
                replica_set = self.get(path)
                if (replica_set["metadata"]["uid"] == owner["uid"] and any(
                        ref.get("controller") and ref["uid"] == workload["uid"]
                        for ref in replica_set["metadata"].get("ownerReferences", []))):
                    ready += 1
        return ready

    def workloads_ready(self, workloads):
        """Require observed controller generations and restored replica counts."""
        for workload in workloads:
            obj = self.get(workload["path"])
            metadata, status = obj["metadata"], obj.get("status", {})
            if metadata["uid"] != workload["uid"]:
                raise RuntimeError("Consumer controller was replaced during rollout")
            if workload.get("kind") == "Cluster":
                if metadata["generation"] != workload["generation"]:
                    raise RuntimeError("Database specification changed during rollout")
                if not self._database_ready(workload, obj):
                    return False
                continue
            if (status.get("observedGeneration", 0) < metadata["generation"]
                    or status.get("readyReplicas", 0)
                    != obj["spec"].get("replicas", 1)
                    or self.owned_ready_pods(workload)
                    < obj["spec"].get("replicas", 1)):
                return False
        return True

    def _database_ready(self, workload, cluster):
        """Let CNPG own switchovers and require full database recovery."""
        status = cluster.get("status", {})
        desired = cluster["spec"].get("instances", 1)
        primary = status.get("currentPrimary")
        if (not primary or primary != status.get("targetPrimary")
                or status.get("instances") != desired
                or status.get("readyInstances") != desired
                or not any(c["type"] == "Ready" and c["status"] == "True"
                           for c in status.get("conditions", []))):
            return False
        pods = self.get(namespaced(workload["namespace"], "pods"))["items"]
        ready = [pod for pod in pods if pod_ready(pod) and any(
            ref.get("controller") and ref["uid"] == workload["uid"]
            and ref["kind"] == "Cluster" and ref["apiVersion"] == "postgresql.cnpg.io/v1"
            for ref in pod["metadata"].get("ownerReferences", []))]
        return (len(ready) == desired
                and primary in {pod["metadata"]["name"] for pod in ready})

    def initialize(self, daemonset, pods):
        """Snapshot a fully observed schedule before applying preferences."""
        status = daemonset.get("status", {})
        if (status.get("observedGeneration", 0)
                < daemonset["metadata"]["generation"]
                or status.get("numberMisscheduled", 0)
                or len(pods) != status.get("desiredNumberScheduled", -1)
                or any(p["metadata"].get("deletionTimestamp") for p in pods)):
            return False
        revisions = self.get(
            f"/apis/apps/v1/namespaces/{quote(self.namespace, safe='')}/"
            "controllerrevisions")["items"]
        revisions = [r for r in revisions if any(
            ref["uid"] == daemonset["metadata"]["uid"]
            for ref in r["metadata"].get("ownerReferences", []))]
        if not revisions:
            return False
        revision = max(revisions, key=lambda r: r["revision"])
        template = deepcopy(revision["data"]["spec"]["template"])
        template.pop("$patch", None)
        if template != daemonset["spec"]["template"]:
            return False
        revision_hash = revision["metadata"]["name"].rsplit("-", 1)[1]
        entries = []
        for pod in sorted(pods, key=lambda p: p["spec"]["nodeName"]):
            name = pod["spec"]["nodeName"]
            node = self.get("/api/v1/nodes/" + quote(name, safe=""))
            entries.append({"name": name, "uid": node["metadata"]["uid"],
                            "phase": "pending", "workloads": []})
        if len({e["name"] for e in entries}) != len(entries):
            raise RuntimeError("Multiple CSI clients on a scheduled node")
        self.state.update(
            target=self._target(daemonset),
            daemonsetUID=daemonset["metadata"]["uid"],
            revision=revision_hash, nodes=entries,
        )
        self.save()
        return True

    def _target(self, daemonset):
        """Scope taint ownership to one namespace, DaemonSet and template."""
        identity = {"namespace": self.namespace,
                    "uid": daemonset["metadata"]["uid"],
                    "template": daemonset["spec"]["template"]}
        return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()

    def step(self):  # pylint: disable=too-many-branches,too-many-return-statements
        """Advance a single node after the all-pending-nodes taint barrier."""
        if not self.acquire():
            return False
        path = (f"/apis/apps/v1/namespaces/{quote(self.namespace, safe='')}/"
                f"daemonsets/{quote(self.daemonset, safe='')}")
        daemonset = self.get(path)
        target = self._target(daemonset)
        if not self.state.get("target"):
            self.state["daemonsetUID"] = daemonset["metadata"]["uid"]
            if not self.initialize(daemonset, self.plugins()):
                return False
        if (target != self.state["target"]
                or daemonset["metadata"]["uid"] != self.state["daemonsetUID"]):
            if any(e["phase"] != "done" for e in self.state["nodes"]):
                raise RuntimeError("CSI template changed during active rollout")
            self.state.pop("target")
            self.save()
            return False
        pending = [e for e in self.state["nodes"] if e["phase"] != "done"]
        for entry in pending:
            self.taint(entry)
        if not pending:
            return True
        entry = pending[0]
        plugins = [p for p in self.plugins()
                   if p["spec"].get("nodeName") == entry["name"]]
        if len(plugins) != 1:
            return False
        plugin = plugins[0]
        current = (plugin["metadata"].get("labels", {}).get(
            "controller-revision-hash") == self.state["revision"])
        phases = {"pending": self._begin, "drain": self._drain,
                  "replace": self._replace, "restore": self._restore}
        if entry["phase"] not in phases:
            raise RuntimeError("Unknown persisted CSI rollout phase")
        return phases[entry["phase"]](entry, plugin, current)

    def _begin(self, entry, plugin, current):
        """Advance the pending phase with durable progress."""
        self.health_check()
        for completed in self.state["nodes"]:
            if (completed["phase"] == "done"
                    and not self.workloads_ready(completed["workloads"])):
                raise RuntimeError("Previously upgraded workloads lost readiness")
        consumers = self.consumers(entry["name"])
        if current:
            if not all(pod_ready(pod) for pod in consumers):
                return False
            entry["unchanged"] = True
            entry["phase"] = "restore"
            self.save()
            return False
        workloads = [self.workload(pod) for pod in consumers]
        if not self.workloads_ready(workloads):
            raise RuntimeError("Consumer workloads must be healthy before maintenance")
        entry["workloads"] = workloads
        entry["pluginUID"] = plugin["metadata"]["uid"]
        entry["phase"] = "restore" if current else "drain"
        self.save()
        return False

    def _drain(self, entry, plugin, _current):
        """Advance the drain phase with durable progress."""
        self.cordon(entry)
        consumers = self.consumers(entry["name"])
        for pod in consumers:
            workload = self.workload(pod)
            if workload not in entry["workloads"]:
                entry["workloads"].append(workload)
                self.save()
            if pod["metadata"].get("deletionTimestamp"):
                continue
            try:
                self.mutate("POST", namespaced(
                    pod["metadata"]["namespace"], "pods",
                    pod["metadata"]["name"]) + "/eviction", {
                        "apiVersion": "policy/v1", "kind": "Eviction",
                        "metadata": {"name": pod["metadata"]["name"],
                                     "namespace": pod["metadata"]["namespace"]},
                        "deleteOptions": {"preconditions": {
                            "uid": pod["metadata"]["uid"]}},
                    })
            except Exception as error:  # pylint: disable=broad-exception-caught
                if getattr(error, "status", None) not in (404, 409, 429):
                    raise
            return False
        if consumers:
            return False
        if self._mounted_volumes(plugin):
            return False
        self.health_check()
        if self.consumers(entry["name"]):
            return False
        entry["phase"] = "replace"
        self.save()
        return False

    def _replace(self, entry, plugin, current):
        """Advance the replace phase with durable progress."""
        self.cordon(entry)
        if plugin["metadata"]["uid"] == entry["pluginUID"]:
            if plugin["metadata"].get("deletionTimestamp"):
                return False
            if (self.consumers(entry["name"])
                    or self._mounted_volumes(plugin)):
                entry["phase"] = "drain"
                self.save()
                return False
            self.mutate("DELETE", namespaced(
                self.namespace, "pods", plugin["metadata"]["name"]), {
                    "apiVersion": "v1", "kind": "DeleteOptions",
                    "preconditions": {"uid": entry["pluginUID"]},
                })
            return False
        if not current or not pod_ready(plugin):
            return False
        entry["phase"] = "restore"
        self.save()
        return False

    def _restore(self, entry, plugin, current):
        """Advance the restore phase with durable progress."""
        if not current or not pod_ready(plugin):
            return False
        node = self.node(entry)
        if not any(c["type"] == "Ready" and c["status"] == "True"
                   for c in node.get("status", {}).get("conditions", [])):
            return False
        registration = self.get("/apis/storage.k8s.io/v1/csinodes/" + quote(
            entry["name"], safe=""))
        if not any(d["name"] == "kadalu"
                   for d in registration["spec"]["drivers"]):
            return False
        self.uncordon(entry)
        if entry.get("unchanged") and not all(
                pod_ready(pod) for pod in self.consumers(entry["name"])):
            return False
        if not self.workloads_ready(entry["workloads"]):
            return False
        self.health_check()
        self.finish(entry)
        return False

    def release(self):
        """Release safe cordons and retain maintenance for an unready client."""
        if not self.record or not self.state:
            return
        self.guard()
        for entry in self.state.get("nodes", []):
            if entry["phase"] != "done":
                plugins = [pod for pod in self.plugins()
                           if pod["spec"].get("nodeName") == entry["name"]]
                if len(plugins) == 1 and pod_ready(plugins[0]):
                    self.uncordon(entry)
        self.state.update(holder="", renewed=0)
        self.save()


def run(namespace, daemonset, kubelet_dir, health_check, timeout):
    """Resume journaled work and stop serial maintenance on a failed gate."""
    rollout = Rollout(KubernetesAPI(), namespace, daemonset, kubelet_dir, health_check)
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if rollout.step():
                return
            time.sleep(2)
        raise TimeoutError("CSI node maintenance timed out; inspect rollout journal")
    except Exception as error:
        if rollout.state and rollout.state.get("holder") == rollout.holder:
            rollout.guard()
            rollout.state.update(blockedReason=type(error).__name__,
                                 blockedAt=rollout.clock())
            rollout.save()
        raise
    finally:
        if rollout.state and rollout.state.get("holder") == rollout.holder:
            rollout.release()
