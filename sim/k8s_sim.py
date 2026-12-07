"""Local Kubernetes API simulator + attach controller for the triage demo.

Implements the small slice of the Kubernetes API that the incident touches, with
Kubernetes-shaped objects (apiVersion/kind/metadata/spec/status, UID,
resourceVersion) and a background reconciler that emulates the
attach/detach controller + external-attacher + kubelet retry loop:

  * MountRequest (demo.gsb.io/v1) is the operator/kcubelet "挂载申请".
  * A request stays ``Waiting`` while another active VolumeAttachment for the
    same RWO volume sits on a different node (the stale old record blocks it).
  * Once the blocker is gone (or a remount reuses an existing VA), the
    reconciler creates/updates the VolumeAttachment, calls the CSI simulator's
    ControllerPublish, and moves the request to ``Started`` then ``Succeeded``;
    the Pod becomes Running and Kubernetes-style events are emitted.

Run:  python -m sim.k8s_sim   (K8S_PORT default 8080, CSI_SIM_URL for CSI)
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import os
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field

from common.model import (
    CONTAINER_NAME,
    DRIVER,
    MOUNT_PATH,
    MOUNT_PHASE_FAILED,
    MOUNT_PHASE_STARTED,
    MOUNT_PHASE_SUCCEEDED,
    MOUNT_PHASE_WAITING,
    NODE_NEW,
    NODE_OLD,
    POD_NAME,
    POD_NAMESPACE,
    POD_UID,
    PV_NAME,
    PVC_NAME,
    PVC_NAMESPACE,
    SCENARIO_RACE,
    SEED_MR_UID,
    VA_OLD_NAME,
    VA_OLD_RV,
    VA_OLD_UID,
    VA_STATE_ATTACHED,
    VA_STATE_ATTACHING,
    VOLUME_HANDLE,
    VOLUME_MOUNT_NAME,
    now_iso,
    new_uid,
    volume_attachment_name,
)

K8S_API = "v1"
STORAGE_API = "storage.k8s.io/v1"
DEMO_API = "demo.gsb.io/v1"


# ---------------------------------------------------------------------------
# State
# ---------------------------------------------------------------------------
class K8sSim:
    def __init__(self) -> None:
        self.nodes: dict[str, dict[str, Any]] = {}
        self.pods: dict[tuple[str, str], dict[str, Any]] = {}
        self.pvs: dict[str, dict[str, Any]] = {}
        self.pvcs: dict[tuple[str, str], dict[str, Any]] = {}
        self.vas: dict[str, dict[str, Any]] = {}
        self.requests: dict[str, dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self._rv = 200
        self.reconciler: "Reconciler | None" = None

    def next_rv(self) -> str:
        self._rv += 1
        return str(self._rv)

    def add_event(
        self,
        event_type: str,
        reason: str,
        message: str,
        *,
        kind: str = "",
        name: str = "",
        namespace: str = "",
    ) -> dict[str, Any]:
        ev = {
            "type": event_type,  # Normal | Warning
            "reason": reason,
            "message": message,
            "kind": kind,
            "name": name,
            "namespace": namespace,
            "timestamp": now_iso(),
            "count": 1,
        }
        self.events.append(ev)
        self.events = self.events[-300:]
        return ev

    # -- seeding -------------------------------------------------------------
    def seed(self, scenario: str = "normal") -> None:
        self.nodes.clear()
        self.pods.clear()
        self.pvs.clear()
        self.pvcs.clear()
        self.vas.clear()
        self.requests.clear()
        self.events.clear()
        self._rv = 200
        ts = now_iso()

        self.nodes[NODE_OLD] = {
            "apiVersion": K8S_API,
            "kind": "Node",
            "metadata": {
                "name": NODE_OLD,
                "uid": "uid-node-old-0001",
                "resourceVersion": "1",
                "creationTimestamp": ts,
                "labels": {
                    "kubernetes.io/hostname": NODE_OLD,
                    "node-role.kubernetes.io/worker": "",
                    "gsb.local/state": "decommissioned",
                },
            },
            "spec": {"unschedulable": True},
            "status": {
                "capacity": {"cpu": "4", "memory": "8Gi"},
                "conditions": [
                    {"type": "Ready", "status": "False", "reason": "NodeNotReady",
                     "message": "节点已排水并下线（模拟换节点前的旧节点）", "lastHeartbeatTime": ts},
                    {"type": "NetworkUnavailable", "status": "True", "reason": "NodeRemoved"},
                ],
                "addresses": [{"type": "Hostname", "address": NODE_OLD}],
            },
        }
        self.nodes[NODE_NEW] = {
            "apiVersion": K8S_API,
            "kind": "Node",
            "metadata": {
                "name": NODE_NEW,
                "uid": "uid-node-new-0001",
                "resourceVersion": "2",
                "creationTimestamp": ts,
                "labels": {
                    "kubernetes.io/hostname": NODE_NEW,
                    "node-role.kubernetes.io/worker": "",
                    "gsb.local/state": "active",
                },
            },
            "spec": {"unschedulable": False},
            "status": {
                "capacity": {"cpu": "8", "memory": "16Gi"},
                "conditions": [
                    {"type": "Ready", "status": "True", "reason": "KubeletReady",
                     "message": "kubelet is posting ready status", "lastHeartbeatTime": ts},
                ],
                "addresses": [{"type": "Hostname", "address": NODE_NEW}],
            },
        }

        self.pvs[PV_NAME] = {
            "apiVersion": K8S_API,
            "kind": "PersistentVolume",
            "metadata": {"name": PV_NAME, "uid": "uid-pv-logs-0001", "resourceVersion": "10",
                         "creationTimestamp": ts, "labels": {"gsb.local/role": "inspection-logs"}},
            "spec": {
                "capacity": {"storage": "20Gi"},
                "accessModes": ["ReadWriteOnce"],
                "persistentVolumeReclaimPolicy": "Retain",
                "storageClassName": DRIVER,
                "volumeMode": "Filesystem",
                "claimRef": {"apiVersion": K8S_API, "kind": "PersistentVolumeClaim",
                             "namespace": PVC_NAMESPACE, "name": PVC_NAME, "uid": "uid-pvc-logs-0001"},
                "csi": {"driver": DRIVER, "volumeHandle": VOLUME_HANDLE, "fsType": "ext4",
                        "volumeAttributes": {"storage.kubernetes.io/volumeHandle": VOLUME_HANDLE}},
            },
            "status": {"phase": "Bound"},
        }
        self.pvcs[(PVC_NAMESPACE, PVC_NAME)] = {
            "apiVersion": K8S_API,
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": PVC_NAME, "namespace": PVC_NAMESPACE,
                         "uid": "uid-pvc-logs-0001", "resourceVersion": "11", "creationTimestamp": ts},
            "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "20Gi"}},
                     "storageClassName": DRIVER, "volumeName": PV_NAME},
            "status": {"phase": "Bound", "accessModes": ["ReadWriteOnce"], "capacity": {"storage": "20Gi"}},
        }

        self.pods[(POD_NAMESPACE, POD_NAME)] = {
            "apiVersion": K8S_API,
            "kind": "Pod",
            "metadata": {
                "name": POD_NAME, "namespace": POD_NAMESPACE, "uid": POD_UID,
                "resourceVersion": "30", "creationTimestamp": ts,
                "labels": {"app": "inspection-log", "tier": "ops"},
                "annotations": {"gsb.local/incident": "pod-node-migration-stuck-mount"},
            },
            "spec": {
                "nodeName": NODE_NEW,
                "schedulerName": "default-scheduler",
                "containers": [
                    {"name": CONTAINER_NAME, "image": "gsb/inspection-log-shipper:1.4.0",
                     "command": ["/bin/sh", "-c", "tail -F /var/log/inspection/*.log"],
                     "volumeMounts": [{"name": VOLUME_MOUNT_NAME, "mountPath": MOUNT_PATH, "readOnly": False}],
                     "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}}},
                ],
                "volumes": [
                    {"name": VOLUME_MOUNT_NAME,
                     "persistentVolumeClaim": {"claimName": PVC_NAME}},
                ],
                "restartPolicy": "Always",
            },
            "status": {
                "phase": "Pending",
                "message": "ContainerCreating: 卷 logs 挂载失败，等待 VolumeAttachment 冲突解除",
                "conditions": [
                    {"type": "PodScheduled", "status": "True", "reason": "Scheduled",
                     "message": f"Pod {POD_NAME} 已绑定到节点 {NODE_NEW}", "lastTransitionTime": ts},
                    {"type": "Initialized", "status": "True"},
                    {"type": "ContainersReady", "status": "False",
                     "reason": "ContainerCreating", "message": "mount volume failed"},
                    {"type": "Ready", "status": "False"},
                ],
                "containerStatuses": [],
                "startTime": ts,
            },
        }

        # The stale old VolumeAttachment: still claims the volume on node-old,
        # status.attached=true (cached), even though the storage side has
        # actually detached it after the old node was removed.
        self.vas[VA_OLD_NAME] = {
            "apiVersion": STORAGE_API,
            "kind": "VolumeAttachment",
            "metadata": {
                "name": VA_OLD_NAME,
                "uid": VA_OLD_UID,
                "resourceVersion": VA_OLD_RV,
                "creationTimestamp": ts,
                "labels": {"driver": DRIVER, "gsb.local/generation": "stale-after-node-move"},
                "annotations": {"gsb.local/incident": "old-node-record-needs-cleanup"},
            },
            "spec": {
                "attacher": DRIVER,
                "volumeName": PV_NAME,
                "nodeName": NODE_OLD,
                "source": {
                    "csi": {
                        "driver": DRIVER,
                        "volumeHandle": VOLUME_HANDLE,
                        "readOnly": False,
                        "volumeAttributes": {"fsType": "ext4"},
                    }
                },
            },
            "status": {
                "attached": True,
                "attachmentStatus": VA_STATE_ATTACHED,  # simulator-only finer state
                "nodeName": NODE_OLD,
                "attachmentMetadata": {
                    "csi.gsb.local/volumeHandle": VOLUME_HANDLE,
                    "nodeID": NODE_OLD,
                    "driver": DRIVER,
                    "lastControllerPublish": ts,
                },
            },
        }

        # The pod's own retry application, already queued before the console
        # opens.  It is Waiting (not in progress) while the stale VA blocks it.
        seed_mr_name = "mr-pod-retry-inspection-log"
        self.requests[seed_mr_name] = {
            "apiVersion": DEMO_API,
            "kind": "MountRequest",
            "metadata": {
                "name": seed_mr_name,
                "uid": SEED_MR_UID,
                "resourceVersion": "50",
                "creationTimestamp": ts,
                "labels": {"app": "inspection-log", "source": "pod-kubelet-retry"},
            },
            "spec": {
                "volumeHandle": VOLUME_HANDLE,
                "pvName": PV_NAME,
                "nodeName": NODE_NEW,
                "reason": "巡检日志 Pod 换节点后 kubelet 重试挂载 logs 卷",
                "source": "pod:ops/inspection-log",
                "podRef": {"namespace": POD_NAMESPACE, "name": POD_NAME},
            },
            "status": {
                "phase": MOUNT_PHASE_WAITING,
                "message": f"等待中：旧 VolumeAttachment {VA_OLD_NAME} 仍声明卷挂载在 {NODE_OLD}（RWO 冲突）",
                "created_at": ts,
                "updated_at": ts,
            },
        }

        self.add_event(
            "Warning", "FailedMount",
            f"Unable to attach or mount volumes for pod {POD_NAMESPACE}/{POD_NAME}: "
            f"unmounted volumes=[{VOLUME_MOUNT_NAME}]; timed out waiting for the condition",
            kind="Pod", name=POD_NAME, namespace=POD_NAMESPACE,
        )
        self.add_event(
            "Warning", "FailedAttachVolume",
            f"AttachVolume failed for {PV_NAME}: volume {VOLUME_HANDLE} is reported attached "
            f"to old node {NODE_OLD} by stale VolumeAttachment {VA_OLD_NAME}",
            kind="Pod", name=POD_NAME, namespace=POD_NAMESPACE,
        )
        self.add_event(
            "Normal", "AttachSucceeded",
            f"CSI volume {VOLUME_HANDLE} attached to {NODE_OLD} via {VA_OLD_NAME} (historical)",
            kind="VolumeAttachment", name=VA_OLD_NAME,
        )
        if scenario == SCENARIO_RACE:
            self.add_event(
                "Normal", "ScenarioArmed",
                "竞态样例已装载：核查开始后将模拟旧节点恢复并对同卷重新发起挂载",
                kind="Scenario", name="race-during-check",
            )

    # -- lookups -------------------------------------------------------------
    def va_handle(self, va: dict[str, Any]) -> str:
        return va.get("spec", {}).get("source", {}).get("csi", {}).get("volumeHandle", "")

    def va_for_key(self, volume_handle: str, node: str) -> dict[str, Any] | None:
        return self.vas.get(volume_attachment_name(DRIVER, volume_handle, node))

    def active_conflicts(self, volume_handle: str, node: str) -> list[dict[str, Any]]:
        out = []
        for va in self.vas.values():
            if self.va_handle(va) != volume_handle or va["spec"]["nodeName"] == node:
                continue
            st = va.get("status", {})
            if st.get("attached") is True or st.get("attachmentStatus") in (
                VA_STATE_ATTACHING, "detaching"
            ):
                out.append(va)
        return out

    def list_requests_for_key(self, volume_handle: str, node: str, phase: str | None = None):
        return [
            m for m in self.requests.values()
            if m["spec"]["volumeHandle"] == volume_handle
            and m["spec"]["nodeName"] == node
            and (phase is None or m["status"]["phase"] == phase)
        ]


# ---------------------------------------------------------------------------
# Reconciler (attach controller + kubelet loop)
# ---------------------------------------------------------------------------
class Reconciler:
    def __init__(self, sim: K8sSim, csi_client: httpx.AsyncClient | None = None,
                 owns_client: bool = False) -> None:
        self.sim = sim
        self._owns_client = owns_client
        if csi_client is not None:
            self.csi = csi_client
        else:
            base = os.environ.get("CSI_SIM_URL", "http://127.0.0.1:8081").rstrip("/")
            self.csi = httpx.AsyncClient(base_url=base, timeout=httpx.Timeout(8.0))
            self._owns_client = True
        self._task: asyncio.Task | None = None

    async def aclose(self) -> None:
        if self._owns_client:
            await self.csi.aclose()

    async def run_forever(self, interval: float = 0.35) -> None:
        while True:
            try:
                await self.tick()
            except Exception as exc:  # keep the loop alive in the simulator
                self.sim.add_event("Warning", "ReconcileError", f"调和循环异常: {type(exc).__name__}: {exc}")
            await asyncio.sleep(interval)

    def start(self) -> asyncio.Task:
        self._task = asyncio.create_task(self.run_forever())
        return self._task

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self._task

    async def tick(self) -> None:
        for mr in list(self.sim.requests.values()):
            phase = mr["status"]["phase"]
            if phase == MOUNT_PHASE_WAITING:
                await self._reconcile_waiting(mr)
            elif phase == MOUNT_PHASE_STARTED:
                await self._poll_started(mr)

    def _set_message(self, mr: dict[str, Any], message: str) -> None:
        if mr["status"].get("message") != message:
            mr["status"]["message"] = message
            mr["status"]["updated_at"] = now_iso()

    def _mark_key_requests(self, vid: str, node: str, phase: str, message: str) -> None:
        for mr in self.sim.list_requests_for_key(vid, node):
            if mr["status"]["phase"] in (MOUNT_PHASE_WAITING, MOUNT_PHASE_STARTED):
                mr["status"]["phase"] = phase
                mr["status"]["message"] = message
                mr["status"]["updated_at"] = now_iso()
                if phase == MOUNT_PHASE_STARTED and not mr["status"].get("started_at"):
                    mr["status"]["started_at"] = now_iso()

    async def _reconcile_waiting(self, mr: dict[str, Any]) -> None:
        spec = mr["spec"]
        vid, node = spec["volumeHandle"], spec["nodeName"]

        conflicts = self.sim.active_conflicts(vid, node)
        if conflicts:
            names = ", ".join(c["metadata"]["name"] for c in conflicts)
            self._set_message(
                mr,
                f"等待中：同卷在其他节点存在活动 VolumeAttachment（{names}），"
                f"RWO 卷需先由存储端确认脱挂并清理旧记录",
            )
            return

        key_va = self.sim.va_for_key(vid, node)
        if key_va is None:
            name = volume_attachment_name(DRIVER, vid, node)
            key_va = {
                "apiVersion": STORAGE_API,
                "kind": "VolumeAttachment",
                "metadata": {"name": name, "uid": new_uid("uid-va"),
                             "resourceVersion": self.sim.next_rv(), "creationTimestamp": now_iso(),
                             "labels": {"driver": DRIVER, "gsb.local/created-by": "reconciler"}},
                "spec": {"attacher": DRIVER, "volumeName": PV_NAME, "nodeName": node,
                         "source": {"csi": {"driver": DRIVER, "volumeHandle": vid, "readOnly": False}}},
                "status": {"attached": False, "attachmentStatus": VA_STATE_ATTACHING, "nodeName": node},
            }
            self.sim.vas[name] = key_va
            self.sim.add_event("Normal", "VolumeAttachmentCreated",
                               f"调和器创建 VolumeAttachment {name}（{vid} -> {node}）",
                               kind="VolumeAttachment", name=name)
        else:
            key_va["status"]["attachmentStatus"] = VA_STATE_ATTACHING
            key_va["status"]["attached"] = False
            key_va["metadata"]["resourceVersion"] = self.sim.next_rv()

        # Ask CSI to publish before advertising the request as started.
        try:
            resp = await self.csi.post(
                f"/csi/volumes/{vid}/attach", json={"node_id": node},
            )
        except Exception as exc:
            self._set_message(mr, f"等待中：调用 CSI attach 失败（{type(exc).__name__}），下轮重试")
            key_va["status"]["attachmentStatus"] = "attached" if key_va["status"].get("attached") else "detached"
            return

        if resp.status_code == 409:
            detail = resp.json().get("detail", resp.text) if resp.content else "conflict"
            self._mark_key_requests(
                vid, node, MOUNT_PHASE_FAILED, f"挂载失败：CSI 拒绝 attach（{detail}）",
            )
            key_va["status"]["attachmentStatus"] = "failed"
            self.sim.add_event("Warning", "AttachVolumeFailed",
                               f"CSI attach 冲突：{detail}", kind="MountRequest",
                               name=mr["metadata"]["name"])
            return
        if resp.status_code >= 400:
            self._set_message(mr, f"等待中：CSI attach 返回 {resp.status_code}，下轮重试")
            return

        self._mark_key_requests(
            vid, node, MOUNT_PHASE_STARTED,
            f"已开始：CSI ControllerPublish 正在将 {vid} 挂载到 {node}",
        )
        key_va["status"]["attachmentStatus"] = VA_STATE_ATTACHING
        self.sim.add_event(
            "Normal", "MountStarted",
            f"挂载申请 {mr['metadata']['name']} 已开始（{vid} -> {node}，source={spec.get('source', '?')}）",
            kind="MountRequest", name=mr["metadata"]["name"],
        )

    async def _poll_started(self, mr: dict[str, Any]) -> None:
        spec = mr["spec"]
        vid, node = spec["volumeHandle"], spec["nodeName"]
        try:
            resp = await self.csi.get(f"/csi/volumes/{vid}/attachment")
        except Exception as exc:
            mr["status"]["poll_errors"] = int(mr["status"].get("poll_errors", 0)) + 1
            self._set_message(mr, f"已开始：查询 CSI 挂载状态失败（{type(exc).__name__}），继续等待")
            return
        if resp.status_code >= 400:
            self._set_message(mr, f"已开始：CSI 状态查询返回 {resp.status_code}，继续等待")
            return
        data = resp.json()
        state = data.get("state")
        csi_node = data.get("node_id")
        key_va = self.sim.va_for_key(vid, node)

        if state == "attached" and csi_node == node:
            if key_va is not None:
                key_va["status"].update({
                    "attached": True,
                    "attachmentStatus": VA_STATE_ATTACHED,
                    "nodeName": node,
                    "attachmentMetadata": {
                        "csi.gsb.local/volumeHandle": vid,
                        "nodeID": node,
                        "driver": DRIVER,
                        "attachId": data.get("attach_id"),
                        "lastControllerPublish": now_iso(),
                    },
                })
                key_va["metadata"]["resourceVersion"] = self.sim.next_rv()
                self.sim.add_event("Normal", "AttachSucceeded",
                                   f"VolumeAttachment {key_va['metadata']['name']} 已 attached 到 {node}",
                                   kind="VolumeAttachment", name=key_va["metadata"]["name"])
            self._mark_key_requests(
                vid, node, MOUNT_PHASE_SUCCEEDED,
                f"挂载成功：CSI 已将卷发布到 {node}，kubelet 完成 NodeStage/NodePublish",
            )
            self._complete_pod_mount(mr)
            self.sim.add_event("Normal", "MountSucceeded",
                               f"挂载申请 {mr['metadata']['name']} 完成（{vid} -> {node}）",
                               kind="MountRequest", name=mr["metadata"]["name"])
            return

        if state == "attaching":
            if key_va is not None:
                key_va["status"]["attachmentStatus"] = VA_STATE_ATTACHING
            self._set_message(mr, f"已开始：CSI ControllerPublish 进行中（storage state=attaching → {node}）")
            return

        if state == "attached" and csi_node != node:
            self._mark_key_requests(
                vid, node, MOUNT_PHASE_FAILED,
                f"挂载失败：存储端将卷挂到了其他节点 {csi_node}，与申请节点 {node} 不一致",
            )
            if key_va is not None:
                key_va["status"]["attachmentStatus"] = "failed"
            return

        # detached / detaching while we expected a publish -> keep waiting briefly
        self._set_message(mr, f"已开始：CSI 当前状态 {state}，等待挂载完成")

    def _complete_pod_mount(self, mr: dict[str, Any]) -> None:
        pod_ref = mr["spec"].get("podRef")
        if not pod_ref:
            return
        pod = self.sim.pods.get((pod_ref.get("namespace", POD_NAMESPACE), pod_ref["name"]))
        if pod is None:
            return
        pod["status"]["phase"] = "Running"
        pod["status"]["message"] = ""
        pod["status"]["conditions"] = [
            {"type": "PodScheduled", "status": "True", "reason": "Scheduled",
             "message": f"Pod {pod_ref['name']} 已绑定到节点 {pod['spec']['nodeName']}",
             "lastTransitionTime": now_iso()},
            {"type": "Initialized", "status": "True"},
            {"type": "ContainersReady", "status": "True", "reason": "ContainersReady",
             "lastTransitionTime": now_iso()},
            {"type": "Ready", "status": "True", "reason": "PodReady",
             "lastTransitionTime": now_iso()},
        ]
        pod["status"]["containerStatuses"] = [
            {"name": CONTAINER_NAME, "ready": True, "restartCount": 0,
             "image": "gsb/inspection-log-shipper:1.4.0",
             "imageID": "simulator://image-id/inspection-log-shipper:1.4.0",
             "state": {"running": {"startedAt": now_iso()}}}
        ]
        pod["metadata"]["resourceVersion"] = self.sim.next_rv()
        self.sim.add_event(
            "Normal", "MountedVolume",
            f"Volume {VOLUME_MOUNT_NAME} ({VOLUME_HANDLE}) mounted to {MOUNT_PATH} on node {pod['spec']['nodeName']}",
            kind="Pod", name=pod_ref["name"], namespace=pod_ref.get("namespace", POD_NAMESPACE),
        )
        self.sim.add_event(
            "Normal", "Started",
            f"Container {CONTAINER_NAME} started",
            kind="Pod", name=pod_ref["name"], namespace=pod_ref.get("namespace", POD_NAMESPACE),
        )


# ---------------------------------------------------------------------------
# HTTP app
# ---------------------------------------------------------------------------
class MountRequestIn(BaseModel):
    volume_handle: str = VOLUME_HANDLE
    node_name: str = NODE_NEW
    reason: str = ""
    source: str = "operator-web"
    pod_ref: dict[str, str] | None = None


class SeedIn(BaseModel):
    scenario: str = "normal"


def _list(items: list[dict[str, Any]], kind: str, api_version: str) -> dict[str, Any]:
    return {"apiVersion": api_version, "kind": f"{kind}List", "items": items}


def create_app(sim: K8sSim | None = None, csi_client: httpx.AsyncClient | None = None) -> FastAPI:
    state = sim or K8sSim()
    app = FastAPI(title="GSB Kubernetes API simulator", version="1.0.0")
    app.state.sim = state

    @app.on_event("startup")
    async def _startup() -> None:
        if not state.vas:
            state.seed("normal")
        reconciler = Reconciler(state, csi_client=csi_client)
        state.reconciler = reconciler
        app.state.reconciler = reconciler
        reconciler.start()

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        reconciler = getattr(app.state, "reconciler", None)
        if reconciler is not None:
            await reconciler.stop()
            await reconciler.aclose()

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        return {
            "ok": True,
            "service": "k8s-sim",
            "time": now_iso(),
            "volumeattachments": len(state.vas),
            "mount_requests": len(state.requests),
        }

    # -- core Kubernetes-ish resources --------------------------------------
    @app.get("/api/v1/nodes")
    async def list_nodes() -> dict[str, Any]:
        return _list(list(state.nodes.values()), "Node", K8S_API)

    @app.get("/api/v1/nodes/{name}")
    async def get_node(name: str) -> dict[str, Any]:
        if name not in state.nodes:
            raise HTTPException(404, f"Node {name} not found")
        return state.nodes[name]

    @app.get("/api/v1/pods")
    async def list_pods() -> dict[str, Any]:
        return _list(list(state.pods.values()), "Pod", K8S_API)

    @app.get("/api/v1/namespaces/{namespace}/pods/{name}")
    async def get_pod(namespace: str, name: str) -> dict[str, Any]:
        pod = state.pods.get((namespace, name))
        if pod is None:
            raise HTTPException(404, f"Pod {namespace}/{name} not found")
        return pod

    @app.get("/api/v1/persistentvolumes")
    async def list_pvs() -> dict[str, Any]:
        return _list(list(state.pvs.values()), "PersistentVolume", K8S_API)

    @app.get("/api/v1/persistentvolumes/{name}")
    async def get_pv(name: str) -> dict[str, Any]:
        if name not in state.pvs:
            raise HTTPException(404, f"PV {name} not found")
        return state.pvs[name]

    @app.get("/api/v1/persistentvolumeclaims")
    async def list_pvcs() -> dict[str, Any]:
        return _list(list(state.pvcs.values()), "PersistentVolumeClaim", K8S_API)

    @app.get("/api/v1/namespaces/{namespace}/persistentvolumeclaims/{name}")
    async def get_pvc(namespace: str, name: str) -> dict[str, Any]:
        pvc = state.pvcs.get((namespace, name))
        if pvc is None:
            raise HTTPException(404, f"PVC {namespace}/{name} not found")
        return pvc

    @app.get("/apis/storage.k8s.io/v1/volumeattachments")
    async def list_vas() -> dict[str, Any]:
        return _list(list(state.vas.values()), "VolumeAttachment", STORAGE_API)

    @app.get("/apis/storage.k8s.io/v1/volumeattachments/{name}")
    async def get_va(name: str) -> dict[str, Any]:
        va = state.vas.get(name)
        if va is None:
            raise HTTPException(404, f"VolumeAttachment {name} not found")
        return va

    @app.delete("/apis/storage.k8s.io/v1/volumeattachments/{name}")
    async def delete_va(name: str, request: Request) -> dict[str, Any]:
        va = state.vas.pop(name, None)
        if va is None:
            raise HTTPException(404, f"VolumeAttachment {name} not found")
        actor = request.query_params.get("actor", "console")
        state.add_event(
            "Normal", "VolumeAttachmentDeleted",
            f"旧 VolumeAttachment {name}（UID {va['metadata'].get('uid')}，"
            f"node={va['spec'].get('nodeName')}）经排查台安全核查通过后由 {actor} 删除",
            kind="VolumeAttachment", name=name,
        )
        return {"apiVersion": STORAGE_API, "kind": "VolumeAttachment",
                "metadata": {"name": name, "uid": va["metadata"].get("uid"),
                             "deletionTimestamp": now_iso()},
                "status": {"phase": "Deleted"}}

    @app.get("/api/v1/events")
    async def list_events() -> dict[str, Any]:
        return _list(list(state.events), "Event", K8S_API)

    # -- demo MountRequest resources ----------------------------------------
    @app.get("/apis/demo.gsb.io/v1/mountrequests")
    async def list_mount_requests() -> dict[str, Any]:
        return _list(list(state.requests.values()), "MountRequest", DEMO_API)

    @app.get("/apis/demo.gsb.io/v1/mountrequests/{name}")
    async def get_mount_request(name: str) -> dict[str, Any]:
        mr = state.requests.get(name)
        if mr is None:
            raise HTTPException(404, f"MountRequest {name} not found")
        return mr

    @app.post("/apis/demo.gsb.io/v1/mountrequests", status_code=201)
    async def create_mount_request(body: MountRequestIn) -> dict[str, Any]:
        if body.volume_handle not in {v["spec"]["csi"]["volumeHandle"] for v in state.pvs.values()}:
            raise HTTPException(400, f"unknown volumeHandle {body.volume_handle}")
        name = f"mr-{new_uid('').replace('uid-', '')[:8]}"
        ts = now_iso()
        mr = {
            "apiVersion": DEMO_API,
            "kind": "MountRequest",
            "metadata": {
                "name": name, "uid": new_uid("uid-mr"),
                "resourceVersion": state.next_rv(), "creationTimestamp": ts,
                "labels": {"volume": body.volume_handle, "node": body.node_name,
                           "source": body.source[:63]},
            },
            "spec": {
                "volumeHandle": body.volume_handle,
                "pvName": PV_NAME,
                "nodeName": body.node_name,
                "reason": body.reason or "网页提交的挂载申请",
                "source": body.source,
                **({"podRef": body.pod_ref} if body.pod_ref else {}),
            },
            "status": {
                "phase": MOUNT_PHASE_WAITING,
                "message": "申请已提交，等待调和器处理（若存在冲突的旧 VolumeAttachment 则排队等待）",
                "created_at": ts, "updated_at": ts,
            },
        }
        state.requests[name] = mr
        state.add_event(
            "Normal", "MountRequestSubmitted",
            f"收到挂载申请 {name}：volume={body.volume_handle} node={body.node_name} "
            f"source={body.source}；当前状态 Waiting（等待）",
            kind="MountRequest", name=name,
        )
        return mr

    # -- admin / scenario controls ------------------------------------------
    @app.post("/admin/seed")
    async def admin_seed(body: SeedIn) -> dict[str, Any]:
        state.seed(body.scenario)
        return {"ok": True, "service": "k8s-sim", "scenario": body.scenario}

    @app.post("/admin/volumeattachments/{name}/recreate")
    async def recreate_va(name: str) -> dict[str, Any]:
        """Simulate the record being deleted and recreated (UID change)."""
        old = state.vas.pop(name, None)
        if old is None:
            raise HTTPException(404, f"VolumeAttachment {name} not found")
        new_va = copy.deepcopy(old)
        new_uid_value = new_uid("uid-va-old-recreated")
        new_va["metadata"]["uid"] = new_uid_value
        new_va["metadata"]["resourceVersion"] = state.next_rv()
        new_va["metadata"]["creationTimestamp"] = now_iso()
        new_va["metadata"]["annotations"] = {
            **new_va["metadata"].get("annotations", {}),
            "gsb.local/recreated-from-uid": old["metadata"].get("uid", ""),
        }
        state.vas[name] = new_va
        state.add_event(
            "Warning", "VolumeAttachmentRecreated",
            f"VolumeAttachment {name} 被外部流程删除并重建：UID {old['metadata'].get('uid')} "
            f"-> {new_uid_value}（核查期间记录换 UID）",
            kind="VolumeAttachment", name=name,
        )
        return new_va

    @app.post("/admin/reconcile")
    async def admin_reconcile() -> dict[str, Any]:
        reconciler = getattr(app.state, "reconciler", None) or state.reconciler
        if reconciler is None:
            raise HTTPException(503, "reconciler not started")
        await reconciler.tick()
        return {"ok": True, "requests": len(state.requests), "vas": len(state.vas)}

    @app.get("/admin/state")
    async def admin_state() -> dict[str, Any]:
        return {
            "service": "k8s-sim",
            "nodes": list(state.nodes.values()),
            "pods": list(state.pods.values()),
            "volumeattachments": list(state.vas.values()),
            "mount_requests": list(state.requests.values()),
            "events": list(state.events[-80:]),
        }

    return app


def main() -> None:
    import uvicorn

    port = int(os.environ.get("K8S_PORT", "8080"))
    uvicorn.run(create_app(), host="0.0.0.0", port=port, log_level="info")


if __name__ == "__main__":
    main()
