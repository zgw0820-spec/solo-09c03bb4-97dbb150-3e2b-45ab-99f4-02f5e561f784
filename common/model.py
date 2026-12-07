"""Canonical names, states and label maps for the simulated incident.

Both simulator services and the FastAPI console import these constants so the
seeded scenario stays consistent across processes.
"""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime, timezone

# --- CSI / storage identity -------------------------------------------------
DRIVER = "csi.gsb.local"
VOLUME_HANDLE = "vol-inspection-logs-01"
VOLUME_CAPACITY = "20Gi"

# --- Kubernetes workload / storage objects ----------------------------------
PV_NAME = "pv-inspection-logs"
PVC_NAMESPACE = "ops"
PVC_NAME = "pvc-inspection-logs"
POD_NAMESPACE = "ops"
POD_NAME = "inspection-log"
CONTAINER_NAME = "log-shipper"
MOUNT_PATH = "/var/log/inspection"
VOLUME_MOUNT_NAME = "logs"

# --- Nodes ------------------------------------------------------------------
NODE_OLD = "node-old-zone-a"   # Pod originally ran here; drained/decommissioned
NODE_NEW = "node-new-zone-b"   # Pod rescheduled here; stuck mounting

# --- VolumeAttachment naming (mirrors external-attacher's csi-<sha256>) ----
def volume_attachment_name(driver: str, volume_handle: str, node_name: str) -> str:
    digest = hashlib.sha256(f"{driver}|{volume_handle}|{node_name}".encode()).hexdigest()
    return f"csi-{digest[:32]}"


VA_OLD_NAME = volume_attachment_name(DRIVER, VOLUME_HANDLE, NODE_OLD)
VA_NEW_NAME = volume_attachment_name(DRIVER, VOLUME_HANDLE, NODE_NEW)

# Stable UIDs / resource versions for the seeded stale record.
VA_OLD_UID = "uid-va-old-0001-aaaa"
VA_OLD_RV = "100"
POD_UID = "uid-pod-inspection-0001"
SEED_MR_UID = "uid-mr-pod-retry-0001"

# --- MountRequest phases (the "挂载申请" lifecycle) -------------------------
MOUNT_PHASE_WAITING = "Waiting"    # 申请已提交，排队等待前置条件（旧 VA 未清等）
MOUNT_PHASE_STARTED = "Started"    # 调和器已开始：正在调用 CSI 挂载
MOUNT_PHASE_SUCCEEDED = "Succeeded"
MOUNT_PHASE_FAILED = "Failed"

MOUNT_PHASE_LABELS = {
    MOUNT_PHASE_WAITING: "等待中",
    MOUNT_PHASE_STARTED: "已开始挂载",
    MOUNT_PHASE_SUCCEEDED: "挂载成功",
    MOUNT_PHASE_FAILED: "挂载失败",
}

# --- VolumeAttachment simulation extension status.attachmentStatus ----------
# (Real K8s only exposes status.attached; the simulator adds this finer state so
#  the console can observe an attach/detach operation in flight.)
VA_STATE_ATTACHED = "attached"
VA_STATE_ATTACHING = "attaching"
VA_STATE_DETACHING = "detaching"
VA_STATE_DETACHED = "detached"
VA_STATE_FAILED = "failed"

VA_STATE_LABELS = {
    VA_STATE_ATTACHED: "已绑定 attached",
    VA_STATE_ATTACHING: "挂载中 attaching",
    VA_STATE_DETACHING: "脱挂中 detaching",
    VA_STATE_DETACHED: "已脱挂 detached",
    VA_STATE_FAILED: "挂载失败 failed",
}

# --- CSI storage-side states ------------------------------------------------
CSI_STATE_DETACHED = "detached"
CSI_STATE_ATTACHING = "attaching"
CSI_STATE_ATTACHED = "attached"
CSI_STATE_DETACHING = "detaching"

CSI_STATE_LABELS = {
    CSI_STATE_DETACHED: "卷已脱挂（可清理）",
    CSI_STATE_ATTACHING: "存储端挂载中",
    CSI_STATE_ATTACHED: "卷仍挂载在节点",
    CSI_STATE_DETACHING: "存储端脱挂中",
}

# --- Scenario ids ------------------------------------------------------------
SCENARIO_NORMAL = "normal"
SCENARIO_RACE = "race"
SCENARIO_UID = "uid"
SCENARIO_TIMEOUT = "timeout"

SCENARIO_IDS = (SCENARIO_NORMAL, SCENARIO_RACE, SCENARIO_UID, SCENARIO_TIMEOUT)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_uid(prefix: str = "uid") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def short_id(value: str | None, keep: int = 10) -> str:
    if not value:
        return "-"
    return value if len(value) <= keep + 2 else f"{value[:keep]}…"
