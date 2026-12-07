"""Pure safety decision logic for stale VolumeAttachment cleanup.

The console never deletes a record on a guess.  Every inspection collects a
cross-system evidence snapshot (Kubernetes object identity + CSI storage truth
+ in-flight mount operations) and :func:`evaluate` turns it into a verdict.

The same function is used by:
  * the staged inspection run (verdict shown in the web page),
  * the final guard inside the cleanup endpoint (TOCTOU re-validation),
  * the pytest unit tests.

Rules (from the task):
  1. CSI must explicitly confirm the volume is detached.
  2. No mount for the same volume may be in progress (Started requests or
     VolumeAttachments in attaching/detaching state).  Queued ``Waiting``
     applications are *not* in progress and do not block cleanup — the page
     must distinguish 等待 vs 已开始.
  3. The target VolumeAttachment must still exist with the same UID captured at
     the start of the check (a recreated record means the world changed and the
     operator must re-check against the new record).
  4. Storage query timeout/error is a block, never an implicit "detached".
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .model import (
    CSI_STATE_ATTACHED,
    CSI_STATE_ATTACHING,
    CSI_STATE_DETACHING,
    CSI_STATE_DETACHED,
    MOUNT_PHASE_STARTED,
    VA_STATE_ATTACHING,
    VA_STATE_DETACHING,
)

VERDICT_CLEARABLE = "clearable"
VERDICT_BLOCKED = "blocked"

# Block reason codes (stable API contract used by the frontend / self-test).
REASON_VA_MISSING = "va_missing"
REASON_STORAGE_TIMEOUT = "storage_timeout"
REASON_STORAGE_ERROR = "storage_error"
REASON_STORAGE_STILL_ATTACHED = "storage_attached"
REASON_MOUNT_IN_PROGRESS = "mount_in_progress"
REASON_UID_CHANGED = "uid_changed"

REASON_META: dict[str, dict[str, str]] = {
    REASON_VA_MISSING: {
        "title": "目标 VolumeAttachment 已不存在",
        "guidance": "记录可能已被其他流程删除。请刷新列表并重新核查当前记录，不要按旧名称清理。",
    },
    REASON_STORAGE_TIMEOUT: {
        "title": "存储端查询超时",
        "guidance": "CSI 模拟端在限定时间内没有返回卷挂载状态，无法确认卷已脱挂。"
        "请确认 CSI 服务正常、关闭超时故障注入后重新核查；记录已保留。",
    },
    REASON_STORAGE_ERROR: {
        "title": "存储端查询失败",
        "guidance": "CSI 模拟端返回错误，脱挂状态未知。请排除存储端故障后重新核查；记录已保留。",
    },
    REASON_STORAGE_STILL_ATTACHED: {
        "title": "存储端仍确认卷处于挂载状态",
        "guidance": "CSI 报告卷仍 attached（可能挂在旧节点）。必须先让存储端确认脱挂，"
        "否则删除 VolumeAttachment 可能掩盖真实挂载；记录已保留，请重查。",
    },
    REASON_MOUNT_IN_PROGRESS: {
        "title": "同一卷已有挂载正在进行",
        "guidance": "核查期间检测到同卷的挂载申请已开始（Started）或 VolumeAttachment "
        "正在 attaching/detaching。按安全规则此时不得清理；请等挂载结束后重新核查，"
        "记录已保留。",
    },
    REASON_UID_CHANGED: {
        "title": "VolumeAttachment 记录的 UID 已变化",
        "guidance": "核查过程中该记录被删除并重建（UID 与核查开始时不一致），"
        "旧证据不再适用于当前记录。请针对新 UID 的记录重新核查；本次未删除任何对象。",
    },
}

# CSI states that mean an attachment operation is actively moving.
CSI_BUSY_STATES = {CSI_STATE_ATTACHING, CSI_STATE_DETACHING}
# VA simulation states that mean an operation is in flight.
VA_BUSY_STATES = {VA_STATE_ATTACHING, VA_STATE_DETACHING}


@dataclass
class InspectionEvidence:
    """Cross-system snapshot used for one safety decision."""

    va_name: str
    va_found: bool = False
    va_uid: str | None = None
    va_resource_version: str | None = None
    va_node: str | None = None
    va_volume_handle: str | None = None

    # Identity captured at the very first read of the inspection.
    captured_uid: str | None = None
    uid_changed: bool = False

    # CSI storage truth.  csi_reachable=False with csi_error in
    # {"timeout","error"} means the storage side could not be confirmed.
    csi_reachable: bool = True
    csi_state: str | None = None
    csi_node: str | None = None
    csi_error: str | None = None  # "timeout" | "error" | None
    csi_detail: str = ""

    # Mount applications for the same volume (all nodes).
    mount_requests: list[dict[str, Any]] = field(default_factory=list)
    # VolumeAttachment objects for the same volume.
    volume_attachments: list[dict[str, Any]] = field(default_factory=list)

    def active_mount_requests(self) -> list[dict[str, Any]]:
        return [
            m
            for m in self.mount_requests
            if m.get("status", {}).get("phase") == MOUNT_PHASE_STARTED
        ]

    def waiting_mount_requests(self) -> list[dict[str, Any]]:
        return [
            m
            for m in self.mount_requests
            if m.get("status", {}).get("phase") == "Waiting"
        ]

    def busy_volume_attachments(self) -> list[dict[str, Any]]:
        busy = []
        for va in self.volume_attachments:
            state = va.get("status", {}).get("attachmentStatus")
            if state in VA_BUSY_STATES:
                busy.append(va)
            # Real-K8s style signal: status.attached is absent/false while an
            # operation is tracked by the simulator extension above.
        return busy


def evaluate(ev: InspectionEvidence) -> dict[str, Any]:
    """Return ``{verdict, reasons, checks}`` for the given evidence.

    ``checks`` is a UI-friendly ordered list of individual guard results.
    """
    reasons: list[str] = []
    checks: list[dict[str, Any]] = []

    # 1) The target record must exist.
    if not ev.va_found:
        reasons.append(REASON_VA_MISSING)
        checks.append(
            {
                "key": "va_exists",
                "label": "目标旧 VolumeAttachment 存在",
                "ok": False,
                "detail": f"{ev.va_name} 不存在",
            }
        )
    else:
        checks.append(
            {
                "key": "va_exists",
                "label": "目标旧 VolumeAttachment 存在",
                "ok": True,
                "detail": f"UID {ev.va_uid} / rv {ev.va_resource_version}",
            }
        )

    # 2) Storage side must explicitly confirm detach.
    if not ev.csi_reachable or ev.csi_error:
        code = (
            REASON_STORAGE_TIMEOUT
            if ev.csi_error == "timeout"
            else REASON_STORAGE_ERROR
        )
        reasons.append(code)
        checks.append(
            {
                "key": "csi_detached",
                "label": "存储端确认卷已脱挂",
                "ok": False,
                "unknown": True,
                "detail": ev.csi_detail or REASON_META[code]["title"],
            }
        )
    elif ev.csi_state == CSI_STATE_DETACHED:
        checks.append(
            {
                "key": "csi_detached",
                "label": "存储端确认卷已脱挂",
                "ok": True,
                "detail": "CSI 状态 detached，无节点持有该卷",
            }
        )
    else:
        reasons.append(REASON_STORAGE_STILL_ATTACHED)
        node = f"，节点 {ev.csi_node}" if ev.csi_node else ""
        checks.append(
            {
                "key": "csi_detached",
                "label": "存储端确认卷已脱挂",
                "ok": False,
                "detail": f"CSI 状态 {ev.csi_state}{node}",
            }
        )

    # 3) No mount in progress for the same volume.  Waiting queue entries are
    #    explicitly allowed (they are exactly what cleanup will unblock).
    active = ev.active_mount_requests()
    busy_vas = ev.busy_volume_attachments()
    if active or busy_vas:
        reasons.append(REASON_MOUNT_IN_PROGRESS)
        bits = []
        if active:
            bits.append(
                "挂载申请已开始: "
                + ", ".join(
                    f"{m.get('metadata', {}).get('name', m.get('metadata', {}).get('uid', '?'))}"
                    f"→{m.get('spec', {}).get('nodeName', '?')}"
                    for m in active
                )
            )
        if busy_vas:
            bits.append(
                "VA 操作中: "
                + ", ".join(
                    f"{va.get('metadata', {}).get('name', '?')}="
                    f"{va.get('status', {}).get('attachmentStatus')}"
                    for va in busy_vas
                )
            )
        checks.append(
            {
                "key": "no_mount_in_progress",
                "label": "同卷没有正在进行的挂载",
                "ok": False,
                "detail": "；".join(bits),
            }
        )
    else:
        waiting = ev.waiting_mount_requests()
        detail = "无 Started 挂载、无 attaching/detaching 的 VA"
        if waiting:
            detail += f"；{len(waiting)} 个申请处于等待中（不阻塞清理，清理后将继续）"
        checks.append(
            {
                "key": "no_mount_in_progress",
                "label": "同卷没有正在进行的挂载",
                "ok": True,
                "detail": detail,
            }
        )

    # 4) Record identity must not have changed during the check.
    if ev.va_found and ev.captured_uid and ev.uid_changed:
        reasons.append(REASON_UID_CHANGED)
        checks.append(
            {
                "key": "uid_stable",
                "label": "核查期间记录 UID 未变化",
                "ok": False,
                "detail": f"开始时 UID {ev.captured_uid}，当前 UID {ev.va_uid}",
            }
        )
    elif ev.va_found:
        checks.append(
            {
                "key": "uid_stable",
                "label": "核查期间记录 UID 未变化",
                "ok": True,
                "detail": f"UID 保持 {ev.va_uid}",
            }
        )

    return {
        "verdict": VERDICT_CLEARABLE if not reasons else VERDICT_BLOCKED,
        "reasons": reasons,
        "reason_meta": [REASON_META[r] for r in reasons],
        "checks": checks,
        "counts": {
            "active_mounts": len(active),
            "waiting_mounts": len(ev.waiting_mount_requests()),
            "busy_volume_attachments": len(busy_vas),
        },
    }
