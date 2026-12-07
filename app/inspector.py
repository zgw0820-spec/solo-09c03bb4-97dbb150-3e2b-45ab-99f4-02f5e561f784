"""Staged inspection sessions and the final cleanup guard.

An inspection is a server-side async workflow (so the page can show each check
as it runs and the race scenario can inject a change *during* the check):

  1. read the target VolumeAttachment and capture its UID/resourceVersion
  2. ask CSI for the storage-side attachment truth (bounded timeout)
  3. collect same-volume MountRequests and VolumeAttachments
  4. a short concurrent-change verification window (the demo race fires here)
  5. re-read identity + storage + in-flight operations and decide via
     :func:`common.safety.evaluate`

Cleanup re-runs the same evidence collection live and additionally compares the
current UID with the UID captured by the inspection (TOCTOU guard).
"""

from __future__ import annotations

import asyncio
from typing import Any
from urllib.parse import quote

from common.model import VOLUME_HANDLE, VA_OLD_NAME, now_iso, new_uid
from common.safety import InspectionEvidence, evaluate

from .clients import Upstreams
from .config import Settings


async def _json(resp: Any) -> dict[str, Any] | None:
    try:
        return resp.json()
    except Exception:
        return None


async def fetch_va(up: Upstreams, va_name: str) -> dict[str, Any] | None:
    resp = await up.k8s_get(f"/apis/storage.k8s.io/v1/volumeattachments/{quote(va_name)}")
    if resp.status_code == 200:
        return await _json(resp)
    return None


async def fetch_vas_for_volume(up: Upstreams, volume_handle: str) -> list[dict[str, Any]]:
    resp = await up.k8s_get("/apis/storage.k8s.io/v1/volumeattachments")
    if resp.status_code != 200:
        return []
    items = (await _json(resp)).get("items", [])
    return [
        va for va in items
        if va.get("spec", {}).get("source", {}).get("csi", {}).get("volumeHandle") == volume_handle
    ]


async def fetch_mount_requests_for_volume(
    up: Upstreams, volume_handle: str
) -> list[dict[str, Any]]:
    resp = await up.k8s_get("/apis/demo.gsb.io/v1/mountrequests")
    if resp.status_code != 200:
        return []
    items = (await _json(resp)).get("items", [])
    return [m for m in items if m.get("spec", {}).get("volumeHandle") == volume_handle]


def build_evidence(
    *,
    va_name: str,
    va: dict[str, Any] | None,
    csi_data: dict[str, Any] | None,
    csi_error: str | None,
    csi_detail: str,
    mount_requests: list[dict[str, Any]],
    vas: list[dict[str, Any]],
    captured_uid: str | None = None,
) -> InspectionEvidence:
    va_uid = (va or {}).get("metadata", {}).get("uid")
    uid_changed = bool(captured_uid and va_uid and captured_uid != va_uid)
    return InspectionEvidence(
        va_name=va_name,
        va_found=va is not None,
        va_uid=va_uid,
        va_resource_version=(va or {}).get("metadata", {}).get("resourceVersion"),
        va_node=(va or {}).get("spec", {}).get("nodeName"),
        va_volume_handle=(va or {}).get("spec", {}).get("source", {})
        .get("csi", {}).get("volumeHandle"),
        captured_uid=captured_uid or va_uid,
        uid_changed=uid_changed,
        csi_reachable=csi_error is None and csi_data is not None,
        csi_state=(csi_data or {}).get("state"),
        csi_node=(csi_data or {}).get("node_id"),
        csi_error=csi_error,
        csi_detail=csi_detail,
        mount_requests=mount_requests,
        volume_attachments=vas,
    )


async def collect_live_guard(
    up: Upstreams, va_name: str, *, expected_uid: str | None = None
) -> tuple[dict[str, Any], InspectionEvidence]:
    """Fresh full evidence + verdict, used both by the final inspection step
    and by the cleanup endpoint."""
    va = await fetch_va(up, va_name)
    csi_data, csi_error, csi_detail = await up.csi_get_attachment(VOLUME_HANDLE)
    mrs = await fetch_mount_requests_for_volume(up, VOLUME_HANDLE)
    vas = await fetch_vas_for_volume(up, VOLUME_HANDLE)
    captured = expected_uid or (va or {}).get("metadata", {}).get("uid")
    ev = build_evidence(
        va_name=va_name, va=va, csi_data=csi_data, csi_error=csi_error,
        csi_detail=csi_detail, mount_requests=mrs, vas=vas, captured_uid=captured,
    )
    report = evaluate(ev)
    return report, ev


class InspectionRunner:
    def __init__(self, up: Upstreams, settings: Settings) -> None:
        self.up = up
        self.settings = settings
        self._inspections: dict[str, dict[str, Any]] = {}
        self._tasks: set[asyncio.Task] = set()

    def create(self, va_name: str | None = None) -> dict[str, Any]:
        iid = f"insp-{new_uid('').replace('uid-', '')[:10]}"
        insp: dict[str, Any] = {
            "id": iid,
            "va_name": va_name or VA_OLD_NAME,
            "status": "running",
            "created_at": now_iso(),
            "finished_at": None,
            "steps": [],
            "verdict": None,
            "reasons": [],
            "report": None,
            "captured_uid": None,
            "error": None,
        }
        self._inspections[iid] = insp
        task = asyncio.create_task(self._run(iid))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return insp

    def get(self, iid: str) -> dict[str, Any] | None:
        return self._inspections.get(iid)

    def recent(self, limit: int = 8) -> list[dict[str, Any]]:
        items = list(self._inspections.values())
        return list(reversed(items[-limit:]))

    def latest(self) -> dict[str, Any] | None:
        items = list(self._inspections.values())
        return items[-1] if items else None

    def clear(self) -> None:
        for task in list(self._tasks):
            task.cancel()
        self._inspections.clear()

    # -- step helpers --------------------------------------------------------
    def _step(
        self, insp: dict[str, Any], key: str, title: str,
        status: str = "running", detail: str = "",
    ) -> dict[str, Any]:
        step = {"key": key, "title": title, "status": status,
                "detail": detail, "ts": now_iso()}
        existing = next((s for s in insp["steps"] if s["key"] == key), None)
        if existing:
            existing.update(step)
            return existing
        insp["steps"].append(step)
        return step

    def _finish_blocked(
        self, insp: dict[str, Any], report: dict[str, Any], *, step_key: str
    ) -> None:
        insp["report"] = report
        insp["verdict"] = report["verdict"]
        insp["reasons"] = report["reasons"]
        self._step(
            insp, step_key, "安全判定",
            "block" if report["verdict"] == "blocked" else "ok",
            "；".join(report["reason_meta"][i]["title"] for i in range(len(report["reasons"])))
            if report["reasons"] else "全部前置条件满足，可清理",
        )
        insp["status"] = "completed"
        insp["finished_at"] = now_iso()

    async def _run(self, iid: str) -> None:
        insp = self._inspections[iid]
        va_name = insp["va_name"]
        try:
            # 1) Identity capture ------------------------------------------------
            self._step(insp, "load_va", "读取目标 VolumeAttachment 并记录 UID")
            va = await fetch_va(self.up, va_name)
            if va is None:
                self._step(insp, "load_va", "读取目标 VolumeAttachment 并记录 UID",
                           "block", f"{va_name} 不存在（可能已被删除）")
                report, _ = await collect_live_guard(self.up, va_name)
                self._finish_blocked(insp, report, step_key="evaluate")
                return
            captured_uid = va["metadata"]["uid"]
            insp["captured_uid"] = captured_uid
            self._step(
                insp, "load_va", "读取目标 VolumeAttachment 并记录 UID", "ok",
                f"name={va_name}；UID={captured_uid}；rv={va['metadata'].get('resourceVersion')}；"
                f"node={va['spec'].get('nodeName')}",
            )

            # 2) Storage confirmation (bounded) ----------------------------------
            self._step(insp, "query_csi", "向 CSI 存储端核查卷挂载状态（超时受限）")
            csi_data, csi_error, csi_detail = await self.up.csi_get_attachment(VOLUME_HANDLE)
            if csi_error == "timeout":
                self._step(insp, "query_csi", "向 CSI 存储端核查卷挂载状态（超时受限）",
                           "block", csi_detail)
                ev = build_evidence(
                    va_name=va_name, va=va, csi_data=None, csi_error="timeout",
                    csi_detail=csi_detail, mount_requests=[], vas=[],
                    captured_uid=captured_uid,
                )
                self._finish_blocked(insp, evaluate(ev), step_key="evaluate")
                return
            if csi_error:
                self._step(insp, "query_csi", "向 CSI 存储端核查卷挂载状态（超时受限）",
                           "block", csi_detail)
                ev = build_evidence(
                    va_name=va_name, va=va, csi_data=None, csi_error="error",
                    csi_detail=csi_detail, mount_requests=[], vas=[],
                    captured_uid=captured_uid,
                )
                self._finish_blocked(insp, evaluate(ev), step_key="evaluate")
                return
            csi_state = (csi_data or {}).get("state")
            self._step(
                insp, "query_csi", "向 CSI 存储端核查卷挂载状态（超时受限）",
                "ok" if csi_state == "detached" else "warn",
                f"CSI state={csi_state}；node={ (csi_data or {}).get('node_id') or '无'}；"
                f"attach_id={ (csi_data or {}).get('attach_id') or '无'}",
            )

            # 3) In-flight mount inventory ---------------------------------------
            self._step(insp, "check_mounts", "盘点同卷挂载申请与 VA 操作状态")
            mrs = await fetch_mount_requests_for_volume(self.up, VOLUME_HANDLE)
            vas = await fetch_vas_for_volume(self.up, VOLUME_HANDLE)
            active = [m for m in mrs if m.get("status", {}).get("phase") == "Started"]
            waiting = [m for m in mrs if m.get("status", {}).get("phase") == "Waiting"]
            busy_vas = [
                v for v in vas
                if v.get("status", {}).get("attachmentStatus") in ("attaching", "detaching")
            ]
            self._step(
                insp, "check_mounts", "盘点同卷挂载申请与 VA 操作状态",
                "ok" if not active and not busy_vas else "warn",
                f"Started 申请 {len(active)} 个；Waiting 申请 {len(waiting)} 个（排队不阻塞）；"
                f"attaching/detaching 的 VA {len(busy_vas)} 个；同卷 VA 共 {len(vas)} 条",
            )

            # 4) Concurrent-change verification window --------------------------
            self._step(insp, "window", "并发复核窗口：观察核查期间是否发生重挂/记录重建")
            remaining = self.settings.inspect_window_s
            while remaining > 0.001:
                chunk = min(0.2, remaining)
                await asyncio.sleep(chunk)
                remaining -= chunk
                self._step(
                    insp, "window", "并发复核窗口：观察核查期间是否发生重挂/记录重建",
                    "running", f"复核窗口剩余 {max(remaining, 0):.1f}s …（期间仍可提交挂载申请）",
                )
            self._step(insp, "window", "并发复核窗口：观察核查期间是否发生重挂/记录重建",
                       "ok", "窗口结束，执行终态复核")

            # 5) Final re-check + decision ---------------------------------------
            self._step(insp, "final_recheck", "终态复核：重取 UID / CSI / 挂载状态并判定")
            report, _ev = await collect_live_guard(
                self.up, va_name, expected_uid=captured_uid
            )
            if report["verdict"] == "clearable":
                self._step(insp, "final_recheck", "终态复核：重取 UID / CSI / 挂载状态并判定",
                           "ok", "三项安全条件全部满足，可执行清理")
            else:
                self._step(
                    insp, "final_recheck", "终态复核：重取 UID / CSI / 挂载状态并判定",
                    "block", "拦截原因：" + "、".join(
                        report["reason_meta"][i]["title"]
                        for i, _r in enumerate(report["reasons"])
                    ),
                )
            self._finish_blocked(insp, report, step_key="evaluate")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - surface any failure in the UI
            insp["status"] = "error"
            insp["error"] = f"{type(exc).__name__}: {exc}"
            insp["finished_at"] = now_iso()
            self._step(insp, "fatal", "核查流程异常", "block", insp["error"])
