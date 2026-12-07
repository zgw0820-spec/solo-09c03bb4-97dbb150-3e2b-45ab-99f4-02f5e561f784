"""FastAPI application: the VolumeAttachment cleanup troubleshooting console.

Run locally (dev):
    python -m app.main                # web on :8000, expects sims on :8080/:8081
Or via Docker Compose (see docker-compose.yml).
"""

from __future__ import annotations

import contextlib
from pathlib import Path
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

from common.model import (
    CSI_STATE_LABELS,
    MOUNT_PHASE_LABELS,
    NODE_NEW,
    POD_NAME,
    POD_NAMESPACE,
    SCENARIO_IDS,
    VA_OLD_NAME,
    VA_STATE_LABELS,
    VOLUME_HANDLE,
    now_iso,
)
from common.safety import REASON_META

from .clients import Upstreams
from .config import DEFAULT_SETTINGS, Settings
from .inspector import InspectionRunner, collect_live_guard
from .scenarios import SCENARIOS, ScenarioManager

BASE_DIR = Path(__file__).resolve().parent


class MountIn(BaseModel):
    volume_handle: str = VOLUME_HANDLE
    node_name: str = NODE_NEW
    reason: str = ""
    source: str = "operator-web"


class CsiFaultIn(BaseModel):
    mode: str = "none"
    query_delay_s: float | None = Field(default=None, ge=0, le=30)
    op_delay_s: float | None = Field(default=None, ge=0, le=30)


class RecreateVaIn(BaseModel):
    va_name: str = VA_OLD_NAME


class InspectionIn(BaseModel):
    va_name: str | None = None


def create_app(
    settings: Settings | None = None,
    upstreams: Upstreams | None = None,
) -> FastAPI:
    settings = settings or DEFAULT_SETTINGS
    up = upstreams or Upstreams(settings)

    app = FastAPI(title="GSB 巡检日志 VolumeAttachment 排查台", version="1.0.0")
    app.state.settings = settings
    app.state.up = up

    runner = InspectionRunner(up, settings)
    scenario_mgr = ScenarioManager(up, settings)
    app.state.runner = runner
    app.state.scenarios = scenario_mgr
    app.state.audit: list[dict[str, Any]] = []

    app.mount(
        "/static",
        StaticFiles(directory=str(BASE_DIR / "static")),
        name="static",
    )
    templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        runner.clear()
        await up.aclose()

    # ------------------------------------------------------------------ health
    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        upstream = await up.health()
        return {
            "ok": all(upstream.values()),
            "service": "web",
            "time": now_iso(),
            "upstreams": upstream,
        }

    # --------------------------------------------------------------------- UI
    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request) -> HTMLResponse:
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "request": request,
                "scenarios": scenario_mgr.catalog(),
                "poll_interval_ms": settings.poll_interval_ms,
                "default_va": VA_OLD_NAME,
                "volume_handle": VOLUME_HANDLE,
            },
        )

    # ------------------------------------------------------------------ config
    @app.get("/api/config")
    async def api_config() -> dict[str, Any]:
        return {
            "volume_handle": VOLUME_HANDLE,
            "default_va": VA_OLD_NAME,
            "node_new": NODE_NEW,
            "pod": f"{POD_NAMESPACE}/{POD_NAME}",
            "poll_interval_ms": settings.poll_interval_ms,
            "csi_query_timeout_s": settings.csi_query_timeout,
            "inspect_window_s": settings.inspect_window_s,
            "scenarios": scenario_mgr.catalog(),
            "scenario_ids": list(SCENARIO_IDS),
            "phase_labels": MOUNT_PHASE_LABELS,
            "va_state_labels": VA_STATE_LABELS,
            "csi_state_labels": CSI_STATE_LABELS,
            "reason_meta": REASON_META,
        }

    # ------------------------------------------------------------------ state
    async def _get_json(path: str) -> tuple[dict[str, Any] | None, str | None]:
        try:
            resp = await up.k8s_get(path)
        except httpx.HTTPError as exc:
            return None, f"k8s-sim 连接失败：{type(exc).__name__}"
        if resp.status_code != 200:
            return None, f"k8s-sim HTTP {resp.status_code}"
        with contextlib.suppress(Exception):
            return resp.json(), None
        return None, "k8s-sim 响应解析失败"

    async def build_state() -> dict[str, Any]:
        errors: dict[str, str] = {}
        state: dict[str, Any] = {
            "server_time": now_iso(),
            "current_scenario": scenario_mgr.current,
            "errors": errors,
        }

        nodes_doc, err = await _get_json("/api/v1/nodes")
        if err:
            errors["k8s_nodes"] = err
            state["nodes"] = []
        else:
            state["nodes"] = nodes_doc.get("items", [])

        pod_doc, err = await _get_json(
            f"/api/v1/namespaces/{POD_NAMESPACE}/pods/{POD_NAME}"
        )
        if err:
            errors["k8s_pod"] = err
            state["pod"] = None
        else:
            state["pod"] = pod_doc

        pv_doc, err = await _get_json(f"/api/v1/persistentvolumes")
        state["pvs"] = pv_doc.get("items", []) if pv_doc else []
        pvc_doc, err = await _get_json("/api/v1/persistentvolumeclaims")
        state["pvcs"] = pvc_doc.get("items", []) if pvc_doc else []

        va_doc, err = await _get_json(
            "/apis/storage.k8s.io/v1/volumeattachments"
        )
        if err:
            errors["k8s_vas"] = err
            state["volume_attachments"] = []
        else:
            state["volume_attachments"] = va_doc.get("items", [])

        mr_doc, err = await _get_json(
            "/apis/demo.gsb.io/v1/mountrequests"
        )
        if err:
            errors["k8s_mounts"] = err
            state["mount_requests"] = []
        else:
            state["mount_requests"] = mr_doc.get("items", [])

        ev_doc, err = await _get_json("/api/v1/events")
        if err:
            errors["k8s_events"] = err
            state["events"] = []
        else:
            state["events"] = list(reversed(ev_doc.get("items", [])[-40:]))

        csi_data, csi_error, csi_detail = await up.csi_get_attachment(VOLUME_HANDLE)
        state["csi"] = {
            "volume": csi_data,
            "error": csi_error,
            "detail": csi_detail,
            "fault": None,
        }
        if csi_error:
            errors["csi"] = csi_detail
        try:
            fault_resp = await up.csi.get("/admin/faults", timeout=2.0)
            if fault_resp.status_code == 200:
                state["csi"]["fault"] = fault_resp.json().get("fault")
        except httpx.HTTPError:
            pass

        state["inspection"] = runner.latest()
        state["inspections"] = runner.recent(8)
        state["audit"] = list(reversed(app.state.audit[-20:]))
        state["upstreams"] = await up.health()
        return state

    @app.get("/api/state")
    async def api_state() -> dict[str, Any]:
        return await build_state()

    # ------------------------------------------------------------- scenarios
    @app.post("/api/scenarios/{scenario_id}/reset")
    async def reset_scenario(scenario_id: str) -> JSONResponse:
        if scenario_id not in SCENARIOS:
            return JSONResponse(
                status_code=404,
                content={"ok": False, "error": f"unknown scenario {scenario_id}",
                         "available": list(SCENARIOS)},
            )
        runner.clear()
        app.state.audit.clear()
        try:
            definition = await scenario_mgr.reset(scenario_id)
        except Exception as exc:  # noqa: BLE001
            return JSONResponse(
                status_code=502,
                content={"ok": False, "error": f"场景重置失败：{type(exc).__name__}: {exc}"},
            )
        state = await build_state()
        state["reset"] = {"ok": True, "scenario": definition.id, "title": definition.title}
        return JSONResponse(content=state)

    @app.get("/api/scenarios")
    async def list_scenarios() -> dict[str, Any]:
        return {"scenarios": scenario_mgr.catalog(), "current": scenario_mgr.current}

    # ------------------------------------------------------------ mount apply
    @app.post("/api/mounts")
    async def submit_mount(body: MountIn) -> JSONResponse:
        payload = body.model_dump()
        try:
            resp = await up.k8s_post(
                "/apis/demo.gsb.io/v1/mountrequests", json=payload
            )
        except httpx.HTTPError as exc:
            return JSONResponse(
                status_code=502,
                content={"ok": False, "error": f"k8s-sim 不可达：{type(exc).__name__}: {exc}"},
            )
        if resp.status_code >= 400:
            with contextlib.suppress(Exception):
                return JSONResponse(status_code=resp.status_code, content=resp.json())
            return JSONResponse(status_code=502, content={"ok": False, "error": resp.text[:300]})
        mr = resp.json()
        app.state.audit.append({
            "ts": now_iso(), "action": "mount_submitted",
            "detail": f"提交挂载申请 {mr['metadata']['name']} → {body.node_name}（{body.source}）",
        })
        return JSONResponse(status_code=201, content={"ok": True, "mount_request": mr})

    # -------------------------------------------------------------- CSI fault
    @app.post("/api/faults/csi")
    async def set_csi_fault(body: CsiFaultIn) -> JSONResponse:
        try:
            resp = await up.csi.post("/admin/faults", json=body.model_dump(exclude_none=True))
        except httpx.HTTPError as exc:
            return JSONResponse(
                status_code=502,
                content={"ok": False, "error": f"csi-sim 不可达：{type(exc).__name__}: {exc}"},
            )
        if resp.status_code >= 400:
            return JSONResponse(status_code=resp.status_code, content={"ok": False, "error": resp.text[:300]})
        app.state.audit.append({
            "ts": now_iso(), "action": "csi_fault",
            "detail": f"CSI 故障注入更新：mode={body.mode}",
        })
        return JSONResponse(content={"ok": True, "fault": resp.json().get("fault")})

    @app.post("/api/admin/recreate-va")
    async def recreate_va(body: RecreateVaIn) -> JSONResponse:
        resp = await up.k8s_post(
            f"/admin/volumeattachments/{quote(body.va_name)}/recreate"
        )
        if resp.status_code >= 400:
            return JSONResponse(status_code=resp.status_code,
                                content={"ok": False, "error": resp.text[:300]})
        va = resp.json()
        app.state.audit.append({
            "ts": now_iso(), "action": "va_recreated",
            "detail": f"手动注入 UID 变更：{body.va_name} → UID {va['metadata']['uid']}",
        })
        return JSONResponse(content={"ok": True, "volume_attachment": va})

    # ------------------------------------------------------------ inspection
    @app.post("/api/inspections")
    async def create_inspection(body: InspectionIn) -> JSONResponse:
        va_name = body.va_name or VA_OLD_NAME
        insp = runner.create(va_name)
        scenario_mgr.arm_for_inspection(insp["id"], va_name)
        return JSONResponse(status_code=201, content={"ok": True, "inspection": insp})

    @app.get("/api/inspections/{iid}")
    async def get_inspection(iid: str) -> JSONResponse:
        insp = runner.get(iid)
        if insp is None:
            return JSONResponse(status_code=404, content={"ok": False, "error": "inspection not found"})
        return JSONResponse(content={"ok": True, "inspection": insp})

    @app.get("/api/inspections")
    async def list_inspections() -> dict[str, Any]:
        return {"inspections": runner.recent(20)}

    @app.post("/api/inspections/{iid}/cleanup")
    async def cleanup_inspection(iid: str) -> JSONResponse:
        insp = runner.get(iid)
        if insp is None:
            return JSONResponse(status_code=404, content={"ok": False, "error": "inspection not found"})
        if insp["status"] == "running":
            return JSONResponse(
                status_code=409,
                content={"ok": False, "code": "inspection_running",
                         "error": "核查仍在进行，请等待判定完成后再清理"},
            )
        if insp["verdict"] != "clearable":
            return JSONResponse(
                status_code=409,
                content={
                    "ok": False,
                    "code": "inspection_not_clearable",
                    "kept_record": insp["va_name"],
                    "reasons": insp["reasons"],
                    "report": insp.get("report"),
                    "message": "核查未通过安全条件，旧记录已保留，请按提示重新核查。",
                },
            )

        # Final live TOCTOU guard against the UID captured by this inspection.
        report, _ev = await collect_live_guard(
            up, insp["va_name"], expected_uid=insp.get("captured_uid")
        )
        if report["verdict"] != "clearable":
            app.state.audit.append({
                "ts": now_iso(), "action": "cleanup_blocked",
                "detail": f"清理 {insp['va_name']} 被终态守卫拦截：{report['reasons']}",
            })
            return JSONResponse(
                status_code=409,
                content={
                    "ok": False,
                    "code": "guard_recheck_failed",
                    "kept_record": insp["va_name"],
                    "reasons": report["reasons"],
                    "report": report,
                    "message": "核查后状态发生变化，清理被安全守卫拦截，记录已保留，请重新核查。",
                },
            )

        # All guards pass: delete the stale VolumeAttachment via k8s-sim.
        try:
            resp = await up.k8s_delete(
                f"/apis/storage.k8s.io/v1/volumeattachments/{quote(insp['va_name'])}"
                "?actor=web-console-safe-cleanup"
            )
        except httpx.HTTPError as exc:
            return JSONResponse(
                status_code=502,
                content={"ok": False, "code": "k8s_unreachable",
                         "error": f"删除请求失败：{type(exc).__name__}: {exc}"},
            )

        if resp.status_code == 404:
            app.state.audit.append({
                "ts": now_iso(), "action": "cleanup_already_absent",
                "detail": f"{insp['va_name']} 在清理前已不存在",
            })
            return JSONResponse(content={
                "ok": True, "code": "already_absent",
                "deleted": {"name": insp["va_name"]},
                "guard": report,
                "message": "记录已不存在（可能已被其他流程清理）；等待挂载重试结果。",
            })
        if resp.status_code >= 400:
            return JSONResponse(
                status_code=502,
                content={"ok": False, "code": "delete_failed", "error": resp.text[:400]},
            )

        deleted = resp.json()
        app.state.audit.append({
            "ts": now_iso(), "action": "va_deleted",
            "detail": f"已安全删除旧 VolumeAttachment {insp['va_name']}（UID {insp.get('captured_uid')}）；"
                      f"等待 k8s 调和器放行 Waiting 挂载申请",
        })
        return JSONResponse(content={
            "ok": True,
            "code": "deleted",
            "deleted": deleted,
            "guard": report,
            "message": "旧 VolumeAttachment 已删除。调和器将继续处理等待中的挂载申请，"
                       "请在下方 Pod 卡片查看重试挂载结果。",
        })

    return app


app = create_app()


def main() -> None:
    import uvicorn

    port = int(DEFAULT_SETTINGS.web_port)
    uvicorn.run("app.main:app", host="0.0.0.0", port=port, log_level="info")


if __name__ == "__main__":
    main()
