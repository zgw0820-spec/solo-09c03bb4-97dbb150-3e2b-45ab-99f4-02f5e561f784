"""CSI storage simulator (FastAPI, JSON over HTTP).

This stands in for the CSI driver + storage backend used by the demo.  It models
the one fact the cleanup decision depends on: **where the volume is attached at
the storage side right now**, plus asynchronous attach/detach operations and
injectable faults (query timeout / error / latency).

The HTTP routes mirror the CSI controller RPCs conceptually:

    GET  /csi/volumes/{id}/attachment   -> ControllerGetVolume-ish truth
    POST /csi/volumes/{id}/attach       -> ControllerPublishVolume (async)
    POST /csi/volumes/{id}/detach       -> ControllerUnpublishVolume (async)
    POST /admin/seed                    -> (re)seed a demo scenario
    POST /admin/faults                  -> fault injection
    GET  /admin/state                   -> full simulator state

Run:  python -m sim.csi_sim   (CSI_PORT env, default 8081)
"""

from __future__ import annotations

import asyncio
import os
import contextlib
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from common.model import (
    CSI_STATE_ATTACHED,
    CSI_STATE_ATTACHING,
    CSI_STATE_DETACHED,
    CSI_STATE_DETACHING,
    DRIVER,
    SCENARIO_RACE,
    SCENARIO_TIMEOUT,
    VOLUME_HANDLE,
    now_iso,
    new_uid,
)

FAULT_NONE = "none"
FAULT_TIMEOUT = "timeout"
FAULT_ERROR = "error"
FAULT_MODES = (FAULT_NONE, FAULT_TIMEOUT, FAULT_ERROR)

# Attach operation duration per scenario (seconds).  The race scenario keeps
# the remount in `attaching` long enough for the inspection window to observe it.
OP_DELAY_BY_SCENARIO = {
    "normal": 1.4,
    SCENARIO_RACE: 2.6,
    "uid": 1.2,
    SCENARIO_TIMEOUT: 1.2,
}


class FaultConfig(BaseModel):
    mode: str = FAULT_NONE
    query_delay_s: float = Field(default=6.0, ge=0, le=30)
    op_delay_s: float | None = Field(default=None, ge=0, le=30)


class AttachRequest(BaseModel):
    node_id: str
    operation: str | None = None


class SeedRequest(BaseModel):
    scenario: str = "normal"


class CSISim:
    """In-memory storage backend truth."""

    def __init__(self) -> None:
        self.volumes: dict[str, dict[str, Any]] = {}
        self.events: list[dict[str, Any]] = []
        self.fault: dict[str, Any] = {
            "mode": FAULT_NONE,
            "query_delay_s": 6.0,
            "op_delay_s": OP_DELAY_BY_SCENARIO["normal"],
        }
        self._tasks: set[asyncio.Task] = set()

    # -- helpers -------------------------------------------------------------
    def log(self, kind: str, message: str, **extra: Any) -> None:
        entry = {"ts": now_iso(), "kind": kind, "message": message, **extra}
        self.events.append(entry)
        self.events = self.events[-200:]

    def seed(self, scenario: str = "normal") -> None:
        op_delay = OP_DELAY_BY_SCENARIO.get(scenario, OP_DELAY_BY_SCENARIO["normal"])
        self.volumes.clear()
        self.events.clear()
        self.fault = {
            "mode": FAULT_TIMEOUT if scenario == SCENARIO_TIMEOUT else FAULT_NONE,
            "query_delay_s": 6.0,
            "op_delay_s": op_delay,
        }
        self.volumes[VOLUME_HANDLE] = {
            "volume_handle": VOLUME_HANDLE,
            "driver": DRIVER,
            "state": CSI_STATE_DETACHED,
            "node_id": None,
            "attach_id": None,
            "capacity": "20Gi",
            "created_at": now_iso(),
            "updated_at": now_iso(),
            "history": [
                {
                    "ts": now_iso(),
                    "event": "seed",
                    "message": f"场景 {scenario}：卷在存储端处于 detached（旧节点已移除/脱挂）",
                }
            ],
        }
        self.log(
            "seed",
            f"CSI 模拟端已按场景 {scenario} 重置：{VOLUME_HANDLE} = detached"
            + ("；已注入查询超时故障" if scenario == SCENARIO_TIMEOUT else ""),
            scenario=scenario,
        )

    def get_volume(self, volume_id: str) -> dict[str, Any]:
        vol = self.volumes.get(volume_id)
        if vol is None:
            raise HTTPException(status_code=404, detail=f"CSI volume {volume_id} not found")
        return vol

    def snapshot(self, vol: dict[str, Any]) -> dict[str, Any]:
        return {
            "volume_handle": vol["volume_handle"],
            "driver": vol["driver"],
            "state": vol["state"],
            "node_id": vol["node_id"],
            "attach_id": vol["attach_id"],
            "capacity": vol.get("capacity"),
            "updated_at": vol["updated_at"],
        }

    def _schedule(self, coro: Any) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _complete_attach(self, volume_id: str, node_id: str, attach_id: str, delay: float) -> None:
        await asyncio.sleep(delay)
        vol = self.volumes.get(volume_id)
        if vol is None or vol.get("attach_id") != attach_id:
            return  # operation was superseded by a reset / newer operation
        vol["state"] = CSI_STATE_ATTACHED
        vol["node_id"] = node_id
        vol["updated_at"] = now_iso()
        vol["history"].append({"ts": now_iso(), "event": "attached", "node_id": node_id})
        self.log(
            "attach-succeeded",
            f"CSI ControllerPublish 完成：{volume_id} 已 attached 到 {node_id}（attach_id={attach_id}）",
            volume=volume_id, node=node_id, attach_id=attach_id,
        )

    async def _complete_detach(self, volume_id: str, attach_id: str, delay: float) -> None:
        await asyncio.sleep(delay)
        vol = self.volumes.get(volume_id)
        if vol is None or vol.get("attach_id") != attach_id:
            return
        old_node = vol.get("node_id")
        vol["state"] = CSI_STATE_DETACHED
        vol["node_id"] = None
        vol["attach_id"] = None
        vol["updated_at"] = now_iso()
        vol["history"].append({"ts": now_iso(), "event": "detached", "node_id": old_node})
        self.log(
            "detach-succeeded",
            f"CSI ControllerUnpublish 完成：{volume_id} 已从 {old_node} 脱挂",
            volume=volume_id, previous_node=old_node,
        )


def create_app(state: CSISim | None = None) -> FastAPI:
    sim = state or CSISim()
    app = FastAPI(title="GSB CSI simulator", version="1.0.0")
    app.state.sim = sim

    @app.on_event("startup")  # noqa: B008 - FastAPI lifecycle hook
    async def _startup() -> None:
        if not sim.volumes:
            sim.seed("normal")

    @app.get("/healthz")
    async def healthz() -> dict[str, Any]:
        return {"ok": True, "service": "csi-sim", "time": now_iso(), "fault": sim.fault["mode"]}

    # -- CSI-style endpoints -------------------------------------------------
    @app.get("/csi/volumes")
    async def list_volumes() -> dict[str, Any]:
        return {"items": [sim.snapshot(v) for v in sim.volumes.values()]}

    @app.get("/csi/volumes/{volume_id}/attachment")
    async def get_attachment(volume_id: str) -> dict[str, Any]:
        # Fault injection applies to the read path that the console uses for the
        # safety confirmation.  `timeout` hangs longer than the web client timeout.
        if sim.fault["mode"] == FAULT_TIMEOUT:
            await asyncio.sleep(float(sim.fault["query_delay_s"]))
        elif sim.fault["mode"] == FAULT_ERROR:
            sim.log("fault", "CSI 查询被注入为错误", volume=volume_id)
            raise HTTPException(status_code=503, detail="injected CSI storage error (fault=error)")
        vol = sim.get_volume(volume_id)
        return sim.snapshot(vol)

    @app.post("/csi/volumes/{volume_id}/attach", status_code=202)
    async def attach_volume(volume_id: str, req: AttachRequest) -> dict[str, Any]:
        if sim.fault["mode"] == FAULT_TIMEOUT:
            # Attach calls under timeout fault also stall (controller retries).
            await asyncio.sleep(float(sim.fault["query_delay_s"]))
        elif sim.fault["mode"] == FAULT_ERROR:
            raise HTTPException(status_code=503, detail="injected CSI attach error (fault=error)")

        vol = sim.get_volume(volume_id)
        node = req.node_id
        if vol["state"] == CSI_STATE_ATTACHED:
            if vol["node_id"] == node:
                return {"ok": True, "idempotent": True, **sim.snapshot(vol)}
            raise HTTPException(
                status_code=409,
                detail=f"VolumeAlreadyAttached: {volume_id} is attached to {vol['node_id']}",
            )
        if vol["state"] == CSI_STATE_ATTACHING:
            raise HTTPException(
                status_code=409,
                detail=f"AttachInProgress: {volume_id} attach operation {vol['attach_id']} in flight",
            )

        attach_id = new_uid("att")
        delay = float(sim.fault["op_delay_s"] or 1.2)
        vol["state"] = CSI_STATE_ATTACHING
        vol["node_id"] = node
        vol["attach_id"] = attach_id
        vol["updated_at"] = now_iso()
        vol["history"].append({"ts": now_iso(), "event": "attach-start", "node_id": node})
        sim.log(
            "attach-start",
            f"CSI ControllerPublish 开始：{volume_id} -> {node}（attach_id={attach_id}，预计 {delay:.1f}s）",
            volume=volume_id, node=node, attach_id=attach_id, delay_s=delay,
        )
        sim._schedule(sim._complete_attach(volume_id, node, attach_id, delay))
        return {"ok": True, "operation": "ControllerPublishVolume", "attach_id": attach_id, **sim.snapshot(vol)}

    @app.post("/csi/volumes/{volume_id}/detach", status_code=202)
    async def detach_volume(volume_id: str) -> dict[str, Any]:
        vol = sim.get_volume(volume_id)
        if vol["state"] == CSI_STATE_DETACHED:
            return {"ok": True, "idempotent": True, **sim.snapshot(vol)}
        if vol["state"] == CSI_STATE_DETACHING:
            raise HTTPException(status_code=409, detail="DetachInProgress")
        attach_id = vol.get("attach_id") or new_uid("att")
        delay = float(sim.fault["op_delay_s"] or 1.0)
        vol["state"] = CSI_STATE_DETACHING
        vol["attach_id"] = attach_id
        vol["updated_at"] = now_iso()
        sim.log("detach-start", f"CSI ControllerUnpublish 开始：{volume_id}（attach_id={attach_id}）", volume=volume_id)
        sim._schedule(sim._complete_detach(volume_id, attach_id, delay))
        return {"ok": True, "operation": "ControllerUnpublishVolume", "attach_id": attach_id, **sim.snapshot(vol)}

    # -- admin / demo controls ----------------------------------------------
    @app.post("/admin/seed")
    async def admin_seed(req: SeedRequest) -> dict[str, Any]:
        sim.seed(req.scenario)
        return {"ok": True, "service": "csi-sim", "scenario": req.scenario, "fault": sim.fault}

    @app.post("/admin/faults")
    async def admin_faults(cfg: FaultConfig) -> dict[str, Any]:
        if cfg.mode not in FAULT_MODES:
            raise HTTPException(status_code=400, detail=f"mode must be one of {FAULT_MODES}")
        sim.fault["mode"] = cfg.mode
        if cfg.query_delay_s is not None:
            sim.fault["query_delay_s"] = cfg.query_delay_s
        if cfg.op_delay_s is not None:
            sim.fault["op_delay_s"] = cfg.op_delay_s
        sim.log("fault-config", f"CSI 故障注入更新：mode={cfg.mode}", fault=dict(sim.fault))
        return {"ok": True, "fault": dict(sim.fault)}

    @app.get("/admin/faults")
    async def admin_get_faults() -> dict[str, Any]:
        return {"ok": True, "fault": dict(sim.fault)}

    @app.get("/admin/state")
    async def admin_state() -> dict[str, Any]:
        return {
            "service": "csi-sim",
            "fault": dict(sim.fault),
            "volumes": [sim.snapshot(v) for v in sim.volumes.values()],
            "events": list(sim.events[-80:]),
        }

    return app


def main() -> None:
    import uvicorn

    port = int(os.environ.get("CSI_PORT", "8081"))
    uvicorn.run(create_app(), host="0.0.0.0", port=port, log_level="info")


if __name__ == "__main__":
    main()
