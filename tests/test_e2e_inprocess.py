"""In-process full-stack tests: wire all three FastAPI apps through ASGI
transports in one event loop and drive the same flows as scripts/selftest.py
but without spawning subprocesses or needing Docker.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.clients import Upstreams  # noqa: E402
from app.config import Settings  # noqa: E402
from app.main import create_app as create_web_app  # noqa: E402
from common.model import NODE_NEW, VA_OLD_NAME, VA_OLD_UID  # noqa: E402
from sim.csi_sim import CSISim, create_app as create_csi_app  # noqa: E402
from sim.k8s_sim import K8sSim, Reconciler, create_app as create_k8s_app  # noqa: E402


class Harness:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.csi_sim = CSISim()
        self.csi_sim.seed("normal")
        self.csi_app = create_csi_app(state=self.csi_sim)

        self.k8s_sim = K8sSim()
        self.k8s_sim.seed("normal")
        self.k8s_app = create_k8s_app(sim=self.k8s_sim)

        # Clients used by the k8s reconciler and by the web console.
        self.csi_asgi = httpx.ASGITransport(app=self.csi_app)
        self.recon_csi_client = httpx.AsyncClient(
            transport=self.csi_asgi, base_url="http://csi", timeout=10
        )
        self.web_k8s_client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.k8s_app), base_url="http://k8s", timeout=10
        )
        self.web_csi_client = httpx.AsyncClient(
            transport=self.csi_asgi, base_url="http://csi", timeout=10
        )
        self.up = Upstreams(
            settings,
            k8s_client=self.web_k8s_client,
            csi_client=self.web_csi_client,
        )
        self.web_app = create_web_app(settings=settings, upstreams=self.up)
        self.web_transport = httpx.ASGITransport(app=self.web_app)
        self.web = httpx.AsyncClient(
            transport=self.web_transport, base_url="http://web", timeout=15
        )
        self.reconciler = Reconciler(self.k8s_sim, csi_client=self.recon_csi_client)
        self.k8s_sim.reconciler = self.reconciler
        self.k8s_app.state.reconciler = self.reconciler
        self.recon_task: asyncio.Task | None = None

    async def start(self) -> None:
        self.recon_task = asyncio.create_task(self.reconciler.run_forever(interval=0.02))

    async def stop(self) -> None:
        if self.recon_task:
            self.recon_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await self.recon_task
        await self.web.aclose()
        await self.web_k8s_client.aclose()
        await self.web_csi_client.aclose()
        await self.recon_csi_client.aclose()


async def _wait(predicate, timeout: float = 8.0, interval: float = 0.02):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return result
        await asyncio.sleep(interval)
    raise AssertionError("condition not reached in time")


async def _inspect(web: httpx.AsyncClient, va: str = VA_OLD_NAME) -> dict:
    r = await web.post("/api/inspections", json={"va_name": va})
    assert r.status_code == 201, r.text
    iid = r.json()["inspection"]["id"]

    async def done():
        resp = await web.get(f"/api/inspections/{iid}")
        insp = resp.json()["inspection"]
        return insp if insp["status"] != "running" else None

    return await _wait(done, timeout=6.0)


def test_happy_path_cleanup_and_pod_recovers():
    async def scenario():
        settings = Settings(inspect_window_s=0.25, race_delay_s=0.05, csi_query_timeout=2.0)
        h = Harness(settings)
        await h.start()
        try:
            r = await h.web.get("/")
            assert r.status_code == 200 and "排查台" in r.text

            r = await h.web.post("/api/scenarios/normal/reset")
            assert r.status_code == 200 and r.json()["reset"]["ok"]

            insp = await _inspect(h.web)
            assert insp["verdict"] == "clearable", insp["reasons"]

            cl = await h.web.post(f"/api/inspections/{insp['id']}/cleanup")
            assert cl.status_code == 200 and cl.json()["ok"], cl.text

            async def pod_running():
                s = (await h.web.get("/api/state")).json()
                if s["pod"]["status"]["phase"] == "Running" and \
                        (s["csi"]["volume"] or {}).get("state") == "attached":
                    return s
                return None
            final = await _wait(pod_running, timeout=10.0)
            assert final["csi"]["volume"]["node_id"] == NODE_NEW
            assert any(e["reason"] == "MountedVolume" for e in final["events"])
            assert all(
                m["status"]["phase"] == "Succeeded"
                for m in final["mount_requests"] if m["spec"]["nodeName"] == NODE_NEW
            )
        finally:
            await h.stop()

    asyncio.run(scenario())


def test_race_during_inspection_blocks_and_keeps_record():
    async def scenario():
        settings = Settings(inspect_window_s=0.5, race_delay_s=0.12, csi_query_timeout=2.0)
        h = Harness(settings)
        await h.start()
        try:
            r = await h.web.post("/api/scenarios/race/reset")
            assert r.status_code == 200

            insp = await _inspect(h.web)
            assert insp["verdict"] == "blocked"
            assert "mount_in_progress" in insp["reasons"], insp["reasons"]

            cl = await h.web.post(f"/api/inspections/{insp['id']}/cleanup")
            assert cl.status_code == 409
            assert "mount_in_progress" in cl.json()["reasons"]

            s = (await h.web.get("/api/state")).json()
            old = next(v for v in s["volume_attachments"] if v["metadata"]["name"] == VA_OLD_NAME)
            assert old["metadata"]["uid"] == VA_OLD_UID  # record untouched

            async def race_done():
                s = (await h.web.get("/api/state")).json()
                rm = next((m for m in s["mount_requests"]
                           if "race-remount-old-node" in (m["spec"].get("source") or "")), None)
                if rm and rm["status"]["phase"] == "Succeeded":
                    return s
                return None
            settled = await _wait(race_done, timeout=8.0)
            assert settled["csi"]["volume"]["node_id"] == "node-old-zone-a"
        finally:
            await h.stop()

    asyncio.run(scenario())


def test_uid_change_and_csi_timeout_guards():
    async def scenario():
        settings = Settings(inspect_window_s=0.4, race_delay_s=0.1, csi_query_timeout=0.35)
        h = Harness(settings)
        await h.start()
        try:
            # UID change scenario
            await h.web.post("/api/scenarios/uid/reset")
            insp = await _inspect(h.web)
            assert "uid_changed" in insp["reasons"], insp["reasons"]
            cl = await h.web.post(f"/api/inspections/{insp['id']}/cleanup")
            assert cl.status_code == 409 and "uid_changed" in cl.json()["reasons"]

            # CSI timeout scenario (fault hangs 2s, web gives up at 0.35s)
            await h.web.post("/api/scenarios/timeout/reset")
            t0 = asyncio.get_running_loop().time()
            insp = await _inspect(h.web)
            elapsed = asyncio.get_running_loop().time() - t0
            assert "storage_timeout" in insp["reasons"], insp["reasons"]
            assert elapsed < 1.5, f"timeout was not bounded: {elapsed:.2f}s"
            cl = await h.web.post(f"/api/inspections/{insp['id']}/cleanup")
            assert cl.status_code == 409 and "storage_timeout" in cl.json()["reasons"]

            # Manual fault clear + recovery
            fr = await h.web.post("/api/faults/csi", json={"mode": "none"})
            assert fr.status_code == 200
            insp2 = await _inspect(h.web)
            assert insp2["verdict"] == "clearable", insp2["reasons"]
            cl2 = await h.web.post(f"/api/inspections/{insp2['id']}/cleanup")
            assert cl2.status_code == 200, cl2.text

            async def recovered():
                s = (await h.web.get("/api/state")).json()
                if s["pod"]["status"]["phase"] == "Running":
                    return s
                return None
            rec = await _wait(recovered, timeout=10.0)
            assert rec["pod"]["status"]["phase"] == "Running"
        finally:
            await h.stop()

    asyncio.run(scenario())
