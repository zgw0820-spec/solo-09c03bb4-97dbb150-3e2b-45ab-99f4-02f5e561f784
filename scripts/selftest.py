#!/usr/bin/env python3
"""End-to-end self-test for the GSB VolumeAttachment triage stack.

Spawns the three real FastAPI services (csi-sim, k8s-sim, web) as subprocesses
on ephemeral localhost ports — the same entrypoints Docker Compose uses — and
drives all four demo scenarios over HTTP with assertions:

  0. health + page shell + config
  1. normal cleanup:  inspect (with a mount submitted mid-check) -> clearable
     -> cleanup -> old VA gone -> waiting mounts start -> CSI attaches new node
     -> Pod Running
  2. race-during-check: scripted remount fires inside the verification window
     -> inspection blocked mount_in_progress -> cleanup 409 -> record kept
     -> race mount completes -> re-inspect reports storage_attached
  3. UID change: record recreated mid-check -> uid_changed -> cleanup refused,
     new record still present
  4. CSI timeout: storage query timeout -> storage_timeout -> cleanup refused
     -> fault cleared -> re-inspect -> cleanup -> Pod recovers

Usage:  python3 scripts/selftest.py
Exit code 0 only if every check passed.
"""

from __future__ import annotations

import contextlib
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
RUN_DIR = ROOT / ".run"
RUN_DIR.mkdir(exist_ok=True)

# Scenario constants (imported from the shared package so the test never drifts).
sys.path.insert(0, str(ROOT))
from common.model import (  # noqa: E402
    NODE_NEW,
    VA_OLD_NAME,
    VA_OLD_UID,
    VOLUME_HANDLE,
)

WEB_PORT_FIXED = int(os.environ.get("SELFTEST_WEB_PORT", "0"))  # 0 -> ephemeral


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Stack:
    def __init__(self) -> None:
        self.port_csi = free_port()
        self.port_k8s = free_port()
        self.port_web = WEB_PORT_FIXED or free_port()
        self.procs: list[subprocess.Popen] = []
        self.log_handles = []
        self.log_paths = {
            "csi": RUN_DIR / "selftest-csi.log",
            "k8s": RUN_DIR / "selftest-k8s.log",
            "web": RUN_DIR / "selftest-web.log",
        }

    def start(self) -> None:
        base_env = os.environ.copy()
        base_env["PYTHONPATH"] = str(ROOT) + os.pathsep + base_env.get("PYTHONPATH", "")
        base_env["PYTHONUNBUFFERED"] = "1"

        specs = [
            ("csi", [sys.executable, "-m", "sim.csi_sim"], {
                "CSI_PORT": str(self.port_csi),
            }),
            ("k8s", [sys.executable, "-m", "sim.k8s_sim"], {
                "K8S_PORT": str(self.port_k8s),
                "CSI_SIM_URL": f"http://127.0.0.1:{self.port_csi}",
            }),
            ("web", [sys.executable, "-m", "app.main"], {
                "WEB_PORT": str(self.port_web),
                "K8S_SIM_URL": f"http://127.0.0.1:{self.port_k8s}",
                "CSI_SIM_URL": f"http://127.0.0.1:{self.port_csi}",
                "CSI_QUERY_TIMEOUT": "2.0",
                "INSPECT_WINDOW_S": "1.4",
                "RACE_DELAY_S": "0.6",
                "POLL_INTERVAL_MS": "500",
            }),
        ]
        for name, cmd, extra in specs:
            logf = open(self.log_paths[name], "wb")  # noqa: SIM115 - kept until stop
            self.log_handles.append(logf)
            env = {**base_env, **extra}
            proc = subprocess.Popen(
                cmd, cwd=str(ROOT), env=env,
                stdout=logf, stderr=subprocess.STDOUT,
            )
            self.procs.append(proc)
            print(f"  started {name} pid={proc.pid} port={extra.get(next(iter(extra)))} "
                  f"log={self.log_paths[name].relative_to(ROOT)}")

        self._wait_health(f"http://127.0.0.1:{self.port_csi}", "csi-sim")
        self._wait_health(f"http://127.0.0.1:{self.port_k8s}", "k8s-sim")
        self._wait_health(f"http://127.0.0.1:{self.port_web}", "web")

    @staticmethod
    def _wait_health(base: str, label: str, timeout: float = 35.0) -> None:
        deadline = time.time() + timeout
        last_err = ""
        with httpx.Client(base_url=base, timeout=2.0) as client:
            while time.time() < deadline:
                try:
                    r = client.get("/healthz")
                    if r.status_code == 200 and r.json().get("ok"):
                        print(f"  health OK: {label} @ {base}")
                        return
                    last_err = f"status={r.status_code} body={r.text[:200]}"
                except Exception as exc:  # noqa: BLE001
                    last_err = f"{type(exc).__name__}: {exc}"
                time.sleep(0.3)
        raise RuntimeError(f"{label} did not become healthy: {last_err}")

    def stop(self) -> None:
        for proc in self.procs:
            proc.terminate()
        for proc in self.procs:
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        for handle in self.log_handles:
            with contextlib.suppress(Exception):
                handle.close()


class Report:
    def __init__(self) -> None:
        self.results: list[tuple[str, bool, str]] = []

    def check(self, name: str, condition: bool, detail: str = "") -> bool:
        self.results.append((name, bool(condition), detail))
        mark = "PASS" if condition else "FAIL"
        print(f"[{mark}] {name}" + (f" — {detail}" if detail and not condition else ""))
        return bool(condition)

    def summary(self) -> int:
        passed = sum(1 for _, ok, _ in self.results if ok)
        total = len(self.results)
        print(f"\n==== selftest summary: {passed}/{total} checks passed ====")
        if passed != total:
            print("Failed checks:")
            for name, ok, detail in self.results:
                if not ok:
                    print(f"  - {name}: {detail}")
            print("\nService logs:")
            for p in sorted(RUN_DIR.glob("selftest-*.log")):
                print(f"  {p}")
        return 0 if passed == total else 1


def wait_until(predicate, timeout: float, label: str, interval: float = 0.35):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {label}; last={last!r}")


def run_inspection(client: httpx.Client, va_name: str = VA_OLD_NAME) -> dict:
    r = client.post("/api/inspections", json={"va_name": va_name})
    assert r.status_code == 201, f"create inspection failed: {r.status_code} {r.text}"
    iid = r.json()["inspection"]["id"]

    def _done():
        resp = client.get(f"/api/inspections/{iid}")
        if resp.status_code != 200:
            return None
        insp = resp.json()["inspection"]
        return insp if insp["status"] != "running" else None

    return wait_until(_done, timeout=12.0, label=f"inspection {iid} completed")


def state_of(client: httpx.Client) -> dict:
    r = client.get("/api/state")
    assert r.status_code == 200, r.text
    return r.json()


def va_names(state: dict) -> set[str]:
    return {va["metadata"]["name"] for va in state["volume_attachments"]}


def find_mr(state: dict, *, source_contains: str | None = None, node: str | None = None) -> dict | None:
    for mr in state["mount_requests"]:
        if source_contains and source_contains not in (mr["spec"].get("source") or ""):
            continue
        if node and mr["spec"].get("nodeName") != node:
            continue
        return mr
    return None


def main() -> int:
    report = Report()
    stack = Stack()
    try:
        stack.start()
        web_base = f"http://127.0.0.1:{stack.port_web}"
        with httpx.Client(base_url=web_base, timeout=20.0) as web:
            # ----------------------------------------------------------- 0. shell
            r = web.get("/")
            report.check("GET / returns 200", r.status_code == 200)
            report.check("page title present", "巡检日志 Pod 卷挂载排查台" in r.text)
            r = web.get("/api/config")
            cfg = r.json()
            report.check("config lists 4 scenarios", len(cfg["scenarios"]) == 4,
                         f"got {len(cfg['scenarios'])}")
            r = web.get("/healthz")
            h = r.json()
            report.check("web healthz reports all upstreams",
                         h.get("ok") is True and h["upstreams"]["k8s"] and h["upstreams"]["csi"],
                         str(h))

            # ======================================================= 1. NORMAL
            print("\n-- scenario 1: normal cleanup --")
            r = web.post("/api/scenarios/normal/reset")
            st = r.json()
            report.check("reset normal 200", r.status_code == 200 and st.get("reset", {}).get("ok"))
            report.check("seed: old VA present with stable UID",
                          VA_OLD_NAME in va_names(st)
                          and next(v for v in st["volume_attachments"]
                                   if v["metadata"]["name"] == VA_OLD_NAME)["metadata"]["uid"] == VA_OLD_UID)
            report.check("seed: CSI volume detached", st["csi"]["volume"]["state"] == "detached",
                         str(st["csi"].get("volume")))
            report.check("seed: pod Pending on new node",
                         st["pod"]["status"]["phase"] == "Pending"
                         and st["pod"]["spec"]["nodeName"] == NODE_NEW)
            seeded = find_mr(st, node=NODE_NEW)
            report.check("seed: pod retry MountRequest is Waiting",
                         seeded is not None and seeded["status"]["phase"] == "Waiting",
                         str(seeded and seeded["status"]))

            # Start inspection, then submit a mount while it is checking.
            insp_created = web.post("/api/inspections", json={"va_name": VA_OLD_NAME}).json()["inspection"]
            time.sleep(0.35)
            mr_r = web.post("/api/mounts", json={
                "node_name": NODE_NEW,
                "reason": "selftest: submitted during inspection",
                "source": "selftest-during-check",
            })
            report.check("mount submitted during inspection returns 201", mr_r.status_code == 201, mr_r.text[:300])
            mid = mr_r.json()["mount_request"]["metadata"]["name"]

            insp = wait_until(
                lambda: (lambda i: i if i["status"] != "running" else None)(
                    web.get(f"/api/inspections/{insp_created['id']}").json()["inspection"]),
                timeout=12, label="normal inspection",
            )
            report.check("normal inspection verdict clearable",
                          insp["verdict"] == "clearable" and insp["reasons"] == [],
                          f"verdict={insp['verdict']} reasons={insp['reasons']}")
            mount_guard = next(
                (c for c in insp["report"]["checks"] if c["key"] == "no_mount_in_progress"),
                None,
            )
            report.check("normal inspection counted the mid-check mount as Waiting (non-blocking)",
                          mount_guard is not None and mount_guard["ok"] is True
                          and "2 个申请" in mount_guard.get("detail", ""),
                          str(mount_guard))

            # Cleanup.
            cl = web.post(f"/api/inspections/{insp['id']}/cleanup")
            clj = cl.json()
            report.check("cleanup accepted", cl.status_code == 200 and clj.get("ok") is True,
                         f"{cl.status_code} {cl.text[:400]}")

            st = wait_until(lambda: state_of(web), timeout=6, label="state after delete")
            report.check("old VolumeAttachment deleted from k8s-sim", VA_OLD_NAME not in va_names(st))

            # Pod retry mount result: requests start -> succeed, pod Running, CSI attached.
            def _pod_running():
                s = state_of(web)
                pod_ok = s["pod"] is not None and s["pod"]["status"]["phase"] == "Running"
                csi_attached = (s["csi"].get("volume") or {}).get("state") == "attached" \
                    and (s["csi"].get("volume") or {}).get("node_id") == NODE_NEW
                mrs_ok = all(
                    m["status"]["phase"] == "Succeeded"
                    for m in s["mount_requests"] if m["spec"]["nodeName"] == NODE_NEW
                )
                return s if pod_ok and csi_attached and mrs_ok else None

            final = wait_until(_pod_running, timeout=25, label="pod Running + mount succeeded")
            report.check("Pod reaches Running after retry mount", final["pod"]["status"]["phase"] == "Running")
            report.check("CSI attached volume to new node",
                         final["csi"]["volume"]["state"] == "attached"
                         and final["csi"]["volume"]["node_id"] == NODE_NEW,
                         str(final["csi"].get("volume")))
            manual = next((m for m in final["mount_requests"] if m["metadata"]["name"] == mid), None)
            report.check("mid-check application progressed Waiting -> Started -> Succeeded",
                         manual is not None and manual["status"]["phase"] == "Succeeded",
                         str(manual and manual["status"]))
            report.check("new-node VolumeAttachment created and attached",
                         any(v["spec"]["nodeName"] == NODE_NEW
                             and v["status"].get("attachmentStatus") == "attached"
                             for v in final["volume_attachments"]))
            report.check("event stream records MountedVolume",
                         any(e["reason"] == "MountedVolume" for e in final["events"]))
            report.check("event stream records stale VA deletion",
                         any(e["reason"] == "VolumeAttachmentDeleted" for e in final["events"]))

            # ======================================================= 2. RACE
            print("\n-- scenario 2: remount during inspection --")
            r = web.post("/api/scenarios/race/reset")
            report.check("reset race 200", r.status_code == 200 and r.json().get("reset", {}).get("scenario") == "race")

            insp = run_inspection(web)
            report.check("race inspection blocked", insp["verdict"] == "blocked",
                          f"verdict={insp['verdict']}")
            report.check("race block reason is mount_in_progress",
                          "mount_in_progress" in insp["reasons"], str(insp["reasons"]))
            race_mr = find_mr(state_of(web), source_contains="race-remount-old-node")
            report.check("scripted race mount request exists and reached Started",
                         race_mr is not None and race_mr["status"]["phase"] in ("Started", "Succeeded"),
                         str(race_mr and race_mr["status"]))

            cl = web.post(f"/api/inspections/{insp['id']}/cleanup")
            report.check("cleanup during race refused with 409",
                          cl.status_code == 409 and cl.json().get("ok") is False
                          and "mount_in_progress" in cl.json().get("reasons", []),
                          f"{cl.status_code} {cl.text[:300]}")
            st = state_of(web)
            report.check("race: old record still present with same UID",
                         VA_OLD_NAME in va_names(st)
                         and next(v for v in st["volume_attachments"]
                                   if v["metadata"]["name"] == VA_OLD_NAME)["metadata"]["uid"] == VA_OLD_UID)

            # Let the injected remount finish on the old node.
            def _race_settled():
                s = state_of(web)
                rm = find_mr(s, source_contains="race-remount-old-node")
                vol = s["csi"].get("volume") or {}
                if rm and rm["status"]["phase"] == "Succeeded" and vol.get("state") == "attached":
                    return s
                return None
            settled = wait_until(_race_settled, timeout=15, label="race remount settled")
            report.check("race remount completes on old node at storage",
                         settled["csi"]["volume"]["node_id"] == "node-old-zone-a",
                         str(settled["csi"].get("volume")))

            # Re-inspection now must explain that storage still shows attached.
            reinsp = run_inspection(web)
            report.check("re-inspect after race blocked with storage_attached",
                         reinsp["verdict"] == "blocked"
                         and "storage_attached" in reinsp["reasons"],
                         str(reinsp["reasons"]))
            report.check("re-inspect keeps the record", VA_OLD_NAME in va_names(state_of(web)))

            # ======================================================= 3. UID
            print("\n-- scenario 3: UID change --")
            r = web.post("/api/scenarios/uid/reset")
            report.check("reset uid 200", r.status_code == 200)
            insp = run_inspection(web)
            report.check("uid scenario blocked", insp["verdict"] == "blocked", str(insp["reasons"]))
            report.check("uid change reason present", "uid_changed" in insp["reasons"], str(insp["reasons"]))
            cl = web.post(f"/api/inspections/{insp['id']}/cleanup")
            report.check("cleanup after UID change refused 409",
                         cl.status_code == 409 and "uid_changed" in cl.json().get("reasons", []),
                         f"{cl.status_code} {cl.text[:300]}")
            st = state_of(web)
            current_va = next((v for v in st["volume_attachments"] if v["metadata"]["name"] == VA_OLD_NAME), None)
            report.check("record kept and now carries a new UID",
                          current_va is not None and current_va["metadata"]["uid"] != VA_OLD_UID
                          and current_va["metadata"]["uid"].startswith("uid-va-old-recreated"),
                          str(current_va and current_va["metadata"]["uid"]))

            # ======================================================= 4. TIMEOUT
            print("\n-- scenario 4: CSI timeout + recovery --")
            r = web.post("/api/scenarios/timeout/reset")
            report.check("reset timeout 200", r.status_code == 200)
            t0 = time.time()
            insp = run_inspection(web)
            elapsed = time.time() - t0
            report.check("timeout inspection blocked storage_timeout",
                         insp["verdict"] == "blocked" and "storage_timeout" in insp["reasons"],
                         f"{insp['reasons']} elapsed={elapsed:.1f}s")
            report.check("timeout classified around the 2s client limit (not 6s hang)",
                         elapsed < 4.5, f"elapsed={elapsed:.1f}s")
            cl = web.post(f"/api/inspections/{insp['id']}/cleanup")
            report.check("cleanup under CSI timeout refused 409",
                         cl.status_code == 409 and "storage_timeout" in cl.json().get("reasons", []),
                         f"{cl.status_code} {cl.text[:300]}")
            report.check("record kept during timeout", VA_OLD_NAME in va_names(state_of(web)))

            # Recover: clear the fault, re-inspect, clean up, pod recovers.
            fr = web.post("/api/faults/csi", json={"mode": "none"})
            report.check("fault cleared", fr.status_code == 200 and fr.json()["fault"]["mode"] == "none", fr.text[:200])
            insp2 = run_inspection(web)
            report.check("post-recovery inspection clearable",
                         insp2["verdict"] == "clearable", f"{insp2['verdict']} {insp2['reasons']}")
            cl2 = web.post(f"/api/inspections/{insp2['id']}/cleanup")
            report.check("recovery cleanup accepted", cl2.status_code == 200 and cl2.json().get("ok"),
                         f"{cl2.status_code} {cl2.text[:300]}")

            def _recovered():
                s = state_of(web)
                pod_ok = s["pod"] and s["pod"]["status"]["phase"] == "Running"
                vol = s["csi"].get("volume") or {}
                return s if pod_ok and vol.get("state") == "attached" else None
            rec = wait_until(_recovered, timeout=25, label="recovery pod Running")
            report.check("pod recovers after timeout-fault recovery",
                          rec["pod"]["status"]["phase"] == "Running"
                          and rec["csi"]["volume"]["node_id"] == NODE_NEW)

            # ----------------------------------------------------------- done
            return report.summary()
    finally:
        stack.stop()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001
        print(f"\nSELFTEST HARNESS ERROR: {type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
        print("\nCheck logs under .run/selftest-*.log")
        sys.exit(2)
