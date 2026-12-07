"""Demo scenario catalog and the scripted race injections.

Each scenario resets both simulators to the same incident seed and optionally
arms a one-shot script that fires *while an inspection is running*:

* ``normal``  — standard happy path: inspection passes, cleanup unblocks the
  queued pod mount and the Pod reaches Running.
* ``race``    — ~0.9s after inspection starts, the old node "comes back" and a
  remount for the same volume is started against the stale VA; the final
  re-check must detect ``mount_in_progress`` and refuse cleanup.
* ``uid``     — mid-inspection the target VolumeAttachment is deleted and
  recreated with a new UID; the check must detect ``uid_changed``.
* ``timeout`` — CSI is put into query-timeout mode; the inspection must classify
  ``storage_timeout`` and keep the record.  Turning the fault off recovers.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote

from common.model import (
    NODE_OLD,
    SCENARIO_IDS,
    SCENARIO_NORMAL,
    SCENARIO_RACE,
    SCENARIO_TIMEOUT,
    SCENARIO_UID,
    VA_OLD_NAME,
    VOLUME_HANDLE,
)

from .clients import Upstreams
from .config import Settings


@dataclass(frozen=True)
class ScriptStep:
    at_s: float
    action: str


@dataclass(frozen=True)
class ScenarioDef:
    id: str
    title: str
    short: str
    description: str
    k8s_seed: str
    csi_seed: str
    script: tuple[ScriptStep, ...] = field(default_factory=tuple)
    guide: tuple[str, ...] = field(default_factory=tuple)


SCENARIOS: dict[str, ScenarioDef] = {
    SCENARIO_NORMAL: ScenarioDef(
        id=SCENARIO_NORMAL,
        title="① 正常清理",
        short="核查通过 → 删除旧 VA → Pod 重试挂载成功",
        description=(
            "初始故障：ops/inspection-log 已换到 node-new-zone-b，卡在 ContainerCreating；"
            "旧 VolumeAttachment 仍绑定在 node-old-zone-a（UID uid-va-old-0001），"
            "但 CSI 存储端实际已确认卷 detached。Pod 的重试申请处于 Waiting。"
        ),
        k8s_seed="normal",
        csi_seed="normal",
        guide=(
            "点击「重置样例」装载初始故障。",
            "（可选）在「挂载申请」面板提交一条 node-new 的挂载，核查期间它应显示「等待中」。",
            "在旧 VolumeAttachment 行点击「开始核查」，观察四步检查与并发复核窗口。",
            "核查判定 clearable 后点击「清理旧 VolumeAttachment」。",
            "观察事件流与 Pod 卡片：旧记录删除 → 等待申请变为「已开始挂载」→ CSI attached 到新节点 → Pod Running。",
        ),
    ),
    SCENARIO_RACE: ScenarioDef(
        id=SCENARIO_RACE,
        title="② 核查中发生重挂",
        short="核查窗口内同卷在旧节点重新挂载 → 拦截并保留记录",
        description=(
            "与正常样例相同的初始状态，但核查开始约 0.9s 后，模拟旧节点恢复、"
            "kubelet 对同一条旧 VolumeAttachment 重新发起挂载（MountRequest → Started，"
            "VA 进入 attaching，CSI 开始 ControllerPublish）。终态复核必须拦截清理。"
        ),
        k8s_seed=SCENARIO_RACE,
        csi_seed=SCENARIO_RACE,
        script=(ScriptStep(at_s=0.9, action="race_remount_old_node"),),
        guide=(
            "点击「重置样例」装载竞态样例（脚本已武装）。",
            "点击「开始核查」，不要手动操作——约 1 秒后会自动注入旧节点重挂。",
            "核查报告应红色拦截：「同一卷已有挂载正在进行」，旧记录保留。",
            "若此时点击清理，接口同样返回 409 并保留记录。",
            "等待竞态挂载完成后再次「重新核查」，会看到存储端已挂到旧节点（storage_attached），"
            "提示按真实流程处理；点击「重置样例」可重放。",
        ),
    ),
    SCENARIO_UID: ScenarioDef(
        id=SCENARIO_UID,
        title="③ 记录 UID 变更",
        short="核查期间旧 VA 被重建（新 UID）→ 拦截并提示重查",
        description=(
            "核查开始约 0.9s 后，外部控制器删除并重建同名 VolumeAttachment，"
            "metadata.uid 改变。核查捕获的 UID 证据失效，必须保留当前记录并要求重新核查。"
        ),
        k8s_seed=SCENARIO_UID,
        csi_seed=SCENARIO_UID,
        script=(ScriptStep(at_s=0.9, action="recreate_va"),),
        guide=(
            "点击「重置样例」，然后「开始核查」。",
            "核查窗口中记录被重建，终态复核报「VolumeAttachment 记录的 UID 已变化」。",
            "旧 UID 证据不得用于删除新记录；页面提示针对新 UID 重新核查。",
        ),
    ),
    SCENARIO_TIMEOUT: ScenarioDef(
        id=SCENARIO_TIMEOUT,
        title="④ 存储端超时",
        short="CSI 查询超时 → 不能确认脱挂 → 保留记录",
        description=(
            "CSI 模拟端被注入查询超时故障（查询挂起 6s，超过控制台 2.5s 超时）。"
            "任何无法确认存储已脱挂的情况都按拦截处理。关闭故障后可恢复正常清理。"
        ),
        k8s_seed=SCENARIO_TIMEOUT,
        csi_seed=SCENARIO_TIMEOUT,
        guide=(
            "点击「重置样例」（CSI 已处于 timeout 故障）。",
            "点击「开始核查」，约 2.5s 后报告「存储端查询超时」，记录保留。",
            "在右侧「CSI 故障注入」把模式切回「正常 none」并应用。",
            "再次「开始核查」→ 通过 → 清理 → Pod 重试挂载成功（故障恢复闭环）。",
        ),
    ),
}


class ScenarioManager:
    def __init__(self, up: Upstreams, settings: Settings) -> None:
        self.up = up
        self.settings = settings
        self.current: str = SCENARIO_NORMAL
        self._generation = 0
        self._tasks: set[asyncio.Task] = set()

    def catalog(self) -> list[dict[str, Any]]:
        return [
            {
                "id": d.id,
                "title": d.title,
                "short": d.short,
                "description": d.description,
                "guide": list(d.guide),
                "scripted": bool(d.script),
            }
            for d in (SCENARIOS[sid] for sid in SCENARIO_IDS)
        ]

    async def reset(self, scenario_id: str) -> ScenarioDef:
        if scenario_id not in SCENARIOS:
            raise KeyError(scenario_id)
        self._generation += 1
        generation = self._generation
        for task in list(self._tasks):
            task.cancel()
        self._tasks.clear()
        self.current = scenario_id
        definition = SCENARIOS[scenario_id]

        # Reseed both simulators.  k8s first (it owns the records), then CSI.
        k8s_resp = await self.up.k8s_post(
            "/admin/seed", json={"scenario": definition.k8s_seed}
        )
        csi_resp = await self.up.csi.post(
            "/admin/seed", json={"scenario": definition.csi_seed}
        )
        if k8s_resp.status_code >= 400:
            raise RuntimeError(f"k8s-sim seed failed: HTTP {k8s_resp.status_code}")
        if csi_resp.status_code >= 400:
            raise RuntimeError(f"csi-sim seed failed: HTTP {csi_resp.status_code}")
        # Stash generation on the definition path via closure in arm().
        self._last_generation = generation
        return definition

    def arm_for_inspection(self, inspection_id: str, va_name: str) -> None:
        definition = SCENARIOS.get(self.current)
        if definition is None or not definition.script:
            return
        generation = self._generation
        for step in definition.script:
            task = asyncio.create_task(
                self._run_script_step(
                    step, generation, inspection_id, va_name,
                    delay_s=self.settings.race_delay_s,
                )
            )
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run_script_step(
        self,
        step: ScriptStep,
        generation: int,
        inspection_id: str,
        va_name: str,
        delay_s: float | None = None,
    ) -> None:
        try:
            await asyncio.sleep(step.at_s if delay_s is None else delay_s)
            if generation != self._generation:
                return  # a reset happened; do not inject into the new scenario
            if step.action == "race_remount_old_node":
                resp = await self.up.k8s_post(
                    "/apis/demo.gsb.io/v1/mountrequests",
                    json={
                        "volume_handle": VOLUME_HANDLE,
                        "node_name": NODE_OLD,
                        "reason": "[竞态样例] 旧节点恢复，kubelet 对旧 VolumeAttachment 重新发起挂载",
                        "source": "demo:race-remount-old-node",
                    },
                )
                if resp.status_code >= 400:
                    raise RuntimeError(f"race mount rejected: HTTP {resp.status_code}")
            elif step.action == "recreate_va":
                resp = await self.up.k8s_post(
                    f"/admin/volumeattachments/{quote(va_name)}/recreate"
                )
                if resp.status_code >= 400:
                    raise RuntimeError(f"VA recreate rejected: HTTP {resp.status_code}")
            else:
                raise RuntimeError(f"unknown script action {step.action}")
        except asyncio.CancelledError:
            raise
        except Exception:
            # Script failures are surfaced via the state event stream / logs;
            # the inspection's own checks remain the source of truth.
            pass
