# 巡检日志 Pod 换节点后卡挂载 —— 旧 VolumeAttachment 安全清理排查台

一个面向值班员的 **FastAPI 排查网页** + **Docker Compose 一键起的本地 Kubernetes 模拟端与 CSI 存储模拟端**。
场景：巡检日志 Pod `ops/inspection-log` 从旧节点 `node-old-zone-a` 换到新节点 `node-new-zone-b` 后卡在
`ContainerCreating / FailedMount`；旧的 `VolumeAttachment`（仍声明卷绑定在旧节点）需要在
**确认存储端已脱挂、且没有正在进行的挂载、记录 UID 未变化** 的前提下才能清理。网页支持核查、
带竞态防护的清理、并持续展示 Pod 重试挂载的结果；样例可一键演示**正常清理**与**核查期间发生重挂**。

---

## 1. 架构与调用链

```
浏览器 (中文控制台, 原生 JS 轮询)
   │  HTTP :8000
   ▼
web  —— FastAPI 排查/编排服务 (app/, 端口 8000)
   │  ├── HTTP :8080 ──► k8s-sim  —— 本地 Kubernetes API 模拟端 (sim/k8s_sim.py)
   │  │                     └── HTTP :8081 ──► csi-sim (调和器调用 CSI)
   │  └── HTTP :8081 ──► csi-sim  —— CSI 存储模拟端 (sim/csi_sim.py)
   │                         （网页直接向存储端取证，不经过 k8s 转述）
   └── 静态页面: app/templates/index.html + app/static/app.js + styles.css
```

三个服务在 `docker-compose.yml` 中构建自同一个 `Dockerfile`（`python:3.11-slim`），仅启动命令不同：

| 服务 | 入口 | 端口（容器内 / 宿主） | 职责 |
|---|---|---|---|
| `web` | `python -m app.main` | 8000 / **8000** | 网页、核查会话编排、安全判定、清理终态守卫、场景脚本 |
| `k8s-sim` | `python -m sim.k8s_sim` | 8080 / 127.0.0.1:8080 | K8s API 子集（Node/Pod/PV/PVC/VolumeAttachment/Event）+ `MountRequest` 自定义资源 +  attach 调和循环 |
| `csi-sim` | `python -m sim.csi_sim` | 8081 / 127.0.0.1:8081 | 卷 attachment 状态机（detached/attaching/attached/detaching）、异步挂载/脱挂、故障注入 |

共享的领域常量与**纯函数安全判定**在 `common/`（`common/safety.py`），网页、模拟端、测试三方共用，
判定逻辑不依赖任何 Web 框架，可单测。

### 模拟的 Kubernetes 语义

- 对象形状保持 Kubernetes 风格：`apiVersion/kind/metadata{name,uid,resourceVersion,creationTimestamp,labels,annotations}/spec/status`。
- `VolumeAttachment` 名称按 external-attacher 的规则生成：`csi-<sha256(driver|volumeHandle|node)[:32]>`
  （`common/model.py:volume_attachment_name`），因此旧节点记录与新节点记录是两条不同的 VA。
- `k8s-sim` 内置调和器（每 0.35s 一轮），模拟 attach/detach 控制器 + external-attacher + kubelet 重试：
  - `MountRequest`（`demo.gsb.io/v1`）是“挂载申请”，状态 `Waiting → Started → Succeeded/Failed`；
  - 同卷在**其他节点**存在活动 VA（`status.attached=true` 或 `attachmentStatus=attaching/detaching`）时，
    新节点申请保持 `Waiting`，消息点明被哪条旧记录阻塞；
  - 阻塞解除后创建/更新对应 VA、调用 CSI `ControllerPublish`，轮询 CSI 状态，成功后把申请置
    `Succeeded`、VA 置 attached、**Pod 变 `Running`** 并产生 `MountedVolume` 等事件。
- `csi-sim` 的 HTTP/JSON 接口对应 CSI 控制器 RPC 的语义（`/csi/volumes/{id}/attachment|attach|detach`），
  attach 为异步操作（可配延迟），并对 RWO 多节点 attach 返回 `409 VolumeAlreadyAttached`。

> 边界说明：这是**可运行的 Kubernetes/CSI 行为模拟端**（API 子集 + 控制器调和 + 存储状态机），
> 不是真实 `kube-apiserver`/k3s 与真实 gRPC CSI 驱动。选择自包含模拟是为了让 Compose 栈无特权、
> 可重复、可注入竞态与故障，并能在没有 Docker 守护进程的环境里直接用相同入口跑完整自测。
> 安全判定与编排只依赖 HTTP 上的 K8s 形状资源与存储事实，未来把 `K8S_SIM_URL/CSI_SIM_URL`
> 换成真实 apiserver + CSI 适配层即可复用同一套核查流程。

---

## 2. 安全规则（清理的唯一依据）

一次核查是服务端的**多阶段会话**（`app/inspector.py`），页面逐步展示时间线：

1. **读取目标 VA 并捕获 UID / resourceVersion**；记录不存在 → `va_missing` 拦截。
2. **直接向 CSI 核查卷挂载状态**，超时上限 `CSI_QUERY_TIMEOUT`（默认 2.5s，用 `asyncio.wait_for`
   强制兜底）：超时 → `storage_timeout`，错误 → `storage_error`；只有明确 `detached` 才通过，
   `attached/attaching/...` → `storage_attached`。
3. **盘点同卷全部 MountRequest 与 VA**：只有 `Started` 申请或 `attaching/detaching` 的 VA 算
   “正在进行的挂载” → `mount_in_progress`；`Waiting` 排队申请**不阻塞**清理（清理后正是它们继续）。
4. **并发复核窗口**（`INSPECT_WINDOW_S` 默认 1.8s）：页面显示倒计时，期间挂载表单始终可用；
   竞态/UID 样例的脚本就在这个窗口内注入变更。
5. **终态复核**：重取 VA（比对 UID）、重查 CSI、重盘点挂载，交给 `common.safety.evaluate` 判定。

点击“清理”时，`POST /api/inspections/{id}/cleanup` **不直接信任核查结论**，而是再跑一次实时守卫，
并比对核查开始时捕获的 UID（TOCTOU 防护）；全部通过才调用 k8s-sim `DELETE`。任一条件失效返回
`409` 且**不删除任何对象**，前端展示中文原因与处置指引并提示“重新核查”。

四类拦截原因（`common/safety.py:REASON_META`，前端与自测共用稳定 code）：

| code | 触发条件 | 记录处理 |
|---|---|---|
| `storage_timeout` | CSI 查询超过时限无响应 | 保留，提示检查 CSI/关闭故障后重查 |
| `storage_error` | CSI 返回错误/不可达 | 保留，状态未知不允许清理 |
| `storage_attached` | CSI 明确显示卷仍挂在某节点 | 保留，需先真正脱挂 |
| `mount_in_progress` | 同卷出现 Started 申请或 attaching/detaching VA | 保留，等挂载结束后重查 |
| `uid_changed` | 目标 VA 在核查中被重建、UID 变化 | 保留**新记录**，须针对新 UID 重查 |
| `va_missing` | 目标记录已不存在 | 按刷新后的列表重新选择 |

---

## 3. 快速开始

### 方式 A：Docker Compose（题目要求的交付方式）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- Web：http://localhost:8000 ；k8s-sim API：http://localhost:8080 ；csi-sim：http://localhost:8081
- 三个服务都带 `/healthz` 与 compose healthcheck，web 依赖两个模拟端健康后启动。
- 停止：`docker compose down`（状态为内存态，重启即回到 `normal` 初始样例）。

### 方式 B：本机直接运行（无 Docker，开发/自测用）

需要 Python 3.11 与依赖：

```bash
python3 -m pip install -r requirements.txt        # 或 requirements-dev.txt（含 pytest）
bash scripts/run_local.sh                            # 依次拉起 csi:8081 / k8s:8080 / web:8000
# 打开 http://localhost:8000；日志在 .run/{csi,k8s,web}.log
```

也可以分三个终端手动启动：

```bash
CSI_PORT=8081            python3 -m sim.csi_sim
K8S_PORT=8080 CSI_SIM_URL=http://127.0.0.1:8081  python3 -m sim.k8s_sim
WEB_PORT=8000 K8S_SIM_URL=http://127.0.0.1:8080 CSI_SIM_URL=http://127.0.0.1:8081 \
  CSI_QUERY_TIMEOUT=2.5 INSPECT_WINDOW_S=1.8 RACE_DELAY_S=0.9 python3 -m app.main
```

可选环境变量：`WEB_PORT / K8S_PORT / CSI_PORT / K8S_SIM_URL / CSI_SIM_URL /
CSI_QUERY_TIMEOUT / INSPECT_WINDOW_S / RACE_DELAY_S / POLL_INTERVAL_MS / HTTP_TIMEOUT`。

---

## 4. 网页操作与四个样例

页面从上到下：样例栏 → ① Pod 重试挂载结果 + 事件流 → ② VolumeAttachment 表格（单选清理目标）
→ ③ 挂载申请表单与列表（状态徽标“等待中/已开始挂载/挂载成功/挂载失败”）→ ④ 核查报告时间线与
判定/清理按钮；右栏是 CSI 实时状态与故障注入、三条实时安全条件、演示脚本、操作审计。页面每 1s
轮询 `/api/state`。

样例栏一键重置（`POST /api/scenarios/{id}/reset` 会同时重置两个模拟端并清空核查会话）：

1. **① 正常清理 `normal`**：初始即故障态（旧 VA `csi-b67d…b56` UID `uid-va-old-0001-aaaa`
   绑在 `node-old-zone-a`，CSI 实为 `detached`，Pod Pending，Pod 自己的重试申请 Waiting）。
   点「开始核查」→ 四步 + 1.8s 复核窗口 → 绿色“可安全清理”→ 点清理 → 旧 VA 删除 →
   排队的申请变 Started、CSI 异步挂到 `node-new-zone-b` → Succeeded、**Pod 变 Running**。
   核查期间也可在③表单再提交一条挂载：它在报告中被计为 Waiting（不阻塞），清理后与原申请一起成功。
2. **② 核查中发生重挂 `race`**：核查开始约 0.9s 后，脚本模拟旧节点恢复，对**同一条旧 VA**
   重新发起挂载（`source=demo:race-remount-old-node`，申请 Started、VA attaching、CSI 开始
   2.6s 的 attach）。终态复核报 `mount_in_progress` 红色拦截、无清理按钮；直接调清理接口也返回
   409；旧记录 UID 不变、仍在表格中。竞态挂载完成后再核查，会看到 `storage_attached`
   （卷真的回到旧节点），页面提示按真实流程处理；重置即可重放。
3. **③ 记录 UID 变更 `uid`**：核查窗口内旧 VA 被删除并同名重建（新 UID 前缀
   `uid-va-old-recreated-`，k8s 事件 `VolumeAttachmentRecreated`）→ 报 `uid_changed`，
   清理被拒，表格中是带新 UID 的记录，提示针对新记录重查。右栏「模拟记录 UID 变更」按钮可随时手动注入。
4. **④ 存储端超时 `timeout`**：CSI 被置为查询超时（服务端挂 6s，控制台 2.5s 兜底）→
   约 2s 报 `storage_timeout`，清理 409、记录保留。在右栏把故障模式切回 `none` 应用后，
   重新核查 → 清理 → Pod 恢复 Running（故障恢复闭环）。右栏还可注入 `error`（CSI 503）。

---

## 5. HTTP API 一览

网页后端（`:8000`）：

| 方法路径 | 说明 |
|---|---|
| `GET /` | 中文排查控制台页面 |
| `GET /healthz` | Web 健康 + 两个上游可达性 |
| `GET /api/config` | 常量、样例目录、状态文案、原因元数据 |
| `GET /api/state` | 聚合快照：pod/nodes/pv/pvc/VAs/mountRequests/events/csi/最新核查/审计/上游健康 |
| `POST /api/scenarios/{normal\|race\|uid\|timeout}/reset` | 重置整套样例，返回最新 state |
| `POST /api/mounts` | 提交挂载申请 `{node_name, reason, source}`（核查期间可用） |
| `POST /api/faults/csi` | CSI 故障注入 `{mode: none\|timeout\|error, query_delay_s?, op_delay_s?}` |
| `POST /api/admin/recreate-va` | 手动模拟目标 VA 被重建（UID 变更） |
| `POST /api/inspections` | 创建核查会话 `{va_name?}`，返回 `inspection_id`（后台分阶段执行） |
| `GET /api/inspections/{id}` | 轮询核查进度/报告 |
| `POST /api/inspections/{id}/cleanup` | 核查结论 + 实时终态守卫通过后删除旧 VA；否则 409 且保留记录 |

k8s-sim（`:8080`）提供 K8s 形状只读接口与 `DELETE /apis/storage.k8s.io/v1/volumeattachments/{name}`、
`POST /apis/demo.gsb.io/v1/mountrequests`、`POST /admin/seed|/admin/volumeattachments/{name}/recreate|/admin/reconcile`。
csi-sim（`:8081`）提供上文 CSI 语义接口与 `/admin/seed|/admin/faults`。

---

## 6. 自测与实测结果

本仓库在交付环境（Linux + Python 3.11.2，无 Docker 守护进程）中完成了三层自动化自测，全部通过：

1. **纯安全判定单测**：`python3 -m pytest tests/test_safety.py` —— **10/10 通过**
   （全清、CSI 仍挂载、超时、错误、Started 挂载、attaching VA、UID 变更、记录缺失、多原因叠加、
   cleanup 守卫 UID 比对语义）。
2. **进程内全栈集成测试**：`python3 -m pytest tests/test_e2e_inprocess.py` —— 三个 FastAPI 应用经
   ASGI transport 在同一事件循环接线（含调和循环），覆盖正常清理闭环、竞态拦截、UID/超时守卫与
   故障恢复 —— 与单测合计 **`13 passed`**。
3. **真实子进程端到端自测**：`python3 scripts/selftest.py` —— 以与 Compose 完全相同的
   `python -m sim.csi_sim / sim.k8s_sim / app.main` 入口在临时端口拉起三个真实服务（日志在
   `.run/selftest-*.log`），用 httpx 驱动四个样例的完整断言 —— **43/43 检查通过，退出码 0**。
   关键实测链路：正常流清理后 Pod 到 Running、CSI attached 到新节点、核查中提交的申请走完
   Waiting→Started→Succeeded；竞态流 409 拒删且 UID 不变、重挂落到旧节点后再核查报
   `storage_attached`；UID 流新 UID 记录保留；超时流约 2.0s 被分类（未等满 6s）、清故障后恢复成功。
4. **网页 DOM 点击冒烟**：`npm install && UI_BASE=http://127.0.0.1:8000 node scripts/ui_smoke.mjs`
   （jsdom，等价于人工点击：渲染→正常核查→清理→Pod Running→竞态核查拦截）——
   针对 `scripts/run_local.sh` 起在 18000 端口的最终代码实测 **17/17 通过、无页面未捕获错误**
   （开发期对临时副本的同构脚本为 18/18）。另 `node --check app/static/app.js` 通过。

> 说明：当前沙箱没有 Docker 二进制/守护进程（也无 root），因此**未能在本机实际执行
> `docker compose up --build`**；已做的核对是：`docker-compose.yml` 通过 YAML 结构解析且三个服务
> 均含 build/command/healthcheck/depends_on；`Dockerfile` 与 `requirements.txt` 的依赖版本与上面
> 实测环境一致；三个容器入口命令已被 selftest 以子进程方式原样执行并全链路验证。在有 Docker 的
> 机器上 `docker compose up --build` 后应得到与 `scripts/run_local.sh` 相同的行为。

---

## 7. 改动核对（交付文件）

```
Dockerfile                     单镜像三服务，python:3.11-slim + requirements
docker-compose.yml             csi-sim/k8s-sim/web 三服务、健康检查、依赖、端口、超时/窗口变量
requirements.txt               运行依赖（与实测版本对齐）
requirements-dev.txt           额外 pytest
package.json                   可选 jsdom UI 冒烟依赖
common/model.py                场景常量、VA 命名规则、状态码与中文文案
common/safety.py               纯函数安全判定 + 拦截原因/指引（核心规则）
sim/csi_sim.py                 CSI 存储模拟端：状态机、异步 attach/detach、超时/错误故障
sim/k8s_sim.py                 K8s API 子集 + MountRequest + attach 调和循环 + 管理/注入接口
app/config.py                  环境变量配置
app/clients.py                 到两个模拟端的异步 HTTP 客户端（CSI 查询 wait_for 超时兜底）
app/inspector.py               分阶段核查会话、并发窗口、证据采集、清理实时守卫
app/scenarios.py               四个样例定义与竞态/UID 脚本调度（代际取消，重置即失效）
app/main.py                    FastAPI 路由、聚合 state、清理编排与审计
app/templates/index.html       中文控制台页面结构
app/static/styles.css          控制台样式（响应式）
app/static/app.js              轮询渲染、核查/清理/挂载/故障/样例交互
scripts/run_local.sh           无 Docker 本地三服务启动
scripts/selftest.py            43 项真实子进程 E2E 自测
scripts/ui_smoke.mjs           jsdom 点击冒烟（17 项）
tests/test_safety.py           安全判定单测（10）
tests/test_e2e_inprocess.py    ASGI 全栈集成测试（3 个场景用例）
pytest.ini / .gitignore / .dockerignore
```

自测产物 `.run/`、`.pytest_cache/`、`node_modules/`、`__pycache__/` 均已忽略。

---

## 8. 未完成项 / 已知限制

- **未在本沙箱运行真实 Docker Compose**（环境无 docker/root）；Compose 路径仅完成静态核对，
  容器内行为由相同入口的子进程 E2E 与 ASGI 集成测试等价覆盖。建议在有 Docker 的环境首跑
  `docker compose up --build` 并执行 `python3 scripts/selftest.py`（或对 Compose 暴露的
  `:8000` 跑 `node scripts/ui_smoke.mjs`）做一次验收。
- K8s/CSI 均为**行为模拟**：未实现完整 apiserver 鉴权、watch、etcd、真实 gRPC CSI
  （NodeStage/NodePublish 的宿主操作）与多卷/多驱动；状态为进程内存态，重启复位。
- 页面为原生 JS + 1s 轮询（未做 SSE/WebSocket）；核查进度最快约 0.2s 粒度刷新，演示窗口已拉长。
- 未做用户认证/多租户/审计持久化；操作审计仅保存在 web 进程内存并随 `/api/state` 返回。
- 竞态样例的“旧节点恢复重挂”是脚本化注入（确定性演示），不是随机并发；手动故障按钮可覆盖
  UID 变更与 CSI 超时/错误，真实世界的任意时序由清理端点的终态守卫兜底。
