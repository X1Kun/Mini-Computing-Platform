# Mini AI Computing Platform

## 项目介绍

一个可本地复现的 GPU 任务管理平台。用户通过 React 页面提交任务，Go API 将任务持久化到 SQLite，并创建 Kubernetes Job。kind 集群提供 `node-a`（4 卡）和 `node-b`（2 卡）模拟 GPU，由 Kubernetes 调度、排队和释放资源。

支持任务提交、状态与节点占用展示、自然完成、提前完成、取消、幂等重试和重启恢复。核心验收见 [验收记录](docs/acceptance.md)。

### 操作演示

![GPU 任务提交、排队、完成和取消演示（4 倍速）](docs/assets/demo.gif)

### 已知限制

- 使用模拟 GPU 和定时 worker，不执行真实计算，也没有任务 checkpoint。
- 多实例验收限于同一宿主机、共享 SQLite 文件、同一集群和任务命名空间。
- 尚未提供用户认证、多租户隔离、任务优先级和等待时间预估。
- 终态 Job 保留到专用集群退役，长期使用需要增加清理策略。
- Informer 是显式启用的实验模式，默认使用轮询对账。

## 架构

```text
React 页面
    │ HTTP API
    ▼
Go API / manager ──────► SQLite：任务、幂等键、取消意图、终态
    │
    ▼
Kubernetes API ────────► Job controller ────────► worker Pod
    │                                                ▲
    └────────────── gpu-binpack / kube-scheduler ────┘
```

- **任务管理**：SQLite 提交是受理点，提交和取消意图先于 Kubernetes 写入。
- **资源调度**：每个 Pod 在单节点申请全部 GPU。`gpu-binpack` 使用 `MostAllocated` 评分，优先保留大任务所需的整块节点容量。
- **状态同步**：manager 启动时及运行中对账 SQLite、Job 和 Pod；根据 Pod 判断运行与占用，根据 Job 条件归档结果。
- **故障恢复**：API 重启后继续处理未终态任务；节点故障时保留历史，并由健康节点继续服务。

详见 [完整设计](design.md)、[Job 示例](config/kind/gpu-job.yaml) 和 [调度对照](docs/kind-gpu-binpacking.md)。

## 技术选型

| 部分 | 选择 | 用途 |
| --- | --- | --- |
| 前端 | React 18、Vite 7 | 任务表单、状态与资源展示，每两秒刷新 |
| 后端 | Go、`client-go` | HTTP API、任务对账、Kubernetes Job 管理 |
| 存储 | SQLite WAL | 持久化任务和请求意图，支持同机多实例 |
| 集群 | kind、Kubernetes Job | 本地复现调度、执行、取消和节点故障 |
| 调度 | `gpu-binpack`、`MostAllocated` | 减少双节点 GPU 碎片 |
| worker | `busybox:1.36` | 模拟定时计算和提前完成 |

本地验证版本：Go `1.25.11`、Node.js `20.20.2`、npm `10.8.2`、kind `v0.22.0`、Kubernetes `v1.29.2`、kubectl `v1.28.0`、Docker `28.1.1`、jq `1.6`。

## 运行方法

### 1. 准备环境

需要 Bash、Docker、kind、kubectl、jq、Go 1.22+、启用 CGO 的 C 编译器，以及 Node.js `^20.19.0 || >=22.12.0`。Docker 需能运行三个 kind 节点容器，首次运行还需拉取节点镜像和 `busybox:1.36`。

### 2. 启动集群

在仓库根目录执行：

```bash
./scripts/kind/up.sh
```

脚本创建或复用 `kind-mini-ai`，准备 `mini-ai-tasks` 命名空间、模拟 GPU 和调度器。可重复执行，并等待 A=4、B=2 的可分配容量就绪。

### 3. 启动 API 和网页

第一个终端：

```bash
go run ./cmd/api
```

第二个终端：

```bash
npm --prefix web ci
npm --prefix web run dev
```

打开 <http://127.0.0.1:5173>。API 默认监听 `127.0.0.1:8080`，任务默认运行 30 秒；手工演示可用 `go run ./cmd/api -duration 180` 延长时间。其他参数见 `go run ./cmd/api -help`。

任务库默认保存在 `data/tasks.db`。API 重启后沿用任务库和命名空间继续对账；若命名空间 UID 变化，历史仍可读，新任务暂停受理。开发库可从 schema v3 升级到 v4，v1/v2 请通过 `-db` 使用新路径。

### 4. 使用 API

```bash
curl -i http://127.0.0.1:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-four-001' \
  -d '{"name":"4 卡演示","gpu_count":4}'

curl -sS http://127.0.0.1:8080/api/overview | jq

curl -i -X POST "http://127.0.0.1:8080/api/tasks/$running_task_id/complete"
curl -i -X POST "http://127.0.0.1:8080/api/tasks/$cancel_task_id/cancel"
```

`201` 表示 Job 已确认或任务已有终态；`202` 表示已落库、等待对账。网络超时或收到可重试的 `502`、`503`、`504` 时，沿用原幂等键和参数。重复完成已完成任务、重复取消已取消任务返回 `200`；状态冲突返回 `409`，未知任务返回 `404`。

### 5. 可选：使用受限账号

```bash
kubectl --context kind-mini-ai apply -f config/kind/api-rbac.yaml

api_config_dir=$(mktemp -d)
trap 'rm -f -- "$api_config_dir/token" "$api_config_dir/kubeconfig"; rmdir -- "$api_config_dir"' EXIT
kubectl --context kind-mini-ai -n mini-ai-tasks create token mini-ai-api --duration=1h > "$api_config_dir/token"
kubectl --context kind-mini-ai config view --raw --minify --flatten -o json |
  jq --rawfile token "$api_config_dir/token" '{
    apiVersion: "v1", kind: "Config", clusters: .clusters,
    users: [{name: "mini-ai-api", user: {token: ($token | rtrimstr("\n"))}}],
    contexts: [{name: "mini-ai-api", context: {
      cluster: .clusters[0].name, user: "mini-ai-api", namespace: "mini-ai-tasks"
    }}],
    "current-context": "mini-ai-api"
  }' > "$api_config_dir/kubeconfig"
KUBECONFIG="$api_config_dir/kubeconfig" go run ./cmd/api -context mini-ai-api
```

该账号只能在任务命名空间管理平台 Job、读取 Pod 和执行固定完成信号。自定义命名空间或节点名称时，同步调整 `config/kind/api-rbac.yaml` 和 API 参数。

### 6. 排查与清理

Pod 一直 Pending 时，先查看调度条件和事件：

```bash
kubectl --context kind-mini-ai -n mini-ai-tasks describe pods \
  -l batch.kubernetes.io/job-name=gpu-task-demo
```

停止宿主机进程后删除集群；SQLite 文件保留在宿主机：

```bash
./scripts/kind/down.sh
```

## 测试方法

先启动集群并确保模拟 GPU 空闲，然后在仓库根目录执行：

```bash
go test -race ./...
go vet ./...
npm --prefix web test
npm --prefix web run build
./scripts/kind/smoke.sh
go test -tags=integration -count=1 -v ./tests/integration
```

| 检查 | 覆盖内容 |
| --- | --- |
| Go 测试与竞态检测 | 参数校验、幂等、任务状态、重复操作、取消竞争、恢复和故障注入 |
| 前端测试与构建 | 原键重试、业务错误、操作请求和生产构建 |
| kind 冒烟测试 | 集群级 4→2→1 卡调度与自然完成后的补位 |
| API 集成测试 | 自然完成、提前完成、取消后的补位，核对 SQLite、Job、Pod UID 和节点占用 |

单独验证同机双进程：

```bash
go test -tags=integration -count=1 -v -run '^TestCrossInstanceRecovery$' ./tests/integration
```

该测试覆盖同键并发、12 个单卡任务的 6 运行/6 排队，以及进程退出后的提交和取消接管。

### 手工页面验收

用 `go run ./cmd/api -duration 180` 启动 API。依次提交 4、2、1 卡任务，等待前两项分别在 A、B 运行，确认第三项排队；完成或取消 4 卡任务，观察原等待任务在 A 启动。另检查非法输入、异常提示和 API 重启后的历史展示。结果可记入 [验收记录](docs/acceptance.md)。

### 专项实验

- [工作节点掉线与恢复](docs/kind-worker-recovery.md)
- [GPU 装箱调度对照](docs/kind-gpu-binpacking.md)
- [Kubernetes 读取延迟](docs/kind-api-read-latency.md)
- [Informer 对账对照](docs/kind-informer-reconciliation.md)

Informer 候选模式复测命令：

```bash
MINI_AI_TEST_RECONCILE_MODE=informer go test -tags=integration -count=1 -v ./tests/integration
MINI_AI_COMPARE_RECONCILERS=1 go test -tags=integration -timeout=30m -count=1 -v \
  -run '^TestInformerComparison$' ./tests/integration
```

### AI 辅助与验证

**1. 使用工具**

使用 Codex CLI 和 Kimi CLI，结合项目 Skill、subagent、`/review`、`/permission` 和 subagent 盲审机制。Skill 固化仓库结构、开发约束和验证命令，帮助新 session 快速恢复必要上下文，减少无关上下文干扰和 token 消耗；subagent 用于独立审查，辅助发现主开发过程中的遗漏。

**2. 主要协助内容**

AI 参与了需求分析、方案设计、代码实现、测试编写、bug 修复、性能与可靠性审查，以及实验和文档整理。方案、代码和验证结果均由我复查，关键设计经过真实环境实验后再决定是否采用。

**3. 不合理方案的发现与处理**

方案初期出现不合理或难以理解的设计时，我会先要求 AI 拆解并解释到我能理解，再结合自己对 Kubernetes 的认识判断其合理性并提出修改。开发中也发现过实现后的性能和可靠性问题：部分通过模型 review 和 subagent 盲审解决，部分由自己的经验判断，并结合其他模型重新设计。例如代码复查发现 `client-go` 自动重试可能让一次持久化的创建尝试包含多个写请求，因此关闭客户端自动重试，改由对账查询并发起下一次尝试。Informer 机制也不仅比较了实现方案，还通过三组配对实验检查正确性、API 读取量和状态延迟；根据终态长尾结果，最终保留轮询为默认模式。详见 [Informer 对账对照](docs/kind-informer-reconciliation.md)。

**4. 核心功能正确性**

我以“能够理解和维护”为接受实现的前提，按 HTTP API、任务管理、SQLite 存储、Kubernetes 适配和 React 页面拆分模块，明确任务受理、状态对账和资源统计的职责。AI 修改通过代码审查、Go 竞态测试、真实 SQLite 测试、kind 集成测试以及并发和故障注入验证；调度、双实例恢复、节点故障和 Informer 实验均保留可复现命令与实测记录。测试入口见 [测试方法](#测试方法)，结果索引见 [验收记录](docs/acceptance.md)。
