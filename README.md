# Mini AI Computing Platform

本地集群使用 kind 和 Kubernetes Job。`node-a` 提供 4 张、`node-b` 提供 2 张模拟 GPU。GPU Job 使用 `gpu-binpack`，每个 Pod 在一台节点上申请所需的全部 `demo.example.com/gpu`。调度器先筛掉余量不足的节点，再按放入后 GPU 利用率评分，为较大的任务保留单节点容量。两台 worker 都放不下时由 Kubernetes 排队。示例 worker 可定时退出，也可收到提前完成信号后退出。 [平台架构](design.md) · [装箱配置](config/kind/gpu-scheduler/scheduler.yaml)

## 本地集群

需要 Bash、Docker、kind、`kubectl` 和 `jq`。Docker daemon 需可访问，并能运行三个 kind 节点容器。首次运行需要能拉取节点镜像和 `busybox:1.36`，也可提前将镜像放入本机 Docker 缓存。节点镜像在 `config/kind/cluster.yaml` 中按 digest 固定。本地版本组合为 kind `v0.22.0`、Kubernetes `v1.29.2`、`kubectl v1.28.0`、Docker `28.1.1`、`jq 1.6`。

在仓库根目录运行以下命令。

```bash
./scripts/kind/up.sh
./scripts/kind/smoke.sh
./scripts/kind/down.sh
```

| 文件 | 职责 |
| --- | --- |
| [`up.sh`](scripts/kind/up.sh) | 创建或复用 `mini-ai`，准备命名空间，登记模拟 GPU，并等待工作节点容量和 GPU 调度器就绪。 |
| [`smoke.sh`](scripts/kind/smoke.sh) | 检查环境，加载 worker 镜像，执行 4/2/1 卡调度测试，清理本次测试的 Job。 |
| [`down.sh`](scripts/kind/down.sh) | 删除 `mini-ai` 本地集群，供下次重新创建。 |
| [`common.sh`](scripts/kind/common.sh) | 提供集群参数、`kubectl` 调用封装、节点发现和容量校验。 |
| [`jq/`](scripts/kind/jq/) | 存放节点拓扑和测试 Pod 状态的 JSON 过滤器，由 Shell 脚本调用。 |

任务命名空间为 `mini-ai-tasks`，Kubernetes 上下文为 `kind-mini-ai`。kind 创建或导出 kubeconfig 时会将该上下文设为当前上下文。`up.sh` 可重复执行，并打印逻辑节点名、实际 Node 名、`Ready`、`capacity` 和 `allocatable`。已有 `mini-ai` 集群可直接重跑 `up.sh`，在 `kube-system` 安装 `mini-ai-gpu-scheduler`。其他集群可通过 `-job-template` 指定使用 `default-scheduler` 的 Job 模板。

在模拟 GPU 空闲时运行 `smoke.sh`。4 卡和 2 卡任务占满节点后，1 卡 Pod 应处于 `Unschedulable`。4 卡 Job 自然完成后，同一个 1 卡 Pod 应在 A 启动，此时 2 卡 worker 仍在 B 运行。完整运行通常需要约两分钟。使用 Docker containerd 镜像存储时，脚本按 worker 平台导出镜像再导入 kind，需要支持 `docker image save --platform` 的 Docker 客户端及 Docker API `1.48` 或更高版本。

## 单独运行 4 卡 Job

先运行 `up.sh`，再提交 Job。默认运行 30 秒。示例通过 `kubectl set env --local` 在创建前将 `SIM_DURATION_SECONDS` 设置为 20 秒。

```bash
kubectl --context kind-mini-ai -n mini-ai-tasks set env --local \
  -f config/kind/gpu-job.yaml SIM_DURATION_SECONDS=20 -o yaml |
  kubectl --context kind-mini-ai -n mini-ai-tasks create -f -
kubectl --context kind-mini-ai -n mini-ai-tasks wait \
  --for=condition=Complete job/gpu-task-demo --timeout=120s
kubectl --context kind-mini-ai -n mini-ai-tasks get pods \
  -l batch.kubernetes.io/job-name=gpu-task-demo -o wide
kubectl --context kind-mini-ai -n mini-ai-tasks delete job gpu-task-demo --cascade=foreground
```

独立运行时，节点会在镜像缺失时拉取 `busybox:1.36`。使用经典 Docker 镜像存储时，也可以通过 `docker pull busybox:1.36` 和 `kind load docker-image --name mini-ai busybox:1.36` 提前加载。若 Job 一直等待，用 `kubectl --context kind-mini-ai -n mini-ai-tasks describe pods -l batch.kubernetes.io/job-name=gpu-task-demo` 查看 Pod 条件和事件。未绑定的 Pod 应先检查 `PodScheduled` 和节点剩余容量。已绑定的 Pod 应查看 `worker` 的容器状态和镜像拉取事件。

## 启动 API 和网页

Go API 和 React 都在宿主机运行。API 通过 `client-go` 创建 Job 和读取执行状态，SQLite 持久化任务、幂等键、取消意图和终态。数据库默认位于 `data/tasks.db`，它及 WAL 文件应保留在宿主机的同一个本地目录。新库由 [`schema.sql`](internal/store/schema.sql) 一次建成，已有版本 3 的开发库启动时会在事务中升级到版本 4，保留任务和 Job 关联。早期版本 1 或 2 的开发库请用 `-db` 指定一个新路径。

应用需要 Go 1.22 或以上、启用 CGO 的 C 编译器，以及符合 Vite 要求的 Node.js `^20.19.0 || >=22.12.0`。已验证 Go `1.25.11`、Node.js `20.20.2`、npm `10.8.2`，kind 和 Kubernetes 版本见上文。

在仓库根目录启动 kind，然后在第一个终端启动 API。

```bash
./scripts/kind/up.sh
go run ./cmd/api
```

在第二个终端启动页面，再打开 [http://127.0.0.1:5173](http://127.0.0.1:5173)。

```bash
npm --prefix web ci
npm --prefix web run dev
```

API 默认监听 `127.0.0.1:8080`，Vite 将 `/api` 代理到该地址。用 `go run ./cmd/api -help` 查看参数。默认集群上下文和命名空间为 `kind-mini-ai` 和 `mini-ai-tasks`，新任务的模拟计算时长为 30 秒，从 worker 启动时计时。只试单个任务时，可用 `go run ./cmd/api -duration 15` 缩到 15 秒。若用 `-listen` 改端口，同时将 `MINI_AI_API_URL` 指向新的 API 地址。用以下命令确认两个 worker 的实际名称，并按需传入 `-node-a`、`-node-b`。

```bash
kubectl --context kind-mini-ai get nodes -L demo.example.com/gpu-node
```

### 使用受限账号

默认 kind kubeconfig 可用于本地快速启动。需要用最小权限运行宿主机 API 时，应用 RBAC 并生成一个只含任务账号的临时 kubeconfig。以下命令使用默认命名空间和节点名称。自定义名称时同步调整 RBAC 中的命名空间和 `resourceNames`。

任务账号通过 `patch jobs` 挂起 Job，通过 `create pods/exec` 向固定的 worker 容器发送提前完成信号。两项权限都限定在任务命名空间。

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

### 提交和查询

```bash
curl -i http://127.0.0.1:8080/api/tasks \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-four-001' \
  -d '{"name":"4 卡演示","gpu_count":4}'

curl -sS http://127.0.0.1:8080/api/overview | jq
```

新任务收到 `201` 时，Job 已确认或任务已有终态。例如，在默认 kind 集群申请 6 卡会保留一条「无法执行」的记录，因为最大的单节点只有 4 卡。这条任务不会创建 Job。容量范围内的任务遇到 GPU 暂时被占满时，由 Kubernetes 排队。

收到 `202` 时，任务已落库并等待对账，可用响应中的 `task_id` 在概览中定位任务。网络超时或收到 `502`、`503`、`504` 时，沿用原键和原参数。任务名称可以重复，提交不同任务时使用不同的键。

Go 后台默认以两秒为周期对账。页面以两秒为周期读取概览，并在提交受理后立即刷新。worker 退出后，API 用 `phase=FINISHING` 表示等待 Job 确认结果，页面继续显示「进行中」。Job 到达终态后，如果共享快照缺少 worker 终止详情，API 会实时核对归属该 Job 的 Pod，再归档终态和已知的启动时间、退出码。节点占用显示平台 Pod 的 GPU 请求数，采集失败时会标出过期或未知。

API 重启时沿用原数据库和命名空间，未终态任务会继续对账。若检测到命名空间 UID 变化，API 会记录不匹配并暂停受理新任务，重启后仍会保持暂停，直到再次验证原 UID。旧库仍可查历史，新集群请用 `-db data/new-cluster.db` 开一份库。终态任务对应的 Job（包括取消后挂起的 Job）保留到专用集群退役。

### 提前完成和取消

页面对正在运行的任务显示「提前完成」，对尚未终结且未在取消的任务显示「取消」。也可从概览读取任务 ID 后直接调用 API，将下面的变量分别替换为一项正在运行的任务和一项可取消的任务。

```bash
curl -i -X POST "http://127.0.0.1:8080/api/tasks/$running_task_id/complete"
curl -i -X POST "http://127.0.0.1:8080/api/tasks/$cancel_task_id/cancel"
```

收到 `202` 后，可按任务 ID 在概览中确认最终状态。提前完成由 Job 的完成条件确认。取消请求先写入 SQLite，API 重启后继续处理。取消中的任务显示 `CANCELING`，直到确认 Job 已停止且关联 Pod 都已终止或消失。Kubernetes 根据 Pod 的实际状态释放 GPU。对已完成任务重复完成、对已取消任务重复取消均返回 `200`。状态冲突返回 `409`，未知任务返回 `404`，收到可重试的 `503` 时可对相同任务重试同一动作。

## 验证应用和清理

先让模拟 GPU 空闲。在仓库根目录执行以下命令。冒烟测试会把示例 worker 镜像加载到 kind。应用集成测试通过 HTTP 分别验证自然完成、提前完成和取消后的 4→2→1 卡补位，核对 SQLite、Job、Pod UID 和节点卡数。测试使用 kind 管理员凭据创建并清理临时命名空间和 RBAC，两个手动操作场景由受限账号执行。

```bash
go test -race ./...
go vet ./...
npm --prefix web test
npm --prefix web run build
./scripts/kind/smoke.sh
go test -tags=integration -count=1 -v ./tests/integration
```

只运行同机双进程验收时，在空闲的 kind 集群上执行以下命令。测试启动两个 Go API 子进程，使用独立端口并共享一份临时 SQLite 文件和任务命名空间。它核对并发同键的任务 ID 和 Job UID、参数冲突的 `409`、大小写不同的键，以及 12 个单卡任务达到 6 个运行、6 个等待时的实际 Pod 分配。接管用例先通过受限账号阻止 Job 创建或挂起，确认 A 返回 `202` 后强制结束 A，再给原先运行中的 B 恢复权限，核对 B 接管及重试返回 `200`。

```bash
go test -tags=integration -count=1 -v -run '^TestCrossInstanceRecovery$' ./tests/integration
```

页面可用同一个 4→2→1 卡流程手工验证。用 `go run ./cmd/api -duration 180` 启动 API，等 4 卡任务在 A 运行后提交 2 卡任务，等它在 B 运行后提交 1 卡任务。确认 1 卡任务排队后，在 4 卡任务上选择「提前完成」或「取消」，观察其终态及 1 卡任务在 A 启动。清空运行中的演示任务后，可重跑另一种操作。

浏览器验收额外验证了首次 `202` 响应丢失的情况。页面用原键和参数重试，待提交任务出现在列表中。恢复 Job 访问权限后，同一任务进入运行并自然完成，SQLite、概览与 Kubernetes Job 的任务 ID 一致。

在浏览器模拟任务操作返回可重试的 `503` 后，页面会显示重试提示。随后的概览报告同一任务进入 `CANCELING`、`CANCELED` 或 `COMPLETED` 时，任务行显示新状态并清除重试提示。

工作节点故障验收使用空闲 kind 集群和临时任务库。A 掉线后，B 能继续运行新任务。A 恢复后，等待的 4 卡任务以原 Pod UID 启动。复现命令、时间线和任务标识见 [kind 工作节点掉线与恢复](docs/kind-worker-recovery.md)。

GPU 装箱集成测试先通过 API 提交 2 卡任务，确认它由 `gpu-binpack` 调度到 B 并运行，再提交 4 卡任务，确认它在 A 运行。默认调度与装箱的多种提交顺序对照见 [kind GPU 装箱调度对照](docs/kind-gpu-binpacking.md)。

### Informer 对账实验

API 默认使用 `-reconcile-mode poll`。在宿主机运行 `go run ./cmd/api -reconcile-mode informer` 可试用基于 Job 和 Pod 事件的对账。两种模式可沿用同一份 SQLite 文件。受限账号使用当前的 `config/kind/api-rbac.yaml`，其中任务命名空间内的 Job 和 Pod 允许 `list`、`watch`。Informer 模式每两秒检查命名空间和节点，并在启动及运行期间每 30 秒用实时读取核对任务。可选参数 `-kube-request-log` 将 Kubernetes 读取和 Watch 连接尝试写到一个新建的本地 JSON Lines 文件。

在空闲的 kind 集群上运行候选模式验收及三组配对试验。

```bash
MINI_AI_TEST_RECONCILE_MODE=informer go test -tags=integration -count=1 -v ./tests/integration
MINI_AI_COMPARE_RECONCILERS=1 go test -tags=integration -timeout=30m -count=1 -v \
  -run '^TestInformerComparison$' ./tests/integration
```

配对试验每轮运行一个 API 进程并使用独立的临时命名空间。提交 12 个单卡任务，待 6 个运行、6 个排队后采集一分钟，然后依次完成或取消 4 个任务，测量 Kubernetes 变化到 API 概览可见之间的延迟。试验过程、结果和采用建议见 [Informer 对账对照](docs/kind-informer-reconciliation.md)。

### 清理

停止两个宿主机进程后，可用 `./scripts/kind/down.sh` 移除本地 kind 集群。SQLite 文件会留在宿主机供后续查询。

## 当前里程碑

应用支持提交、查询、自然完成、提前完成、取消和重启恢复。已在 kind 验证同一宿主机上两个 API 进程的并发幂等、GPU 容量和故障接管。两个进程共享本地 SQLite 文件，连接同一个 kind 集群和任务命名空间，并使用相同的 worker 配置。工作节点掉线与恢复实验已完成。

Codex 协助梳理 Spec、实现 API 和页面，并编写了真实 SQLite 与 kind 验收测试。复查时发现 `client-go` 自带的重试可能让一次已持久化的创建尝试包含多个写请求。Job 创建显式禁用该重试，由对账负责重新查询和发起下一次尝试。测试覆盖该行为，以及受理时序、丢失确认、同键重放和终态恢复。
