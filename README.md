# Mini AI Computing Platform

本地开发集群使用 kind、Kubernetes Job 和默认调度器。`node-a` 提供 4 张、`node-b` 提供 2 张模拟 GPU。每个 Job 的单个 Pod 申请任务所需的全部 `demo.example.com/gpu`，两台 worker 都放不下时由 Kubernetes 排队。示例 worker 用定时退出模拟任务完成。后续平台架构见 [design.md](design.md)。

## 本地集群

需要 Bash、Docker、kind、`kubectl` 和 `jq`。Docker daemon 需可访问，并能运行三个 kind 节点容器。首次运行需要能拉取节点镜像和 `busybox:1.36`，也可提前将镜像放入本机 Docker 缓存。节点镜像在 `config/kind/cluster.yaml` 中按 digest 固定。本地版本组合为 kind `v0.22.0`、Kubernetes `v1.29.2`、`kubectl v1.28.0`、Docker `28.1.1`、`jq 1.6`。

在仓库根目录运行以下命令。

```bash
./scripts/kind/up.sh
./scripts/kind/smoke.sh
./scripts/kind/down.sh
```

`up.sh` 创建或复用 `mini-ai`，登记模拟 GPU，并打印逻辑节点名、实际 Node 名、`Ready`、`capacity` 和 `allocatable`。任务命名空间为 `mini-ai-tasks`，Kubernetes 上下文为 `kind-mini-ai`。kind 创建或导出 kubeconfig 时会将该上下文设为当前上下文。可以重复执行 `up.sh`，也可以在 `down.sh` 删除集群后用同一命令重建。

在模拟 GPU 空闲时运行 `smoke.sh`。脚本先加载 worker 镜像，再依次启动 4 卡和 2 卡 Job，确认 1 卡 Pod 处于 `Unschedulable`。4 卡 Job 自然完成后，同一个 1 卡 Pod 应在 A 启动，此时 2 卡 worker 仍在 B 运行。测试使用独立的 Job 名，结束时清理本次创建的 Job 和 Pod。完整运行通常需要约两分钟。使用 Docker containerd 镜像存储时，脚本按 worker 平台导出镜像再导入 kind，需要支持 `docker image save --platform` 的 Docker 客户端及 Docker API `1.48` 或更高版本。

## 单独运行 4 卡 Job

先运行 `up.sh`，再提交 Job。默认运行 60 秒。示例通过 `kubectl set env --local` 在创建前将 `SIM_DURATION_SECONDS` 设置为 20 秒。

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
