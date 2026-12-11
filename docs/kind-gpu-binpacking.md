# kind GPU 装箱调度对照

在 kind 的两个模拟 GPU worker 上对照 `default-scheduler` 和 `gpu-binpack`。A 有 4 卡，B 有 2 卡。装箱调度器使用与控制面相同的 Kubernetes 版本，在控制面节点上运行，专门处理指定 `gpu-binpack` 的 Pod。实验直接提交 Job 并检查 Pod 绑定结果。 [运行多个调度器](https://kubernetes.io/docs/tasks/extend-kubernetes/configure-multiple-schedulers/)

## 评分策略

实验 profile 沿用默认过滤与排队，只启用 `NodeResourcesFit` 的节点评分。评分策略 `MostAllocated` 按放入任务后的 GPU 利用率给分。在两节点空闲时提交 2 卡任务，B 的利用率为 100%，A 为 50%，因此 B 得分更高，A 可以继续容纳一个 4 卡任务。 [资源装箱](https://kubernetes.io/docs/concepts/scheduling-eviction/resource-bin-packing/)

## 复现

使用空闲的 `mini-ai` 集群。两台 worker 都须 Ready 且已缓存示例 worker 镜像。`up.sh` 会部署仓库的 [装箱调度配置](../config/kind/gpu-scheduler/scheduler.yaml) 并等它就绪。需要载入 worker 镜像时，可先运行 README 中的 `smoke.sh`。

在仓库根目录的同一个 Bash 会话执行以下命令。

```bash
./scripts/kind/up.sh
lab_ns="mini-ai-binpack-$(date +%s)"
k() { kubectl --context kind-mini-ai "$@"; }
k get nodes -L demo.example.com/gpu-node
k get pods -A -o wide
k create namespace "$lab_ns"
```

每轮开始前确保 GPU 空闲，选择 `default-scheduler` 或 `gpu-binpack`，保持其他 Job 参数一致。每提交一个 Job，等它的 worker 启动或等 Pod 出现 `PodScheduled=False/Unschedulable`，再提交该序列的下一项。用 `kubectl describe pod` 核对等待原因，并记录 Pod 的节点和 UID。

```bash
submit_gpu() {
  local name=$1 gpu=$2 scheduler=$3
  k -n "$lab_ns" create --dry-run=client -f config/kind/gpu-job.yaml -o json |
    jq --arg name "$name" --arg gpu "$gpu" --arg scheduler "$scheduler" '
      .metadata.name = $name
      | .metadata.labels["demo.example.com/binpack-trial"] = "current"
      | .spec.template.spec.schedulerName = $scheduler
      | (.spec.template.spec.containers[] | select(.name == "worker")) |=
          (.env[] |= (if .name == "SIM_DURATION_SECONDS" then .value = "300" else . end)
           | .resources.requests["demo.example.com/gpu"] = $gpu
           | .resources.limits["demo.example.com/gpu"] = $gpu)
    ' | k -n "$lab_ns" create -f -
}

submit_gpu two 2 gpu-binpack
# 确认 two 在运行后，再提交 4 卡任务。
submit_gpu four 4 gpu-binpack
k -n "$lab_ns" get pods -l batch.kubernetes.io/job-name=two -o wide
k -n "$lab_ns" get pods -l batch.kubernetes.io/job-name=four -o wide

# 每轮结束后清理实验 Job，确认 GPU 空闲后再开始下一轮。
k -n "$lab_ns" delete job -l demo.example.com/binpack-trial=current \
  --cascade=foreground --wait=true --timeout=100s
```

实验结束后删除本次创建的任务命名空间。

```bash
k delete namespace "$lab_ns" --ignore-not-found --wait=true --timeout=2m
```

## 实测结果

2026-12-11 UTC，在 `kind-mini-ai` 的 Kubernetes `v1.29.2` 上完成 16 轮对照。每种调度器各跑 8 轮，共创建 42 个 Job。每轮清理前检查 GPU 请求、Job 控制器 UID、Pod 状态和节点占用。所有排队的 Pod 均未绑定节点，调度原因为 `Unschedulable`。当时用临时调度器完成策略选型，实验命名空间 `mini-ai-binpack-1796958524` 及绑定于 03:13:55 UTC 清理完成。

| 提交顺序 | 每种调度器轮数 | 默认调度 | GPU 装箱 |
| --- | ---: | --- | --- |
| 2 → 4 | 3 | 两轮 B → A。一轮先上 A，4 卡任务排队。 | 三轮均 B → A。 |
| 1 → 1 → 4 | 3 | 两个 1 卡任务分布在 A、B，4 卡任务三轮均排队。 | 三轮均 B → B → A。 |
| 2 → 3 → 1 | 1 | 2 卡任务上 A，3 卡任务排队，后提交的 1 卡任务上 B。 | B → A → A，三项均启动。 |
| 4 → 2 → 1 | 1 | A → B，最后的 1 卡任务排队。 | A → B，最后的 1 卡任务排队。 |

`2 → 4` 的第二轮中，默认调度把 2 卡任务放到 A。两台节点各剩 2 卡，后续 4 卡 Pod `a6ce0525-0968-41ac-bd74-b27f908b97ad` 继续等待。对应的装箱轮次先占满 B，4 卡 Pod `fa8862bc-06a9-48c7-9419-f81512f9827b` 在 A 启动。

本次对照显示了保留单节点整块 GPU 容量对这些任务序列的影响。结果覆盖此双节点拓扑和这组提交顺序。每轮的节点分配都在 A 的 4 卡和 B 的 2 卡上限内。

初始化后的平台默认路径也有 API 集成用例。它等待 2 卡任务在 B 上运行后才提交 4 卡任务，并检查两项任务的实际节点与 Pod 的 `schedulerName`。

```bash
go test -tags=integration -count=1 -v -run '^TestGPUProfilePacksTwoBeforeFour$' ./tests/integration
```

接入后在已有 `mini-ai` 集群连续运行两次 `up.sh`，两次均等到 GPU 调度器 Deployment 就绪。集成测试中，先提交的 2 卡任务在 `mini-ai-worker2` 运行，随后提交的 4 卡任务在 `mini-ai-worker` 运行，两个 Pod 的 `schedulerName` 均为 `gpu-binpack`。
