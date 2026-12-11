# kind Informer 对账对照

用同一个 Go API 二进制比较两秒轮询与 Job、Pod Informer。在 `kind-mini-ai` 上测试两个模拟 GPU 节点，A 有 4 卡，B 有 2 卡。两种模式都使用 `gpu-binpack`、`busybox:1.36` worker、300 秒模拟时长和同一种命名空间内的受限权限。每次运行使用新的任务命名空间及 SQLite 文件。 [实验 Spec](../Spec/2026-12-11-informer-reconciliation-experiment/plan.md) · [历史轮询测量](kind-api-read-latency.md#共享-pod-观测复测)

## 复现

测试环境使用 kind `v0.22.0`、Kubernetes `v1.29.2`、`kubectl v1.28.0`、Docker CLI `28.1.1` 和 Go `1.25.11`。在已有空闲集群上运行。首次准备集群和 worker 镜像的命令见 [README](../README.md#验证应用和清理)。

```bash
go test -race ./...
go vet -tags=integration ./...
MINI_AI_TEST_RECONCILE_MODE=informer go test -tags=integration -count=1 -v ./tests/integration
MINI_AI_COMPARE_RECONCILERS=1 go test -tags=integration -timeout=30m -count=1 -v \
  -run '^TestInformerComparison$' ./tests/integration
```

采样程序通过 `-reconcile-mode=poll|informer` 选择对账模式，通过 `-kube-request-log` 记录 API 发出的 Kubernetes 请求。Informer 使用 30 秒实时审计，节点与命名空间每两秒检查。每轮并发提交 12 个单卡任务，确认 6 个运行、6 个因资源不足排队，记录 60 秒稳定窗口。随后按 A 完成、B 取消、A 取消、B 完成的顺序逐个释放卡位。同一轮内按任务提交键选定每台节点上的释放目标，每次等原 worker 停止和一个等待 worker 启动后才释放下一卡。

请求数在应用的 HTTP transport 入口统计，包含失败请求、审计和回退读取。Watch 按连接请求计数。独立观测器通过 Job 和 Pod 的 Watch 记录首次收到状态的时间，并每 200 ms 查询概览。对同一任务取首次 API 可见时间与 Kubernetes 首次观测时间的差值。负值单列为观测顺序偏差，超时单列。P50 和 P95 使用最近秩算法。

## 正确性

Informer 模式的 kind 验收覆盖同键重放和参数冲突、双 API 进程并发容量、提交和取消接管、4→2→1 的自然完成、提前完成和取消，以及 API 重启后的终态历史。每种补位场景均核对等待 Pod 的 UID 和节点占用。受限账号执行候选模式的任务操作。

Go 竞态测试、带集成标签的 `go vet` 和 Informer 模式的 kind 套件均通过。可控测试覆盖初始 LIST 失败、WATCH 断开和资源版本过期、同键事件合并、SQLite 行版本冲突、无事件时的提交与取消恢复，以及终止中的 Pod 继续占用 GPU。

## 2026 年 12 月 11 日实测

三组顺序依次为 `poll → informer`、`informer → poll`、`poll → informer`。六轮都完成了 60 秒稳定窗口和四次逐个补位，试验共用时 993 秒。首次可用概览时间从 API 子进程启动算起，缓存同步时间由 API 进程记录。

| 组别 | 模式 | 首次可用概览 | Informer 初始同步 | 缓存首次可用 |
| --- | --- | ---: | ---: | ---: |
| 1 | poll | 1.202 s | — | — |
| 1 | informer | 0.601 s | 101 ms | 803 ms |
| 2 | informer | 1.001 s | 101 ms | 803 ms |
| 2 | poll | 0.402 s | — | — |
| 3 | poll | 1.001 s | — | — |
| 3 | informer | 0.402 s | 101 ms | 802 ms |

每轮轮询在首次可用概览前发出 6 次请求，分别为 1 次 Namespace GET、4 次 Node GET 和 1 次 Pod LIST。每轮 Informer 在该时点前发出 13 次请求，分别为 2 次 Namespace GET、6 次 Node GET、1 次 Job LIST、2 次 Pod LIST，以及 Job 和 Pod 各 1 次 WATCH。Informer 从进程启动到缓存首次可用共发出 18 次请求，其中有 1 次 Job GET、4 次 Namespace GET、8 次 Node GET、1 次 Job LIST、2 次 Pod LIST，以及 Job 和 Pod 各 1 次 WATCH。

### 稳定窗口请求

| 组别 | 模式 | Job GET | Namespace GET | Node GET | Pod LIST | 总读取／分钟 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | poll | 268 | 22 | 44 | 22 | 356 |
| 1 | informer | 24 | 32 | 64 | 2 | 122 |
| 2 | informer | 24 | 32 | 64 | 2 | 122 |
| 2 | poll | 191 | 16 | 32 | 16 | 255 |
| 3 | poll | 299 | 25 | 48 | 25 | 397 |
| 3 | informer | 24 | 32 | 64 | 2 | 122 |

三组读取量分别下降 65.7%、52.2% 和 69.3%，合计下降 63.7%。每轮 Informer 的稳定窗口含两次实时审计。六轮的稳定及释放窗口内，Job LIST 和 WATCH 连接尝试数均为零。

### 释放窗口与状态延迟

每轮各有 4 个运行态样本与 4 个终态样本。六轮均为零观测顺序偏差、零转换超时及零概览读取错误。

| 组别 | 模式 | 运行态 P50 / P95 | 终态 P50 / P95 | 释放窗口读取 |
| --- | --- | ---: | ---: | ---: |
| 1 | poll | 1.052 / 2.314 s | 1.004 / 2.565 s | 230 |
| 1 | informer | 0.108 / 0.243 s | 0.510 / 1.119 s | 92 |
| 2 | informer | 0.385 / 1.012 s | 0.542 / 1.242 s | 98 |
| 2 | poll | 0.928 / 2.492 s | 1.282 / 2.448 s | 205 |
| 3 | poll | 1.811 / 3.742 s | 0.380 / 1.089 s | 221 |
| 3 | informer | 0.360 / 1.728 s | 0.394 / 15.096 s | 124 |

合并每种模式的 12 个样本后，运行态 P50 / P95 从 1.701 / 3.742 s 降到 0.264 / 1.728 s，终态从 1.004 / 2.565 s 变为 0.542 / 15.096 s。每组各 4 个样本，合并后每种模式各 12 个样本，最近秩 P95 均取该组最大值。

第三组 Informer 的两次提前完成分别耗时 15.096 s 和 9.242 s。该轮日志在 05:10:03 UTC 记录了一次读取 worker B Node 超时，观测器记录了一个含 127 个样本的过期区间，按 200 ms 采样间隔约为 25 秒。其余五轮观测到的过期样本均为零。现有记录可确认这些现象发生于同一轮，缺少区分 Watch 交付、队列等待和实时回退耗时的分段时间。

## 采用建议

保留轮询为默认，Informer 通过显式参数启用。稳定窗口的读取收益可复现，运行态更快，但第三组的终态长尾超过了轮询。在考虑默认启用前，应分段记录事件接收、队列等待、实时审计和 SQLite 写入时间，并在注入节点读取超时的条件下复测。
