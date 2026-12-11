# kind 工作节点掉线与恢复

实验在空闲的 `mini-ai` 集群运行。A 节点有 4 张模拟 GPU，B 节点有 2 张。控制面和 Go API 在实验期间持续运行。任务使用临时命名空间和 SQLite 文件。 [设计与验收目标](../design.md#52-kind-工作节点故障)

## 复现

在仓库根目录确认两台 worker 均 Ready，模拟 GPU 空闲。查询节点标签及 kind 容器名，以下命令使用仓库的默认节点名。用 Python 3 的标准库查询 SQLite。

```bash
./scripts/kind/up.sh
kubectl --context kind-mini-ai get nodes -L demo.example.com/gpu-node
kubectl --context kind-mini-ai get pods -A -o wide
kind get nodes --name mini-ai

fault_dir=$(mktemp -d)
fault_ns="mini-ai-node-fault-$(date +%s)"
fault_api="http://127.0.0.1:18080"
kubectl --context kind-mini-ai create namespace "$fault_ns"
kubectl --context kind-mini-ai patch --local -f config/kind/gpu-job.yaml \
  --type=merge -o yaml -p '{
    "spec":{"template":{"spec":{"tolerations":[
      {"key":"node.kubernetes.io/not-ready","operator":"Exists","effect":"NoExecute","tolerationSeconds":30},
      {"key":"node.kubernetes.io/unreachable","operator":"Exists","effect":"NoExecute","tolerationSeconds":30}
    ]}}}
  }' > "$fault_dir/job.yaml"
go build -o "$fault_dir/mini-ai-api" ./cmd/api
"$fault_dir/mini-ai-api" -context kind-mini-ai -namespace "$fault_ns" \
  -node-a mini-ai-worker -node-b mini-ai-worker2 -listen 127.0.0.1:18080 \
  -duration 900 -db "$fault_dir/tasks.db" -job-template "$fault_dir/job.yaml" \
  > "$fault_dir/api.log" 2>&1 &
fault_api_pid=$!

submit_fault_task() {
  curl -fsS "$fault_api/api/tasks" \
    -H "Idempotency-Key: $1" -H 'Content-Type: application/json' \
    -d "$(jq -cn --arg name "$1" --argjson gpu "$2" '{name:$name,gpu_count:$gpu}')"
}

for attempt in {1..30}; do
  overview=$(curl -fsS --max-time 2 "$fault_api/api/overview" 2>/dev/null) &&
    jq -e '.cluster | select(.state == "live")' <<< "$overview" && break
  sleep 2
done
```

临时 Job 模板将两种节点失联污点的 toleration 缩短到 30 秒，使驱逐阶段更容易观察。节点失联检测和 Pod 终止还需要各自的处理时间。等概览报告 `cluster.state=live` 后开始提交。 [Kubernetes 污点与容忍](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/)

1. 用 `history_id=$(submit_fault_task history-4 4 | jq -r .task_id)` 创建历史任务并取得 ID。等它在 A 上运行后，用 `curl -fsS -X POST "$fault_api/api/tasks/$history_id/complete"` 提前完成。记录 `COMPLETED` 的任务 ID、结束时间和退出码。
2. 用 `submit_fault_task running-4 4` 创建长时任务。等它在 A 上运行后，用 `submit_fault_task waiting-4 4` 创建等待任务。确认等待 Pod 未绑定且原因是 `Unschedulable`，记录两个 Job UID 和原等待 Pod UID。
3. 在确认 `mini-ai-worker` 是此集群的 A 节点后，执行 `docker kill --signal=KILL mini-ai-worker`。等 API 概览显示 A 不可用、B 可用，再用 `submit_fault_task healthy-1 1` 提交任务。确认 1 卡任务在 B 上运行、等待的 4 卡任务还未绑定，历史的结束时间保持原值。观察原 A Pod 的 `deletionTimestamp`，记录此时的 Job 条件。待概览产生新的 `cluster.observed_at` 后，在原 Pod 仍绑定且未进入终态时核对 A 的 4 卡占用。
4. 执行 `docker start mini-ai-worker`。等 A 恢复 Ready 和 4 卡可分配量。模拟 GPU 容量缺失时可重跑 `./scripts/kind/up.sh` 登记资源。观察原运行 Job 的终态及 Pod 是否停止或消失，并检查排队任务使用原来的任务、Job 和 Pod 标识在 A 上运行。

在故障前、发现掉线、看到驱逐和恢复补位时，分别抓取概览、节点、任务命名空间的 Job、Pod 和事件。用 SQLite 中的任务 ID 和 Job UID 关联这些数据。

```bash
curl -fsS "$fault_api/api/overview" | jq
kubectl --context kind-mini-ai get nodes mini-ai-worker mini-ai-worker2 -o json
kubectl --context kind-mini-ai -n "$fault_ns" get jobs,pods -o json
kubectl --context kind-mini-ai -n "$fault_ns" get events --sort-by=.metadata.creationTimestamp
python3 - "$fault_dir/tasks.db" <<'PY'
import sqlite3
import sys
with sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True) as db:
    for row in db.execute(
        "SELECT idempotency_key, task_id, job_uid, status, reason, "
        "node, finished_at, exit_code FROM tasks ORDER BY submitted_at"
    ):
        print(row)
PY
```

## 清理

若离线观察超时，保存现场后重启 A。即使实验中断，也应先让 A 恢复，再清理实验命名空间。

```bash
kubectl --context kind-mini-ai wait --for=condition=Ready node/mini-ai-worker --timeout=140s
kill "$fault_api_pid"
wait "$fault_api_pid"
kubectl --context kind-mini-ai delete namespace "$fault_ns" --wait=true --timeout=2m
```

## 实测记录

2026-12-10 UTC，kind `v0.22.0`、Kubernetes `v1.29.2`、Docker `28.1.1`、Go `1.25.11`。使用同一个 Go API 进程和临时命名空间 `mini-ai-node-fault-1796918244`，4 次提交均返回 HTTP `201`。

| UTC 观测时间 | 结果 |
| --- | --- |
| 15:57:52 | A 上第二个 4 卡任务运行，第三个 4 卡任务为 `QUEUED/Unschedulable`。第一个任务已归档为 `COMPLETED`，结束时间为 15:57:37，退出码为 0。 |
| 15:58:03 | 完成向 A 的 kind 容器发送 `SIGKILL`。 |
| 15:58:39 | Node `Ready=Unknown`，概览显示 A 不可用、B 可用，集群观测仍为 `live`。等待的 4 卡 Pod 未绑定。 |
| 15:58:48 | 掉线期间新提交的 1 卡任务在 B 上运行。 |
| 15:59:14 | A 上原运行 Pod 出现 `deletionTimestamp`，仍绑定在 A，Pod 阶段仍为 `Running`。 |
| 15:59:31 | A 恢复 Ready，`allocatable` 为 4 卡，实验无需重新登记模拟资源。 |
| 15:59:47 | 观测到原运行任务已归档为 `FAILED/BackoffLimitExceeded`，对应 Job 为 `Failed=True`，原 Pod 已消失。等待任务以原来的任务、Job 和 Pod 标识在 A 上运行，B 的 1 卡任务继续运行。 |
| 16:00:21 | Go API 进程和实验命名空间已清理。 |

SQLite 的历史任务整行与故障前一致，失败任务保留原 Job UID 和开始时间。Kubernetes 未提供该 worker 的退出码，SQLite 中该字段为空。恢复时 A、B 分别占用 4 卡和 1 卡。

| 任务 | 任务 ID | Job UID | Pod UID |
| --- | --- | --- | --- |
| `history-4` | `170a3af4-8afc-4bd5-8cd9-37bbb8130186` | `f9b67940-7821-4c62-9eed-edb43447d51c` | `b21f458a-25ec-42ca-8e88-895e91894b71` |
| `running-4` | `2e57fa2b-78e7-447c-afd9-8b054224b71d` | `22357100-5805-475c-8fec-17c56c92cc71` | `62b92cf7-ff63-45ba-b80d-ddecb654e96a` |
| `waiting-4` | `f763c879-d723-4571-a392-d395786c42b1` | `29787e41-ec7a-437d-9e0a-ff50096932a9` | `60abc9e5-b667-4b83-b761-f19d2da274b6` |
| `healthy-1` | `369b0550-d2b2-4e6a-909e-ec75b1c98eb4` | `cc80d646-9bc9-4f80-b906-eed102e70fb1` | `b4d71566-aa01-495e-b42b-3044d74a65d7` |

### 驱逐后的占用复核

在临时命名空间 `mini-ai-node-fault-1796919818` 复跑。16:25:26 UTC 观测到原 Pod 的删除标记，16:25:29 的新概览快照仍将 4 卡计入不可用的 A。此时 Job 已报告 `Failed=True/BackoffLimitExceeded`，SQLite 已归档 `FAILED`，但原 Pod `781b2742-e5f1-43f5-9c55-68b5ecf4b444` 仍绑定在 A 且未进入 Pod 终态。任务结果与 GPU 占用在这段时间分别反映 Job 条件和 Pod 状态。 [Kubernetes Job 终态条件](https://kubernetes.io/docs/concepts/workloads/controllers/job/#terminal-job-conditions)

16:25:37，A 恢复 Ready 和 4 卡可分配量。16:25:49，等待任务 `680a45a1-8b21-45b1-8010-65c0e5f4f995` 以原 Job UID `bde5989e-1cf3-4962-969b-d2a2b60452d3` 和 Pod UID `430e30d5-ae1f-4c52-9d6a-e2debb8f73b7` 在 A 上运行。16:26:16，实验命名空间完成清理。
