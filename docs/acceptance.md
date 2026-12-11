# 验收记录

验收版本：`17a6177`。已有 kind 实验直接引用原记录，不重复运行。

## 核心要求

| 要求 | 结论 | 证据 |
| --- | --- | --- |
| GPU 任务管理与调度 | 通过 | 自然完成、提前完成和取消后的 4→2→1 卡补位均验证原 Pod UID、节点和 GPU 占用。[集成测试](../tests/integration/gpu_tasks_test.go) · [装箱实验](kind-gpu-binpacking.md) |
| 前后端完整链路 | 功能完成，浏览器记录待补 | React 通过 Go API 提交、查询和操作任务，展示节点资源及异常。[页面](../web/src/main.jsx) · [运行方法](../README.md#运行方法) |
| 正确性与工程质量 | 通过 | 覆盖资源分配、排队恢复、重复操作、非法输入、未知任务和并发接管。[任务测试](../internal/task/manager_test.go) · [双实例测试](../tests/integration/cross_instance_test.go) |
| Kubernetes 设计 | 通过 | 已说明 Job 转换、GPU 声明、Pending 排查、状态同步和调度职责，并提供 YAML。[设计](../design.md#3-架构设计) · [Job 示例](../config/kind/gpu-job.yaml) |
| Git 与工程交付 | 通过 | 功能分支和 PR #1–#10 保留开发及验证记录；README 提供版本、启动、测试和清理命令。[仓库](https://github.com/X1Kun/Mini-Computing-Platform) |

## 当前检查

| 命令 | 结果 |
| --- | --- |
| `go test -race ./...` | 通过 |
| `go vet -tags=integration ./...` | 通过 |
| `npm --prefix web test` | 6 项通过 |
| `npm --prefix web run build` | 通过 |

## 选做方向与恢复实验

- **方向 A**：12 个并发单卡任务达到 6 个运行、6 个排队；双实例同键只保留一个任务和 Job，进程退出后可接管提交与取消。[双实例测试](../tests/integration/cross_instance_test.go)
- **方向 C**：工作节点掉线后，历史保留、健康节点继续服务；节点恢复后，等待任务按原标识启动。[故障记录](kind-worker-recovery.md)
- **方向 B**：装箱策略减少双节点拓扑中的 GPU 碎片。[调度对照](kind-gpu-binpacking.md)
- **方向 D**：页面每两秒刷新，展示排队原因、任务反馈和过期观测。
- **AI 协作**：工具、参与范围、问题修正和正确性验证见 [README](../README.md#ai-辅助与验证)。

## 浏览器手工验收（待补）

记录日期和浏览器，验证提交、非法输入提示、4→2→1 卡补位、提前完成、取消和重启后的历史展示。截图可选，不是交付必需项。
