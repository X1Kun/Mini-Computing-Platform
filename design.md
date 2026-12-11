# Mini AI Computing Platform 设计

## 1. 项目需求

- 在两个节点管理 6 张逻辑 GPU。节点 `node-a` 有 4 卡，`node-b` 有 2 卡。每个任务在单节点申请全部 GPU，同一卡额不能重复分配。
- Web 页面支持提交、完成和取消任务，展示任务状态、排队原因和节点占用。资源不足时任务排队，释放资源后等待任务能够启动。
- 自动化覆盖 4、2、1 卡验收流程、并发提交、重复操作、非法请求和服务重启。交付 README、Job 示例、测试和 AI 使用说明，并通过功能分支和 PR/MR 记录验证结果。 [题目](task.md)

## 2. 项目概述

采用 **React + Go + Kubernetes Job**。SQLite 保存业务任务、提交意图和终态历史。开发和演示使用 kind 的一个控制面和两个工作节点，在节点上声明模拟 GPU 扩展资源。每个任务直接创建一个 Job，Pod 内的 worker 容器用一段可配置的运行时长模拟计算。worker 到时自动退出，用户也可以提前完成或取消任务。

`manager` 是 Go API 进程内的任务管理模块。它在请求受理后尝试推进任务，并在启动和运行期间根据 SQLite 中的未终态任务与 Job、Pod 对账。首版 React 和 Go API 运行在宿主机，SQLite 使用该宿主机的本地持久文件，kind 提供 Kubernetes 集群。多实例验收限于同一宿主机、同一数据库文件、同一集群和相同的执行配置。集群内 Deployment 及跨节点副本留待后续。Kubernetes 自带的 Job controller 管理 Pod 生命周期，`kube-scheduler` 负责排队和节点选择。 [Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/) · [SQLite WAL](https://sqlite.org/wal.html)

**首版业务主线为方向 A 和方向 C。**

| 方向 | 交付与验收 |
| --- | --- |
| A · 分布式与并发 | 并发提交满足节点容量约束。同一幂等键的重试共享一条任务记录，在专用命名空间保留该任务的 Job 名。重启后恢复已受理任务和终态历史。 |
| C · 云原生与基础设施 | 在 kind 上复现双节点 GPU 容量，跑通 Job 创建、Pod 排队、执行和释放后的自动补位，并验证工作节点故障时已完成、执行中和待调度任务的不同结果。用 README 和实验记录给出复现步骤。 |

React 页面提供方向 D 的基础任务反馈。方向 B 已通过 `MostAllocated` 和 kind 对照实验验证基础 GPU 装箱；优先级、防饥饿、多 GPU 型号及进一步的碎片优化留作后续实验。

## 3. 架构设计

```mermaid
flowchart TD
    UI["React<br/>提交、完成、取消、查看概览"]
    API["Go HTTP API<br/>参数校验与错误响应"]
    MGR["Go manager<br/>处理请求、启动和定期对账"]
    DB[("SQLite 任务档案<br/>提交意图、任务状态、终态历史")]
    KAPI["Kubernetes API Server<br/>Job、Pod、Node"]
    JC["Kubernetes Job controller<br/>创建 Pod、处理挂起、记录终态"]
    KS["kube-scheduler<br/>等待资源、选择并绑定节点"]
    WORKER["节点上的 worker Pod<br/>到时或收到提前完成信号后退出"]

    UI -->|"用户操作或轮询概览"| API
    API -->|"任务请求"| MGR
    MGR <-->|"先提交业务记录，后归档执行结果"| DB
    MGR <-->|"创建或读取 Job、读取 Pod 和 Node、完成或挂起"| KAPI
    KAPI -->|"转发手动完成命令"| WORKER
    KAPI -->|"Job"| JC
    JC -->|"管理 Pod 与 Job 状态"| KAPI
    KAPI -->|"未绑定的 Pod"| KS
    KS -->|"写入节点绑定"| KAPI
    KS -.->|"节点绑定后由 kubelet 启动容器"| WORKER
    WORKER -->|"执行结果由 kubelet 上报"| KAPI
    MGR -->|"任务状态与节点占用"| API
    API -->|"返回页面数据"| UI
```

提交时，`manager` 先把任务写入 SQLite，再创建 Job。Kubernetes 创建 Pod，调度器为它选择满足请求的节点，kubelet 启动容器。worker 到时正常退出，Job controller 写入 Job 的完成条件。Go API 将 Kubernetes 的执行结果转换成平台状态并归档到 SQLite。React 每两秒读取一次概览，操作受理后立即刷新。

`manager` 使用 Kubernetes 官方 Go SDK `client-go` 调用 API Server，按任务档案中的命名空间和名称执行 `BatchV1().Jobs(namespace).Get(ctx, jobName, options)`。命名空间是 Kubernetes API 的资源作用域。同一命名空间内的同名 Job 对应同一个 API 对象位置。默认使用定期查询对账，启动时主动扫描一次。可选的 Informer 模式从任务命名空间的 Job 和 Pod Watch 接收普通状态变化，保留关键动作的实时核对，并周期性扫描 SQLite 中的未终态任务。页面的等待列表反映最近观察到的状态，调度顺序由 Kubernetes 决定。 [Informer 对照](docs/kind-informer-reconciliation.md) · [Kubernetes 对象名称](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/) · [client-go Job 客户端](https://github.com/kubernetes/client-go/blob/master/kubernetes/typed/batch/v1/job.go) · [Kubernetes 调度队列](https://kubernetes.io/blog/2024/12/12/scheduler-queueinghint/)

kind 初始化会部署职责限定为 `gpu-binpack` 的第二个 `kube-scheduler`。GPU Job 模板通过 `schedulerName` 选用它。调度器沿用 Kubernetes 的优先级队列、资源过滤和调度重试，用 `NodeResourcesFit` 的 `MostAllocated` 按放入后 GPU 利用率评分。选择这个策略是为了保留单节点的整块 GPU 容量。例如两台节点空闲时，先把 2 卡任务放到 B，就能给后续 4 卡任务留出 A。其他使用 `default-scheduler` 的 Pod 继续由 kind 内置调度器处理。 [调度配置](config/kind/gpu-scheduler/scheduler.yaml) · [顺序对照实验](docs/kind-gpu-binpacking.md)

## 4. 具体设计

### 4.1 集群配置、初始化与恢复

- 部署配置指定任务命名空间、两个 worker 的实际 Node 名称及预期容量。页面以 `node-a`、`node-b` 展示。集群初始化脚本在两个 Node 的 `status.capacity` 分别声明 4 和 2 个 `demo.example.com/gpu`，并等到 `status.allocatable` 更新后再启动平台。真实 NVIDIA 集群可改用设备插件提供的 `nvidia.com/gpu` 和实际任务镜像。 [节点扩展资源](https://kubernetes.io/docs/tasks/administer-cluster/extended-resource-node/) · [GPU 调度](https://kubernetes.io/docs/tasks/manage-gpus/scheduling-gpus/)
- Go 服务打开宿主机上的持久任务库后即可读取任务历史。首次验证 API Server、任务命名空间和两个节点的预期容量后，记录命名空间 UID。后续启动和恢复连接时重新核对 UID，再继续集群操作。容量与配置不一致时报告预期值与实际值。暂时不可达、首次尚未验证或 UID 已变化时，按 4.3 节处理。
- `manager` 使用受限身份读取对应的 Namespace 和 Node，并在专用任务命名空间内读取 Job 和 Pod、创建和修改 Job。手动完成使用 `pods/exec` 执行固定命令，按首版客户端和集群版本验证所需授权。节点资源的登记由初始化脚本完成，调度事件由操作者通过 `kubectl describe` 排查。专用命名空间在演示期间保留平台 Job，使用相同数据库的实例连接同一命名空间。 [Kubernetes RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac/)

### 4.2 提交、排队与重复请求

1. API 校验 `name`、`gpu_count` 和必填的 `Idempotency-Key`。名称只去掉首尾空白，保留大小写和内部空白，处理后不能为空，允许不同任务重名。GPU 数须为正整数。幂等键允许 1–128 个 ASCII 字符，匹配 `^[A-Za-z0-9._-]{1,128}$`。
2. `manager` 在短事务里保存任务、幂等键、稳定的 Job 名、GPU 数和模拟时长。超过配置的最大单节点容量时，直接写入 `FAILED/GPU_REQUEST_EXCEEDS_CAPACITY` 和结束时间，页面显示「无法执行」。容量范围内的新记录为 `QUEUED/SUBMITTING`。同键同参数返回原任务，同键不同参数返回 `409/IDEMPOTENCY_KEY_CONFLICT`。受理点是 SQLite 提交，HTTP 响应按 4.5 节区分。
3. 提交事务之后，`manager` 为容量范围内的任务通过 API Server 创建 Job。每个 Pod 一次申请整个任务所需的 GPU，当前余量和节点选择由 `kube-scheduler` 判断。`completions: 1`、`parallelism: 1` 表示需要一次成功执行、目标并发为一。首版 `backoffLimit: 0`，执行失败会体现在终态。

**Job 命名。** 建档时生成小写 UUID 作为 `task_id`，将 `task-<task_id>` 和命名空间一起落库。同键重放读取原任务及其 Job 名。SQLite 对 `(幂等作用域, 幂等键)` 和 `(命名空间, Job 名)` 分别设置唯一约束，幂等键保留原字符与大小写。平台 Job 用注解保存 `task_id`，首次确认时记录 Job UID。若同名 Job 的任务注解不符，或与已记录的 Job UID 不符，保留任务并报告 `JOB_NAME_CONFLICT`，暂停对此对象的写入。 [Kubernetes 对象名称和 UID](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/)

SQLite 的唯一约束防止两个实例为同一幂等键重复建档。Kubernetes 用命名空间和 Job 名拒绝重复创建，Job 留存规则见 4.3 节。此处的幂等性针对任务记录和 Job 创建。Kubernetes 在某些故障条件下可能再次启动容器，未来带外部副作用的执行器需自行处理重复执行。 [Kubernetes Job 执行语义](https://kubernetes.io/docs/concepts/workloads/controllers/job/#handling-pod-and-container-failures)

**SQLite 并发写入。** 每次写事务从 `BEGIN IMMEDIATE` 到提交或回滚都使用同一连接，取得写事务后再读改数据。每个连接设置 `busy_timeout=5000` 毫秒。遇到瞬态 `SQLITE_BUSY` 时，在请求期限内短退避后重试整个事务，耗尽预算时按 4.5 节返回错误。Kubernetes 调用在事务之外执行。 [SQLite 事务](https://sqlite.org/lang_transaction.html) · [SQLite 忙等待与锁升级](https://sqlite.org/c3ref/busy_handler.html)

演示环境用一个受信任的共享命名空间和固定幂等作用域。接入身份认证后用服务端认证得到的用户 ID 作为作用域，在 Job 上记录任务所有者，并在列表查询、完成和取消时校验归属。

无节点能放下整个 Pod 时，任务保持 `QUEUED`，由 scheduler 在条件变化后重试。任务是否启动以 Pod 实际绑定和容器状态为准。4、2、1 卡验收按 5.1 节逐项等待运行后再提交下一项。 [Kubernetes 扩展资源调度](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#consuming-extended-resources)

### 4.3 任务档案、归档与断电恢复

| 数据 | 保存内容 |
| --- | --- |
| 提交信息 | `task_id`、幂等键和请求指纹、名称、GPU 数、模拟时长、提交时间。幂等记录随任务保留。 |
| 执行关联 | Job 的命名空间、稳定名称、`create_attempted`、首次确认时间和 Job UID。观察到 Pod 绑定和启动后，再补记实际节点和开始时间，保留最近一次观察时间。 |
| 状态与结果 | `status`、`phase`、`reason`、`cancel_requested_at`、结束时间、用于并发更新的行版本，以及能够从 Kubernetes 获取的失败原因或退出码。首版的模拟任务结果是一条任务记录。 |

**对账。** 提交和取消受理后的即时尝试、服务启动和后台定期扫描共用同一套任务处理逻辑。每次先读 SQLite 当前任务，优先处理已落库的取消意图，再按命名空间和稳定名称查询 Job。找到归属匹配的 Job 后，补记首次确认时间和 Job UID，并读取归属该 UID 的 Pod。确认 `Complete`、`Failed` 或取消完成后，通过行版本条件更新把终态及结果摘要写回原任务行。发生版本冲突时重新读取任务和所需的集群状态。已经归档的终态由 SQLite 提供给历史查询和幂等重放。

| 对账观察 | 处理 |
| --- | --- |
| `SUBMITTING`，从未确认过 Job，API Server 返回 `NotFound` | 在已验证的专用命名空间内按原名创建或退避重试。每次普通 `Create` 前，在 SQLite 通过条件更新确认任务仍未取消、未进入终态且尚未确认 Job，设置 `create_attempted=true` 并递增行版本。提交后才调用 Kubernetes。收到 `AlreadyExists` 时读取并核对归属。 |
| 首次获准的普通 `Create` 被明确永久拒绝 | 若确认该次调用无未决结果，且行版本仍等于该次获准创建时的版本，归档 `FAILED/JOB_REJECTED`。若曾有结果未知的请求，或期间已有其他实例获准创建，则继续按原名对账，保留拒绝或超时原因。 |
| 已确认过 Job，同一命名空间内按原名查询返回 `NotFound` | 保留最后观察到的状态和时间，设置 `reason=JOB_MISSING`，暂停自动补建。后续查到原 UID 时继续同步。仍无法核实且需要重跑时，操作者核对集群记录后通过新幂等键显式提交。 |
| API Server 暂时不可达 | 已绑定集群的库可在 Go 重启后继续提供历史并受理提交和取消意图。任务仍以 SQLite 为受理点，集群操作等待连接和 UID 校验恢复。概览标明集群观测过期，若进程尚无可用节点快照则展示未知。 |
| 首次启动尚未验证集群，或命名空间 UID 已变化 | 暂停集群操作及新任务受理，历史仍可读，已有任务的取消意图仍可持久化。UID 不匹配时保留原绑定以便核实。需要在新集群运行时，使用绑定新集群的任务库和新幂等键显式提交。 |

**Job 留存。** 普通终态 Job 和取消使用的挂起 Job 都在专用演示集群的生命周期内保留。平台以外的清理器也应避开该任务命名空间。SQLite 提交终态后，先前已经获准的普通 `Create` 仍可能迟到。若提前删除 Job，名称空出来，迟到请求就可能创建一个新的 Job。保留原对象可让同名 `Create` 返回 `AlreadyExists`。Pod 是否占用 GPU 仍按 4.5 节的统计规则判断。 [Kubernetes 对象名称](https://kubernetes.io/docs/concepts/overview/working-with-objects/names/) · [Job 自动清理](https://kubernetes.io/docs/concepts/workloads/controllers/ttlafterfinished/)

**断电恢复。** 演示用 SQLite 文件放在 kind 之外的宿主机持久目录，例如 `data/tasks.db`，启用 `journal_mode=WAL`，各连接使用 `synchronous=FULL`。宿主机断电后，在磁盘完整且恢复同一集群的前提下，重开数据库并按上表对账。磁盘损坏时可从 SQLite 在线备份生成的异机副本恢复，恢复范围取决于最近一次备份。计算进度由执行器自己的 checkpoint 恢复，当前模拟器重跑时从头计时。 [SQLite WAL](https://sqlite.org/wal.html) · [SQLite 同步设置](https://sqlite.org/pragma.html#pragma_synchronous) · [SQLite 在线备份](https://sqlite.org/backup.html)

**产物扩展。** 将来支持模型或视频输出时，worker 用 `task_id` 定位持久存储中的结果目录，上传完整产物后发布包含文件地址和校验值的清单。对账时 `manager` 按已知任务读取并校验清单，在同一 SQLite 事务里记录结果地址和业务终态。若该类任务约定完整产物发布即业务成功，校验通过的清单也可在 Job 丢失时作为补归档依据，仍按 4.4 节的规则处理已受理的取消意图。

### 4.4 完成、取消与状态展示

| 集群观察 | 平台状态 |
| --- | --- |
| 任务已落库，Job 尚未确认 | `QUEUED`，`phase=SUBMITTING`。页面显示等待提交到集群。 |
| Job 已确认，Pod 尚未创建或绑定 | `QUEUED`。有 Pod 时用调度条件解释等待原因。 |
| Pod 已绑定但 worker 未开始 | `QUEUED`，`phase=STARTING`。该 Pod 开始计入节点占用。 |
| worker 容器正在运行 | `RUNNING`。 |
| Job 的 `Complete=True` 或 `Failed=True`，且未接受取消 | 分别为 `COMPLETED` 或 `FAILED`。 |
| 已接受取消 | `phase=CANCELING`，保留上次观察到的任务状态。满足下方取消确认条件后归档为 `CANCELED`。 |

**自动完成。** worker 启动后按 `SIM_DURATION_SECONDS` 运行，默认 30 秒。该值由服务端配置并作为正整秒写入 Job，从容器启动时开始计时。到时 worker 以退出码 0 结束，Kubernetes Job controller 将 Job 标记为 `Complete`。若取消意图尚未生效，`manager` 将 `COMPLETED` 归档到 SQLite，前端通过概览查询获得结果。

**手动提前完成。** 对应页面的“完成”按钮。`manager` 确认任务尚未接受取消、worker 正在运行，再通过 `pods/exec` 执行固定命令 `touch /tmp/complete`。worker 收到标记后以退出码 0 结束，接口返回 `202`，页面以 Job 的 `Complete` 为准。若 `exec` 因容器刚退出返回 `NotFound` 或 `container not running`，重新读取任务、Job 和 Pod。已完成返回 `200`，Pod 已正常退出、Job 仍在确认时返回 `202`，与取消或失败冲突时返回 `409`。暂时无法核实时返回可重试错误。 [Kubernetes 容器命令执行](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_exec/)

**取消。**

1. 对任何未终态任务，包括 `SUBMITTING`，在 SQLite 中按行版本条件更新 `cancel_requested_at`，返回 `202` 并展示 `CANCELING`。集群暂时不可达时也可受理取消。任务终态与取消意图按 SQLite 中先提交的有效变更裁决。终态先写入则保留结果，取消意图先写入则后续集群终态用于确认退出。
2. 若 `create_attempted=false`，直接归档为 `CANCELED`。此时 SQLite 中的取消意图会挡住后续普通 Job 的 `Create`。若已标记尝试，则按稳定名称查询 Kubernetes。
3. 找到归属匹配的未终止 Job 时，基于读到的 `resourceVersion` 将 `spec.suspend` 更新为 `true`，冲突后重读并核对归属。若此前从未确认过 Job 且按原名收到 `NotFound`，创建一个**同名、同归属**且初始 `spec.suspend=true` 的 Job 保留名称。若返回 `AlreadyExists`，重新读取并处理已有 Job。若已确认过的 Job 意外缺失，则保留 `CANCELING` 和 `reason=JOB_MISSING`。
4. 等 Job controller 报告 `Suspended=True`，或 Job 已有 `Complete=True` 或 `Failed=True`。再按 Pod 的 `ownerReferences` 核对该 Job UID 对应的 Pod 都进入终态或已消失，才归档 `CANCELED`。API 暂不可达或仍缺少确认时保留 `CANCELING`。进程重启后从持久化的取消意图继续执行。 [挂起 Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/#suspending-a-job) · [Kubernetes API 更新](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources)

### 4.5 API 与节点页面

| 接口 | 响应 |
| --- | --- |
| `POST /api/tasks` | 按下方提交响应表处理。 |
| `POST /api/tasks/{id}/complete` | 手动提前完成。发送信号返回 `202`，已完成返回 `200`。排队、取消中或其他终态返回 `409`。 |
| `POST /api/tasks/{id}/cancel` | 取消意图已落库或正在取消返回 `202`，包括尚未确认 Job 的 `SUBMITTING`。已取消重试返回 `200`，其他终态返回 `409`，无法确认写入取消意图返回可重试的 `503`。 |
| `GET /api/overview` | 返回带任务 ID 的待提交任务、进行中任务和终态历史，并附节点总可分配卡数、本平台已分配卡数、节点可用状态与采集时间。前端按任务 ID 在概览中定位单个任务。 |

| 提交结果 | `POST /api/tasks` 响应与客户端行为 |
| --- | --- |
| 新任务已落库，且已有终态，或已确认 Job 且尚未进入取消流程 | `201`，返回任务 ID 与当前状态。超过单节点容量或首次创建被明确拒绝时，也返回已保存的任务和失败原因。 |
| 新任务已落库，尚待确认 Job 或已经进入取消流程 | `202`，返回任务 ID 和当前阶段。API Server 超时或暂时不可达时，未取消的任务保持 `SUBMITTING`，后台继续对账。 |
| SQLite 提交未成功，或当前无法确认是否已提交、读取不到原任务 | `503`，客户端退避后使用原幂等键和原参数重试。 |
| 同键同参数的重放 | 原任务处于 `SUBMITTING` 或 `CANCELING` 时返回 `202`，其他状态返回 `200`，均附原任务。 |
| 新任务因集群尚未验证或 UID 不匹配暂停受理 | 首次验证暂时无法完成时返回可重试的 `503/CLUSTER_NOT_VERIFIED`。确认 UID 不匹配时返回 `409/CLUSTER_MISMATCH`。已经受理的请求仍可通过原幂等键重放。 |

错误体统一为 `{"error":{"code":"TASK_STATE_CONFLICT","message":"任务已取消，不能完成","retryable":false}}`。参数错误返回 `400`，对未知任务执行动作返回 `404`，状态或幂等冲突返回 `409`。前端为每次逻辑提交生成并保留一个幂等键。收到 `202` 后按任务 ID 在下一次概览响应中核对状态。网络超时或收到可重试的 `503` 时，退避后用原键和原参数重放。

页面用聚合条展示本平台已分配卡数，列出同一节点上各任务占用的卡数。统计取指定命名空间内的平台任务 Pod，通过 `ownerReferences` 关联已核对任务归属的 Job UID。计入的 Pod 须已绑定节点且尚未进入 `Succeeded` 或 `Failed`。已经绑定但仍在启动或带 `deletionTimestamp` 尚未终止的 Pod 继续计入，直到进入终态或消失。节点总量来自 `status.allocatable`。展示名称采用“本平台已分配”，统计范围限于平台任务。

详情显示提交、开始、终态或取消请求的关键时间。等待视图按任务汇总排队数量、等待时长和原因。对未绑定 Pod，用 `PodScheduled` 条件解释资源不足等等待原因。已绑定但容器未启动的任务显示为“启动中”，有容器等待原因时一并展示。节点可分配卡数与节点可用状态分别展示。集群读取失败时展示上一次成功的快照和采集时间，标明数据已过期。若没有快照则显示未知。运维排查可以用 `kubectl -n <namespace> describe pod <name>`，先确认是否已绑定，再查看事件、节点余量、污点或容器启动状态。

### 4.6 Job 示例

以下 4 卡 Job 在 kind 上运行 30 秒后自动完成，也能收到手动信号提前完成。配置健康时只能调度到有 4 张模拟卡的 `node-a`。平台提交时使用 `task-<task_id>` 作为 Job 名，把任务命名空间和 `task_id` 注解写入对象，并将 GPU 请求和限制设置成用户申请值。

```yaml
apiVersion: batch/v1
kind: Job
metadata:
  name: gpu-task-demo
  labels:
    app.kubernetes.io/managed-by: mini-ai-manager
  annotations:
    demo.example.com/task-name: "4 卡演示"
    demo.example.com/gpu-count: "4"
spec:
  completions: 1
  parallelism: 1
  backoffLimit: 0
  template:
    spec:
      schedulerName: gpu-binpack
      restartPolicy: Never
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: 5
      containers:
        - name: worker
          image: busybox:1.36
          workingDir: /tmp
          env:
            - name: SIM_DURATION_SECONDS
              value: "30"
          command: ["sh", "-c"]
          args:
            - |
              trap 'exit 143' TERM
              elapsed=0
              while [ "$elapsed" -lt "$SIM_DURATION_SECONDS" ] && [ ! -f complete ]; do
                sleep 1
                elapsed=$((elapsed + 1))
              done
              exit 0
          resources:
            requests:
              demo.example.com/gpu: 4
            limits:
              demo.example.com/gpu: 4
```

## 5. 行为、测试与实验

### 5.1 自动化验收

4、2、1 卡补位、Pod 终止及节点故障使用真实 kind 集群验收。数据库冲突和创建时序用可控的故障注入验证。README 记录可复现的 kind、Kubernetes、Docker、Go 和 Node.js 版本、构建与运行命令，以及受限账号的配置方式。

| 场景 | 操作与验收断言 |
| --- | --- |
| 4、2、1 卡和自动补位 | 使用长模拟时长，提交 4 卡并等待它在 A 上 `RUNNING`，再提交 2 卡并等待它在 B 上 `RUNNING`，最后提交 1 卡并确认 `QUEUED`。分别用提前完成、取消运行中的 4 卡任务各跑一遍，确认原 Pod 结束后 1 卡任务自动运行。 |
| 并发和幂等 | 在空集群并发提交 12 个独立的 1 卡任务。SQLite 瞬态繁忙时沿用原幂等键，在测试期限内重试直到受理全部 12 项。调度稳定后、首批完成前断言 6 个运行、6 个等待，A 和 B 分别至多用 4、2 卡。两个实例重放同键同参数只得到一条任务和一个 Job，参数不同返回冲突。用两个仅大小写不同的有效键提交相同参数，验证得到不同任务和 Job。 |
| 完成与取消 | 用短时验证自动完成，用长时验证提前完成、重复动作和取消排队任务。同时对同一运行任务发出完成与取消，只记录一个业务终态。关联 Pod 在终止期间仍计入占用，确认终态或消失后释放容量。另在 Job 刚创建、Pod 尚未出现时提交取消，确认收到控制器状态并核对 Pod 后才归档。 |
| API 边界 | 覆盖非法参数、未知任务、状态冲突，以及 SQLite 未受理返回 `503`、已受理但集群暂时失败返回 `202/SUBMITTING`、首次明确永久拒绝后可查询 `FAILED/JOB_REJECTED`。验证请求超时后用同一幂等键重放，前端按返回的任务 ID 从概览找到原任务。 |

### 5.2 kind 工作节点故障

先在 A 上运行一个短时的 4 卡任务，确认 `COMPLETED` 已写入数据库。再让一个长时的 4 卡任务在 A 运行，并提交另一个 4 卡任务使其排队。确认 B 空闲后，在专用 kind 集群停止 A 的节点容器，记录 Node、Pod、Job 和应用状态。为模拟 kubelet 突然失联，可用 `docker kill --signal=KILL <node-a 的 kind 容器名>`。节点失联识别和驱逐有延迟。驱逐可以提交 Pod 删除，但在 kubelet 离线期间，Pod 可能长期停留在 `Terminating`。缩短 `not-ready` 和 `unreachable` 的容忍时间只能更早触发驱逐请求。 [节点关机与 Pod 终止](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/) · [节点驱逐与容忍](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#taint-based-evictions)

| 故障发生时 | 预期结果 |
| --- | --- |
| 已完成 | SQLite 中的完成时间和结果保留，节点下线后仍可查询。 |
| 正在 A 上运行 | Job 的终态条件出现前，保留最后观察到的执行状态，节点卡片显示不可用。看到 `Failed=True` 时归档 `FAILED`。仍绑定且未进入终态的 Pod 继续计入 GPU 占用，即使任务已经归档。用 `docker start <node-a 的 kind 容器名>` 恢复 kubelet 后观察 Pod 清理。首版 `backoffLimit: 0`，失败后重跑需新建任务。 |
| 排队申请 4 卡 | 任务档和 Job 保留，B 只有 2 卡，继续排队。A 恢复后检查 `Ready` 和 `status.allocatable["demo.example.com/gpu"]`。扩展资源缺失时，由实验初始化脚本重新登记并等待可分配量恢复到 4，再验证调度。 |
| 故障期间新提交 1 卡 | B 有余量时可在 B 启动，验证其余节点还能服务。 |

实验以实际条件为准。若 Pod 已进入 `Terminating`，记录该状态、Job 当时的条件和驱逐后的 GPU 占用。节点恢复后，记录 Pod 终止和 Job 最终条件的时间。应用通过 Job 的终态条件确认失败。 [复现步骤与实测记录](docs/kind-worker-recovery.md) · [Job 终态条件](https://kubernetes.io/docs/concepts/workloads/controllers/job/#terminal-job-conditions) · [节点扩展资源](https://kubernetes.io/docs/tasks/administer-cluster/extended-resource-node/)

### 5.3 中断恢复与归档

| 注入点 | 操作与验收断言 |
| --- | --- |
| SQLite 已提交、Job 尚未创建 | 在测试中终止 Go 进程，使用同一个数据库重启。任务保持原 ID 和 `SUBMITTING`，恢复后创建一个 Job。 |
| Job 已创建、创建确认尚未落库 | 重启 Go 服务或让第二个实例收到相同请求，找到同名 Job 并补记确认，任务和 Job 各只有一条。 |
| 普通 Create 在任务归档后迟到 | 暂停实例 A 已获准的普通 `Create`。让实例 B 创建同名 Job，等待任务完成并归档，再放行 A 的请求。保留的终态 Job 应使迟到请求得到 `AlreadyExists`。核对原 Job UID、关联 Pod 和 SQLite 终态，断言未发生新的执行。 |
| 取消发生在 Job 创建前或 Create 结果未知时 | 集群不可达且从未尝试 Create 时，取消意图仍可落库，任务归档为 `CANCELED`，恢复后也不创建 Job。模拟 Create 超时并让请求迟到，验证 `NotFound` 后挂起占位与迟到 Create 两种先后顺序，最终没有活动 Pod，任务只归档一次。 |
| 取消意图已落库、Job 尚未挂起 | 停止第一个 Go 进程，由第二个实例读取取消意图并继续挂起，确认关联 Pod 停止后归档。 |
| 任务运行、排队和终态共存 | 重启 Go 服务并对照任务 ID、状态、节点和时间戳。待完成任务继续处理，终态和原幂等键继续可查。 |
| API Server 暂时不可达时重启 Go 服务 | 使用已绑定的 SQLite 文件启动服务，验证历史可查询、观测状态标为过期或未知、新提交与取消意图能落库。恢复原集群并验证 UID 后，继续处理未终态任务。 |
| 已确认的 Job 意外缺失 | 在隔离测试中删除一个已确认但尚未完成的 Job。确认记录保留，返回 `reason=JOB_MISSING`，原任务不会自动产生替代 Job。另在隔离测试中等待单次创建及终态归档全部确认后删除终态 Job，核对 SQLite 历史和原幂等键仍可用。 |
| 恢复文件与集群不匹配 | 从备份恢复任务库后连接同名但 UID 不同的命名空间，确认历史可读，新任务受理和集群写入暂停，旧任务保留原记录。 |

PR/MR 记录环境、执行命令、时间点、节点和任务状态及数据库结果。终止 Go 进程验证的是进程崩溃恢复。主机断电持久性若需要实测，应在独立测试虚拟机中复现，并核对断电前已确认受理的任务 ID。

## 6. 开发阶段

| 时间 | 交付 |
| --- | --- |
| 第 1–2 天 | 配置 kind 的两个模拟 GPU worker 及任务命名空间。实现 SQLite 建档和 Job 创建，用最小 React 页面跑通提交与状态查询。 |
| 第 3 天 | 打通自动完成、手动提前完成及挂起取消。用真实 kind 验证 4、2、1 卡排队和释放后的自动补位。 |
| 第 4 天 | 完成跨实例幂等、对账和终态归档，覆盖超时、迟到创建和 Go 进程重启。 |
| 第 5 天 | 验证节点中断和恢复，补齐节点卡片、轮询和错误反馈。 |
| 第 6 天 | 从干净环境按 README 复现，补齐运行命令、权限配置、实验记录和 AI 使用说明。 |
| 第 7 天 | 修复问题，整理 PR/MR，演示排队、释放、自动补位和重启恢复。 |
