# Mini AI Computing Platform 设计

## 1. 项目需求

- 在两个节点管理 6 张逻辑 GPU。节点 `node-a` 有 4 卡，`node-b` 有 2 卡。每个任务在单节点申请全部 GPU，同一卡额不能重复分配。
- Web 页面支持提交、完成和取消任务，展示任务状态、排队原因和节点占用。资源不足时任务排队，释放资源后等待任务能够启动。
- 自动化覆盖 4、2、1 卡验收流程、并发提交、重复操作、非法请求和服务重启。交付 README、Job 示例、测试和 AI 使用说明，并通过功能分支和 PR/MR 记录验证结果。 [题目](task.md)

## 2. 项目概述

采用 **React + Go + Kubernetes Job**。SQLite 保存业务任务、提交意图和终态历史。开发和演示使用 kind 的一个控制面和两个工作节点，在节点上声明模拟 GPU 扩展资源。每个任务直接创建一个 Job，Pod 内的 worker 容器用一段可配置的运行时长模拟计算。worker 到时自动退出，用户也可以提前完成或取消任务。

`manager` 是 Go API 进程内的任务管理模块。HTTP 请求调用它创建 Job、处理用户操作或查询对象。首版 React 和 Go API 运行在宿主机，SQLite 使用该宿主机的本地持久文件，kind 提供 Kubernetes 集群。多实例验收限于同一宿主机、同一数据库文件和同一集群。集群内 Deployment 及跨节点副本留待后续，届时采用支持网络访问的事务数据库。持续调谐 Job 和 Pod 的是 Kubernetes 自带的 Job controller，`kube-scheduler` 负责等待资源和选择节点。平台重启后先恢复 SQLite 中的任务档案，再与 Job 和 Pod 对照更新。 [Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/) · [SQLite WAL](https://sqlite.org/wal.html)

**首版业务主线为方向 A 和方向 C。**

| 方向 | 交付与验收 |
| --- | --- |
| A · 分布式与并发 | 并发提交不超分，跨 `manager` 实例重试只创建一个 Job。已受理任务、未提交到集群的任务和终态历史可从持久存储恢复。 |
| C · 云原生与基础设施 | 在 kind 上复现双节点 GPU 容量，跑通 Job 创建、Pod 排队、执行和释放后的自动补位，并验证工作节点故障时已完成、执行中和待调度任务的不同结果。用 README 和实验记录给出复现步骤。 |

React 页面提供方向 D 的基础任务反馈。方向 B 的优先级、防饥饿和碎片优化留作后续实验。

## 3. 架构设计

```mermaid
flowchart TD
    UI["React<br/>提交、完成、取消、查看概览"]
    API["Go HTTP API<br/>参数校验与错误响应"]
    MGR["Go manager<br/>按 HTTP 请求管理任务"]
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

提交时，`manager` 先把任务写入 SQLite，再创建 Job。随后 Kubernetes 创建 Pod、等待满足请求的节点并启动容器。worker 从容器启动后开始计时，到时正常退出，Kubernetes 更新 Job 状态。手动完成和取消由 `manager` 处理，页面根据读到的 Job 和 Pod 状态确认结果。每两秒轮询一次概览，操作成功后立即刷新。

`manager` 直接通过 `client-go` 向 API Server 创建 Job。Kubernetes 根据未绑定的 Pod 等待资源；`manager` 根据任务档案与 Job、Pod 生成等待列表。Kubernetes 将对象状态持久化到 etcd，`kube-scheduler` 在进程内维护待调度 Pod 并在重启后重新读取 API 对象。 [Kubernetes 组件](https://kubernetes.io/docs/concepts/overview/components/) · [Kubernetes 调度队列](https://kubernetes.io/blog/2024/12/12/scheduler-queueinghint/)

## 4. 具体设计

### 4.1 集群配置、初始化与恢复

- 部署配置指定任务命名空间、两个 worker 的实际 Node 名称及预期容量。页面以 `node-a`、`node-b` 展示。集群初始化脚本在两个 Node 的 `status.capacity` 分别声明 4 和 2 个 `demo.example.com/gpu`，并等到 `status.allocatable` 更新后再启动平台。真实 NVIDIA 集群可改用设备插件提供的 `nvidia.com/gpu` 和实际任务镜像。 [节点扩展资源](https://kubernetes.io/docs/tasks/administer-cluster/extended-resource-node/) · [GPU 调度](https://kubernetes.io/docs/tasks/manage-gpus/scheduling-gpus/)
- Go 服务先打开宿主机上的持久任务库，再检查 API Server、任务命名空间和两个节点的可分配容量。首次成功连接时记录任务命名空间 UID，后续启动重新核对。容量和配置不一致时报告预期值与实际值。集群中断期间，已有任务和历史仍可读，页面标明集群状态过期。恢复后，`manager` 按 4.3 节同步。
- `manager` 使用受限身份读取任务命名空间和两个配置节点，在任务命名空间内读取 Job 和 Pod、创建和修改 Job，并取得 `pods/exec` 的 `create` 权限，用于固定的完成命令。kind 的 Node 状态写入由初始化脚本执行。 [Kubernetes RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac/)

### 4.2 提交、排队与重复请求

1. API 校验 `name`、`gpu_count` 和必填的 `Idempotency-Key`。名称只去掉首尾空白，保留大小写和内部空白，处理后不能为空。GPU 数须为 1–4 的整数，上限由部署配置中的最大单节点容量决定。启动时核对 Node 的 `status.allocatable`，提交时用配置校验请求，当前余量和节点选择由 `kube-scheduler` 根据 Pod 请求判断。幂等键允许 1–128 个 ASCII 字符，匹配 `^[A-Za-z0-9._-]{1,128}$`。
2. `manager` 先在短事务里保存任务、幂等键、稳定的 Job 名、GPU 数和模拟时长。新记录为 `QUEUED`，`phase=SUBMITTING`。同键同参数返回原任务，同键不同参数返回 `409/IDEMPOTENCY_KEY_CONFLICT`。受理点是 SQLite 提交，HTTP 响应按 4.5 节区分。
3. 提交事务之后，`manager` 通过 API Server 创建 Job。每个 Pod 一次申请整个任务所需的 GPU。`completions: 1`、`parallelism: 1` 表示需要一次成功执行、目标并发为一。首版 `backoffLimit: 0`，执行失败会体现在终态。

**Job 命名。** 将固定顺序的字符串数组 `[幂等作用域, 原始键]` 编码为紧凑 JSON 后计算 SHA-256，取前 48 个小写十六进制字符，加上 `task-` 前缀，得到 53 字符的 DNS 标签。保留键的大小写与原字符。SQLite 对作用域和幂等键、命名空间和 Job 名分别设置唯一约束。原始键留在 SQLite，Job 注解保存 `task_id`，读取同名 Job 时校验归属。极低概率的名称冲突返回 `409/JOB_NAME_CONFLICT`。Kubernetes 允许符合 DNS 子域规则的 Job 名，此处使用更严格的 DNS 标签。 [Kubernetes Job 命名](https://kubernetes.io/docs/concepts/workloads/controllers/job/#writing-a-job-spec)

两个 `manager` 实例可在同一宿主机打开同一个本地 SQLite 文件，并使用同一个 Kubernetes 集群和任务命名空间。业务库的幂等键唯一约束避免重复建档，API Server 的对象名唯一性避免重复创建 Job。节点容量判断和分配由 `kube-scheduler` 完成。

**SQLite 并发写入。** 每次写事务从 `BEGIN IMMEDIATE` 到提交或回滚都使用同一连接，取得写事务后再读改数据。每个连接设置 `busy_timeout=5000` 毫秒。遇到瞬态 `SQLITE_BUSY` 时，在请求期限内短退避后重试整个事务，耗尽预算时按 4.5 节返回错误。Kubernetes 调用在事务之外执行。 [SQLite 事务](https://sqlite.org/lang_transaction.html) · [SQLite 忙等待与锁升级](https://sqlite.org/c3ref/busy_handler.html)

演示环境用一个受信任的共享命名空间和固定幂等作用域。接入身份认证后用服务端认证得到的用户 ID 作为作用域，在 Job 上记录任务所有者，并在列表查询、完成和取消时校验归属。

无节点能放下整个 Pod 时，任务保持 `QUEUED`，由 scheduler 在条件变化后重试。任务是否启动以 Pod 实际绑定和容器状态为准。4、2、1 卡验收按 5.1 节逐项等待运行后再提交下一项。 [Kubernetes 扩展资源调度](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/#consuming-extended-resources)

### 4.3 任务档案、归档与断电恢复

| 数据 | 保存内容 |
| --- | --- |
| 提交信息 | `task_id`、幂等键和请求指纹、名称、GPU 数、模拟时长、提交时间。幂等记录随任务保留。 |
| 执行关联 | Job 的命名空间、稳定名称、`create_attempted` 标记及首次确认时间。观察到 Pod 绑定和启动后，再补记实际节点和开始时间，同时保留最近一次观察时间。 |
| 状态与结果 | `status`、`phase`、状态原因、`cancel_requested_at`、结束时间、用于并发更新的行版本，以及能够从 Kubernetes 取得的失败原因或进程退出码。任务只模拟执行，完成结果是一条任务记录。未来如有模型或文件，单独持久化产物并保存地址。 |

**提交与执行分开记录。** 启动时和运行期间定期检查未终态任务，优先处理已落库的取消意图。`SUBMITTING` 任务按稳定名称查 Job，核对归属后补记创建确认时间。调用普通 Job 的 `Create` 前，通过 SQLite 条件更新确认任务仍未取消、未进入终态并记录 `create_attempted`。提交后再调用 Kubernetes。超时或暂时失败按原名退避重试；确认请求因无效规格或禁止策略被永久拒绝、且没有待确认的创建结果时，按行版本记录 `FAILED/JOB_REJECTED` 及原因。已确认过 Job 的任务从现有 Job 和 Pod 恢复状态。对仍在运行路径上的任务，确认 Job 意外缺失时保留任务记录并显示 `JOB_MISSING`。

**终态自动落库。** `manager` 定期读取 Kubernetes 状态，即使没有浏览器在线也会同步。确认 `Complete`、`Failed` 或成功取消后，把终态及结果摘要写回原任务行。多实例用任务行版本做条件更新，冲突后重新读取；已归档的终态保持固定。普通终态 Job 或 Pod 可在 SQLite 提交终态后清理。用于隔离迟到创建的挂起 Job 随任务档案保留。历史查询和幂等重试继续从任务库返回原记录。

**断电恢复。** 演示用 SQLite 文件放在 kind 之外的宿主机持久目录，例如 `data/tasks.db`，启用 `journal_mode=WAL`，各连接使用 `synchronous=FULL`。宿主机断电后，在磁盘完整且恢复同一集群的前提下，重开数据库并按原 Job 名核对状态。Go 进程可以在同一宿主机共享本地数据库文件。磁盘损坏时用 SQLite 在线备份生成的异机副本恢复，恢复范围取决于最近一次备份。若 kind 集群已被删除或重建，恢复时先核对任务库保存的命名空间 UID。发现变化时暂停补建，保留历史和未完成任务，核实后使用新幂等键显式重新提交。计算进度由执行器自己的 checkpoint 恢复，当前模拟器重跑时从头计时。 [SQLite WAL](https://sqlite.org/wal.html) · [SQLite 同步设置](https://sqlite.org/pragma.html#pragma_synchronous) · [SQLite 在线备份](https://sqlite.org/backup.html)

### 4.4 完成、取消与状态展示

| 集群观察 | 平台状态 |
| --- | --- |
| 任务已落库，Job 尚未确认 | `QUEUED`，`phase=SUBMITTING`。页面显示等待提交到集群。 |
| Job 已确认，Pod 尚未创建或绑定 | `QUEUED`。有 Pod 时用调度条件解释等待原因。 |
| Pod 已绑定但 worker 未开始 | `QUEUED`，`phase=STARTING`。该 Pod 开始计入节点占用。 |
| worker 容器正在运行 | `RUNNING`。 |
| Job 的 `Complete=True` 或 `Failed=True`，且未接受取消 | 分别为 `COMPLETED` 或 `FAILED`。 |
| 已接受取消 | Job 挂起和 Pod 停止尚未确认时，`phase=CANCELING`。确认后为 `CANCELED`。 |

**自动完成。** worker 启动后按 `SIM_DURATION_SECONDS` 运行，默认 60 秒。该值由服务端配置并作为正整秒写入 Job，不含排队和容器启动时间。到时 worker 以退出码 0 结束，Kubernetes Job controller 将 Job 标记为 `Complete`，页面在下一次查询时显示 `COMPLETED`。

**手动提前完成。** 对应页面的“完成”按钮。`manager` 确认任务尚未接受取消、worker 正在运行，再通过 `pods/exec` 执行固定命令 `touch /tmp/complete`。worker 收到标记后以退出码 0 结束，接口返回 `202`，页面以 Job 的 `Complete` 为准。若 `exec` 因容器刚退出返回 `NotFound` 或 `container not running`，重新读取任务、Job 和 Pod。已完成返回 `200`，Pod 已正常退出、Job 仍在确认时返回 `202`，与取消或失败冲突时返回 `409`。暂时无法核实时返回可重试错误。 [Kubernetes 容器命令执行](https://kubernetes.io/docs/reference/kubectl/generated/kubectl_exec/)

**取消。**

1. 对任何未终态任务，包括 `SUBMITTING`，在 SQLite 中按行版本条件更新 `cancel_requested_at`，返回 `202` 并展示 `CANCELING`。集群暂时不可达时也可受理取消。任务终态与取消意图按 SQLite 中先提交的有效变更裁决。终态先写入则保留结果，取消意图先写入则后续集群终态用于确认退出。
2. 若 `create_attempted=false`，直接归档为 `CANCELED`。此时 SQLite 中的取消意图会挡住后续普通 Job 的 `Create`。若已标记尝试，则按稳定名称查询 Kubernetes。
3. 找到归属匹配的 Job 时，用 Kubernetes `resourceVersion` 条件更新 `spec.suspend: true`，遇到冲突重新读取。收到 `NotFound` 但先前的 Create 可能仍未返回时，创建一个用**同名、同归属**标识、从一开始就 `suspend: true` 的 Job 占住名称。若返回 `AlreadyExists`，重新读取并处理已有 Job。这个分支阻止迟到的普通 Create 在取消后启动新 Pod。
4. 确认 Job 已挂起或已终止，且通过 Pod 的 `ownerReferences` 关联的全部 Pod 均已到终态或消失后，在 SQLite 归档 `CANCELED`。API 不可达或创建结果仍不确定时保留 `CANCELING`。进程重启后从持久化的取消意图继续执行。 [挂起 Kubernetes Job](https://kubernetes.io/docs/concepts/workloads/controllers/job/#suspending-a-job) · [Kubernetes API 更新](https://kubernetes.io/docs/reference/using-api/api-concepts/#updates-to-existing-resources)

### 4.5 API 与节点页面

| 接口 | 响应 |
| --- | --- |
| `POST /api/tasks` | 按下方提交响应表处理。 |
| `POST /api/tasks/{id}/complete` | 手动提前完成。发送信号返回 `202`，已完成返回 `200`。排队、取消中或其他终态返回 `409`。 |
| `POST /api/tasks/{id}/cancel` | 取消意图已落库或正在取消返回 `202`，包括尚未确认 Job 的 `SUBMITTING`。已取消重试返回 `200`，其他终态返回 `409`，无法确认写入取消意图返回可重试的 `503`。 |
| `GET /api/overview` | 从任务库读取待提交任务、进行中任务和终态历史，并附节点总可分配卡数、本平台已分配卡数与采集时间。访问未知任务的动作接口返回 `404`。 |

| 提交结果 | `POST /api/tasks` 响应与客户端行为 |
| --- | --- |
| 新任务已落库且 Job 已创建或确认 | `201`，返回任务 ID 与当前状态。 |
| 新任务已落库，Kubernetes 超时、暂时失败或 Job 尚待确认 | `202`，返回任务 ID 和 `phase=SUBMITTING`。客户端查询状态，后台继续处理。 |
| 任务已落库，已确认永久拒绝并归档 | 首次请求返回 `201` 和 `FAILED/JOB_REJECTED`，任务 ID 和拒绝原因可查。若初次已返回 `202`，后续查询或重放返回该终态。`201` 表示业务任务记录已创建。 |
| SQLite 提交未成功，或当前无法确认是否已提交、读取不到原任务 | `503`，客户端退避后使用原幂等键和原参数重试。 |
| 同键同参数，或先前响应没有送达 | 重放原请求。任务仍在 `SUBMITTING` 时返回 `202`，已有其他状态时返回 `200` 和原任务。 |

错误体统一为 `{"error":{"code":"TASK_STATE_CONFLICT","message":"任务已取消，不能完成","retryable":false}}`。参数错误返回 `400`，未知任务返回 `404`，状态或幂等冲突返回 `409`。收到 `202` 时按任务 ID 轮询；收到可重试的 `503` 或未收到响应时再退避重试原请求。

页面用聚合条展示本平台已分配卡数，列出同一节点上各任务占用的卡数。统计取指定命名空间内平台 Job 的 Pod，要求 `spec.nodeName` 非空，且 `phase` 既非 `Succeeded` 也非 `Failed`。已经绑定但仍在启动或带 `deletionTimestamp` 尚未终止的 Pod 继续计入，直到进入终态或消失。节点总量来自 `status.allocatable`。展示名称采用“本平台已分配”，统计范围限于平台任务。

详情显示提交、开始、终态或取消请求的关键时间。等待视图按任务汇总排队数量、等待时长和原因。对未绑定 Pod，优先读 `PodScheduled` 条件与调度事件。已绑定但容器未启动的任务单独显示为“启动中”。读取失败时保留上一次成功的视图及更新时间。运维排查可以用 `kubectl describe pod <name>`，先确认是否已绑定，再查看事件、节点余量、污点或容器启动状态。

### 4.6 Job 示例

以下 4 卡 Job 在 kind 上运行 60 秒后自动完成，也能收到手动信号提前完成。配置健康时只能调度到有 4 张模拟卡的 `node-a`。平台提交时使用由幂等键派生的名称，并把 GPU 请求和限制都设置成用户申请值。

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
      restartPolicy: Never
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: 5
      containers:
        - name: worker
          image: busybox:1.36
          workingDir: /tmp
          env:
            - name: SIM_DURATION_SECONDS
              value: "60"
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

| 场景 | 操作与验收断言 |
| --- | --- |
| 4、2、1 卡和自动补位 | 使用长模拟时长，提交 4 卡并等待它在 A 上 `RUNNING`，再提交 2 卡并等待它在 B 上 `RUNNING`，最后提交 1 卡并确认 `QUEUED`。分别用提前完成、取消运行中的 4 卡任务各跑一遍，确认原 Pod 结束后 1 卡任务自动运行。 |
| 并发和幂等 | 在空集群并发提交 12 个独立的 1 卡任务。SQLite 瞬态繁忙时沿用原幂等键，在测试期限内重试直到受理全部 12 项。调度稳定后、首批完成前断言 6 个运行、6 个等待，A 和 B 分别至多用 4、2 卡。两个实例重放同键同参数只得到一条任务和一个 Job，参数不同返回冲突。验证 `Key_A` 和 `key-a` 生成不同的合法 Job 名。 |
| 完成与取消 | 用短时验证自动完成，用长时验证提前完成、重复动作和取消排队任务。同时对同一运行任务发出完成与取消，只记录一个业务终态；关联 Pod 真正停止前保留占用，停止后释放容量。 |
| API 边界 | 覆盖非法参数、未知任务、状态冲突，以及 SQLite 未受理返回 `503`、已受理但集群暂时失败返回 `202/SUBMITTING`、永久拒绝后可查询 `FAILED/JOB_REJECTED`。 |

### 5.2 kind 工作节点故障

先在 A 上运行一个短时的 4 卡任务，确认 `COMPLETED` 已写入数据库。再让一个长时的 4 卡任务在 A 运行，并提交另一个 4 卡任务使其排队。确认 B 空闲后，在专用 kind 集群停止 A 的节点容器，记录 Node、Pod、Job 和应用状态。为模拟 kubelet 突然失联，可用 `docker kill --signal=KILL <node-a 的 kind 容器名>`。节点失联识别和驱逐有延迟。驱逐可以提交 Pod 删除，但在 kubelet 离线期间，Pod 可能长期停留在 `Terminating`。缩短 `not-ready` 和 `unreachable` 的容忍时间只能更早触发驱逐请求。 [节点关机与 Pod 终止](https://kubernetes.io/docs/concepts/cluster-administration/node-shutdown/) · [节点驱逐与容忍](https://kubernetes.io/docs/concepts/scheduling-eviction/taint-and-toleration/#taint-based-evictions)

| 故障发生时 | 预期结果 |
| --- | --- |
| 已完成 | SQLite 中的完成时间和结果保留，节点下线后仍可查询。 |
| 正在 A 上运行 | 失联期间保留最后观察到的执行状态，提示节点不可用；Pod 进入 `Terminating` 时提示等待节点恢复和清理。用 `docker start <node-a 的 kind 容器名>` 恢复 kubelet 后，等待 Pod 终止并观察 Job 的实际终态。只有看到 `Failed=True` 才归档 `FAILED`。首版 `backoffLimit: 0`，失败后重跑需新建任务。 |
| 排队申请 4 卡 | 任务档和 Job 保留，B 只有 2 卡，继续排队。A 恢复后检查 `Ready` 和 `status.allocatable["demo.example.com/gpu"]`。扩展资源缺失时，由实验初始化脚本重新登记并等待可分配量恢复到 4，再验证调度。 |
| 故障期间新提交 1 卡 | B 有余量时可在 B 启动，验证其余节点还能服务。 |

实验以实际条件为准。若 Pod 已进入 `Terminating`，记录该状态及 Job 当时的条件；节点恢复后，记录 Pod 终止和 Job 最终条件的时间。节点失联本身不触发应用侧失败归档。 [Job 终态条件](https://kubernetes.io/docs/concepts/workloads/controllers/job/#terminal-job-conditions) · [节点扩展资源](https://kubernetes.io/docs/tasks/administer-cluster/extended-resource-node/)

### 5.3 中断恢复与归档

| 注入点 | 操作与验收断言 |
| --- | --- |
| SQLite 已提交、Job 尚未创建 | 在测试中终止 Go 进程，使用同一个数据库重启。任务保持原 ID 和 `SUBMITTING`，恢复后创建一个 Job。 |
| Job 已创建、创建确认尚未落库 | 重启 Go 服务或让第二个实例收到相同请求，找到同名 Job 并补记确认，任务和 Job 各只有一条。 |
| 取消发生在 Job 创建前或 Create 结果未知时 | 集群不可达且从未尝试 Create 时，取消意图仍可落库，任务归档为 `CANCELED`，恢复后也不创建 Job。模拟 Create 超时并让请求迟到，验证 `NotFound` 后挂起占位与迟到 Create 两种先后顺序，最终没有活动 Pod，任务只归档一次。 |
| 取消意图已落库、Job 尚未挂起 | 停止第一个 Go 进程，由第二个实例读取取消意图并继续挂起，确认关联 Pod 停止后归档。 |
| 任务运行、排队和终态共存 | 重启 Go 服务并对照任务 ID、状态、节点和时间戳。待完成任务继续处理。终态入库后，在测试命名空间清理对应的终态 Job，确认历史查询与原幂等键仍有效。 |
| 恢复文件与集群不匹配 | 从备份恢复到测试环境，连接一个新命名空间，确认保留历史并暂停自动补建。该用例验证重建后不会重跑旧任务。 |

PR/MR 记录环境、执行命令、时间点、节点和任务状态及数据库结果。终止 Go 进程验证的是进程崩溃恢复。主机断电持久性若需要实测，应在独立测试虚拟机中复现，并核对断电前已确认受理的任务 ID。

## 6. 开发阶段

| 时间 | 交付 |
| --- | --- |
| 第 1–2 天 | 开功能分支，配置 kind 的两个 GPU worker 与任务命名空间，实现 SQLite 任务建档、幂等提交和 Job 创建。 |
| 第 3 天 | 实现任务状态同步和终态归档，打通自动完成、手动提前完成及挂起取消。 |
| 第 4 天 | 打通 React 任务表单、节点卡片、轮询与错误反馈。 |
| 第 5 天 | 执行 kind 主流程、节点故障、并发和跨实例重试实验，注入进程中断验证持久化恢复。 |
| 第 6 天 | 从干净环境按 README 复现，补齐运行命令、权限配置、实验记录和 AI 使用说明。 |
| 第 7 天 | 修复问题，整理 PR/MR，演示排队、释放、自动补位和重启恢复。 |
