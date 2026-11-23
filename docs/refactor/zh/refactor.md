# Async Runtime 重构设计

[English](../en/refactor.md)

本文记录计划中的接口和迁移顺序。图中的源码链接指向当前实现，便于对照哪些职责需要移动。

## 目录与组件边界

<!-- diagram-notes: runtime-boundaries -->

### 宿主组合两侧运行时

```mermaid
flowchart TB
    %% id: runtime-boundaries
    accTitle: 运行时组件与基础层
    host["宿主<br/>组合两侧并选择推进策略"]
    event["EventContext<br/>ReadyEventStream"]
    operation["OperationContext<br/>SubmissionSink"]
    core["core<br/>协议、通知与执行组件"]
    queue["queue<br/>队列协议、实现与算法"]
    host -->|推进就绪行为| event
    host -->|推进调度与执行| operation
    event --> core
    operation --> core
    event --> queue
    operation --> queue
    core --> queue
```

<!-- docs-builder:refs -->
<details>
<summary>关联源码</summary>

- [`BasicOperationContext / DefaultOperationContextComponents`](../../../include/async/runtime/OperationContext.h)
- [`BasicDispatcher`](../../../include/async/core/driver/dispatcher/BasicDispatcher.h)
- [`BasicExecutor`](../../../include/async/core/driver/executor/BasicExecutor.h)
- [`OperationScheduling`](../../../include/async/runtime/details/OperationScheduling.h)
- [`Deque`](../../../include/async/queue/non_intrusive/spmc/Deque.h)
- [`Queue`](../../../include/async/queue/intrusive/Queue.h)
- [`Queue concepts`](../../../include/async/queue/declarations/concepts.h)
- [`EventContext`](../../../include/async/runtime/EventContext.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`sink_c / rejecting_sink_c`](../../../include/async/core/sink/declarations/concepts.h)
- [`stream_c`](../../../include/async/core/stream/declarations/concepts.h)
- [`SubmissionSink`](../../../include/async/runtime/SubmissionSink.h)

</details>
<!-- /docs-builder:refs -->

- `async/queue` 收纳队列协议、侵入式和非侵入式实现，以及入队、领取和 drain 算法。要求元素可执行的 `work_queue_c` 一组约束留在 `core`。迁移时保留现有命名空间，并移除队列头对 `core/details` 的依赖。
- `async/core` 提供通用的 stream、sink、通知器、dispatcher 和 executor 等组件。调度记录、优先级和路由归运行时。与某个运行时实例绑定的组装、注册和关闭逻辑归 `async/runtime`。
- `async/runtime` 中的 `EventContext` 和 `OperationContext` 是并列的生命周期边界。宿主先在 `EventContextInfo` 中登记事件源和行为，再调用 `create()`。`EventContext` 根据配置分配注册存储，管理定时与停止，并通过 `ReadyEventStream` 提供就绪记录。后者组装 dispatcher、worker 和端口，通过内层 `SubmissionSink` 接收调度记录，并管理托管 operation 的分配和收尾。宿主负责组合两侧、选择推进策略和进行平台等待。
- `async/execution` 继续提供 sender/receiver 接口。新运行时通过现有 scheduler 和 completion 协议接入。

## 事件就绪与工作提交

<!-- diagram-notes: readiness-and-submission -->

### 从文件变化到 local receiver

```mermaid
flowchart TB
    %% id: readiness-and-submission
    accTitle: 文件变更、托管启动与本地完成
    source["FileWatcher 适配层<br/>平台就绪与读取报告"]
    ready["EventContext<br/>ReadyEventStream"]
    behavior["EventBehavior<br/>宿主推进一次 driveOne"]
    caller["普通调用方"]
    spawn["SpawnHandle<br/>准备托管操作"]
    scheduler["SchedulerHandle<br/>调度入口"]
    submission["SubmissionSink<br/>调度记录入队"]
    context["OperationContext<br/>dispatcher、worker 与 local port"]
    receiver["最终 receiver<br/>成功路径由 local port 推进"]
    source -->|发布报告与就绪通知| ready
    ready -->|宿主领取就绪记录| behavior
    behavior -->|准备 sender 和 receiver| spawn
    caller --> spawn
    caller -->|connect / start| scheduler
    spawn -->|链内调度| submission
    scheduler -->|提交记录| submission
    submission --> context
    context -->|执行已调度的 continuation| receiver
```

<!-- docs-builder:refs -->
<details>
<summary>关联源码</summary>

- [`OperationScheduling`](../../../include/async/runtime/details/OperationScheduling.h)
- [`ExecutionPort`](../../../include/async/runtime/ExecutionPort.h)
- [`receiver_c`](../../../include/async/protocols/receiver.h)
- [`sandbox::FileWatcher`](../../../tests/sandbox/file_watcher.h)
- [`ScheduleOperation`](../../../include/async/runtime/scheduling/details/ScheduleOperation.h)
- [`SchedulerHandle`](../../../include/async/runtime/scheduling/SchedulerHandle.h)
- [`event_behavior_c`](../../../include/async/runtime/declarations/concepts.h)
- [`EventBehaviorHandle`](../../../include/async/runtime/EventBehaviorHandle.h)
- [`EventContext`](../../../include/async/runtime/EventContext.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`SpawnHandle`](../../../include/async/runtime/SpawnHandle.h)
- [`SubmissionEndpointSink`](../../../include/async/runtime/details/sink/SubmissionEndpointSink.h)
- [`SubmissionPort`](../../../include/async/runtime/SubmissionPort.h)
- [`SubmissionSink`](../../../include/async/runtime/SubmissionSink.h)

</details>
<!-- /docs-builder:refs -->

`EventContext` 把平台就绪、定时到期和软件 `notifyReady()` 汇总为行为就绪记录。内层 `ReadyEventStream` 提供非阻塞的 `pullOne()` 和 `isEmpty()`。宿主或薄驱动层领取一条记录后，调用对应行为的 `driveOne()`。同一行为的推进串行执行。推进期间再次收到通知时，记录下一次就绪。同步完成回调也遵守这个规则。

事件行为根据是否需要提交句柄声明 `start(EventBehaviorHandle)` 或 `start(EventBehaviorHandle, SpawnHandle)`。行为句柄用于 `notifyReady()`、`wakeAt()` 和报告停止。`SpawnHandle::spawn()` 返回 `std::expected<PreparedOperation, std::error_code>`。行为先检查结果，再设置节流状态，并用 `exec::start(std::move(*operation))` 启动。完成回调可在 `start()` 内同步执行，也可由其他线程执行。

平台 watcher 提供原生就绪来源和非阻塞读取，由适配层在 `EventContext` 中注册并保存或交付报告。Windows 文件监听示例返回目录变更提示，重复就绪可以合并。需要逐条变更或具体路径的行为应读取事件源提供的记录。适配层负责按平台语义读取、重新布防，并处理等待已经消费信号的情况。

链在调用 scheduler 时产生调度记录，经提交端点进入 `SubmissionSink::receive()`。Sink 按优先级入队并通知执行侧。用户通过 `SchedulerHandle` 自行 `connect/start` 时，也走同一条内部提交路径。

`OperationContext` 提供 `SpawnHandle`、`SubmissionPort` 和 `ExecutionPort`。dispatcher 把已接收的调度记录送往 shared 或 local 执行队列。没有 worker 时，宿主推进 shared 工作。local port 由调用方选定的线程串行推进。文件统计成功后通过 `continues_on(local_scheduler)` 回到 local port 打印结果。

## 推进与等待

同线程宿主每轮给原生就绪探测、到期定时器、就绪行为以及执行侧各一个有界的推进机会。初版可从每轮领取一个就绪记录和执行一步操作开始。有持续提交时，文件和定时事件也能获得处理机会。两侧各用线程时，事件侧按通知唤醒，执行侧轮询队列，空闲时按其执行策略休眠。

当两侧都空闲时，宿主可以统一等待平台就绪、最早的定时期限和软件唤醒。发布就绪或调度记录之后再发出唤醒。软件唤醒保持到宿主消费，宿主重新检查待处理状态后再睡眠。这样，在最后一次检查与进入等待之间到达的通知也能打断等待。跨线程 submission、定时提前和停止请求都走这条唤醒路径。当前 sandbox 的 20 ms 等待上限是迁移前的临时做法。

共享线程策略由宿主选择。现有 worker 在一次执行后调用 `driveSharedOne()` 的路径应在拆分中移除。若继续支持把行为交给 worker，可以通过显式的 scheduler 执行一次行为推进，并在完成后归还推进资格。平台等待后端和策略的最终 API 在实现阶段确定。

## 关闭与所有权

<!-- diagram-notes: shutdown -->

### 两侧共同推进收尾

```mermaid
flowchart TB
    %% id: shutdown
    accTitle: 事件侧与执行侧的关闭顺序
    stop["宿主请求 EventContext 停止行为"]
    progress["交替推进两侧<br/>完成行为收尾"]
    seal["OperationContext 停止接收新的托管启动<br/>原始调用方结束提交"]
    drain["推进在途链与 local port<br/>保留外部完成通道"]
    release["结束执行并回收资源<br/>最后释放注册项和行为"]
    stop --> progress
    progress -->|行为停止产出| seal
    seal --> drain
    drain -->|接受的记录与托管回调均已收尾| release
```

<!-- docs-builder:refs -->
<details>
<summary>关联源码</summary>

- [`BasicOperationContext / DefaultOperationContextComponents`](../../../include/async/runtime/OperationContext.h)
- [`ContextCoordinator / ExecutionGuard`](../../../include/async/runtime/details/ContextCoordinator.h)
- [`OperationScheduling`](../../../include/async/runtime/details/OperationScheduling.h)
- [`ExecutionPort`](../../../include/async/runtime/ExecutionPort.h)
- [`ScheduleOperation`](../../../include/async/runtime/scheduling/details/ScheduleOperation.h)
- [`EventBehaviorHandle`](../../../include/async/runtime/EventBehaviorHandle.h)
- [`EventContext`](../../../include/async/runtime/EventContext.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`SpawnHandle`](../../../include/async/runtime/SpawnHandle.h)

</details>
<!-- /docs-builder:refs -->

正常关闭时，宿主先通过 `EventContext` 请求行为停止，同时推进两侧，让行为有机会提交收尾工作。行为停止产出后，`OperationContext` 停止接收新的托管启动，继续处理已启动链的 continuation。任何依赖平台事件才能完成或取消的链，在这段时间仍需其完成通道。注册项、behavior 和回调引用的对象存活到相关回调退出。单线程宿主通过单步推进完成这些阶段。

`spawn()` 成功时就已占用一个托管操作。阻塞调用 `drain()` 前，应启动或释放已准备的操作。启动后，托管计数覆盖最终 receiver、state 回收以及完成回调。回调可以发出停止请求。在回调中同步等待当前运行时排空，会让回调等待自身退出，形成死锁。自行 `connect/start` 的调用方负责 operation state 的寿命，并在关闭前协作停止提交。执行侧能统计这些调用已提交的调度记录，整条链可能在两次调度之间等待外部事件。

强制停止时，执行侧关闭接收并取消队列中尚未执行的记录。由外部源持有的在途工作需要通过各自的完成或取消路径终结。对宿主可见的关闭完成条件同时覆盖在途记录和托管回调。

## 迁移顺序与验收

1. 移动 queue 头与通用约束，更新 include 和导出入口。验证队列头可独立使用，并覆盖 header 和 module 两种构建。
2. 从现有 Context 提取 `OperationContext`，迁移端口、worker、`SubmissionSink` 的运行时组装和托管 operation 的收尾。验证用户仍可直接使用 `SchedulerHandle`，以及零 worker 的 shared 工作可由宿主推进。
3. 从 `ServiceHost` 提取注册、定时和停止逻辑，建立 `EventContext`、内层 `ReadyEventStream` 和 `EventBehaviorHandle`，拆除 worker 对服务的直接调用。验证无事件时休眠、就绪通知合并、推进期间再次通知和提前定时。
4. 迁移 `services_sandbox.cpp`，演示 500 ms 心跳和两次文件统计。覆盖零或多个 worker、调用方驱动的 local port、可选节流、先后完成的两条统计链，以及关闭期间仍需执行的 continuation。用持续提交、并发唤醒和同步完成用例验证两侧都能推进并收尾。
