# 对称运行时与 P2300 / 协程统一架构设计

> 状态：设计草案（仅文档，尚未修改代码）  
> 目标：以「**代码量净减少、结构彻底对称、服务融入 Sender/Receiver 与协程体系、共享 Workers**」为目标，对 `runtime/` 进行一次干净的架构重写。

---

## 1. 背景与核心问题

经过前面几轮整理，`EventContext` 与 `OperationContext` 在生命周期接口（`create` / `start` / `driveOne` / `canWait` / `isIdle` / `requestStop` / `drain`）和锁归属（锁均下沉至内部 `*Scheduling`）上已经基本对称，但仍存在三处深层割裂，导致代码量持续累积：

1. **两套编程模型并存**：
   - `OperationContext` 走 P2300 Sender/Receiver（`SubmissionPort` → `SchedulerHandle` → 侵入式 `ScheduleOperation`）；
   - `EventContext` 走独立的手写状态机协议（`event_behavior_c` / `AnyEventBehaviorRef` / `EventBehaviorHandle` / `EventSourceRegistration`）。
   - 为了把两侧粘合起来，不得不引入整套 `runtime/operation/` 桥接层（`OperationScope`、`ConnectedOperation`、`OperationReceiver`、`PreparedOperation`、`OperationSpawnHandle`、`AnyOperationFactoryRef`、`InlineCompletionCallback`，共 8 个文件约 450 行）。
2. **Service 无法自然跑在 Workers 上**：
   - 当前 `EventContext` 只能在宿主线程推进 `Behavior::driveOne()`，无法让服务逻辑或定时回调直接共享 `OperationContext` 的 `WorkerPool`。
3. **定时器槽位与行为静态强绑定**：
   - 当前 `IndexedHeap` 依赖外部索引数组，容量必须等于预注册 `Behavior` 数量，导致每个服务只能同时持有一个定时器，也无法通过 `Port` 按需动态提交定时任务。

**核心解法**：
- 把 `EventContext` 彻底改造成 **P2300 Timed / Event Scheduler 域**，底层使用**零预分配的侵入式有序结构**承载定时节点；
- 让 `EventContext` 的到期/就绪事件可直接路由到 `OperationContext` 的 **Shared Workers** 或 **Local Port**，实现两侧共享 Workers；
- 引入 **C++26 标准的 `task`（P3552 协程）与 `counting_scope` + `spawn`（P3149 异步作用域）**（当前仓内已集成的 `stdexec` 已完整提供，且未来可无缝切换 `<execution>`），直接替代手写状态机与整套 `runtime/operation/` 桥接层。

---

## 2. 总体架构：双域对称 + 共享 Workers

### 2.1 数据流与职责拓扑

```mermaid
flowchart TB
    subgraph Services["业务服务层 (exec::task / P2300 Sender)"]
        hb["Heartbeat 协程<br/>co_await schedule_at(...)"]
        fs["FileChangeService 协程<br/>co_await source.waitChange()"]
        scope["exec::counting_scope<br/>结构化并发与取消传播"]
    end

    subgraph EventDomain["EventContext (扇入 · 时间与事件就绪域)"]
        ep["EventPort / TimerSchedulerHandle<br/>schedule() / schedule_at() / schedule_after()"]
        es["details::EventScheduling<br/>侵入式 Pairing Heap (零分配) + 唯一锁/CV"]
    end

    subgraph OpDomain["OperationContext (扇出 · 共享计算执行域)"]
        sp["SubmissionPort / SchedulerHandle<br/>shared_sched / local_sched"]
        os["details::OperationScheduling<br/>Dispatchers (唯一锁) + PriorityQueueSinks"]
        wk["WorkerPool<br/>(Shared Workers)"]
        lp["ExecutionPort<br/>(Local Port / Host)"]
    end

    host["Host 主循环<br/>event_ctx.driveOne() / op_ctx.driveOne() / local_port.executeOne()<br/>if (can_wait(...)) source.waitUntil(event_ctx.getWakeTime())"]

    hb --> ep
    fs --> scope
    fs --> sp
    ep -->|插入侵入式 TimerRecord| es
    es -->|到期路由到目标 SchedulerHandle| sp
    es -.->|或内联在宿主执行| host
    sp -->|提交 SchedulingRecord| os
    os -->|扇出分发| wk
    os -->|定向分发| lp
    host -->|推进到期分发| es
    host -->|推进本地与单线程回退| lp
```

### 2.2 两侧上下文的严格对称关系

| 维度 | `EventContext`（扇入 / 就绪域） | `OperationContext`（扇出 / 执行域） |
|---|---|---|
| **核心职责** | 汇聚时间到期与就绪唤醒，决定**何时就绪** | 调度优先级与工作窃取，决定**在何处执行** |
| **公开交互口** | `EventPort` → `TimerSchedulerHandle` | `SubmissionPort` → `SchedulerHandle`、`ExecutionPort` |
| **侵入式记录** | `TimerRecord<AnyExecutableRef>`（在 `ScheduleAtOperation` 内） | `SchedulingRecord<AnyExecutableRef>`（在 `ScheduleOperation` 内） |
| **底层调度核** | `details::EventScheduling`（侵入式有序堆 + `m_mutex`/CV） | `details::OperationScheduling`（`Dispatchers` + `m_mutex` + `WorkerPool`） |
| **公开类持锁** | **0 把锁** | **0 把锁** |
| **与 Workers 关系** | 到期后可直接向 `OperationContext` 的 `shared_sched` / `local_sched` 投递 | 拥有并管理 `WorkerPool` 与 `ExecutionPort` |
| **宿主主循环契约** | `driveOne()`、`canWait()`、`getWakeTime()`、`waitUntil()`、`wake()` | `driveOne()`、`canWait()`、`local_port.executeOne()` |

### 2.3 架构模式对比（待决策点之一）

| 维度 | 方案 1：保留双 Context，共享 Workers（**推荐**） | 方案 2：合并为单一 `AsyncContext` |
|---|---|---|
| **纯计算场景开销**（如 `sandbox.cpp`） | 零定时器、零 CV、零 `<chrono>` 耦合 | 强制携带定时器堆与时钟逻辑 |
| **纯单线程事件循环** | 可独立使用 `EventContext`（无需 `WorkerPool`/`Dispatcher`） | 仍需实例化执行调度结构 |
| **跨 Context 组装** | 需一次 `setWakeTarget` 接线 + 传入目标 `SchedulerHandle` | 零接线，单个 Context 完成一切 |
| **概念清晰度** | “何时就绪”与“在何处执行”正交解耦 | 上下文职责更综合，单类体积较大 |

> 本文后续细节以**方案 1** 展开；若决定采用方案 2，只需将 `EventScheduling` 直接作为 `OperationContext` 的可选/内置成员即可，核心数据结构与 P2300 协议完全一致。

---

## 3. 核心组件详细设计

### 3.1 侵入式有序结构：`IntrusivePairingHeap`

取代当前的 `FixedCapacityList<BehaviorEntry>` + `IndexedHeap`（后者依赖外部 `Node **` 指针数组，必须提前知道节点上限）。

#### 数据结构选型对比

| 结构 | 每节点侵入开销 | `top()` | `push()` | `pop()` | 任意节点 `erase()`（取消） | 实现体量 | 结论 |
|---|---|---|---|---|---|---|---|
| **侵入式 Pairing Heap** | 3 指针（24B：`child` / `sibling` / `prev`） | **O(1)** | **O(1)** | 均摊 **O(log N)** | 均摊 **O(log N)** | **~75 行** | **首选**：零动态分配、无旋转/染色复杂度、代码最短、实践最快 |
| **侵入式红黑树**（缓存 `min`） | 3–4 指针（24–32B） | O(1) | 严格 O(log N) | 严格 O(log N) | 严格 O(log N) | ~200 行 | 作为可替换后端保留（需严格单次最坏 O(log N) 时切换） |
| **分层时间轮** | 2 指针 + 固定槽数组 | O(1) | O(1) | O(1) | O(1) | ~180 行 | 受限于固定 tick 精度与槽位预分配，不契合精确 `steady_clock::time_point` |

#### `IntrusivePairingHeap` 设计要点

- **位置**：`include/async/queue/intrusive/PairingHeap.h`（或 `include/async/runtime/details/containers/IntrusivePairingHeap.h`）。
- **节点概念 `intrusive_heap_node_c<Node>`**：要求 `Node` 提供私有友元或受控的 3 个链接指针（`m_child_p`、`m_sibling_p`、`m_prev_p`），其中 `m_prev_p` 对首子节点指向父节点、对兄弟节点指向左兄弟。
- **零额外 bool 的在堆判定**：`isLinked(const Node & node)` 等价于 `node.m_prev_p != nullptr or m_root_p == &node`，无需额外状态位。
- **核心操作**：
  - `top() -> Node *`：`O(1)` 返回 `m_root_p`；
  - `push(Node &)`：`O(1)` 两树 `meld(m_root_p, &node)`；
  - `pop() -> Node *`：取出 `m_root_p`，对其子链做经典的 **two-pass pairing**（先两两向右合并，再从右向左合并），均摊 `O(log N)`；
  - `erase(Node &)`：若为根则 `pop()`；否则 O(1) 从父/兄弟链摘除自身，将其子树 two-pass 合并后再与 `m_root_p` `meld`，均摊 `O(log N)`；
  - `clear()`：在 `drain`/取消收尾时逐一摘除并交给调用方触发 `cancel()`。
- **与 `EventScheduling` 解耦**：通过 `intrusive_ordered_queue_c<Heap, Node>` 概念约束（仅要求 `top` / `push` / `pop` / `erase` / `isLinked` / `isEmpty`），后续随时可无感替换为侵入式红黑树。

---

### 3.2 `EventContext` 与 `TimerScheduler`：服务共享 Workers 的关键

#### `EventPort` 与 `TimerSchedulerHandle`

`EventContext` 不再注册 `EventBehavior`，而是对外暴露 **`EventPort`**（与 `OperationContext::getSubmissionPort()` 对称）：

```cpp
// 1. 绑定到 OperationContext 的共享 Worker 调度器：到期后任务自动进入 Workers 执行！
auto worker_timer_sched = event_context.getTimerScheduler(shared_scheduler_handle);

// 2. 绑定到 OperationContext 的本地端口调度器：到期后任务回到本地线程（Local Port）执行！
auto local_timer_sched = event_context.getTimerScheduler(local_scheduler_handle);

// 3. 无外部目标（纯单线程 EventContext）：到期后在 event_context.driveOne() 线程直接完成
auto inline_timer_sched = event_context.getTimerScheduler();
```

`TimerSchedulerHandle<TargetScheduler>` 满足 P2300 `scheduler` + Timed Scheduler 协议：
- `now() -> clock_t::time_point`
- `schedule()` → 立即就绪（直接转发给 `TargetScheduler::schedule()`，若为 inline 则入 `EventContext` 就绪队列）
- `schedule_at(clock_t::time_point deadline)` → 返回 `ScheduleAtSender`
- `schedule_after(clock_t::duration delay)` → 溢出安全截断后转发 `schedule_at`
- `get_completion_scheduler<set_value_t>` 返回 `TargetScheduler`（或自身），保证 `exec::task` 的 **scheduler affinity** 自动留在目标执行域（Workers 或 Local Port）！

#### `ScheduleAtOperation` 的无竞态取消状态机

定时器最容易出并发 Bug 的场景是 **“其他线程触发 `stop_token` 取消”** 与 **“宿主线程弹出到期节点”** 同时发生。本设计用单把 `EventScheduling::m_mutex` 彻底消解竞争：

```mermaid
stateDiagram-v2
    [*] --> Armed: start() 加锁插入 PairingHeap\n(若更早则 wake)
    Armed --> Popped: driveOne() 加锁弹出到期节点\n(解锁后派发到 TargetScheduler)
    Armed --> Canceled: stop_callback 加锁 erase(node)\n(节点仍在堆中 -> 摘除成功)
    Popped --> Completed: 执行前 reset stop_callback\n检查 stop_token -> set_value / set_stopped
    Canceled --> Completed: 派发取消或完成 set_stopped\n(不进入 TargetScheduler 正常路径)
    Completed --> [*]
```

关键并发不变量：
1. **所有权转移点唯一**：谁在 `EventScheduling::m_mutex` 锁内把节点从 `IntrusivePairingHeap` 摘下（`pop()` 或 `erase()`），谁就获得该 `ScheduleAtOperation` 的唯一完成权。
2. **绝不持锁回调**：无论是 `set_value`、`set_stopped` 还是向 `TargetScheduler` 提交 `SchedulingRecord`，全部在解锁 `m_mutex` 之后执行，彻底避免重入死锁。
3. **安全析构 `stop_callback`**：
   - 在 `Popped` 路径中，目标执行体（Worker 或 Local Port）在调用 `set_value` / `set_stopped` **之前**先执行 `m_stop_callback.reset()`（在锁外），若此时 `onStop()` 正在另一线程运行，`reset()` 会安全等待其退出，杜绝 use-after-free；
   - 在 `Canceled` 路径中，`onStop()` 在锁内摘除节点、解锁后直接调用 `set_stopped()`（或投递到目标调度器执行 `cancel`），标准保证 `stop_callback` 在自身回调同线程内销毁不死锁。
4. **到期直接派发到 Workers**：
   - `ScheduleAtOperation` 内同时内嵌 `TimerNode`（用于 `EventContext` 的 Pairing Heap）和 `TargetOp = connect_result_t<schedule_result_t<TargetScheduler>, ...>`（或直接内嵌 `SchedulingRecord<AnyExecutableRef>`，复用 `TargetScheduler::submit()`！）；
   - 到期时 `EventScheduling::driveOne()` 仅做一次 O(log N) 弹出 + O(1) `TargetScheduler::submit(m_record)`，**不在宿主线程跑业务逻辑，直接把续体送进 `OperationContext` 的 Worker 队列**！
   - 宿主线程只负责极轻量的定时弹出与 OS 等待；Service 的全部计算与协程续体可以完全运行在 **Shared Workers** 上！

---

### 3.3 协程（`task`）与异步作用域（`counting_scope`）

直接复用 `stdexec` 已实现的 C++26 标准原语，在 `include/async/execution/` 下做极薄转发，**不重复造轮子**：

- `include/async/execution/coroutine.h`（~15 行）：
  - 导出 `exec::task`、`exec::with_error`、`exec::with_stopped`、`exec::with_awaitable_senders`、`exec::as_awaitable`；
  - 提供轻量的 PMR 任务环境别名（如 `PmrTaskEnv`），使协程帧默认或按需通过 `std::allocator_arg, std::pmr::polymorphic_allocator<std::byte>` 分配，零隐藏全局 `new`。
- `include/async/execution/scope.h`（~15 行）：
  - 导出 `exec::counting_scope`、`exec::simple_counting_scope`、`exec::spawn`、`exec::spawn_future`、`exec::associate`；
  - 导出 `exec::inplace_stop_source`、`exec::inplace_stop_token`、`exec::inplace_stop_callback`。
- `include/async/execution/timed.h`（~35 行）：
  - 定义干净的 `exec::now`、`exec::schedule_at`、`exec::schedule_after` CPO 与 `timed_scheduler_c` 概念（不依赖 `stdexec` 内部宏，确保未来切标准 `<execution>` 零痛感）。

> **重要工程收益**：整棵 `include/async/runtime/operation/`（6 个文件）+ `OperationSpawnHandle.h`（共 ~450 行）全部被这 ~30 行标准转发替代！

---

### 3.4 外部事件源（如 `FileWatcher`）的零耦合 P2300 接入

继续严守**不把第三方 `FileWatcher` 耦合进 `async` 库**的原则，同时让外部事件源自然融入 `co_await` / P2300：

在 `runtime/` 提供一个极简（~60 行）的侵入式单播/广播信号原语 —— **`AsyncEventSource`（或 `EventSignal`）**：
- 外部适配器（如 sandbox 里的 `FileChangeSource`）只需在内部持有一个 `async::EventSignal`：
  - `FileChangeSource::poll()` 检测到 OS 文件变更时，调用 `m_signal.notify()`（若有等待者，将侵入式等待节点弹出并投递给其目标调度器；若尚无等待者，置位待消费事件计数/标志）；
  - `FileChangeSource::waitChange()` 返回 `m_signal.wait()`（P2300 sender，支持 `stop_token` 取消与 `co_await`！）。
- `EventContext` 本身**不再需要** `addSource()`、`pollOneSource()`、`EventSourceRegistration`！外部事件源在宿主主循环里直接 `file_source.poll()` 即可（与 `file_source.waitUntil(...)` 完全同层）。

---

## 4. 目标体验预览：重写后的 `services_sandbox.cpp`

下面以当前锁定的 `services_sandbox.cpp` 需求（10 次精准 500ms 心跳 + 2 次文件变更统计单词数 + `worker_count = 0 / 2` + `paced / --unpaced` + 显式 `can_wait` 休眠）检验新设计的人机工程学：

```cpp
// 1. Heartbeat 服务：纯协程，可直接运行在 Workers 或 Local Port
async::exec::task<void> run_heartbeat(auto timer_sched, std::atomic<unsigned> & beats)
{
    const auto started_at = Clock::now();
    for (unsigned beat = 1; beat <= k_heartbeat_count; ++beat) {
        co_await ex::schedule_at(timer_sched, started_at + beat * k_heartbeat_interval);
        const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - started_at);
        beats.store(beat, std::memory_order_release);
        std::cout << std::format("Heartbeat {}/{} at {} ms\n", beat, k_heartbeat_count, elapsed.count());
    }
}

// 2. FileChange 服务：paced 靠顺序 co_await，--unpaced 靠局部 counting_scope 并发扇出
async::exec::task<void> run_file_service(FileChangeSource & source, auto worker_sched, auto local_sched,
    const FilePaths & paths, auto & results, std::thread::id local_thread, bool count_on_owner,
    bool paced, std::pmr::memory_resource & memory)
{
    ex::counting_scope in_flight;
    const auto alloc_env = ex::prop {ex::get_allocator, std::pmr::polymorphic_allocator<std::byte> {&memory}};

    for (std::size_t i = 0; i < k_file_contents.size(); ++i) {
        co_await source.waitChange();
        auto work = ex::schedule(worker_sched)
            | ex::then([path = paths[i]] { return count_words(path); })
            | ex::continues_on(local_sched)
            | ex::then([&, i](WordCount count) noexcept {
                const bool ok = count.m_words == k_word_counts[i]
                    and std::this_thread::get_id() == local_thread
                    and (count.m_thread == local_thread) == count_on_owner;
                std::cout << "File change " << i + 1 << ", total words: " << count.m_words << '\n';
                results[i].store(ok, std::memory_order_release);
            })
            | ex::upon_error([](auto &&) noexcept {});

        if (paced) { co_await std::move(work); }
        else { ex::spawn(std::move(work), in_flight.get_token(), alloc_env); }
    }
    co_await in_flight.join(); // 确保所有并发子任务完成后服务再结束
}
```

主循环与上下文组装：

```cpp
bool run_services(std::uint32_t worker_count, bool paced)
{
    SampleFiles files;
    auto & memory = *std::pmr::new_delete_resource();

    async::EventContext event_context;
    async::OperationContext operation_context;
    // 组装 OperationContext（与现有一致）与 EventContext（只需 setWakeTarget）
    ...
    const auto sub_port = operation_context.getSubmissionPort();
    const auto worker_sched = sub_port.getSchedulerHandle(shared_scheduler_token);
    const auto local_sched  = sub_port.getSchedulerHandle(local_port_token);
    // 心跳服务到期后直接跑在 Workers（worker_count==0 时由宿主 driveOne 代跑）
    const auto timer_sched  = event_context.getTimerScheduler(worker_sched);

    std::atomic<unsigned> beats {0};
    std::array<std::atomic<bool>, k_file_contents.size()> results {};
    std::atomic<bool> services_done {false};

    auto all_services = ex::when_all(
            ex::starts_on(worker_sched, run_heartbeat(timer_sched, beats)),
            ex::starts_on(worker_sched, run_file_service(
                file_source, worker_sched, local_sched, files.m_paths, results,
                local_thread, worker_count == 0, paced, memory)))
        | ex::then([&]() noexcept { services_done.store(true, std::memory_order_release); event_context.wake(); })
        | ex::upon_stopped([&]() noexcept { services_done.store(true, std::memory_order_release); event_context.wake(); });

    async::ContextGuard guard {event_context, operation_context};
    operation_context.start();
    event_context.start();

    auto op_state = ex::connect(std::move(all_services), ex::empty_receiver {});
    ex::start(op_state);

    auto local_port = operation_context.getExecutionPort(local_port_token);
    while (not services_done.load(std::memory_order_acquire) and guard.isRunning()) {
        if (const auto ec = file_source.poll().getErrorCode()) { throw std::system_error(ec); }
        if (const auto ec = event_context.driveOne().getErrorCode()) { throw std::system_error(ec); }
        if (const auto ec = operation_context.driveOne().getErrorCode()) { throw std::system_error(ec); }
        if (const auto ec = local_port.executeOne().getErrorCode()) { throw std::system_error(ec); }
        maybe_write_sample_file(beats.load(std::memory_order_acquire), ...);
        if (async::can_wait(file_source, event_context, operation_context, local_port)) {
            if (const auto ec = file_source.waitUntil(event_context.getWakeTime())) { throw std::system_error(ec); }
        }
    }
    return beats.load() == k_heartbeat_count and ...;
}
```

**一眼可见的变化**：
- `Heartbeat`、`FileChangeBehavior`、`WordCountReceiver` 三个手写状态机类彻底消失；
- `run_heartbeat` 和 `run_file_service` 都可以直接运行在 **Shared Workers** 上（只需把 `starts_on(worker_sched, ...)` 换成 `starts_on(local_sched, ...)` 就能一键切回本地线程）；
- 主循环依然保留用户对步进、文件触发和 `async::can_wait` + `waitUntil` 的 100% 控制权；
- 异常退出时 `ContextGuard` 依然自动 `requestStop` + 逆序 `drain`，并通过 `stop_token` 取消挂起中的定时器与等待事件。

---

## 5. 目录结构与代码量精简账本

核心原则：**宁可删旧换新，不叠加平行层**。

### 5.1 删除的文件（预计净删 ~1150 行）

| 删除路径 | 约行数 | 替代去向 |
|---|---:|---|
| `runtime/handle/EventBehaviorHandle.h` | 39 | `TimerSchedulerHandle` + `stop_token` |
| `runtime/handle/OperationSpawnHandle.h` | 59 | `exec::counting_scope` + `exec::spawn` |
| `runtime/operation/`（全目录 7 文件） | ~410 | `exec::counting_scope` + `exec::spawn` + `exec::task` |
| `runtime/details/AnyEventBehaviorRef.h` | 68 | P2300 Sender / `exec::task` |
| `runtime/details/EventSourceRegistration.h` | 26 | 外部源直接用 `EventSignal` + 主循环 `poll()` |
| `runtime/details/containers/IndexedHeap.h` | ~120 | `IntrusivePairingHeap.h`（无索引数组、零预分配） |
| `runtime/details/EventScheduling.h`（旧行为引擎） | 380 | 新版极简 `EventScheduling.h`（仅管侵入式定时器与唤醒） |
| `runtime/declarations/create_info.h` 中旧行为/源注册代码 | ~60 | `EventContextInfo` 缩至仅配置 `WakeTarget`（甚至无需 `EventContextInfo`！） |

### 5.2 新增 / 重写的文件（预计 ~450 行）

| 路径 | 约行数 | 职责 |
|---|---:|---|
| `execution/coroutine.h` | ~20 | 转发 `stde::task` / `with_error` / `with_stopped` / `with_awaitable_senders` |
| `execution/scope.h` | ~20 | 转发 `stde::counting_scope` / `simple_counting_scope` / `spawn` / `spawn_future` / `inplace_stop_source` |
| `execution/timed.h` | ~40 | `now` / `schedule_at` / `schedule_after` CPO 与 `timed_scheduler_c` |
| `queue/intrusive/PairingHeap.h` | ~85 | 零分配侵入式 Pairing Heap（`top` / `push` / `pop` / `erase` / `isLinked`） |
| `runtime/scheduling/TimerRecord.h` + `TimerSchedulerHandle.h` + `details/ScheduleAtOperation.h` | ~150 | 侵入式定时记录、P2300 Timed Scheduler 与无竞态取消状态机 |
| `runtime/details/EventScheduling.h`（重写） | ~110 | 仅维护侵入式 Pairing Heap + `m_mutex` / `m_wake_condition` + 唤醒/取消 |
| `runtime/EventContext.h`（重写） | ~55 | 无锁门面，提供 `getTimerScheduler(...)`、`driveOne()`、`canWait()`、`getWakeTime()`、`waitUntil()` |
| `runtime/EventSignal.h`（可选） | ~65 | 极简侵入式外部事件信号（供 `FileChangeSource` 零耦合适配 `co_await waitChange()`） |

### 5.3 净代码量估算

- **删除**：~1150 行（13 个文件）
- **新增 / 重写**：~545 行（8 个小文件）
- **净减少**：**约 -600 行**，且 `runtime/handle/`、`runtime/operation/` 两个子目录直接消失，顶层只剩最核心的一组正交原语！

重写后的 `include/async/runtime/` 目录全景：

```text
include/async/runtime/
├── declarations/
│   ├── concepts.h          (guardable_context_c, wait_queryable_c, operation_context_components_c)
│   ├── create_info.h       (OperationContextInfo; EventContextInfo 可选或直接构造参数)
│   ├── structs.h           (StorageRequirements, ContextStorageRequirements, SchedulerTargetBinding)
│   └── tokens.h            (SchedulerToken, PortToken)
├── details/
│   ├── containers/
│   │   └── FixedCapacityList.h
│   ├── sink/               (DispatchRequestSink, PriorityQueueSink, SubmissionSink, TrackedCompletionSink)
│   ├── stream/             (DispatchRequestStream, PriorityStream, WorkStealingStream)
│   ├── ActivityGate.h
│   ├── ContextSignal.h
│   ├── DispatchingExecutor.h
│   ├── EventScheduling.h   (唯一锁 1：侵入式 Pairing Heap + CV)
│   ├── OperationCoordinator.h
│   ├── OperationScheduling.h (唯一锁 2：DispatchComponent)
│   ├── WorkerPool.h
│   └── error_handling.h
├── scheduling/
│   ├── declarations/       (concepts.h, enums.h)
│   ├── details/            (ScheduleOperation.h, ScheduleSender.h, ScheduleAtOperation.h, ScheduleAtSender.h)
│   ├── SchedulerHandle.h
│   ├── SchedulingRecord.h
│   ├── TimerRecord.h
│   └── TimerSchedulerHandle.h
├── utils/
│   └── can_wait.h
├── ContextGuard.h
├── EventContext.h          (0 锁)
├── EventSignal.h           (外部事件源 P2300 适配原语)
├── ExecutionPort.h
├── OperationContext.h      (0 锁，移除 m_operation_scope)
└── SubmissionPort.h
```

---

## 6. 锁分布与并发安全约束

重写后继续严守以下并发纪律：

1. **锁数量不增反稳**：全仓（除 `queue/` 外）仍然**只有 2 个类持锁**，且完全对称：
   - `details::EventScheduling`：1 把 `std::mutex` + 1 个 `std::condition_variable`（保护侵入式 Pairing Heap、停机标志与 `waitUntil`）；
   - `details::OperationScheduling::DispatchComponent`：1 把 `std::mutex`（串行化多 Worker 共享派发）。
2. **两个公开 Context 均无锁**：`EventContext` 与 `OperationContext` 自身零锁。
3. **关闭与排空顺序**：
   - `ContextGuard {event_context, operation_context}` 析构逆序 `drain()` 时：
     - 若先停 `EventContext`（取消所有未到期定时器 -> `set_stopped()`，不再产生新提交），再停 `OperationContext`（等待所有在途 Worker 任务排空并 join），**逻辑顺序更自然**！
     - 只需在文档与示例里固定约定声明顺序：`OperationContext` 先声明（后析构），`EventContext` 后声明（先析构），`ContextGuard {operation_context, event_context}` 逆序先排空 `EventContext` 再排空 `OperationContext`，确保定时器全部取消、所有 Worker 全部完成后才销毁两侧资源。
4. **C++23 Module 与编译器兼容性风险提前核验**：
   - `modules/async.cppm` 需在 global module fragment 中补 `#include <coroutine>`；
   - `stdexec` 的 `__task.hpp`、`__counting_scopes.hpp`、`__spawn.hpp` 需在 **阶段 0** 单独用 Clang 22、GCC 16、Clang C++23 Module 在 `-Wall -Wextra -Werror -Wpedantic` 下实测编译通过，若 `stdexec` 内部触发严格告警（如 `-Wpedantic` 或 MSVC 协程对称转移问题），需在包装层做最小隔离或评估轻量自研 `Task`（~120 行）。

---

## 7. 分阶段重写与验证计划

| 阶段 | 内容 | 验收标准 |
|---|---|---|
| **Phase 0：工具链探针** | 在 scratch 测试中验证 `stde::task`、`stde::counting_scope`、`stde::spawn` + PMR 分配器在 Clang 22、GCC 16 与 Clang C++23 Module 下的 `-Wall -Wextra -Werror -Wpedantic` 编译与运行表现 | 三套工具链零警告通过，确认是否直接复用 `stde::task` |
| **Phase 1：侵入式有序结构** | 实现 `queue/intrusive/PairingHeap.h` 及随机 50000 步压力测试（`push`/`pop`/`erase`/`top`/重复 key 稳定性） | 零堆分配、零告警、压测 100% 通过 |
| **Phase 2：Timed Scheduler & `EventContext` 重写** | 实现 `TimerRecord` / `TimerSchedulerHandle` / `ScheduleAtOperation`（含多线程取消压测）与新版 `EventScheduling` / `EventContext`；新增 `EventSignal` | 定时取消多线程压测无竞态/无死锁，定时器到期可直接投递到 Workers 与 Local Port |
| **Phase 3：`OperationContext` 瘦身 & 删除旧层** | 导出 `execution/{coroutine,scope,timed}.h`；移除 `runtime/operation/`、`OperationSpawnHandle`、`EventBehaviorHandle`、`AnyEventBehaviorRef`、`EventSourceRegistration`、`IndexedHeap` | 净代码量明显下降，独立头文件 100% 自包含通过 |
| **Phase 4：Sandbox 切换与全量验收** | 重写 `tests/sandbox/services_sandbox.cpp`（覆盖 `0` / `2` / `2 --unpaced`，验证心跳精度 5000ms 与 Service 在 Workers 上运行） | Clang 22、GCC 16、Clang C++23 Module 全量通过 |

---

## 8. 实施前待拍板项

1. **双 Context vs 单 Context**：保留 `EventContext` + `OperationContext`（方案 1，共享 Workers），还是进一步合并为单一 `AsyncContext`（方案 2）？
2. **`EventContext` 配置方式**：移除行为/源注册后，`EventContext` 只剩一个可选的 `WakeTarget`，是否直接用 `event_context.setWakeTarget(...)` / 构造参数替代 `EventContextInfo`（彻底省掉一个 Info 类）？
3. **侵入式有序结构**：按设计首选 **Pairing Heap**（代码最短 ~85 行、均摊 O(log N)），还是倾向 **红黑树**（~200 行、单次严格最坏 O(log N)）？
4. **协程 `task` 来源**：若 Phase 0 探针验证 `stde::task` 在 Clang 22 / GCC 16 / Module 下零问题则直接复用；若 `stde::task` 在某编译器或 Module 下存在告警/兼容问题，是否允许用极简自研 `Task`（~120 行）替代？
