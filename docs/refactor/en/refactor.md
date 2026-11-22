# Async Runtime Refactor

[简体中文](../zh/refactor.md)



This proposal records the planned interfaces and migration order. Source links in the diagrams point to the current implementation and show where each responsibility lives today.

## Directories and component boundaries

<!-- diagram-notes: runtime-boundaries -->

### The host composes the two runtime components

```mermaid
flowchart TB
    %% id: runtime-boundaries
    accTitle: Runtime components and shared foundations
    host["Host<br/>Chooses how to drive both sides"]
    ready["runtime<br/>ReadyEventStream"]
    operation["runtime<br/>OperationContext"]
    core["core<br/>Protocols, notifications, and scheduling primitives"]
    queue["queue<br/>Queue protocols, implementations, and algorithms"]
    host -->|Drives behaviors| ready
    host -->|Drives operations| operation
    ready --> core
    operation --> core
    ready --> queue
    operation --> queue
    core --> queue
```

<!-- docs-builder:refs -->
<details>
<summary>Related source</summary>

- [`BasicContext / DefaultContextComponents`](../../../include/async/core/context/BasicContext.h)
- [`BasicDispatcher`](../../../include/async/core/driver/dispatcher/BasicDispatcher.h)
- [`BasicExecutor`](../../../include/async/core/driver/executor/BasicExecutor.h)
- [`ContextSchedulingRuntime`](../../../include/async/core/context/details/ContextSchedulingRuntime.h)
- [`Deque`](../../../include/async/core/queue/non_intrusive/spmc/Deque.h)
- [`Queue`](../../../include/async/core/queue/intrusive/Queue.h)
- [`Queue concepts`](../../../include/async/core/queue/declarations/concepts.h)
- [`ServiceHost`](../../../include/async/core/service/ServiceHost.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`sink_c / rejecting_sink_c`](../../../include/async/core/sink/declarations/concepts.h)
- [`stream_c`](../../../include/async/core/stream/declarations/concepts.h)

</details>
<!-- /docs-builder:refs -->

- `async/queue` contains queue protocols, intrusive and non-intrusive implementations, and algorithms for enqueueing, claiming, and draining records. The `work_queue_c` family stays in `core` because it requires executable elements. Preserve the existing namespaces and remove the queue headers' dependency on `core/details` during the move.
- `async/core` provides reusable streams, sinks, notifiers, dispatchers, and executors. Assembly, registration, and shutdown tied to a runtime instance belong in `async/runtime`.
- In `async/runtime`, `ReadyEventStream` maintains ready behavior records and `OperationContext` assembles dispatchers, workers, and ports. The first version places the existing `SpawnHandle` and its allocation and completion machinery here. The host connects the two components by passing handles.
- `async/execution` continues to provide the sender/receiver interface. The runtime uses the existing scheduler and completion protocols.

## Readiness and operation submission

<!-- diagram-notes: readiness-and-submission -->

### From a file change to a local receiver

```mermaid
flowchart TB
    %% id: readiness-and-submission
    accTitle: File change, managed start, and local completion
    source["FileWatcher adapter<br/>Platform readiness and report retrieval"]
    ready["ReadyEventStream<br/>Publishes claimable ready records"]
    behavior["EventBehavior<br/>The host calls driveOne once"]
    caller["Direct caller"]
    spawn["SpawnHandle<br/>Managed start"]
    scheduler["SchedulerHandle<br/>Scheduling entry point"]
    context["OperationContext<br/>Dispatcher, workers, and local port"]
    receiver["Final receiver<br/>Local port drives the success path"]
    source -->|Report and readiness| ready
    ready -->|Host claims a ready record| behavior
    behavior -->|Submits a sender| spawn
    caller --> spawn
    caller -->|connect / start| scheduler
    spawn -->|Tracks managed state| context
    scheduler -->|Submits a scheduling record| context
    context -->|Runs continuation| receiver
```

<!-- docs-builder:refs -->
<details>
<summary>Related source</summary>

- [`ContextSchedulingRuntime`](../../../include/async/core/context/details/ContextSchedulingRuntime.h)
- [`ExecutionPort`](../../../include/async/core/context/ExecutionPort.h)
- [`receiver_c`](../../../include/async/protocols/receiver.h)
- [`sandbox::FileWatcher`](../../../tests/sandbox/file_watcher.h)
- [`ScheduleOperation`](../../../include/async/core/scheduling/details/ScheduleOperation.h)
- [`SchedulerHandle`](../../../include/async/core/scheduling/SchedulerHandle.h)
- [`service_c`](../../../include/async/core/service/declarations/concepts.h)
- [`ServiceHandle`](../../../include/async/core/service/ServiceHandle.h)
- [`ServiceHost`](../../../include/async/core/service/ServiceHost.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`SpawnHandle`](../../../include/async/core/operation/SpawnHandle.h)
- [`SubmissionPort`](../../../include/async/core/context/SubmissionPort.h)

</details>
<!-- /docs-builder:refs -->

`ReadyEventStream` provides nonblocking `pullOne()` and `isEmpty()`. Platform readiness, an expired timer, or a software `notifyReady()` can make a behavior ready. After claiming a record, the host or a small driver calls that behavior's `driveOne()`. Steps for a single behavior run serially. A notification received during a step marks the behavior ready for another step. This also applies to notifications from synchronous completion callbacks.

`EventBehavior` receives two capabilities in `start(EventBehaviorHandle, SpawnHandle)`. The first supports `notifyReady()`, `wakeAt()`, and reporting that the behavior has stopped. The second starts zero or more operations. A completion callback can resume a paced behavior. The callback can run synchronously before `spawn()` returns or on another completion thread. A behavior that allows one operation in flight sets its flag before calling `spawn()` and clears it if the start fails.

The platform watcher supplies a native readiness source and a nonblocking read. The adapter registers the source and stores or delivers reports. The Windows sandbox watcher reports that a directory changed, so repeated readiness notifications can coalesce. A behavior that needs individual changes or file paths uses the records supplied by the event source. The adapter handles platform-specific reads, rearming, and waits that already consumed a signal.

`OperationContext` provides `SpawnHandle`, `SubmissionPort`, and `ExecutionPort`. Dispatchers route scheduling records to shared or local execution queues. With zero workers, the host advances shared work. The caller selects the thread that drives each local port serially. On success, the file-counting chain uses `continues_on(local_scheduler)` to print the result through the local port.

## Progress and waiting

On a shared thread, each host iteration gives native readiness checks, expired timers, ready behaviors, and execution work a bounded opportunity to advance. The first version can claim one ready record and run one execution step per iteration. File and timer events still receive attention during sustained operation submissions. With separate threads, the event side wakes on notifications and the execution side polls its queues. The execution policy determines when an idle executor sleeps.

When both sides are idle, the host can wait for native readiness, the earliest timer deadline, or a software wakeup. Producers publish readiness or a scheduling record before signaling. The software signal stays pending until the host consumes it, and the host rechecks the work before sleeping again. A notification that arrives between the last check and the wait can then interrupt the wait. Cross-thread submissions, earlier timers, and stop requests use this wake path. The current sandbox caps the platform wait at 20 ms as a temporary measure before migration.

The host chooses the threading policy. The split removes the current call to `driveSharedOne()` after a worker execution step. A policy that runs behaviors on workers can schedule one behavior step explicitly and release the right to drive that behavior when the step completes. The platform wait backend and the final policy API can be selected during implementation.

## Shutdown and ownership

<!-- diagram-notes: shutdown -->

### Both sides make progress during shutdown

```mermaid
flowchart TB
    %% id: shutdown
    accTitle: Shutdown across the event and execution components
    stop["Host requests behavior stop"]
    progress["Host keeps both sides moving<br/>Behaviors finish cleanup"]
    seal["Close managed starts<br/>Direct callers finish submitting"]
    drain["Advance active chains and local ports<br/>Keep external completion paths live"]
    release["Stop execution and release resources<br/>Release registrations and behaviors last"]
    stop --> progress
    progress -->|Behaviors stop producing work| seal
    seal --> drain
    drain -->|Records and callbacks finish| release
```

<!-- docs-builder:refs -->
<details>
<summary>Related source</summary>

- [`BasicContext / DefaultContextComponents`](../../../include/async/core/context/BasicContext.h)
- [`ContextCoordinator / ExecutionGuard`](../../../include/async/core/context/details/ContextCoordinator.h)
- [`ContextSchedulingRuntime`](../../../include/async/core/context/details/ContextSchedulingRuntime.h)
- [`ExecutionPort`](../../../include/async/core/context/ExecutionPort.h)
- [`ScheduleOperation`](../../../include/async/core/scheduling/details/ScheduleOperation.h)
- [`ServiceHandle`](../../../include/async/core/service/ServiceHandle.h)
- [`ServiceHost`](../../../include/async/core/service/ServiceHost.h)
- [`services_sandbox.cpp`](../../../tests/sandbox/services_sandbox.cpp)
- [`SpawnHandle`](../../../include/async/core/operation/SpawnHandle.h)

</details>
<!-- /docs-builder:refs -->

During graceful shutdown, the host requests behavior stop and keeps both sides moving so behaviors can submit cleanup work. Once they finish producing work, the host closes managed starts and continues to process continuations of active chains. Chains that need platform events to complete or cancel keep their completion paths live during this period. Registrations, behaviors, and objects referenced by callbacks remain alive until those callbacks return. A single-threaded host advances these phases with the same step functions used during normal operation.

After `spawn()` accepts an operation, its active count covers the final receiver, state reclamation, and `onComplete`. The callback can request stop. A synchronous drain from that callback would wait for the callback itself to return. Callers that use `connect/start` directly own the state and coordinate when to stop submitting. The execution side can count the scheduling records accepted from those callers. The full chain can still be waiting for an external event between two submissions.

During forced shutdown, the execution side closes admission and cancels queued records that have yet to execute. Active work held by an external source completes through that source's completion or cancellation path. Shutdown is complete when accepted records and managed callbacks have finished.

## Migration and acceptance

1. Move the queue headers and generic constraints, then update includes and exports. Verify standalone queue headers in both header and module builds.
2. Extract `OperationContext` from the current context and move the ports, workers, submission, and managed-operation shutdown. Verify that direct `SchedulerHandle` calls still work and that the host can advance shared work with zero workers.
3. Extract readiness and timers from `ServiceHost` into `ReadyEventStream` and `EventBehaviorHandle`. Remove the worker's direct call into services. Verify idle waiting, coalesced notifications, notifications during a step, and timer deadlines that move earlier.
4. Migrate `services_sandbox.cpp` and demonstrate a 500 ms heartbeat and two file counts. Cover zero and multiple workers, caller-driven local ports, optional pacing, completion of both counting chains, and continuations needed during shutdown. Use sustained submissions, concurrent wakeups, and synchronous completions to check that both sides continue to make progress and shut down.
