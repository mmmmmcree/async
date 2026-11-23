# Async Runtime Refactor

[简体中文](../zh/refactor.md)

This document describes the runtime interfaces, migration order, and acceptance criteria. The diagram links point to the corresponding implementation.

## Directories and component boundaries

<!-- diagram-notes: runtime-boundaries -->

### The host composes the two runtime components

```mermaid
flowchart TB
    %% id: runtime-boundaries
    accTitle: Runtime components and shared foundations
    host["Host<br/>Chooses how to drive both sides"]
    event["EventContext<br/>ReadyEventStream"]
    operation["OperationContext<br/>SubmissionSink"]
    core["core<br/>Protocols, notifications, and execution components"]
    queue["queue<br/>Queue protocols, implementations, and algorithms"]
    host -->|Drives behaviors| event
    host -->|Drives operations| operation
    event --> core
    operation --> core
    event --> queue
    operation --> queue
    core --> queue
```

<!-- docs-builder:refs -->
<details>
<summary>Related source</summary>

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

- `async/queue` contains queue protocols, intrusive and non-intrusive implementations, and algorithms for enqueueing, claiming, and draining records. The `work_queue_c` family stays in `core` because it requires executable elements. Preserve the existing namespaces and remove the queue headers' dependency on `core/details` during the move.
- `async/core` provides reusable streams, sinks, notifiers, dispatchers, and executors. Scheduling records, priorities, and routing belong to the runtime. Assembly, registration, and shutdown tied to a runtime instance belong in `async/runtime`.
- In `async/runtime`, `EventContext` and `OperationContext` are peer lifetime boundaries. The host adds sources and behaviors to `EventContextInfo` before calling `create()`. `EventContext` sizes its registration storage from that configuration, manages timers and stopping, and exposes ready records through its `ReadyEventStream`. `OperationContext` assembles dispatchers, workers, and ports, accepts scheduling records through its `SubmissionSink`, and manages allocation and completion for managed operations. The host composes the two contexts, chooses how to drive them, and handles platform waits.
- `async/execution` continues to provide the sender/receiver interface. The runtime uses the existing scheduler and completion protocols.

## Readiness and operation submission

<!-- diagram-notes: readiness-and-submission -->

### From a file change to a local receiver

```mermaid
flowchart TB
    %% id: readiness-and-submission
    accTitle: File change, managed start, and local completion
    source["FileWatcher adapter<br/>Platform readiness and report retrieval"]
    ready["EventContext<br/>ReadyEventStream"]
    behavior["EventBehavior<br/>The host calls driveOne once"]
    caller["Direct caller"]
    spawn["SpawnHandle<br/>Prepare a managed operation"]
    scheduler["SchedulerHandle<br/>Scheduling entry point"]
    submission["SubmissionSink<br/>Enqueues scheduling records"]
    context["OperationContext<br/>Dispatcher, workers, and local port"]
    receiver["Final receiver<br/>Local port drives the success path"]
    source -->|Report and readiness| ready
    ready -->|Host claims a ready record| behavior
    behavior -->|Prepares a sender and receiver| spawn
    caller --> spawn
    caller -->|connect / start| scheduler
    spawn -->|Chain schedules work| submission
    scheduler -->|Submits a record| submission
    submission --> context
    context -->|Runs continuation| receiver
```

<!-- docs-builder:refs -->
<details>
<summary>Related source</summary>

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

`EventContext` turns platform readiness, expired timers, and software `notifyReady()` calls into ready behavior records. Its `ReadyEventStream` provides nonblocking `pullOne()` and `isEmpty()`. After claiming a record, the host or a small driver calls that behavior's `driveOne()`. Steps for a single behavior run serially. A notification received during a step marks the behavior ready for another step. This also applies to notifications from synchronous completion callbacks.

Event behaviors declare `start(EventBehaviorHandle)` or `start(EventBehaviorHandle, SpawnHandle)`, depending on whether they need a spawn handle. The behavior handle supports `notifyReady()`, `wakeAt()`, and reporting that the behavior has stopped. `SpawnHandle::spawn()` returns `std::expected<PreparedOperation, std::error_code>`. A behavior checks that result, sets any pacing flag, and starts the prepared operation with `exec::start(std::move(*operation))`. The completion callback can run inside `start()` or on another thread.

The platform watcher supplies a native readiness source and a nonblocking read. The adapter registers the source with `EventContext` and stores or delivers reports. The Windows sandbox watcher reports that a directory changed, so repeated readiness notifications can coalesce. A behavior that needs individual changes or file paths uses the records supplied by the event source. The adapter handles platform-specific reads, rearming, and waits that already consumed a signal.

When a chain uses a scheduler, it produces a scheduling record that goes through the submission endpoint to `SubmissionSink::receive()`. The sink enqueues the record by priority and wakes the execution side. Callers using `SchedulerHandle` with their own `connect/start` use the same internal submission path.

`OperationContext` provides `SpawnHandle`, `SubmissionPort`, and `ExecutionPort`. Dispatchers route accepted scheduling records to shared or local execution queues. With zero workers, the host advances shared work. The caller selects the thread that drives each local port serially. On success, the file-counting chain uses `continues_on(local_scheduler)` to print the result through the local port.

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
    stop["Host asks EventContext to stop behaviors"]
    progress["Host keeps both sides moving<br/>Behaviors finish cleanup"]
    seal["OperationContext closes managed starts<br/>Direct callers finish submitting"]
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

During graceful shutdown, the host asks `EventContext` to stop its behaviors and keeps both sides moving so behaviors can submit cleanup work. Once they finish producing work, `OperationContext` closes managed starts and continues to process continuations of active chains. Chains that need platform events to complete or cancel keep their completion paths live during this period. Registrations, behaviors, and objects referenced by callbacks remain alive until those callbacks return. A single-threaded host advances these phases with the same step functions used during normal operation.

A successful `spawn()` reserves a managed operation. Start or release the prepared operation before blocking on `drain()`. After start, the reservation covers the final receiver, state reclamation, and the completion callback. The callback can request stop. A synchronous drain from that callback would wait for the callback itself to return. Callers that use `connect/start` directly own the state and coordinate when to stop submitting. The execution side can count the scheduling records accepted from those callers. The full chain can still be waiting for an external event between two submissions.

During forced shutdown, the execution side closes admission and cancels queued records that have yet to execute. Active work held by an external source completes through that source's completion or cancellation path. Shutdown is complete when accepted records and managed callbacks have finished.

## Migration and acceptance

1. Move the queue headers and generic constraints, then update includes and exports. Verify standalone queue headers in both header and module builds.
2. Extract `OperationContext` from the current context and move the ports, workers, assembly of `SubmissionSink`, and managed-operation shutdown. Verify that direct `SchedulerHandle` calls still work and that the host can advance shared work with zero workers.
3. Extract registration, timer, and stop logic from `ServiceHost` into `EventContext` with its `ReadyEventStream` and `EventBehaviorHandle`. Remove the worker's direct call into services. Verify idle waiting, coalesced notifications, notifications during a step, and timer deadlines that move earlier.
4. Migrate `services_sandbox.cpp` and demonstrate a 500 ms heartbeat and two file counts. Cover zero and multiple workers, caller-driven local ports, optional pacing, completion of both counting chains, and continuations needed during shutdown. Use sustained submissions, concurrent wakeups, and synchronous completions to check that both sides continue to make progress and shut down.
