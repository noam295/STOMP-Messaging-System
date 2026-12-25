# STOMP Architecture Visualizer
## Software Requirements & Technical Specification — v1.1 (Approved Academic Scope)

**Project:** STOMP World Cup Messaging System

**Status:** Implemented; retained as the design reference.
**Primary goal:** Visualize the real internal execution of the existing STOMP server without changing its behavior.

---

## Approved scope and implementation policy

This is a local educational visualizer for approximately 3–10 clients, a few
channels, and tens to hundreds of events. The simplified architecture approved
on 2026-11-18 takes precedence over production-scale design choices.

- Record complete recipient snapshots in single events; no recipient chunking.
- Use a standard bounded asynchronous queue and one dedicated writer.
- Use lifecycle records, not Java/Python file-lock coordination. Without a valid
  capture-end record, lifecycle status is explicitly unknown (running, idle, or
  interrupted). An SSE heartbeat proves viewer connectivity only.
- Load one selected run into memory, up to 50 MiB. API pagination is simple array
  slicing; there is no sparse index, database, or multi-run replay cache.
- Use ordinary threaded standard-library HTTP/SSE and sequence-based reconnect.
- Keep the TPC input wrapper and private Reactor buffer/delivery metadata needed
  for correct observation. Do not alter scheduling or STOMP semantics.
- Run small, reproducible architectural and regression tests. Production-scale
  benchmarks and complex connection/backpressure infrastructure are out of scope.
- Use one Java tracing server per trace directory. Retention recognizes only
  tracer-produced filenames and headers; unrelated files are preserved.

The implementation remains optional and read-only with respect to the STOMP
application. Observation has a small timing cost; it does not promise identical
thread interleavings between traced and untraced executions.

---

## 1. Project Background

The existing project is a complete STOMP-based messaging system consisting of:

- A multithreaded C++ client.
- A Java STOMP server supporting Thread-Per-Client (TPC) and Reactor architectures.
- A Reactor implementation based on Java NIO Selector and an ActorThreadPool.
- A subscription registry used to route STOMP messages to the appropriate clients.
- A Python SQL service backed by SQLite for persistent authentication and login history.
- Existing client commands for login, subscription, event reporting, game summaries, and logout.

The project currently builds and runs successfully.

Its existing functionality must be preserved.

### Extension Purpose

Build an interactive, browser-based architecture visualizer that makes the server's internal behavior observable.

A developer should be able to send an event from one C++ client, open the visualizer, and understand how the server:

1. Detects incoming data.
2. Reads bytes from the socket.
3. Schedules work.
4. Processes incoming STOMP frames.
5. Identifies the destination and subscribers.
6. Creates outbound messages.
7. Queues outgoing data.
8. Writes data to recipient sockets.

The tool must also explain concurrency, thread scheduling, and the differences between TPC and Reactor.

This is an **observability and educational visualization extension**, not a replacement for the existing client or server.

---

## 2. Core Architectural Principles

### P1 — Preserve Existing Behavior

Do not change the STOMP wire protocol, client commands, subscription semantics, message routing, authentication logic, or game-summary behavior.

Avoid refactoring working server infrastructure.

### P2 — Separate Observability from Application Logic

The visualizer must be optional.

The STOMP server must continue operating correctly when tracing is disabled, when the visualizer is not running, or when the visualization service fails.

### P3 — Display Real Events

The UI must display actual events collected from the executing server.

Never fabricate scheduling steps, message deliveries, thread assignments, or socket operations.

### P4 — Minimal Intrusion

Add instrumentation at carefully selected points in the existing Java implementation.

Do not restructure the ActorThreadPool, Reactor, protocol handlers, or connection registry merely to simplify visualization.

### P5 — Nonblocking Observation

Tracing must not perform blocking disk or network I/O on the Selector thread, TPC connection threads, or Reactor worker threads.

Tracing failures must not cause STOMP failures.

### P6 — Accurate Technical Terminology

The UI must distinguish:

- TCP bytes from STOMP frames.
- Socket reads from protocol processing.
- Queued tasks from executing tasks.
- Routed messages from completed socket writes.
- Completed socket writes from application-level receipt by the destination client.

Do not describe a socket write as proof that the destination client processed a message.

---

## 3. Final Technology Decisions

| Area | Selected Approach |
|---|---|
| Visualization | Local web dashboard |
| UI style | Clean technical dashboard |
| Frontend | HTML, CSS, vanilla JavaScript |
| Trace collection | Lightweight Java EventTracer |
| Trace transport | Structured JSONL files |
| Live delivery | Python HTTP server using Server-Sent Events |
| Replay | Previously recorded JSONL runs |
| Server modes | TPC and Reactor |
| Instrumentation depth | Major architectural stages only |
| Java modifications | Minimal, targeted instrumentation |
| C++ modifications | None |
| Existing SQL modifications | None |
| New persistent database | None |
| Default dashboard port | 8765 |
| Runtime environment | Existing Linux/Docker development environment |

Avoid React, frontend build frameworks, additional databases, and unnecessary dependencies.

---

## 4. High-Level Architecture

```text
                    C++ Client A
                    C++ Client B
                    C++ Client C
                          |
                          | STOMP over TCP
                          v
                +---------------------+
                |   Java STOMP Server |
                |                     |
                |   TPC / Reactor     |
                |   ConnectionHandler |
                |   Decoder / Protocol|
                |   ActorThreadPool   |
                |   Subscription Map  |
                +---------------------+
                     |           |
                     |           +----> Python SQL Service
                     |                      |
                     |                      v
                     |                    SQLite
                     |
                     | Trace events
                     v
                +---------------------+
                |     EventTracer     |
                |  Bounded queue      |
                |  Dedicated writer   |
                +---------------------+
                          |
                          v
                 trace-runs/*.jsonl
                          |
                          v
                +---------------------+
                | Python Trace Viewer |
                | HTTP + SSE          |
                +---------------------+
                          |
                          v
                +---------------------+
                |    Web Dashboard    |
                | Live / Replay       |
                +---------------------+
```

The visualization service must not communicate directly with the STOMP server.

The STOMP server must not depend on the visualization service being available.

Trace event correlation must use internal metadata rather than modifying STOMP frames.

---

## 5. Java EventTracer

### 5.1 Responsibilities

Implement a lightweight Java tracing component responsible for:

- Accepting structured trace events.
- Recording timestamps and thread information.
- Assigning run-level identifiers.
- Receiving optional correlation identifiers.
- Offering events without waiting for queue capacity.
- Writing events asynchronously to JSONL files.
- Tracking dropped trace events.
- Handling trace write failures gracefully.
- Stopping and releasing resources during server shutdown.

### 5.2 Activation

Tracing must be disabled by default.

Enable it using:

```bash
-Dstomp.trace.enabled=true
```

Support a configurable output directory:

```bash
-Dstomp.trace.dir=/path/to/trace-runs
```

When disabled:

- Do not start a trace writer thread.
- Do not open trace files.
- Do not allocate a trace event queue.
- Keep instrumentation overhead minimal.

### 5.3 Bounded Queue

Use a standard bounded event queue with immediate `offer()` and no waiting for
capacity. Its short internal synchronization is not a wait-free guarantee.
Application threads perform no trace disk or network I/O.

Default capacity: **4,096 trace events**.

When full:

- Do not wait for queue capacity or perform trace I/O on application threads.
- Do not wait for trace storage or the viewer on the Selector.
- Do not discard STOMP messages.
- Drop trace events if necessary.
- Record the number of dropped trace events.
- Make the loss visible to the viewer.

The trace writer must be the only component performing normal trace-file writes.

### 5.4 Trace Failure Handling

If trace writing fails:

- Disable trace output for that run.
- Record an error through a safe, bounded diagnostic mechanism.
- Release tracing resources.
- Allow the STOMP server to continue normally.

Tracing must not change connection lifecycle or exception propagation.

---

## 6. Trace Storage and Run Management

Use JSON Lines (JSONL).

Each line must contain one complete JSON event.

### Directory Layout

Suggested structure:

```text
trace-runs/
    <run-id-1>.jsonl
    <run-id-2>.jsonl
    <run-id-3>.jsonl
```

Each Java server startup must receive a unique run identifier.

A run must record whether it uses TPC or Reactor. `trace.started` is a producer
header; `server.started` is emitted only after the listener binds successfully.
`trace.capture_stopped` ends capture, not necessarily the STOMP server.

### Default Storage Policy

- Maximum trace size per run: 50 MiB.
- Maximum retained runs: 5.
- Trace files are generated artifacts and must be ignored by Git.
- Retention cleanup may delete only files owned by the tracer inside its dedicated directory.
- When a run reaches the size limit, stop capturing further events without affecting the server.

A run terminated by a crash or forced shutdown may be incomplete.

The viewer must handle incomplete runs without corrupting existing files or inventing missing events.

### File Safety

The trace writer should flush and close its file during normal shutdown.

Avoid retaining trace files in memory unnecessarily.

Do not allow tracing to cause unbounded memory or disk growth.

---

## 7. Trace Event Schema

Use a stable, documented schema version.

Example:

```json
{
  "schemaVersion": 1,
  "runId": "run-8f24",
  "seq": 153,
  "timestamp": "2026-11-18T15:30:01.123Z",
  "monotonicNs": 384921005,
  "type": "task.started",
  "mode": "reactor",
  "component": "ActorThreadPool",
  "thread": "pool-1-thread-3",
  "connectionId": 12,
  "readTaskId": "read-48",
  "commandId": null,
  "deliveryId": null,
  "username": "alice",
  "channel": null,
  "details": {
    "bufferBytes": 2048
  }
}
```

### Required Core Fields

- `schemaVersion`
- `runId`
- `seq`
- `timestamp`
- `monotonicNs`
- `type`
- `mode`
- `component`
- `thread`

### Optional Context Fields

- `connectionId`
- `readTaskId`
- `commandId`
- `deliveryId`
- `username`
- `channel`
- `details`

Missing context must be represented consistently as absent or null.

### Identity Rules

**runId:** Unique per server execution.

**connectionId:** Identifies a connection within a run.

**readTaskId:** Identifies a socket-read processing unit, where applicable.

**commandId:** Identifies a decoded STOMP command.

**deliveryId:** Identifies an individual outbound delivery to a recipient.

IDs must never be reused ambiguously within one run.

### Event Ordering

Capture timestamps when the actual event occurs, not when the writer eventually flushes it.

Use a monotonic clock for within-run timing calculations.

The writer must assign a stable record sequence in file order.

Do not assume file order defines the causal ordering of independent concurrent threads.

Use explicit correlation identifiers and task lifecycle events to establish relationships.

---

## 8. Instrumentation Events

Trace only important architectural milestones.

### 8.1 Connection Lifecycle

| Event | Meaning |
|---|---|
| `server.started` | Server instance initialized |
| `connection.opened` | TCP connection accepted |
| `connection.closed` | Connection resources released |
| `auth.succeeded` | User authentication completed |

Authentication failures may be represented by a safe reason code, but must not expose submitted passwords.

### 8.2 Transport Layer

| Event | Meaning |
|---|---|
| `socket.read_ready` | Reactor Selector detects a readable socket |
| `socket.read_completed` | Socket read finishes with an observed byte count |

`socket.read_ready` applies to Reactor only.

Do not create synthetic Selector events for TPC.

### 8.3 Scheduling

| Event | Meaning |
|---|---|
| `task.queued` | Work is queued for execution |
| `task.started` | Worker begins executing queued work |
| `task.finished` | Worker completes the work |

For Reactor, identify actor/connection ownership and worker threads.

For TPC, represent actual connection-thread processing without inventing ActorThreadPool queues.

### 8.4 STOMP Processing

| Event | Meaning |
|---|---|
| `stomp.command_decoded` | A complete STOMP frame is decoded |
| `stomp.frame_pending` | Incomplete frame data remains buffered, if directly observable |
| `subscription.added` | Subscription successfully registered |
| `subscription.removed` | Subscription successfully removed |
| `message.routed` | Server determines outbound recipients |

### 8.5 Outbound Delivery

| Event | Meaning |
|---|---|
| `delivery.queued` | Delivery is accepted into the outgoing path |
| `delivery.socket_write_completed` | The complete delivery is written to the socket |

Only emit completion events when the relevant implementation can actually verify completion.

TPC and Reactor may have different write paths.

Preserve these distinctions.

### 8.6 Trace Health

| Event | Meaning |
|---|---|
| `trace.dropped` | Trace events were lost due to capacity pressure |
| `trace.capture_stopped` | Observed capture end, such as shutdown or size limit; a write error may leave no terminal record |

Loss counters must remain available even if the queue is too full to enqueue the original loss notification.

The viewer must not interpret an uninterrupted-looking log as complete when drops are known to have occurred.

---

## 9. TCP Fragmentation and Partial STOMP Frames

**This is a mandatory design requirement.**

TCP is a byte-stream protocol. One socket read does not necessarily correspond to one STOMP frame.

The visualizer must support three different cases.

### Case A — Incomplete Frame

A client sends one STOMP frame, but the server receives only part of it during the first socket read.

Expected sequence:

```text
Socket becomes readable
    |
Read completes: 120 bytes
    |
Read processing begins
    |
Decoder receives partial data
    |
No complete STOMP frame available
    |
Read processing ends
    |
Further TCP bytes arrive
    |
Another read completes
    |
Decoder completes the frame
    |
STOMP command is processed
```

A read task may finish even when no complete STOMP command was produced.

Do not omit that read task from the visualization.

Do not generate a command event until a complete command is actually decoded.

### Case B — Multiple Frames in One Read

One socket read contains several complete STOMP frames.

Expected behavior:

- One socket-read event.
- The actual scheduling events.
- A separate command event for each fully decoded frame.
- Separate routing/delivery paths for commands that generate outbound messages.

Do not invent additional socket reads.

### Case C — Complete Frames Plus a Partial Frame

A read contains two complete STOMP frames and the beginning of a third.

Expected behavior:

- Decode and process the two complete frames.
- Keep the remaining bytes in the decoder as the implementation normally does.
- Process the third frame only when enough bytes arrive.

### Required Visualization Behavior

Transport and scheduling events must remain visible even when no STOMP command has yet been completed.

A `stomp.frame_pending` event may only be emitted if the decoder state actually establishes that incomplete data remains.

Do not infer pending data merely from the absence of a decoded command.

### Correlation Constraints

One command may span multiple reads.

One read may complete multiple commands.

Consequently:

- Do not assume one read equals one command.
- Do not infer command-to-read ownership from timestamps.
- A command may reference the read task during which its decoding completed.
- That reference must not be represented as the complete history of all bytes contributing to the frame.
- If full byte-level correlation requires intrusive decoder changes, do not implement it in version 1.

The UI must communicate these limitations accurately.

---

## 10. Event Correlation and Message Journey

Provide enough internal correlation to follow a decoded `SEND` command through its routing and delivery lifecycle.

### Required Relationships

Where accurately measurable:

```text
Connection
    |
Read task
    |
Decoded STOMP command
    |
Routing decision
    |
+----------------------+
|                      |
Delivery to Alice      Delivery to Bob
|                      |
Queued                 Queued
|                      |
Socket write complete  Socket write complete
```

### Message Journey Rules

- Every decoded STOMP command must receive a unique command ID.
- Outbound deliveries generated by one command must be associated with that command ID.
- Each recipient delivery must have its own delivery ID.
- The routing event must record the actual recipient set selected by the server.
- The viewer must not infer routing decisions from subscriptions observed later.
- Never claim a destination processed a message merely because the server finished a socket write.

### Minimal Intrusion Rule

If a correlation link cannot be implemented without substantially restructuring working code:

1. Keep the existing server architecture.
2. Emit the accurately observable events.
3. Leave unsupported relationships unlinked.
4. Explain the limitation in the UI.

Prefer partial but correct visualization over intrusive changes.

---

## 11. Web Dashboard

Build a clean, desktop-oriented technical dashboard.

### Visual Style

- Professional dark or neutral appearance.
- Clear typography.
- Consistent component spacing.
- Restrained color usage.
- Blue for processing activity.
- Green for successful completed operations.
- Orange for warnings or incomplete states.
- Red for errors.
- No unnecessary animations.

The interface must prioritize clarity and technical accuracy.

### Main Views

The UI must contain four views.

#### View A — System Overview

Show:

- Active or selected run.
- Server mode.
- Trace connection status.
- Connected clients.
- Authenticated usernames.
- Active channels.
- Subscriptions per channel.
- Observed command and delivery counts.
- Trace health and dropped-event indicators.

Display a client/channel subscription diagram.

Clicking a client or channel should allow inspection of related activity.

Reconstruct displayed subscription state from actual recorded events.

If relevant events are missing, mark derived state as incomplete or uncertain.

#### View B — Message Journey

Allow selection of a decoded STOMP command.

Show:

- Command type.
- Connection and username.
- Destination channel, when applicable.
- Linked transport/scheduling information.
- Worker/thread information.
- Routing decision.
- Recipient deliveries.
- Queueing and socket-write status. TPC admission is labelled as a synchronous
write path, without implying an outgoing message queue.

Use a step-by-step vertical flow or timeline.

Distinguish completed, pending, failed, and unknown stages.

Do not display missing stages as successful.

#### View C — Worker Timeline

Show actual work execution over time.

For Reactor:

- Actor task queueing.
- Worker start.
- Worker completion.
- Thread identity.
- Per-connection task ordering.
- Overlapping execution across different connections.

For TPC:

- Connection processing threads.
- Actual read and processing activity.

Do not invent an ActorThreadPool in TPC mode.

Make it clear that Reactor connections are not permanently assigned to individual workers.

#### View D — Event Log

Show a searchable, filterable event table.

Columns:

- Timestamp.
- Event type.
- Component.
- Thread.
- Connection.
- Username.
- Channel.
- Details.

Support:

- Filter by client/username.
- Filter by connection.
- Filter by channel.
- Filter by thread.
- Filter by event type.
- Text search.
- Event details.
- Copy event JSON.
- Navigate to related Message Journey.

---

## 12. Live Mode

Live Mode must display events from a running server with minimal practical delay.

Use Server-Sent Events (SSE).

### Requirements

- Update the UI as events are recorded.
- Keep the viewer independent from Java execution.
- Allow multiple browser clients.
- Handle browser disconnection and reconnection.
- Avoid rereading the entire log on every poll.
- Display trace capture health.
- Show when data is missing or the stream is interrupted.

### Pause and Resume

Pause must affect only the browser presentation.

It must not:

- Pause the Java server.
- Stop trace collection.
- Block the trace writer.
- Modify Worker scheduling.

When resumed, the viewer should catch up using stored events where available.

Do not silently skip periods of activity.

---

## 13. Replay Mode

Replay is a required version-1 feature.

Users must be able to inspect a previous execution even when the Java server is no longer running.

### Required Controls

- Select previous run.
- Play.
- Pause.
- Next event.
- Previous event.
- Jump to beginning.
- Seek on timeline.
- Playback speed: 0.5x, 1x, 2x.
- Select a message and inspect its journey.

### State Reconstruction

Replay must rebuild the displayed system state from the recorded events.

For example:

```text
connection.opened
auth.succeeded
subscription.added
message.routed
subscription.removed
connection.closed
```

The displayed clients, subscriptions, and processing activity should update according to the replay position.

### Timing

Use recorded monotonic timestamps for within-run playback timing.

Do not use the time at which the viewer reads the file.

### Partial Runs

Replay must support logs that are:

- Incomplete.
- Truncated.
- Missing events.
- Interrupted by crashes.
- Stopped at a configured size limit.

The UI must mark incomplete or uncertain states.

Do not invent events to fill gaps.

### Performance

Load the selected run into memory, subject to the 50 MiB input-file limit.
Rebuild state from its prefix when seeking backward. Load API pages during
transfer, but do not implement sparse indexing or checkpoint infrastructure.
Do not load all retained runs into memory.

---

## 14. Python Trace Viewer Service

Build a separate lightweight Python service.

Prefer the Python standard library.

Do not modify or reuse the existing SQLite SQL service for visualization storage.

### Required API

**GET /**

Serve the web dashboard.

**GET /api/runs**

List available trace runs.

**GET /api/runs/{runId}**

Return run metadata, including mode and available time range.

**GET /api/runs/{runId}/events**

Return recorded events, supporting bounded pagination.

**GET /api/runs/{runId}/stream**

Stream new events using SSE.

### API Requirements

- Use validated run IDs.
- Prevent directory traversal.
- Serve only files inside the designated trace directory.
- Handle malformed JSONL lines safely.
- Handle a partially written final line without crashing.
- Avoid unbounded memory use.
- Support more than one browser client.
- Handle SSE reconnections.
- Recognize a valid terminal capture record. Without one, report lifecycle
  status as unknown; do not infer termination from inactivity.

The viewer must be read-only.

### Network Configuration

Default port: `8765`.

Run locally inside the existing Docker environment.

Support browser access through port forwarding when the viewer runs in a
container or remote development environment.

Do not expose the service publicly or add remote administration capabilities.

---

## 15. Privacy and Security

Never log:

- Passwords.
- Complete CONNECT frames containing credentials.
- Raw authentication SQL statements.
- Sensitive database values.
- Private application secrets.

Do not store complete STOMP message bodies by default.

Store only the metadata needed for visualization, such as:

- Command type.
- Destination.
- Username after successful authentication.
- Connection ID.
- Thread name.
- Buffer sizes.
- Recipient IDs.
- Trace correlation IDs.

Render user-controlled strings as text, never as executable HTML.

Do not add authentication to the local viewer in version 1, but keep it bound to a local development environment.

---

## 16. Required Three-Client Demonstration

Use the existing tested demo files and clients.

### Clients

- Alice
- Bob
- Charlie

### Channels

- `usa_mexico`
- `usa_canada`

### Subscription Setup

- Alice subscribes to `usa_mexico`.
- Bob subscribes to both channels.
- Charlie subscribes to `usa_canada`.

### Demonstration Steps

1. Start the existing Python SQL service.
2. Start Java Reactor with tracing enabled.
3. Start the Trace Viewer.
4. Open the dashboard in a browser.
5. Start three C++ clients.
6. Authenticate Alice, Bob, and Charlie.
7. Join the required channels.
8. Confirm that the Overview shows the correct subscriptions.
9. Have Alice report the Mexico event file.
10. Select a corresponding decoded SEND command in Message Journey.
11. Inspect its actual scheduling and routing events.
12. Verify that the server selected Alice and Bob as recipients.
13. Have Charlie report the Canada event file.
14. Verify that Bob and Charlie are the corresponding recipients.
15. Unsubscribe Bob from Mexico.
16. Have Alice report Mexico events again.
17. Verify that Bob is no longer in the recipient set for new Mexico deliveries.
18. Inspect the Worker Timeline.
19. Pause Live Mode and inspect selected events.
20. Stop the server and open the recorded run in Replay Mode.
21. Replay the same activity using Play and Step controls.

Repeat an equivalent demonstration using TPC mode.

The TPC visualization must represent its actual threading model.

Do not invent client commands or modify the existing C++ client to support the demo.

---

## 17. Testing and Acceptance Criteria

### A. Existing Functionality

All existing functionality must still pass:

- Java compilation.
- C++ compilation.
- Python SQL service checks.
- Client authentication.
- Subscription management.
- Event broadcasting.
- Game-summary generation.
- Login/logout history.
- TPC and Reactor smoke workflows.

Run regressions with tracing disabled and enabled.

### B. Trace Correctness

Verify:

- Valid JSONL output.
- Unique run identifiers.
- Stable event schema.
- Correct thread identities.
- Real routing recipient sets.
- Correct task lifecycle recording.
- Correct outbound delivery correlation.
- No false claims of client-side receipt.

### C. TCP and Framing

Explicitly test:

1. One STOMP frame split across multiple socket reads.
2. Multiple complete STOMP frames in one read.
3. Complete frames followed by a partial frame.
4. A read task producing no complete STOMP command.

Use controlled raw-socket tests if the standard C++ client cannot reliably reproduce TCP fragmentation.

Do not modify the client merely to create artificial fragmentation.

### D. Live Viewer

Verify:

- Active events appear.
- Multiple browser viewers work.
- Pause does not block the server.
- SSE reconnects after interruption.
- Stopping the viewer does not stop STOMP.
- Missing trace data is clearly indicated.

### E. Replay

Verify:

- Previously recorded runs load.
- Playback ordering is consistent with recorded data.
- Seeking and stepping work.
- Subscription state reconstructs correctly.
- Partial logs remain viewable.
- Missing events are not silently fabricated.

### F. Resource Safety

Verify:

- Event queue is bounded.
- Trace files respect size and retention limits.
- Trace write failures do not stop STOMP.
- Excessive trace activity cannot create unbounded memory growth.
- Tracing does not introduce deadlocks.
- Tracing does not change per-connection message ordering.
- The server continues working when trace events are dropped.

### G. Regression Preservation

Existing STOMP frame formatting and game-summary outputs must remain unchanged.

A tracing-enabled run must not change the observable application behavior compared with tracing disabled.

---

## 18. Explicitly Out of Scope

Do not implement:

- Free-text messaging commands.
- Sending STOMP commands through the dashboard.
- Subscriber management through the dashboard.
- Control over worker threads.
- Artificial pauses in Java execution.
- Changes to the C++ client.
- Changes to the STOMP protocol.
- Changes to authentication or SQL semantics.
- Filename tracking.
- A new database for tracing.
- Complex animation engines.
- React or other heavy frontend frameworks.
- Cloud deployment.
- Public internet access.
- Monitoring multiple independent Java servers in one view.
- Advanced performance analytics.

The visualizer is a read-only inspection tool.

---

## 19. Implementation Constraints

### Before Editing

Inspect the existing project source and map the actual instrumentation points.

In particular, inspect:

- Reactor.
- Blocking and nonblocking connection handlers.
- ActorThreadPool.
- STOMP encoder and decoder.
- StompMessagingProtocolImpl.
- ConnectionsImpl.
- Relevant server lifecycle components.

Confirm which event types can be observed accurately in the existing implementation.

Do not assume the architecture matches generic Reactor examples.

### During Implementation

- Prefer small instrumentation calls.
- Preserve current concurrency guarantees.
- Do not move protocol processing to different threads.
- Do not change scheduling decisions.
- Do not modify STOMP frames.
- Do not change the subscription registry's semantics.
- Keep trace-specific code separate from business logic.
- Avoid holding application locks while emitting trace data when possible.
- Avoid introducing new blocking operations into hot paths.

If exact correlation requires significant architectural changes, preserve the existing implementation and document a narrower, accurate visualization.

### Documentation

Update:

- Root `README.md`.
- `docs/DEMO.md`.

Add concise trace schema and visualization documentation.

Document exact startup commands, configuration properties, limitations, and the differences between TPC and Reactor visualization.

---

## 20. Expected Deliverables

The implementation must produce:

1. A Java EventTracer component.
2. Targeted instrumentation in the existing server.
3. Versioned JSONL trace files.
4. Bounded asynchronous trace collection.
5. A standalone Python Trace Viewer.
6. A clean web dashboard.
7. System Overview.
8. Message Journey.
9. Worker Timeline.
10. Event Log.
11. Live Mode using SSE.
12. Replay Mode with playback controls.
13. Support for both TPC and Reactor.
14. A verified three-client demonstration.
15. Updated documentation.
16. Regression verification demonstrating unchanged STOMP functionality.

---

## 21. Completion Report

After implementation, provide:

- Exact files created or changed.
- Architecture of the trace pipeline.
- Instrumentation points and observed events.
- Correlation rules and any unsupported links.
- Python Viewer API and startup commands.
- Live and Replay verification results.
- TPC and Reactor demonstration results.
- Resource and failure-handling results.
- Existing regression test results.
- Any known limitations.

Explain any requirement that could not be implemented accurately without invasive changes.

Do not conceal missing functionality behind simulated UI behavior.

---

## 22. Working Instructions for Codex

Treat this specification as the source of truth for the STOMP Architecture Visualizer.

First inspect the existing code to confirm the exact implementation points. Then implement the complete extension and verify it end-to-end.

This should be treated as one cohesive implementation task, not many independently approved subtasks.

Do not stop for routine implementation decisions.

Stop and request approval only if a requirement would force a major redesign of the existing server, changes to STOMP wire compatibility, or destructive operations affecting existing user data.

Preserve the protected project backup and existing Git history.

Do not commit, push, reset, or clean Git.

Do not delete existing user data or unrelated development environments.

Keep the implementation understandable, minimal, and suitable for technical interviews.

**Final acceptance goal:** A developer can run the existing three-client STOMP demonstration, open the browser dashboard, select a decoded SEND command, inspect the real scheduling, routing, and delivery events associated with it, and later replay that execution from a saved trace — without changing the existing application's behavior.
## Implemented schema additions and verification

The stable schema is version 1. Optional fields may be absent. In addition to the
core fields above, events may include `taskId` and `sourceConnectionId`. A delivery
uses `connectionId` for its recipient and `sourceConnectionId` for its origin.

Additional event types are `trace.started`, `socket.read_failed`, `stomp.error`,
`delivery.rejected`, and `delivery.write_progress`. Write-progress records include
bytes written by that call and remaining buffer bytes. A completed-write event is
emitted only after the entire buffer is written (TPC: successful write/flush).

`task.queued` means accepted for actor scheduling; `task.started` identifies the
actual executing thread. Kinds distinguish initialization, read, EOF, and cleanup.
TPC emits actual read-processing spans without actor-queue events. A
`stomp.frame_pending` record states only that bytes await a delimiter, not that
they constitute a valid command. Full contributing-read provenance is out of scope.

Writer errors cannot reliably be persisted on the failing storage medium. A safe
writer diagnostic and an absent terminal record therefore leave an incomplete or
unknown run. Shutdown flushing is best effort and bounded; it does not change
application cleanup or wait for TPC connections/actor continuations to terminate.

Exact commands, API parameters, implementation boundaries, and retained test
instructions are documented in [VISUALIZER.md](VISUALIZER.md). Existing SQL and
C++ code are unchanged; filename tracking remains excluded.
