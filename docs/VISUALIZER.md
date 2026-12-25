# STOMP execution visualizer

This optional local dashboard explains the execution of the real Java server.
It reads JSONL observations; it has no control channel to Java or the C++ clients.
The implementation targets short academic demonstrations, not production monitoring.
See [executed verification and the file inventory](VISUALIZER_VERIFICATION.md).

## Start

Use Linux with the prerequisites in [README](../README.md#prerequisites).
A container is optional. Start SQL from the repository root:

```bash
python3 data/sql_server.py 7778
```

In `server/`, compile and enable tracing explicitly:

```bash
mvn compile
mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor" -Dstomp.trace.enabled=true -Dstomp.trace.dir=../trace-runs
```

For TPC, substitute `-Dexec.args="7777 tpc"`. Stop the previous server first. Use
one Java tracing server per trace directory. The directory property is relative
to Java's working directory; the commands above and below resolve the same folder.

If an IDE rebuilds `server/target` using a newer JDK while tests use Java 8,
mixed classes can cause `NoSuchMethodError` (for example, `ByteBuffer.flip`).
Use the isolated build helper below, then launch from `server/` with
`mvn -f ../verification-output/visualizer/build-pom.xml exec:java` and the same
main-class, server arguments, and trace properties. That compiles the same source
tree into a separate output directory without changing the application's POM.

In another terminal at the repository root:

```bash
python3 visualizer/viewer.py --trace-dir trace-runs
```

Open **http://127.0.0.1:8765**. If running in a container or remote environment,
forward port **8765** to your browser. The viewer binds only to loopback.
Use `--port 8766` if the default is occupied. No pip/npm packages are required.

Start existing clients from `client/`:

```bash
make
./bin/StompWCIClient
```

The viewer may be stopped/restarted without affecting Java. Recorded runs remain
inspectable without Java or SQL. Tracing is disabled when the enabling property
is omitted; there is then no trace queue, writer thread, or trace-file access.

## Three-client visualizer demonstration

Use the public demo credentials from [DEMO.md](DEMO.md), or fresh usernames if
those names already have different stored passwords. Do not erase an existing DB.

| Alice | Bob | Charlie |
|---|---|---|
| `login 127.0.0.1:7777 alice AlicePass1` | `login 127.0.0.1:7777 bob BobPass1` | `login 127.0.0.1:7777 charlie CharliePass1` |
| `join usa_mexico` | `join usa_mexico` | `join usa_canada` |
| | `join usa_canada` | |

Wait for login and join confirmations. Refresh the dashboard run list and select
the new run. Overview should show three clients, two channels, and four memberships.

1. Alice: `report ../examples/usa_mexico.json`. Two SEND commands route to Alice
   and Bob. Select one in Message Journey and inspect its real read, task, routing
   snapshot, and recipient writes.
2. Charlie: `report ../examples/usa_canada.json`. Its two SEND commands select
   Bob and Charlie. Alice is absent from those recipient sets.
3. Bob: `exit usa_mexico`. Wait for the exit receipt.
4. Alice repeats `report ../examples/usa_mexico.json`. The new routing snapshots
   select Alice only. Earlier snapshots remain unchanged.
5. Inspect Worker Timeline. Reactor shows actor queue waiting separately from
   actual worker execution. A connection can execute on different workers.
6. Pause Live, publish again, and resume. Presentation catches up from the log;
   the server and trace writer keep running while the browser is paused.
7. Generate summaries using the existing commands in [DEMO.md](DEMO.md). Tracing
   does not change their output. Log out clients and allow SQL cleanup to finish
   as described there, then stop Java.
8. Select Replay. Use Play/Pause, previous/next, beginning, seek, and 0.5×/1×/2×.
   Seeking reconstructs observed membership state at the chosen record position.

Repeat with TPC. There must be no Selector readiness or ActorThreadPool queue
events. TPC read-processing runs on connection threads, and writes are synchronous
on the publishing thread—even when that thread sends to another client's socket.

## Observation semantics

- A socket read can contain part of a frame, several frames, or complete frames
  followed by a partial frame. Read tasks remain visible without any command.
- `commandId` is allocated for a complete decoded STOMP frame. Its `readTaskId`
  identifies where decoding completed, not every read that supplied its bytes.
- TPC observes underlying input reads beneath its existing buffered stream.
- Routing records contain the actual detached subscriber snapshot used by SEND.
  Selection can race a later unsubscribe or close; it is not proof of delivery.
- Each delivery gets its own ID, retained beside the Reactor buffer through
  partial writes. TPC admission is labelled synchronous, not an outgoing queue.
- Full buffer write, or successful TPC write/flush, is server-side evidence only.
  The dashboard cannot establish that a client received or processed the message.
- Task duration is elapsed time and can include SQL waits or blocking writes.
- File sequence is record order, not a global causal order across concurrent
  threads. Explicit IDs establish links. Monotonic timestamps determine timing.
- No raw CONNECT frames, passwords, SQL, or complete report bodies are recorded.
  Usernames after authentication and destination metadata are intentionally visible.

## Schema and API

Each UTF-8 JSONL line is one complete version-1 event. Required keys:
`schemaVersion`, `runId`, `seq`, `timestamp` (UTC), `monotonicNs` (elapsed from
tracer startup), `type`, `mode`, `component`, and the actual emitting `thread`.
Optional fields: `connectionId`, `sourceConnectionId`, `readTaskId`, `taskId`,
`commandId`, `deliveryId`, `username`, `channel`, and `details`.

Delivery `connectionId` identifies the recipient; `sourceConnectionId` identifies
the originating connection. Subscription events put channel and subscription ID
in `details`. `message.routed.details.recipients` is the complete list of
`{connectionId, subscriptionId}` entries. Optional context is absent consistently.

The [specification](VISUALIZER_SPEC.md) lists the architectural event types.
Additional health/progress events are documented there. No trace IDs enter STOMP.

| GET endpoint | Result |
|---|---|
| `/` | Dashboard; static CSS/JS assets are explicitly allowlisted. |
| `/api/runs` | Recognized run list, newest first. |
| `/api/runs/{runId}` | Mode, available end time, file size, capture-end information. |
| `/api/runs/{runId}/events?after=0&limit=500` | Bounded slice; limit 1–1000. Returns `nextAfter`, `lastSeq`, warnings, and partial-line status. |
| `/api/runs/{runId}/stream?after=0` | SSE events with sequence IDs; supports browser `Last-Event-ID`. |

Events can be filtered by `connectionId`, `commandId`, `thread`, `type`, or
`channel` query parameters. Browser filtering also supports usernames, command
types, and free-text search. SSE `status`, `end`, and `unavailable` notifications
are viewer messages, not invented Java execution events.

## Bounds and uncertainty

Defaults: 4,096 queued observations, 50 MiB per run, five retained runs. The
writer alone creates/writes trace files and removes old tracer-owned recordings.
Use a dedicated directory. Filenames and producer headers identify owned files;
unrelated files are preserved. Retention assumes one tracing Java server per folder.

The queue uses immediate `offer()` with no waiting for capacity; its standard
library implementation uses a short internal lock. Trace JSON/file work happens
on the dedicated writer. Lost observations are counted outside the queue.
Metadata strings above 4,096 characters are rejected as trace loss, without
rejecting or changing the application frame. Recipient lists are not chunked.

For focused tests, `stomp.trace.capacity` and `stomp.trace.maxBytes` can lower
the queue/file limits (file minimum 2,048 bytes). Normal demonstrations should use
the defaults. The trace directory default is `trace-runs` relative to Java's cwd;
the explicit launch command above avoids ambiguity.

A terminal `trace.capture_stopped` records capture ending, its reason, lost-event
total, and queued-but-unwritten count. It does **not** assert every connection or
SQL cleanup finished. JVM shutdown flushing waits at most 1.5 seconds. Forced
termination, blocked storage, or writer failure can leave an incomplete recording.

Without a valid terminal record, the UI explicitly reports that Java may be
running, idle, or interrupted. There are no cross-language locks or inferred crash
timeouts. An SSE heartbeat establishes viewer connectivity only. Loss, malformed
records, a partial final line, and unobserved stages remain visible as uncertainty.

The viewer caches one selected run, up to the file limit; replay uses ordinary
arrays and prefix reconstruction. The log renders the latest 200 matching rows.
All recorded events remain available through replay and bounded API retrieval.
This is intended for small local demonstrations. It does not provide full byte
provenance across reads, application-level delivery acknowledgments, CPU profiling,
multi-server coordination, or production-scale browser/load management.

## Reproducible tests

Run on Linux, from the repository root. A temporary source copy keeps build and
test artifacts outside your main working tree:

```bash
python3 -B tests/visualizer/build.py
python3 -B tests/visualizer/test_trace.py
python3 -B tests/visualizer/test_viewer.py
node tests/visualizer/test_model.mjs
python3 -B tests/visualizer/test_system.py
python3 -B tests/visualizer/test_system.py --writer-failure
python3 -B tests/visualizer/test_system.py --maven
```

The build helper derives a verification-only Maven POM with isolated Java output
directories while compiling the original source tree. This prevents IDE
background builds with another JDK from replacing Linux test classes. It creates
no source copy and does not modify the project POM. `--maven` uses that POM
with the same exec plugin and launch arguments.

The system suite uses three actual C++ processes, transparent wire capture, raw
socket checks, temporary ports, and isolated test SQLite files. It runs Reactor
and TPC with tracing off/on and compares golden summaries. It never uses the
original user database. Generated logs, traces, wire captures, and results remain
under ignored `verification-output/visualizer/`; test-owned processes are stopped.

The optional browser test currently targets macOS with Google Chrome at its
standard application path and Node 22+. First run the live demo on Linux (for
example, in a container sharing the same temporary source copy with the Mac):

```bash
VISUALIZER_BROWSER=1 python3 -B tests/visualizer/test_system.py
```

Then promptly run on the Mac, from the same mounted project:

```bash
node tests/visualizer/test_browser.mjs
```

`node tests/visualizer/test_model.mjs` independently checks the pure reconstruction
logic.

This optional developer test uses installed Chrome and Node's built-in WebSocket
(Node 22+), without npm dependencies. It releases the real client demonstration's
bounded checkpoint, verifies live pause/catch-up and both modes' replay, and saves
screenshots. The viewer itself needs neither Node nor Chrome automation.
