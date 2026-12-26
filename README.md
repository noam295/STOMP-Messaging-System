# STOMP World Cup Informer

A Linux terminal application for sharing structured football game events through
STOMP over TCP. Multiple C++ clients subscribe to game channels, publish JSON
reports, and generate local summaries separated by game and reporter. A Java
server offers Thread Per Client (TPC) and Reactor modes. Registration and
login/logout history persist through a Python SQLite service.

This is a learning and portfolio project derived from an SPL Systems Programming
assignment. Its intentional scope differences are listed below; it is not a claim
of complete assignment compliance.

## Interactive Architecture Visualizer (Optional)

Explore how the running STOMP server processes messages in your browser. The
visualizer displays **actual server execution events**, including connection
lifecycle, STOMP command processing, subscriber routing, socket reads/writes,
and Reactor Selector/Worker activity. Its **System Overview**, **Message Journey**,
**Worker Timeline**, and **Event Log** support live observation and recorded trace
replay, making concurrency and message routing easier to inspect.

Tracing is **disabled by default**. The normal server and clients run without the
viewer. `EventTracer`, `TraceContext`, and the server's instrumentation calls are
intentional observability components; their metadata is separate from the STOMP
wire protocol. The viewer reads local trace files and does not control the server.

![Message Journey tracing a CONNECT command through socket read, worker processing, command decoding, and response delivery.](docs/images/architecture-visualizer-message-journey.png)

*Message Journey: a CONNECT command traced through the server to its response socket write.*

<details>
<summary>View the Event Log</summary>

![Event Log showing recorded connection, socket read, actor task, authentication, and response write events.](docs/images/architecture-visualizer-event-log.png)

*Event Log: recorded execution events with timestamps, components, threads, and connection details.*

</details>

**Quick start:** after completing the [prerequisites](#prerequisites) and
[build steps](#build-and-run), use separate terminals on the same Linux machine:

1. Start SQL from the repository root: `python3 data/sql_server.py 7778`.
2. From `server/`, launch Reactor with tracing enabled:

   ```bash
   mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor" -Dstomp.trace.enabled=true -Dstomp.trace.dir=../trace-runs
   ```

3. From the repository root, start the visualization service:

   ```bash
   python3 visualizer/viewer.py --trace-dir trace-runs
   ```

   Open **http://127.0.0.1:8765**, refresh the run list, and select the new run.
   Forward port 8765 if the viewer runs inside a container or remote environment.
4. Start `./bin/StompWCIClient` in each of two terminals in `client/`. These are
   public demo credentials; use fresh usernames if they already exist with a
   different password:

   | Client A | Client B |
   |---|---|
   | `login 127.0.0.1:7777 demo_alice DemoOnlyPass` | `login 127.0.0.1:7777 demo_bob DemoOnlyPass` |
   | `join usa_mexico` | `join usa_mexico` |
   | `report ../examples/usa_mexico.json` | Observe the received reports. |

   Wait for both login confirmations and both join receipts before publishing.
   The report sends the example's two events to `/usa_mexico`; both subscribers
   receive them. Inspect a SEND in Message Journey and its tasks in Worker
   Timeline. Log out both clients when finished; recorded traces remain available
   for replay. Substitute `tpc` for `reactor` to explore connection-thread behavior.
5. To run normally, stop the traced Java process and restart from `server/`
   without the tracing properties:

   ```bash
   mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor"
   ```

See the [visualizer guide](docs/VISUALIZER.md) for the complete walkthrough,
trace semantics, resource limits, and reproducible tests. A completed socket write
is a server-side observation, not proof that a client processed a message.

## Architecture

```mermaid
flowchart LR
    A["C++ client: keyboard + receiver"] <-->|"STOMP / TCP"| S["Java STOMP protocol"]
    B["Other C++ subscribers"] <-->|"STOMP / TCP"| S
    S <--> N["TPC handlers or Reactor + ActorThreadPool"]
    S --> R["Generic connection / subscription registry"]
    S <-->|"SQL / TCP"| P["Python SQL service"]
    P <--> D[("SQLite: users + login_history")]
```

**Event flow:** `report` parses a JSON file into events, saves the reporter's local
history, and sends one SEND frame per event to `/{team_a}_{team_b}`. The server
constructs a MESSAGE for each subscriber with that subscriber's ID, a unique
message ID, and the unchanged body. Receivers store events by game and reporter.
The reporting client matches its own echoes once, retaining intentional duplicate
reports. `summary` writes a consistent snapshot of local history to a file.

Each connection owns its frame decoder. TCP reads may split or combine frames;
NUL marks the boundary, and the transport/encoder adds each outgoing terminator
exactly once. The C++ `ConnectionHandler` uses blocking Boost.Asio socket I/O.

**Authentication flow:** Java checks SQLite credentials, reserves the username
under a short lock, and rechecks credentials inside a transaction. A new user row
and its initial login row commit atomically on one SQL socket. Only an acknowledged
COMMIT permits CONNECTED. Java owns live sessions; SQLite owns durable records.
The server report reads SQL results directly and includes users without history.

## Important design decisions

- **TPC:** one blocking reader per client; sends are synchronized and flushed.
- **Reactor:** the Selector accepts connections and performs nonblocking I/O;
  workers process protocol frames. Workers request interest changes through a
  Selector queue rather than changing readiness from stale state.
- **Actor ordering:** each connection's tasks run sequentially in FIFO order.
  Different connections can run concurrently; a connection has no fixed worker.
- **Inbound backpressure:** a connection leases at most one read buffer until its
  worker finishes it. OP_READ pauses while TCP retains later bytes; writes and
  other connections continue.
- **Subscriptions:** a shared lock updates forward and reverse maps together.
  Detached snapshots allow delivery without holding membership locks during I/O.
- **Outgoing writes:** the Selector resumes partially written buffers in order.
  Queues default to 16 MiB / 4,096 frames per connection. Overflow closes the
  connection with a diagnostic; it does not silently skip an individual message.
- **Cleanup:** normal Reactor termination drains queued RECEIPT/ERROR frames, with
  a 30-second deadline. Broken sockets and global shutdown force closure.
  Final-frame enqueueing seals later sends atomically, preventing a racing publisher
  from placing a MESSAGE after the terminal response. Idempotent cleanup releases
  subscriptions and username ownership even if SQL fails.
- **Exact sessions:** every login uses a UUID. Logout updates that row only while
  its logout timestamp is NULL, so delayed cleanup cannot close a newer login.
- **Client lifecycle:** a keyboard owner and a receiving thread share session
  state. `poll()` and a wakeup pipe handle server termination during partial input.
  Shutdown interrupts receiving; the owner joins the thread before closing the socket.

## Project structure

```text
client/                 C++11 client, headers, makefile, original sample reports
server/                 Maven project
  src/main/java/bgu/spl/net/
    impl/stomp/         STOMP protocol, encoder/decoder, server entry point
    impl/data/          SQL gateway and report utility
    srv/                TPC, Reactor, actor pool, connection registry
    api/                Protocol and encoding interfaces
    impl/echo,newsfeed,rci/  Retained course examples; not STOMP entry points
data/sql_server.py     TCP SQL service (creates data/stomp_server.db at runtime)
examples/               Small two-channel demonstration reports
visualizer/             Browser interface and local read-only trace service
tests/visualizer/       Retained build, transport, viewer, and integration checks
docs/                   Demo, verification notes, and historical requirements
```

The vendored `client/include/json.hpp` is nlohmann/json 3.11.2; its MIT notice is
preserved. No separate JSON installation is needed.

## Prerequisites

Verified on Ubuntu 20.04, ARM64:

| Tool | Verified version / requirement |
|---|---|
| Java JDK | OpenJDK 8u452; Maven targets Java 8 |
| Maven | 3.6.3 |
| C++ compiler | GCC/G++ 9.4.0 with C++11 and POSIX threads |
| Make | GNU Make 4.2.1 |
| Boost | Asio headers and Boost.System library, version 1.71 |
| Python | Python 3.8.10 with standard-library `sqlite3` |
| SQLite | 3.31.1 through Python; no SQLite CLI required |

On Debian/Ubuntu, the relevant package names include `build-essential` and
`libboost-system-dev`, plus a Java JDK, Maven, and Python 3. There are no pip
requirements, JDBC drivers, or web services to install. Maven needs repository
access to download its plugins on the first build. Cursor, Docker, and IDE-generated
files are not required; Docker is an optional way to obtain a Linux environment.

## Build and run

Run all components on the same Linux machine/container for the loopback defaults.
The commands use STOMP port **7777** (an explicit server argument) and SQL port
**7778** (the Python/Java default).

1. **Repository root, Terminal 1 — start SQL:**

   ```bash
   python3 data/sql_server.py 7778
   ```

   The database is always beside the Python script, regardless of the working
   directory. Starting a service does not erase existing records.

2. **`server/`, Terminal 2 — build and start Java:**

   ```bash
   mvn compile
   mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor"
   ```

   For TPC, use the same command with `-Dexec.args="7777 tpc"`. Choose one mode at a
   time on that port.

3. **`client/`, each client terminal — build and launch:**

   ```bash
   make
   ./bin/StompWCIClient
   ```

   A fresh `make` creates `bin/`. `make StompWCIClient` is an equivalent target.
   `make clean` removes this client's generated objects, dependencies, and executable.

4. **`server/`, any free terminal — print the SQL server report:**

   ```bash
   mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.data.Database
   ```

   Python must be running; the STOMP server need not be running.

Java SQL settings are optional JVM properties: `stomp.sql.host` (default
`127.0.0.1`), `stomp.sql.port` (`7778`), `stomp.sql.connectTimeoutMillis` (`2000`),
and `stomp.sql.readTimeoutMillis` (`8000`). For example, append
`-Dstomp.sql.port=7788` to a Maven launch/report command when Python uses that port.

**Stopping:** enter `logout` and wait for `Logged out.` in every client first.
Clients remain open for another login; Ctrl-D at a disconnected prompt exits the
process. For a verified history record, run the SQL report in a free shell while Java is
still running and wait until the current sessions show logout timestamps. Then
Ctrl-C the Java server, followed by Ctrl-C the Python service.
Stopping services with live clients may leave logout timestamps unrecorded.

## Supported client commands

Wait for `Login successful` before application commands, and wait for join/exit
receipts before dependent actions. Use an IP address such as `127.0.0.1` for login;
the transport uses a numeric address, not DNS hostname resolution.

| Command | Behavior |
|---|---|
| `login <ip:port> <username> <password>` | Register a new username or authenticate an existing one; one live owner per Java process. |
| `join <game_name>` | Subscribe to `/{game_name}` and confirm via a receipt. |
| `exit <game_name>` | Unsubscribe from that game; this does not exit the client. |
| `report <file>` | Parse a JSON file and publish its events in file order; must be subscribed to its team-derived channel. |
| `summary <game_name> <reporter> <file>` | Write local events and latest chronological statistics for that reporter; overwrite the output file. |
| `logout` | Request DISCONNECT, wait for its exact receipt, then release the session. |

Paths are relative to the client's working directory; report and summary paths
may contain spaces. Create the summary's parent directory first. There is no
free-text SEND command. Summary history survives channel exit, but is cleared
when the login session resets. Missing/empty history produces a diagnostic.

See [the three-client walkthrough](docs/DEMO.md) for exact commands, expected
recipients, summaries, and a restart/persistence demonstration. See
[verification notes](docs/VERIFICATION.md) for the final validation results.

## Verification

On Linux with the prerequisites installed, run from the repository root:

```bash
python3 -B tests/visualizer/build.py
python3 -B tests/visualizer/test_trace.py
python3 -B tests/visualizer/test_viewer.py
node tests/visualizer/test_model.mjs
python3 -B tests/visualizer/test_system.py
python3 -B tests/visualizer/test_system.py --writer-failure
python3 -B tests/visualizer/test_system.py --maven
```

The model check additionally requires Node.js. The build helper writes isolated
Java outputs under `verification-output/` and rebuilds the C++ client in
`client/bin/`. System tests create isolated fixture databases, not user data.
For a clean publication check, run in a temporary source copy outside your working
tree. See the [test guide](docs/VISUALIZER.md#reproducible-tests) for coverage and
the optional Chrome check. Historical SQL/concurrency results in
[VERIFICATION.md](docs/VERIFICATION.md) include temporary harnesses that are no
longer retained; they are distinguished from the runnable tests above.

## Known limitations and retained examples

- Report filenames are intentionally **not** stored in SQLite. This differs from
  the original assignment PDF; the current project uses only two database tables.
- Database outages or forced process termination can leave logout timestamps NULL.
  The report labels these as “not recorded,” rather than claiming the user is active.
  An interrupted COMMIT reply can leave committed records even when the client saw ERROR;
  Java attempts an exact-session logout without acknowledging an uncertain login.
- Credentials retain their existing plaintext storage format. The SQL endpoint is
  a trusted, loopback raw-SQL service, not a public database API.
- Active-session exclusion is local to a single Java server process.
- This implements the assignment's STOMP subset, not every optional STOMP 1.2 feature.
- Half ordering uses event markers in reception order; timestamps alone cannot
  reconstruct missing halftime information. Equal times retain arrival order.
- The unused legacy `Event(frame_body)` constructor is empty; active MESSAGE
  parsing uses `StompProtocol::parseMessageBodyToEvent`. Echo/news-feed server
  entry points remain inactive course examples, and the old `User` model is unused
  by persistent authentication. They are retained without implying feature coverage.

The [historical requirements](docs/PROJECT_REQUIREMENTS.md) remain reference
material. The original course assignment PDF is not redistributed in this
repository and is not needed to build or run the application.
