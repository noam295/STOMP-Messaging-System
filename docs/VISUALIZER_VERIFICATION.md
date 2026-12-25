# Visualizer implementation and verification

Verified on **2026-11-18** against the original workspace source tree, using an
Ubuntu 20.04 development container. No new container, repository clone,
source-tree copy, runtime dependency, or database service was introduced.

## Executed results

| Check | Result |
|---|---|
| Linux Maven / Java 8 compilation | PASS |
| Forced C++11 rebuild using the existing makefile | PASS |
| Java transport/concurrency/resource checks | PASS — eight assertion groups |
| Python viewer unit/HTTP/SSE checks | PASS — 10 tests |
| JavaScript reconstruction assertions | PASS |
| Actual Chrome dashboard verification | PASS — 18 checks; no runtime exceptions |
| Three real C++ clients, Reactor, tracing disabled/enabled | PASS / PASS |
| Three real C++ clients, TPC, tracing disabled/enabled | PASS / PASS |
| Complete Reactor workflow with failed trace storage | PASS; application continued normally |
| Three-client workflows through Maven exec, Reactor/TPC | PASS / PASS |
| Python compilation and JavaScript syntax | PASS |
| Existing-source and Git audit | PASS |

Each three-client workflow verified six client SEND frames and ten server MESSAGE
frames: Mexico to Alice/Bob, Canada to Bob/Charlie, then Mexico to Alice alone
after Bob's exit receipt. Actual transparent wire captures verified virtual host,
destinations, recipient subscription IDs, unique MESSAGE IDs, exact report bodies,
single NUL termination, and no extra empty frames.

Four independently generated expected summary files matched per workflow. Their
bytes also matched across tracing-disabled/enabled runs in both modes. Tests
verified persistent users, wrong-password rejection with receipt correlation,
SQL-only reports, exact session cleanup after logout/ERROR/EOF, and the unchanged
two-table SQL scope. Test databases were isolated generated fixtures; the original
user database was not used.

The Java harness prescribed read boundaries, rather than assuming TCP preserves
client write boundaries. It covered incomplete reads, multiple complete frames,
complete-plus-partial input, and final fragment completion. Its fake channel
allowed only seven bytes per write, proving that a delivery ID survives partial
writes and completion is recorded only after the final buffer byte. Actor tests
used latches to verify FIFO within an actor and overlapping work across actors.
Generic non-String broadcast and detached, read-only snapshots also passed.

Resource checks executed queue saturation, counted loss, a small configured
capture-size limit, failed output initialization, tracing-disabled behavior,
five-run retention, and preservation of unrelated files. The full Reactor demo
also passed with an intentionally unusable trace path.

Browser verification used real ongoing Reactor activity. Pausing the browser
froze presentation while the C++ demonstration continued, and resuming caught
up through disconnects. It checked the subscription diagram, Alice/Bob SEND
journey, actor waiting versus worker execution, log search/inspection/navigation,
replay seeking/stepping/play/pause/speed, and a real TPC recording with no invented
actor queues. Screenshots and test output are retained locally under ignored
`verification-output/visualizer/`.

## Issues found during verification

- A concurrent SSE test exposed an end-of-stream race: metadata could observe a
  newly appended terminal record before the event-page snapshot included it.
  The stream now catches up through the terminal sequence before ending. The
  simultaneous-consumer and reconnect tests passed afterward.
- Cursor's background compiler regenerated shared `server/target` classes using
  a newer JDK during testing, causing a Java 8 `ByteBuffer.flip` linkage error.
  The retained build helper derives an output-only Maven configuration and
  compiles the original sources into `verification-output`. The final full suite
  passed using those isolated outputs. No application source or original POM was
  changed to compensate for IDE-generated classes.
- An initial golden-summary fixture had one surplus expected newline. Its
  expectation was corrected to the existing summary format; summary code was
  unchanged. No failed attempt is counted as a passing test above.

The earlier temporary project regression harnesses had been deleted during Task 6.
This extension retains reproducible focused tests instead of claiming that those
historical scripts were rerun. Commands are in [VISUALIZER.md](VISUALIZER.md).

## Files added

- `server/src/main/java/bgu/spl/net/trace/EventTracer.java`
- `server/src/main/java/bgu/spl/net/trace/TraceContext.java`
- `server/src/main/java/bgu/spl/net/trace/TraceInputStream.java`
- `visualizer/viewer.py`
- `visualizer/trace_store.py`
- `visualizer/index.html`
- `visualizer/style.css`
- `visualizer/model.js`
- `visualizer/app.js`
- `tests/visualizer/build.py`
- `tests/visualizer/TraceHarness.java`
- `tests/visualizer/test_trace.py`
- `tests/visualizer/test_viewer.py`
- `tests/visualizer/test_system.py`
- `tests/visualizer/test_model.mjs`
- `tests/visualizer/test_browser.mjs`
- `docs/VISUALIZER.md`
- `docs/VISUALIZER_VERIFICATION.md`

## Existing files modified for this extension

- `.gitignore`
- `README.md`
- `docs/DEMO.md`
- `docs/VISUALIZER_SPEC.md`
- `server/src/main/java/bgu/spl/net/impl/stomp/StompServer.java`
- `server/src/main/java/bgu/spl/net/impl/stomp/StompEncoderDecoder.java`
- `server/src/main/java/bgu/spl/net/impl/stomp/StompMessagingProtocolImpl.java`
- `server/src/main/java/bgu/spl/net/srv/BaseServer.java`
- `server/src/main/java/bgu/spl/net/srv/Reactor.java`
- `server/src/main/java/bgu/spl/net/srv/ActorThreadPool.java`
- `server/src/main/java/bgu/spl/net/srv/BlockingConnectionHandler.java`
- `server/src/main/java/bgu/spl/net/srv/NonBlockingConnectionHandler.java`
- `server/src/main/java/bgu/spl/net/srv/ConnectionsImpl.java`

The server changes add observation calls, scoped metadata, a read-only decoder
accessor, the optional TPC underlying-input wrapper, and private Reactor outbound
metadata. Existing routing, terminal admission, buffer accounting, socket I/O,
actor ordering, authentication, and subscription semantics are preserved. Public
protocol/transport interfaces are unchanged. Existing C++/SQL source hashes match
the pre-extension manifest, as do the original Git HEAD and index. Earlier
uncommitted work remains in place. The protected recovery backup was untouched.

All test-owned Java, SQL, C++, Python viewer, and Chrome processes were stopped.
Generated evidence was retained locally; no destructive project cleanup or Git
mutation was performed during that verification. A developer can use any Linux
environment satisfying the documented prerequisites for a new run. See the
[publication verification](PUBLISHING_VERIFICATION.md) for the latest results.

## Deliberate limits

This is the approved small-demo implementation. It loads one selected run into
memory, uses full recipient lists, and assumes one tracing Java server per trace
directory. It uses no file locks, sparse indexes, tracing database, or production
connection management. No terminal record means unknown lifecycle status.

There is no complete byte provenance across contributing reads, proof of client
processing, or CPU-time measurement. Missing trace stages remain unknown. Tracing
has a small timing cost; identical concurrent interleavings are not promised.
These limits are documented in the dashboard and guide rather than represented
by simulated success. No functional deliverable from the approved scope remains
intentionally unimplemented.
