# Publication verification

Verified on **2026-12-25** using a fresh source-only temporary copy outside the
working tree. Builds and runtime artifacts stayed in that copy. No user database,
existing trace recording, IDE output, or old executable was used as a test input.

## Environment

- Linux ARM64, Ubuntu 20.04 environment.
- OpenJDK/Javac 8u452, Maven 3.6.3, GCC/G++ 9.4.0, Boost 1.71.
- Python 3.8.10 with standard-library SQLite.
- JavaScript model and syntax checks used Node.js 24.14.0 on macOS against the
  same temporary source snapshot; Node was not installed in the Linux environment.

The existing development environment was reused. No container or dependency was
created or installed for this verification.

## Commands and results

Commands ran from the temporary copy's root unless otherwise stated.

| Command | Result |
|---|---|
| `python3 -B tests/visualizer/build.py` | PASS: full Maven Java compilation, all four C++ client units and Boost linking, Java harness compilation |
| `python3 -B tests/visualizer/test_trace.py` | PASS: eight assertion groups |
| `python3 -B tests/visualizer/test_viewer.py` | PASS: all 10 tests, including HTTP, simultaneous SSE consumers, and resume |
| `node tests/visualizer/test_model.mjs` (macOS) | PASS: reconstruction assertions |
| `python3 -B tests/visualizer/test_system.py` | PASS: Reactor/TPC with tracing disabled/enabled; summaries identical across tracing modes |
| `python3 -B tests/visualizer/test_system.py --writer-failure` | PASS: full Reactor workflow with unavailable trace storage |
| `python3 -B tests/visualizer/test_system.py --maven` | PASS: Reactor and TPC through Maven exec |
| `node --check visualizer/app.js` and `node --check visualizer/model.js` (macOS) | PASS |
| In-memory Python AST parsing (macOS) | PASS: all seven Python source/test files |

The build helper compiles the original sources through a derived verification
POM, writes Java outputs under `verification-output/`, and performs a forced C++
rebuild in `client/bin/`. All source hashes in the Linux input manifest matched
after the tests.

## What these tests establish

- Each of the seven system workflows used three real C++ clients, checked six
  SEND frames and ten MESSAGE deliveries, and compared four golden summaries.
- Both transports exercised CONNECT, SUBSCRIBE, SEND, UNSUBSCRIBE, DISCONNECT,
  required headers, fatal errors, receipt correlation, and single NUL framing.
- SQL assertions checked saved credentials, wrong-password rejection, distinct
  login history, logout/ERROR/EOF cleanup, SQL reports, and the two-table schema.
  Every workflow used its own generated SQLite fixture database.
- The retained Java harness checked fragmented/coalesced input, seven-byte
  partial writes with exact final bytes, actor FIFO and cross-actor overlap,
  generic routing, detached snapshots, and TPC input observation.
- Trace checks covered saturation and counted loss, file-size limits, writer
  failure, disabled tracing, retention, and preservation of unrelated files.
- Viewer tests covered parsing, pagination, Unicode, path traversal/symlink
  rejection, partial records, lifecycle uncertainty, and HTTP/SSE behavior.

## Historical evidence and checks not rerun

The optional Chrome end-to-end browser test was not rerun in this publication
check. Its retained script requires a macOS Chrome installation and a live Linux
demonstration sharing the same fixture directory. Its previous results remain
documented in [VISUALIZER_VERIFICATION.md](VISUALIZER_VERIFICATION.md).

The deleted historical SQL fault-injection, authentication/cleanup race, load,
and sanitizer harnesses were not reconstructed or counted as current passing
tests. Their earlier findings remain in [VERIFICATION.md](VERIFICATION.md).
The retained suites do not exhaust all concurrency schedules or replace those
specific ambiguous-COMMIT and high-load experiments.

## Publication cleanup

Application source changes made for publication were limited to LF line endings
and trailing-whitespace cleanup; application behavior was preserved against the
pre-publication backup. `.gitattributes` records the LF policy. The test system
script's introductory documentation was generalized to Linux.

The README now highlights the optional Architecture Visualizer and its verified
startup commands. Documentation distinguishes retained tests from historical
evidence. IDE metadata remains local; databases, trace recordings, verification
artifacts, caches, and the optional course PDF are excluded from publication.
