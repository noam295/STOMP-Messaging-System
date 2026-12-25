# Historical verification and cleanup record

Verified on 2026-11-16 in an isolated Ubuntu 20.04 ARM64 source-only copy.
No IDE output directories, local editor configuration, or old executables were
included in the build inputs. Verification used the uncommitted workspace;
Git HEAD and index were preserved.

## Evidence scope

This document records the November 2026 verification; its result counts are
historical evidence, not a claim that all those suites are still runnable.
The temporary component, SQL fault-injection, authentication/concurrency, load,
and sanitizer harnesses and their raw logs were removed during the documented
cleanup. In particular, the 15 SQL integration cases and 96-client load test
cannot be rerun from this repository as standalone retained scripts.

The currently retained checks are in `tests/visualizer/`, with commands and
coverage in [VISUALIZER.md](VISUALIZER.md#reproducible-tests). Those checks cover
real TPC/Reactor workflows and ordinary SQL persistence/cleanup, but do not replace
every historical race or ambiguous-COMMIT test. See the
[publication verification](PUBLISHING_VERIFICATION.md) for the latest rerun.

## Build and toolchain

- OpenJDK 8u452, Maven 3.6.3, GCC/G++ 9.4.0, GNU Make 4.2.1, Boost 1.71.
- Python 3.8.10 and its standard-library SQLite 3.31.1; no pip dependencies.
- `server/`: `mvn compile` from a fresh source-only directory: **PASS**.
- `client/`: fresh `make`, `make clean`, rebuilding with `make`, and
  `make StompWCIClient`: **PASS**, producing `bin/StompWCIClient`.
- Isolated Python `python3 -m py_compile data/sql_server.py`: **PASS**.
- The exact service/client launch and SQL-report commands in
  [README](../README.md) were executed during the demonstration.
- An existing unchecked-cast warning remains in the unused RCI course example.

## Final test results

| Area | Result |
|---|---|
| Previous component/regression suites | 16/16 passed |
| SQL authentication/session integration | 15/15 passed |
| Python SQLite foundation | 26/26 passed |
| Three real clients, direct Reactor/TPC runs | Both passed |
| Three real clients, recorded-wire Reactor/TPC runs | Both passed |
| Forced terminal-publication race, RECEIPT and ERROR | Both passed after correction |
| C++ client/report/summary ASan and UBSan exercises | Passed |
| Concurrent load | 96 clients, 320 SEND frames, 19,200 MESSAGE deliveries; passed |

Regression coverage included framing, required headers, receipts, error/terminal
state, generic routing, subscription consistency, authentication concurrency,
TPC lifecycle, client threads, reports, chronological summaries, Reactor writes,
resource bounds, global shutdown, publication/disconnect races, and connection
isolation. SQL tests covered rollback, first-registration races, Unicode/NULL
response decoding, outages, restarts, EOF/reset cleanup, delayed old cleanup,
read timeouts, and lost COMMIT replies. Final test processes were stopped.

The established two-client TPC and Reactor summaries remained byte-identical to
the earlier baseline (SHA-256
`4a5cc6028a3f180f0348bf28c2be25d95f54ccc8dfa03f8006f7e199e04e1118`).
Older test fixtures were adapted only for the renamed executable, SQL endpoint
configuration, and UUID/SQL ownership instead of the removed credential map.

## Three-client demonstration

The [walkthrough](DEMO.md) was executed with three independent C++ processes,
not mock clients. The direct runs used the documented ports 7777 and 7778;
additional transparent-proxy runs recorded exact STOMP frames.

| Publication | Receivers | Excluded |
|---|---|---|
| Alice reports two `usa_mexico` events | Alice, Bob | Charlie |
| Charlie reports two `usa_canada` events | Bob, Charlie | Alice |
| Charlie repeats Canada after Bob's exit receipt | Charlie | Alice, Bob |

Each run delivered 2 MESSAGE frames to Alice, 4 to Bob, and 4 to Charlie.
Wire runs verified 6 SEND frames, 10 MESSAGE frames, unique message IDs,
recipient-specific subscription IDs with no padding, exact bodies, sender order,
and no empty frames or duplicated NUL terminators. The repeated report remains
intentional data, rather than being removed as a duplicate.

Six summary-file comparisons per run matched independent expected output.
Bob's Canada history stayed at two events after unsubscribing; Charlie's repeated
history contained four. Both services restarted without erasing credentials.
Each run added six successful login rows across the three users, all closed after
logout; the wrong-password attempt added none. SQL reports included the expected
users and session history and printed no credentials. Only `users` and
`login_history` tables existed.

## Confirmed defect corrected during cleanup

A concurrent publisher could enqueue a MESSAGE after DISCONNECT's RECEIPT but
before registry cleanup marked the transport closing. A real wire regression
captured it; a deterministic test then paused cleanup to reproduce it reliably.

The generic `sendAndClose` operation now seals final delivery before cleanup:
blocking handlers serialize final send/close with their existing writer monitor;
Reactor handlers enqueue the final frame and set closing under the existing queue
lock. No subscription lock is held during I/O. STOMP formatting stays in the
protocol, `Connections<T>` is unchanged, and all earlier queued bytes still drain.
The same rule covers ERROR. No C++ reporting, event, summary, or SQL semantics changed.

Other executable source tokens were unchanged apart from removing an unused
Java EE import. Comments now explain actor ordering, read backpressure, queue
ownership, cleanup, authentication locks, UUID ownership, SQL transactions, and
the client's two-thread lifecycle. Hebrew comments and obsolete progress/debug
comments were removed or translated. Third-party JSON licensing was preserved. The vendor's upstream UBJSON-parser TODO
was retained verbatim; the application uses text JSON. Final whitespace-only
tidying was token-checked against the regression-tested sources and rebuilt.

The unused legacy `Event(frame_body)` constructor and inactive Echo/news-feed
entry points were retained and documented. No missing active workflow was hidden
by removing an incomplete method.

## Files created or modified

Paths below are relative to the repository root and describe this final task,
not all earlier uncommitted changes. Local `.vscode/settings.json` also changed
independently during the session; it was not edited by this cleanup and was preserved.

- `.gitignore`
- `README.md`
- `client/include/StompProtocol.h`
- `client/makefile`
- `client/src/ConnectionHandler.cpp`
- `client/src/StompClient.cpp`
- `client/src/StompProtocol.cpp`
- `client/src/event.cpp`
- `data/sql_server.py`
- `docs/DEMO.md`
- `docs/PROJECT_REQUIREMENTS.md`
- `docs/VERIFICATION.md`
- `examples/usa_canada.json`
- `examples/usa_mexico.json`
- `server/pom.xml`
- `server/src/main/java/bgu/spl/net/impl/data/Database.java`
- `server/src/main/java/bgu/spl/net/impl/echo/EchoServer.java`
- `server/src/main/java/bgu/spl/net/impl/newsfeed/NewsFeedClientMain.java`
- `server/src/main/java/bgu/spl/net/impl/newsfeed/NewsFeedServerMain.java`
- `server/src/main/java/bgu/spl/net/impl/stomp/StompMessagingProtocolImpl.java`
- `server/src/main/java/bgu/spl/net/impl/stomp/StompServer.java`
- `server/src/main/java/bgu/spl/net/srv/ActorThreadPool.java`
- `server/src/main/java/bgu/spl/net/srv/BaseServer.java`
- `server/src/main/java/bgu/spl/net/srv/BlockingConnectionHandler.java`
- `server/src/main/java/bgu/spl/net/srv/ConnectionHandler.java`
- `server/src/main/java/bgu/spl/net/srv/ConnectionsImpl.java`
- `server/src/main/java/bgu/spl/net/srv/NonBlockingConnectionHandler.java`
- `server/src/main/java/bgu/spl/net/srv/Reactor.java`
- `server/src/main/java/bgu/spl/net/srv/Server.java`

## Cleanup inventory

The following are audit identifiers, not runtime dependencies or required setup.
Only positively identified project verification resources were selected. Reports
are summarized here so the project does not depend on old temporary paths.

<!-- CLEANUP_STATUS -->
Cleanup completed after verification: 16 historical archive directories, 15 native
temporary directories, 19 container verification directories, two generated build
trees, seven task-pointer/PDF-extraction files, and twelve OS metadata files were
removed. This reclaimed approximately 4.46 GB of file contents. The final temporary
harnesses and raw logs were removed after their results were recorded here. The
empty historical verification parent directory was also removed.

The protected backup matched its original hashes after cleanup. Git HEAD and index
were byte-for-byte unchanged, and every tested application source hash still
matched. No user database, unrelated project, container, image, or volume was
deleted. No test process remained running.
<!-- /CLEANUP_STATUS -->

The removed resources were task-owned verification copies, generated build
outputs, fixture databases, extracted reference text, and temporary logs. Their
machine-specific directory and container identifiers are omitted here because
they are not runtime dependencies or reproducible test inputs.

Recovery backups, the original user database, unrelated resources, and local
editor configuration were preserved. Normal builds do not depend on IDE output.
Publication keeps IDE configuration local and ignored.

## Remaining limitations

See [README limitations](../README.md#known-limitations-and-retained-examples).
Filename tracking is intentionally excluded. Credentials remain plaintext;
logout history is best-effort during outages/forced termination; username
exclusion is per Java process. These are stated scope/security limits, not hidden
claims of full assignment or production compliance. Final verification has no
unresolved failing cases.
