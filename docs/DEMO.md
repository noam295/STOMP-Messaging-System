# Three clients, two game channels

For the optional dashboard, follow [the visualizer walkthrough](VISUALIZER.md).
It uses the same clients and JSON files, and demonstrates Bob exiting **Mexico**;
this original application walkthrough demonstrates Bob exiting **Canada**.
The visualizer guide includes tracing startup, live inspection, and replay.

Run these commands on Linux after building as described in [README](../README.md).
Use five terminals in the same machine/container. The passwords below are public
demonstration values; choose fresh usernames if those names already exist with
different passwords. Do not delete an existing database to reset the demo.

From the repository root, prepare output files' parent directory:

```bash
mkdir -p demo-output
```

## Start the services and clients

**Terminal 1 — repository root:**

```bash
python3 data/sql_server.py 7778
```

**Terminal 2 — `server/`:**

```bash
mvn compile
mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor"
```

**Terminals 3, 4, and 5 — each in `client/`:**

```bash
make
./bin/StompWCIClient
```

Enter the following commands one at a time. Wait for `Login successful` after login
and `Joined channel ...` after each join before continuing to the next stage.

| Terminal 3: alice | Terminal 4: bob | Terminal 5: charlie |
|---|---|---|
| `login 127.0.0.1:7777 alice AlicePass1` | `login 127.0.0.1:7777 bob BobPass1` | `login 127.0.0.1:7777 charlie CharliePass1` |
| `join usa_mexico` | `join usa_mexico` | `join usa_canada` |
| | `join usa_canada` | |

Bob belongs to both channels. Alice and Charlie belong to different channels.
Game names come from the JSON team names; do not type `/` or `/topic/` in `join`.

## Publish and verify isolation

After **all four join confirmations**, enter in Terminal 3:

```text
report ../examples/usa_mexico.json
```

Alice and Bob each receive two reports from `alice`, in this order:

1. `Mexico match kickoff` — “The usa versus mexico match has started.”
2. `USA scores against Mexico` — “USA takes a 1-0 lead.” and its second description line.

Charlie must receive neither. The client displays the reporter and description;
the event name appears in the generated summary.

Next, enter in Terminal 5:

```text
report ../examples/usa_canada.json
```

Bob and Charlie each receive two reports from `charlie`: the Canada kickoff and
Canada's goal. Alice must receive neither. There is no free-text message command.
The server sends MESSAGE destinations `/usa_mexico` and `/usa_canada`, with
recipient-specific subscription IDs and unchanged report bodies.

## Generate summaries

Wait for both reports to arrive before these commands.

**Terminal 3 — alice:**

```text
summary usa_mexico alice ../demo-output/alice-mexico.txt
```

**Terminal 4 — bob:**

```text
summary usa_mexico alice ../demo-output/bob-mexico.txt
summary usa_canada charlie ../demo-output/bob-canada.txt
```

**Terminal 5 — charlie:**

```text
summary usa_canada charlie ../demo-output/charlie-canada.txt
```

Each summary contains its two events at times 0 and 600 (Mexico), or 0 and 720
(Canada), with the corresponding 1-0 final score. Alice's and Bob's Mexico summaries
must match; Bob's and Charlie's Canada summaries must match. Alice's local report
is not duplicated when her server echo arrives.

## Unsubscribe and publish again

**Terminal 4 — bob:**

```text
exit usa_canada
```

Wait for `Exited channel usa_canada`, then **Terminal 5 — charlie**:

```text
report ../examples/usa_canada.json
summary usa_canada charlie ../demo-output/charlie-canada-repeated.txt
```

Charlie receives two more reports; Bob and Alice receive none. Charlie's repeated
summary contains four events, since intentional repeated reports are preserved.
Bob can regenerate his Canada summary; its contents still contain only two events:

```text
summary usa_canada charlie ../demo-output/bob-canada.txt
```

## Exit channels and log out

Wait for each exit confirmation, then log out.

**Terminal 3 — alice:**

```text
exit usa_mexico
logout
```

**Terminal 4 — bob:**

```text
exit usa_mexico
logout
```

**Terminal 5 — charlie:**

```text
exit usa_canada
logout
```

Wait for `Logged out.` in all three terminals. Keep these client processes open
at their disconnected prompts for the restart check.

## SQL report and persistence

After logout, use an additional shell in **`server/`** while Java is still running:

```bash
mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.data.Database
```

It lists `alice`, `bob`, and `charlie`, with one completed login session each
(additional earlier sessions are retained if the database was reused). It prints
UUIDs and UTC timestamps, without printing passwords or report filenames.
Wait until the three current sessions have logout timestamps before stopping Java:
the terminal receipt can arrive before the SQL cleanup finishes. Then Ctrl-C
Java in Terminal 2. Keep the report shell available for the final check.

Ctrl-C Python in **Terminal 1**. Restart it with the same command and script path:

```bash
python3 data/sql_server.py 7778
```

Restart Reactor in **Terminal 2**:

```bash
mvn exec:java -Dexec.mainClass=bgu.spl.net.impl.stomp.StompServer -Dexec.args="7777 reactor"
```

In **Terminal 3**, try a wrong password:

```text
login 127.0.0.1:7777 alice WrongPass
```

Expect `Wrong password`, followed by disconnection. After the disconnected prompt,
use the original login command in each client terminal. All three must succeed
with their original passwords. Type `logout` in each and wait for confirmation.
The failed password must add no login row; each successful reconnection adds a new
UUID history row. Run the SQL report again in the report shell while Java is still
running. Once both sessions per user show logout timestamps, stop Java.

Finally, Ctrl-D each disconnected client, then stop Java if still running, and
stop Python last. Preserve `data/stomp_server.db` if its user/history data matters.

## Repeat with TPC

The same walkthrough works with `-Dexec.args="7777 tpc"`. Stop the Reactor server
first, keep the database, and use the same credentials. Channel subscriptions and
local event history start fresh for each login; durable users and history remain.
