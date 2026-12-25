> Historical assignment reference. The current portfolio scope is documented in
> [README.md](../README.md). Filename tracking is intentionally excluded. The
> original collaboration instructions below describe the earlier review stage.

# STOMP Assignment 3 — Full Requirements Context & Working Instructions

I am providing the official requirements for my Systems Programming assignment, **"Assignment 3: World Cup 2026 Informer."**

You are currently reviewing my existing project. This message provides the complete assignment context that should guide your analysis and all future work.

**Our ultimate goal is full compliance with the assignment specification. However, we will work incrementally, one component at a time, under my direction.**

## 1. Rules for Our Collaboration

Please follow these rules throughout this project:

1. **Do not modify, create, delete, or refactor any files yet.**
2. Complete your current code review and incorporate these requirements into your assessment.
3. Do not start implementing missing features automatically.
4. We will divide the project into separate work areas: STOMP protocol, Java Server, C++ Client, SQLite integration, and integration testing.
5. I will explicitly choose which area and which specific function or issue we work on next.
6. Before making any changes, explain the current implementation, the requirement, the problem, and the proposed approach.
7. Respect the assignment's academic honesty requirements: all submitted code must be written and understood by the submitters. Help me analyze, understand, test, and correct my work within the course's permitted assistance rules.
8. Do not introduce unnecessary abstractions or redesign working components without justification.
9. Prioritize the official assignment requirements over generic assumptions about how a production STOMP application should behave.
10. Distinguish confirmed issues from suspected issues and unverified requirements.

If the original assignment PDF is available in the workspace, treat it as the authoritative specification. If it is not available, use the requirements summarized below and explicitly identify anything that requires checking against the original PDF.

---

## 2. Overall Project Requirements

The application implements a community-driven World Cup 2026 reporting system.

Users subscribe to game channels and exchange structured game event reports.

The project consists of:

- **Java Server:** STOMP messaging infrastructure with both Thread-Per-Client (TPC) and Reactor concurrency models.
- **C++ Client:** A multithreaded terminal application communicating through STOMP.
- **Python + SQLite:** A separate SQL service used by the Java server for persistent data and reporting.

The communication protocol must conform to the assignment's STOMP 1.2 requirements.

The Java server must use Maven, while the C++ client must use a makefile.

Both implementations must work in the Linux environment used by the course.

---

## 3. STOMP Protocol Requirements

The complete communication format must be supported:

- A command line.
- Zero or more headers using `key:value`.
- An empty line separating headers from the body.
- An optional message body.
- A terminating null character (`\0`).
- Header ordering must not affect interpretation.

**Client frames:**

- `CONNECT`
- `SEND`
- `SUBSCRIBE`
- `UNSUBSCRIBE`
- `DISCONNECT`

**Server frames:**

- `CONNECTED`
- `MESSAGE`
- `RECEIPT`
- `ERROR`

Important protocol behavior:

**CONNECT / CONNECTED**
- Use STOMP version 1.2.
- CONNECT includes `accept-version`, `host`, `login`, and `passcode`.
- The default virtual host is `stomp.cs.bgu.ac.il`.
- A successful response is CONNECTED with the single `version:1.2` header.

**SUBSCRIBE**
- Requires destination and a client-generated subscription ID.
- Each subscription ID must be unique within the client's subscriptions.
- The ID must be used in subsequent MESSAGE frames for that subscriber.

**UNSUBSCRIBE**
- Uses the existing subscription ID to remove the subscription.

**SEND / MESSAGE**
- SEND distributes a message to subscribers of the destination.
- The sender must already be subscribed to the destination. Otherwise, the server must return ERROR and close the connection.
- MESSAGE must include destination, subscription, and a server-unique message ID.
- Preserve the message body while forwarding.

**RECEIPT**
- A client frame may request a receipt using a `receipt` header.
- A successfully processed frame requesting a receipt must receive a matching RECEIPT frame with `receipt-id`.
- In particular, subscription, unsubscription, and disconnection operations require receipts in the client workflows.

**ERROR**
- Return appropriate errors when required.
- An ERROR frame must be followed by closing the connection.
- Include meaningful diagnostic information and relevant receipt identification where applicable.

**DISCONNECT**
- The client sends DISCONNECT with a unique receipt ID.
- The client waits for the matching RECEIPT before closing the socket.
- The server must clean up the disconnected client's subscriptions and active-session state.

Evaluate the exact required behavior rather than assuming all STOMP 1.2 optional features must be implemented.

---

## 4. Java Server Requirements

The server must support both:

### A. Thread-Per-Client (TPC)

One thread handles each connected client.

Review:
- Connection acceptance and registration.
- Thread lifecycle.
- Message framing and decoding.
- Protocol initialization.
- Concurrent connection management.
- Sending messages.
- Disconnection and resource cleanup.

### B. Reactor

The server must also support the nonblocking Reactor pattern provided by the assignment's template.

Review:
- Selector/event-loop architecture.
- Nonblocking reads and writes.
- Worker-thread execution.
- Connection handler registration.
- Thread safety.
- Correct protocol initialization before the first message is processed.
- Proper termination and cleanup.

The two server architectures must reuse the same STOMP protocol implementation where appropriate.

### C. Connections Interface

Implement `Connections<T>` generically, without coupling it to STOMP-specific message types.

Required operations:

- `boolean send(int connectionId, T msg)`
- `void send(String channel, T msg)`
- `void disconnect(int connectionId)`

The implementation must support mapping active connection IDs to connection handlers, routing messages to subscribed clients, and cleaning up disconnected clients.

### D. ConnectionHandler Interface

The handlers must support:

- `void send(T msg)`

Both TPC and Reactor connection handlers must correctly integrate with the Connections implementation.

### E. StompMessagingProtocol

Required methods:

- `void start(int connectionId, Connections<String> connections)`
- `void process(String message)`
- `boolean shouldTerminate()`

Check the full implementation of all STOMP commands and their required responses.

Protocol logic and server networking infrastructure must remain appropriately separated.

### F. Authentication and User Management

The server must support:

- New user registration on first successful login.
- Saving the username and password for future authentication.
- Successful login for existing users with correct credentials.
- Rejection of incorrect passwords.
- Rejection of login attempts for users already logged in.
- Correct active-session handling after disconnection.
- Multiple simultaneous clients with independent subscriptions.

The server must behave consistently under both concurrency models.

### G. Message Routing

Ensure:

- Topics can have multiple subscribers.
- Messages reach all appropriate subscribers.
- Each subscriber receives its correct subscription ID.
- Message IDs are unique on the server.
- Disconnected and unsubscribed clients do not continue receiving channel messages.
- Shared data structures are safe under concurrency.

The server is responsible for routing STOMP messages, not for interpreting or accumulating football game statistics.

---

## 5. C++ Client Requirements

The client must be a terminal application using two threads:

1. One thread reading keyboard input.
2. One thread continuously reading incoming socket messages.

The client must remain able to receive server messages while the user is waiting to enter a command.

The required commands are:

### A. `login {host:port} {username} {password}`

- Establish a TCP connection.
- Send CONNECT.
- Process CONNECTED or ERROR.
- Register new users through the server's login behavior.
- Handle existing accounts, incorrect passwords, and users already logged in.
- Reject a second login attempt while the client is already logged in.
- Print the required output messages, including:
  - `Could not connect to server`
  - `Login successful`
  - `User already logged in`
  - `Wrong password`
  - `The client is already logged in, log out before trying again`

### B. `join {game_name}`

- Subscribe to the corresponding game topic.
- Generate and store a unique subscription ID.
- Send SUBSCRIBE with a receipt header.
- Wait for the matching RECEIPT.
- Print `Joined channel {game_name}`.
- Begin collecting incoming game event reports for that channel.

### C. `exit {game_name}`

- Find the existing subscription ID.
- Send UNSUBSCRIBE with a receipt header.
- Process the matching RECEIPT.
- Print `Exited channel {game_name}`.
- Stop collecting reports from that channel.

### D. `report {file}`

- Read the supplied JSON event file.
- Use the provided `parseEventsFile(...)` function from `event.h` and `event.cpp`.
- Extract both team names and the game events.
- Derive the game name from the team names.
- Save every reported event locally under the currently logged-in user.
- Send one SEND frame per event to the appropriate game channel.
- Format the SEND body according to the assignment's structured event-report format.
- Include the reporter's username and all required event information.

The body must represent:

- Reporter username.
- Team A.
- Team B.
- Event name.
- Event time.
- General game updates.
- Team A updates.
- Team B updates.
- Event description.

Respect the assignment's formatting examples rather than inventing an incompatible encoding.

### E. `summary {game_name} {user} {file}`

Generate a local summary file for one game and one specific reporter.

The summary must contain:

- Team A vs. Team B.
- General game statistics.
- Team A statistics.
- Team B statistics.
- Event reports with timestamps, event names, and descriptions.

Additional requirements:

- Events must be ordered chronologically according to the assignment's halftime rules.
- Statistics must be ordered lexicographically by name.
- Statistics represent the latest reported values, not necessarily arithmetic additions.
- A missing output file must be created.
- An existing output file must be overwritten.
- Reports from different users must be stored separately.
- Summaries of the current user must include that user's locally submitted events.

### F. `logout`

- Send DISCONNECT with a receipt header.
- Wait for RECEIPT.
- Close the socket.
- Remove active subscriptions.
- Update the client's login state.
- Return to accepting keyboard commands, including a future login.

Commands other than login must only be processed when logged in.

---

## 6. Game Event Parsing and State Management

The client must support the provided game event structure.

Each event contains:

- Event name.
- Description.
- Time in seconds.
- General game updates.
- Team A updates.
- Team B updates.

Important details:

**Per-user storage**

Store events separately by game and reporter. Reports from different users must never be accidentally merged when producing a user-specific summary.

**Statistics**

Most statistics are strings whose latest reported value replaces the previous value. Do not automatically sum numeric-looking values.

**Ordering and halftime**

Do not assume sorting only by the numeric time field is always sufficient.

First-half stoppage time may exceed 2700 seconds, while a second-half event may start at 2700 seconds.

The specification discusses tracking whether halftime has occurred. Your analysis must check whether the implementation handles this correctly.

**Input parsing**

Use the provided parser and Event structure where possible, rather than needlessly reimplementing JSON parsing.

**Assumption from the assignment**

All interested clients join a game channel before reporting begins. Mid-game history replay is not required unless the specification explicitly says otherwise.

---

## 7. SQLite and Python SQL Server Requirements

This is a mandatory part of the assignment, not an optional extension.

The Java server must communicate with the provided Python SQL server, which uses SQLite.

### A. Python SQL Service

The provided Python server must be extended to:

- Initialize an SQLite database connection.
- Receive SQL commands/queries from the Java server.
- Execute the required SQL operations.
- Return operation results to the caller.

The response format can be designed appropriately.

### B. Java-to-Python Communication

Implement the required server-side communication with the SQL service.

Prefer a clean, centralized function for sending SQL requests and reading results.

Check error handling and consistency between the Java server and database.

### C. Database Design

Use a relational schema with appropriate keys and constraints.

At minimum, support:

**Users**
- Register every new user.
- Store the information needed for authentication.

**Login history**
- Insert a record for each successful login.
- Store username and login timestamp.

**Logout history**
- Update the corresponding login record with its logout timestamp.
- Ensure that the correct active login record is updated.

**File uploads**
- Store every filename submitted using the `report` command.
- Associate each filename with the reporting username.
- Optionally track upload time and game channel.

### D. SQL-Based Report Function

Implement a server-side Report function that uses SQL queries to print:

- All registered users.
- Each user's login history, including login and logout timestamps.
- Each user's uploaded filenames.

The report must be based on SQL query results, not reconstructed by scanning Java in-memory data structures.

### E. Persistence and Consistency

The assignment specifies migrating server state toward SQLite in its final stage.

Analyze which state should be persisted and which information must remain transient for managing live sockets, handlers, and subscriptions.

Check whether registration, login, logout, and file reporting are correctly reflected in the database.

**Important specification gap to investigate:**

The assignment requires the server to log the filenames used by the client's `report {file}` command, but the example STOMP event frames do not explicitly contain the original filename.

Identify how the existing project handles this, if at all. If it is unresolved, explain the ambiguity and propose specification-compatible alternatives for later discussion. Do not silently invent a new protocol extension or modify the frame format without my approval.

---

## 8. Build, Execution, and Submission Requirements

### Java Server

- Use Maven.
- Compile from the `server` directory using `mvn compile`.
- Main class: `bgu.spl.net.impl.stomp.StompServer`.
- Support both launch arguments:
  - `<port> tpc`
  - `<port> reactor`

### C++ Client

- Use the required makefile.
- Maintain the expected `src/`, `include/`, and `bin/` structure.
- Produce the executable `bin/StompWCIClient`.

### Compatibility

- Java and C++ must communicate correctly using the same STOMP frame format.
- Both TPC and Reactor modes must work with the C++ client.
- Both applications must compile and operate in the course's Linux environment.
- The final ZIP must include the required client and server directories and build files.

Do not modify or package anything yet.

---

## 9. How We Will Organize the Remaining Work

We will use the following work areas:

1. **STOMP Protocol:** frame parsing, construction, validation, and server responses.
2. **Java Server — TPC:** connections, handlers, authentication, subscriptions, and message routing.
3. **Java Server — Reactor:** nonblocking networking, concurrent behavior, and integration.
4. **C++ Client:** user commands, threads, networking, subscriptions, and receipts.
5. **Game Events:** report parsing, event storage, halftime ordering, statistics, and summaries.
6. **SQL Integration:** Python service, SQLite schema, persistence, and SQL-based reports.
7. **Integration Testing:** end-to-end scenarios involving multiple clients and both server implementations.

These are organizational categories, not authorization to begin implementation.

I may choose any category depending on what we identify as missing.

## 10. Your Next Response

Finish your current initial project review.

Then update your findings against the requirements above and provide:

**A. Architecture overview**

Explain the current components and their relationships.

**B. Requirements compliance matrix**

For every major requirement, state:

- Requirement.
- Relevant file/class/function.
- Status: Implemented / Partially Implemented / Missing / Cannot Verify.
- Supporting code evidence.
- What remains to be completed.
- Priority.

**C. Incomplete function inventory**

List unfinished, empty, suspicious, or inconsistent functions with precise file paths and line references.

**D. Recommended working order**

Group missing work according to our seven categories, taking dependencies into account.

**E. Specification ambiguities**

Identify unclear requirements or missing information that must be resolved before implementation.

Do not mistake an untested implementation for a verified working implementation.

Do not classify a feature as complete simply because a method exists.

**FINAL INSTRUCTION:**

After completing this analysis, STOP.

Do not fix any code, generate implementation files, install dependencies, run modifying commands, or begin another phase.

Wait until I explicitly select a specific component, function, or issue.

For each future task, first help me understand the requirement and the existing implementation, then discuss a focused solution consistent with the course's academic integrity rules.

**The goal is complete and correct assignment coverage, achieved incrementally and under my control.**