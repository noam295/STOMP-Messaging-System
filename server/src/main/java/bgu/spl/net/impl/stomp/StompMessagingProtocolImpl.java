package bgu.spl.net.impl.stomp;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;
import bgu.spl.net.api.StompMessagingProtocol;
import bgu.spl.net.impl.data.Database;
import bgu.spl.net.impl.data.LoginStatus;
import bgu.spl.net.srv.Connections;
import bgu.spl.net.srv.ConnectionsImpl;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class StompMessagingProtocolImpl implements StompMessagingProtocol<String> {

    // Workers terminate protocol processing; handlers/Selector also observe this flag.
    private volatile boolean shouldTerminate = false;
    // ERROR, DISCONNECT and transport callbacks can converge on cleanup; execute it once.
    private final AtomicBoolean cleanupStarted = new AtomicBoolean(false);
    private int connectionId;
    private ConnectionsImpl<String> connections;
    private static final AtomicInteger messageIdCounter = new AtomicInteger(0);

    // Client specific state
    private boolean isLoggedIn = false;
    private String currentUser = null;
    // Generated before authentication; never reused even if a transport ID is recycled.
    private String currentSessionId = null;

    // Username -> owning session UUID, including pending database authentication.
    // Credentials exist only in SQLite. UUID ownership also protects delayed cleanup.
    private static final ConcurrentHashMap<String, String> activeUsers = new ConcurrentHashMap<>();
    // Coordinates short ownership/state updates, never SQL or socket I/O.
    private static final Object authenticationLock = new Object();

    /**
     * Initializes the protocol with the client's connection ID and the connections object.
     * ASSUMPTION: The passed 'connections' object is an instance of ConnectionsImpl.
     */
    @Override
    public void start(int connectionId, Connections<String> connections) {
        this.connectionId = connectionId;
        this.connections = (ConnectionsImpl<String>) connections; // Downcast to access extended methods
    }

    /**
     * Processes a STOMP message received from the client.
     * LOGIC: Parses the raw string into a Frame object and routes it to the appropriate handler.
     */
    @Override
    public void process(String message) {
        if (shouldTerminate) {
            return;
        }

        Frame frame = new Frame();

        boolean parsed = parseMessage(message, frame);
        TraceContext command = EventTracer.current().command(connectionId, currentUser, frame.headers.get("destination"));
        try (EventTracer.Scope ignored = EventTracer.scope(command)) {
            String commandType = java.util.Arrays.asList("CONNECT", "SEND", "SUBSCRIBE", "UNSUBSCRIBE", "DISCONNECT").contains(frame.command)
                    ? frame.command : "UNKNOWN";
            EventTracer.event("stomp.command_decoded", "StompMessagingProtocolImpl", command,
                    "command", commandType, "validStructure", parsed);
            if (!parsed) {
                sendError(frame, "Malformed Frame", "Could not parse message");
                return;
            }

            switch (frame.command) {
                case "CONNECT":
                    handleConnect(frame);
                    break;
                case "SUBSCRIBE":
                    handleSubscribe(frame);
                    break;
                case "UNSUBSCRIBE":
                    handleUnsubscribe(frame);
                    break;
                case "SEND":
                    handleSend(frame);
                    break;
                case "DISCONNECT":
                    handleDisconnect(frame);
                    break;
                default:
                    sendError(frame, "Unknown Command", "The command " + frame.command + " is not supported");
            }
        }
    }

    /**
     * Checks if the protocol should terminate the connection.
     * @return true if the connection should be closed.
     */
    @Override
    public boolean shouldTerminate() {
        return shouldTerminate;
    }

    @Override
    public void connectionClosed() {
        performLogout();
    }



    // --- Command Handlers ---

/**
     * Handles the CONNECT frame.
     * Reserves the username, commits SQL authentication/history, then activates it.
     * SQL work runs outside the authentication lock on the connection's worker.
     */
    private void handleConnect(Frame frame) {
        if (isLoggedIn) {
            sendError(frame, "User already logged in", "The client is already logged in, log out before trying again");
            return;
        }

        String version = frame.headers.get("accept-version");
        String login = frame.headers.get("login");
        String passcode = frame.headers.get("passcode");
        String host = frame.headers.get("host");

        // Validate Headers
        if (version == null || version.isEmpty() || login == null || login.isEmpty()
                || passcode == null || host == null || host.isEmpty()) {
            sendError(frame, "Malformed Frame", "Missing required headers for CONNECT");
            return;
        }

        if (!java.util.Arrays.asList(version.split(",")).contains("1.2")) {
            sendError(frame, "Unsupported Version", "CONNECT must support STOMP version 1.2");
            return;
        }

        String sessionId = UUID.randomUUID().toString();
        boolean alreadyActive;
        synchronized (authenticationLock) {
            if (cleanupStarted.get() || shouldTerminate) return;
            alreadyActive = activeUsers.containsKey(login);
        }
        if (alreadyActive) {
            sendError(frame, "User already logged in with this name", "User " + login + " is already active");
            return;
        }

        // Reject known wrong passwords before claiming ownership, so they cannot
        // temporarily exclude a concurrent valid login. The transaction rechecks SQL.
        boolean credentialsMatch;
        try {
            credentialsMatch = Database.getInstance().canAuthenticate(login, passcode);
        } catch (IOException error) {
            System.err.println("[Database] Authentication failed: " + error.getMessage());
            sendError(frame, "Database unavailable", "Could not read saved credentials");
            return;
        }

        String authenticationError = null;
        synchronized (authenticationLock) {
            if (cleanupStarted.get() || shouldTerminate) return;
            if (activeUsers.containsKey(login)) {
                authenticationError = "User already logged in with this name";
            } else if (!credentialsMatch) {
                authenticationError = "Wrong password";
            } else {
                activeUsers.put(login, sessionId);
                currentUser = login;
                currentSessionId = sessionId;
            }
        }

        if (authenticationError != null) {
            sendError(frame, authenticationError, authenticationError.equals("Wrong password") ?
                    "Password does not match" : "User " + login + " is already active");
            return;
        }

        try {
            LoginStatus status = Database.getInstance().login(login, passcode, sessionId);
            if (status == LoginStatus.WRONG_PASSWORD) {
                sendError(frame, "Wrong password", "Password does not match");
                return;
            }
        } catch (IOException error) {
            boolean alreadyClosed = cleanupStarted.get();
            System.err.println("[Database] Login failed: " + error.getMessage());
            sendError(frame, "Database unavailable", "Could not persist authentication and login history");
            // An earlier cleanup may predate an indeterminate COMMIT. Retry its
            // exact UUID after the SQL attempt ends, without touching a new owner.
            if (alreadyClosed) recordLogout(sessionId);
            return;
        }

        boolean activated;
        synchronized (authenticationLock) {
            activated = !cleanupStarted.get() && !shouldTerminate && sessionId.equals(activeUsers.get(login));
            if (activated) isLoggedIn = true;
        }
        if (!activated) {
            // Cleanup may have raced a pending login. Close a late committed row too.
            recordLogout(sessionId);
            return;
        }

        EventTracer.event("auth.succeeded", "StompMessagingProtocolImpl", EventTracer.current(), "username", login);
        // Send CONNECTED frame
        String connectedFrame = "CONNECTED\n" +
                                "version:1.2\n" +
                                "\n";
        connections.send(connectionId, connectedFrame);

        handleReceipt(frame);
    }
    /**
     * Handles the SUBSCRIBE frame.
     * LOGIC: Subscribes the client to a topic via ConnectionsImpl.
     */
    private void handleSubscribe(Frame frame) {
        if (!verifyLoggedIn(frame)) return;

        String destination = frame.headers.get("destination");
        String id = frame.headers.get("id");

        if (destination == null || destination.isEmpty() || id == null || id.isEmpty()) {
            sendError(frame, "Malformed Frame", "Missing 'destination' or 'id' header");
            return;
        }

        // Execute subscription
        if (!connections.subscribe(connectionId, destination, id)) {
            sendError(frame, "Invalid Subscription", "Subscription ID or destination is already in use, or connection is closed");
            return;
        }

        handleReceipt(frame);
    }

    /**
     * Handles the UNSUBSCRIBE frame.
     * LOGIC: Unsubscribes the client based on subscription-id.
     */
    private void handleUnsubscribe(Frame frame) {
        if (!verifyLoggedIn(frame)) return;

        String id = frame.headers.get("id");

        if (id == null || id.isEmpty()) {
            sendError(frame, "Malformed Frame", "Missing 'id' header");
            return;
        }

        // Execute unsubscription
        if (!connections.unsubscribe(connectionId, id)) {
            sendError(frame, "Invalid Subscription", "No active subscription with id " + id);
            return;
        }

        handleReceipt(frame);
    }

    /**
     * Handles the SEND frame.
     * LOGIC: Verifies subscription to the topic and then broadcasts the message.
     */
    private void handleSend(Frame frame) {
        if (!verifyLoggedIn(frame)) return;

        String destination = frame.headers.get("destination");

        if (destination == null || destination.isEmpty()) {
            sendError(frame, "Malformed Frame", "Missing 'destination' header");
            return;
        }

        // Only members may publish; destinations are routed without normalization.
        if (!connections.isSubscribed(destination, connectionId)) {
            sendError(frame, "Not Subscribed", "You must be subscribed to " + destination + " to send messages");
            return;
        }
        // Each delivered MESSAGE has its recipient's exact subscription ID and a unique ID.
        Map<Integer, String> recipients = connections.getSubscribers(destination);
        if (EventTracer.enabled()) {
            java.util.List<Map<String, Object>> selected = new java.util.ArrayList<>();
            recipients.forEach((recipient, subscription) -> {
                Map<String, Object> entry = new java.util.LinkedHashMap<>();
                entry.put("connectionId", recipient);
                entry.put("subscriptionId", subscription);
                selected.add(entry);
            });
            EventTracer.event("message.routed", "StompMessagingProtocolImpl", EventTracer.current(), "recipients", selected);
        }
        recipients.forEach((recipientId, subscriptionId) -> {
            String messageId = String.valueOf(messageIdCounter.incrementAndGet());
            String msgToSend = "MESSAGE\n" +
                               "destination:" + destination + "\n" +
                               "message-id:" + messageId + "\n" +
                               "subscription:" + subscriptionId + "\n" +
                               "\n" +
                               frame.body;
            connections.send(recipientId, msgToSend);
        });

        handleReceipt(frame);
    }

    /**
     * Handles the DISCONNECT frame.
     * LOGIC: Sends a RECEIPT (Mandatory), closes resources, and cleans up user state.
     */
    private void handleDisconnect(Frame frame) {
        if (!verifyLoggedIn(frame)) return;

        String receiptId = frame.headers.get("receipt");

        if (receiptId == null || receiptId.isEmpty()) {
            sendError(frame, "Malformed Frame", "Missing 'receipt' header for DISCONNECT");
            return;
        }

        shouldTerminate = true;
        // Seal transport admission with the final receipt, before registry cleanup.
        connections.sendAndClose(connectionId, "RECEIPT\nreceipt-id:" + receiptId + "\n\n");

        // Perform cleanup
        performLogout();
    }

    // --- Helpers ---

    /**
     * Helper to verify if the user is logged in before processing commands.
     * If not, sends an ERROR and returns false.
     */
    private boolean verifyLoggedIn(Frame frame) {
        if (!isLoggedIn) {
            sendError(frame, "Not Logged In", "You must log in first");
            return false;
        }
        return true;
    }

    /**
     * Checks for a 'receipt' header and sends a RECEIPT frame if present.
     * Called only after an operation succeeds; failed frames receive ERROR instead.
     */
    private void handleReceipt(Frame frame) {
        String receiptId = frame.headers.get("receipt");
        if (receiptId != null) {
            String receiptFrame = "RECEIPT\n" +
                                  "receipt-id:" + receiptId + "\n" +
                                  "\n";
            connections.send(connectionId, receiptFrame);
        }
    }

    /**
     * Sends an ERROR frame and initiates termination.
     */
    private void sendError(Frame frame, String message, String description) {
        shouldTerminate = true;
        EventTracer.event("stomp.error", "StompMessagingProtocolImpl", EventTracer.current(), "reason", message);
        String receiptId = frame.headers.get("receipt");
        String errorFrame = "ERROR\n" +
                            "message:" + message + "\n" +
                            (receiptId == null ? "" : "receipt-id:" + receiptId + "\n") +
                            "\n" +
                            description + "\n";
        connections.sendAndClose(connectionId, errorFrame);

        // Errors are fatal in STOMP assignment implementation
        performLogout();
    }

    /**
     * Cleans up user state from the global map and connections.
     */
    private void performLogout() {
        if (!cleanupStarted.compareAndSet(false, true)) return;
        shouldTerminate = true;
        String sessionId;
        synchronized (authenticationLock) {
            sessionId = currentSessionId;
            if (currentUser != null) {
                activeUsers.remove(currentUser, sessionId);
            }
            isLoggedIn = false;
            currentUser = null;
            currentSessionId = null;
        }
        // Release runtime resources before any potentially failing/blocking SQL.
        try {
            connections.disconnect(connectionId);
        } finally {
            if (sessionId != null) recordLogout(sessionId);
        }
    }

    private void recordLogout(String sessionId) {
        try {
            Database.getInstance().logout(sessionId);
        } catch (IOException error) {
            // The runtime session is already released. An outage must not retain it.
            System.err.println("[Database] Logout not recorded for session " + sessionId + ": " + error.getMessage());
        }
    }

    /**
     * Parses the raw message string into a structured Frame object.
     * The transport has already removed the terminal NUL.
     */
    private boolean parseMessage(String message, Frame frame) {
        if (message == null || message.isEmpty()) return false;

        int position = 0;
        // EOLs between frames belong to neither the next command nor its body.
        while (position < message.length()) {
            if (message.charAt(position) == '\n') position++;
            else if (message.startsWith("\r\n", position)) position += 2;
            else break;
        }

        int end = message.indexOf('\n', position);
        if (end == -1) return false;
        frame.command = message.substring(position, end);
        if (frame.command.endsWith("\r")) {
            frame.command = frame.command.substring(0, frame.command.length() - 1);
        }
        boolean validCommand = !frame.command.isEmpty() && frame.command.indexOf('\r') == -1;
        position = end + 1;

        boolean validHeaders = true;
        while ((end = message.indexOf('\n', position)) != -1) {
            String line = message.substring(position, end);
            position = end + 1;
            if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
            if (line.isEmpty()) {
                frame.body = message.substring(end + 1);
                return validCommand && validHeaders && (frame.command.equals("SEND") || frame.body.isEmpty());
            }
            int splitIdx = line.indexOf(':');
            if (line.indexOf('\r') != -1 || splitIdx <= 0) {
                // Reject the frame, but retain readable headers for ERROR receipt correlation.
                validHeaders = false;
                continue;
            }
            // Keep values verbatim; a repeated header uses its first value.
            frame.headers.putIfAbsent(line.substring(0, splitIdx), line.substring(splitIdx + 1));
        }
        return false; // Missing the required blank header/body separator.
    }

    // --- Private Inner Class ---
    /**
     * Represents a parsed STOMP frame.
     */
    private static class Frame {
        String command;
        Map<String, String> headers = new HashMap<>();
        String body;
    }
}
