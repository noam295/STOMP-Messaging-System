package bgu.spl.net.trace;

/** Immutable observation metadata; never contains a frame, body, password or SQL. */
public final class TraceContext {
    public static final TraceContext EMPTY = new TraceContext(0, null, null, null, null, null, null, 0);
    public final int connectionId, sourceConnectionId;
    public final String readTaskId, taskId, commandId, deliveryId, username, channel;

    private TraceContext(int connectionId, String read, String task, String command,
                         String delivery, String username, String channel, int source) {
        this.connectionId = connectionId;
        this.readTaskId = read;
        this.taskId = task;
        this.commandId = command;
        this.deliveryId = delivery;
        this.username = username;
        this.channel = channel;
        this.sourceConnectionId = source;
    }

    public static TraceContext connection(int id) {
        return EventTracer.enabled() ? new TraceContext(id, null, null, null, null, null, null, 0) : EMPTY;
    }

    public TraceContext read() {
        return EventTracer.enabled() ? new TraceContext(connectionId, EventTracer.id("read"),
                null, null, null, username, channel, 0) : EMPTY;
    }

    public TraceContext task() {
        return EventTracer.enabled() ? new TraceContext(connectionId, readTaskId, EventTracer.id("task"),
                commandId, null, username, channel, 0) : EMPTY;
    }

    public TraceContext command(int id, String user, String destination) {
        return EventTracer.enabled() ? new TraceContext(id, readTaskId, taskId, EventTracer.id("command"),
                null, user, destination, 0) : EMPTY;
    }

    public TraceContext recipient(int id) {
        return EventTracer.enabled() ? new TraceContext(id, readTaskId, taskId, commandId,
                EventTracer.id("delivery"), null, channel, connectionId) : EMPTY;
    }
}
