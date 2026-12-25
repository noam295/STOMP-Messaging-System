package bgu.spl.net.trace;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/** Optional observer. Application threads only capture metadata and offer to a bounded queue. */
public final class EventTracer {
    private static volatile EventTracer instance;
    private static final ThreadLocal<TraceContext> CONTEXT = new ThreadLocal<>();
    private static final Scope NO_SCOPE = new Scope(null, false);
    private static final AtomicLong IDS = new AtomicLong();
    private final String runId = "stomp-trace-" + UUID.randomUUID();
    private final String mode;
    private final int capacity;
    private final long origin = System.nanoTime();
    private final ArrayBlockingQueue<Map<String, Object>> queue;
    private final AtomicLong dropped = new AtomicLong();
    private final Path directory;
    private final long maxBytes;
    private volatile boolean accepting = true, stopping;
    private volatile String stopReason = "shutdown";
    private Thread writer;

    private EventTracer(String mode) {
        this.mode = mode;
        directory = Paths.get(System.getProperty("stomp.trace.dir", "trace-runs")).toAbsolutePath();
        capacity = (int) positive("stomp.trace.capacity", 4096);
        queue = new ArrayBlockingQueue<>(capacity);
        maxBytes = positive("stomp.trace.maxBytes", 50L << 20);
        if (maxBytes < 2048) throw new IllegalArgumentException("trace maxBytes must be at least 2048");
    }

    private static long positive(String key, long fallback) {
        long value = Long.parseLong(System.getProperty(key, Long.toString(fallback)));
        if (value <= 0 || value > Integer.MAX_VALUE) throw new IllegalArgumentException(key);
        return value;
    }

    public static void start(String mode) {
        if (!Boolean.getBoolean("stomp.trace.enabled") || instance != null) return;
        try {
            EventTracer tracer = new EventTracer(mode);
            instance = tracer;
            tracer.writer = new Thread(tracer::write, "stomp-trace-writer");
            tracer.writer.setDaemon(true);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> stop("jvm_shutdown"), "stomp-trace-shutdown"));
            tracer.writer.start();
        } catch (RuntimeException failure) {
            instance = null;
            // Startup diagnostics also run off the application thread.
            Thread diagnostic = new Thread(() -> System.err.println("[Trace] Disabled: initialization failed"));
            diagnostic.setDaemon(true);
            diagnostic.start();
        }
    }

    public static boolean enabled() {
        EventTracer tracer = instance;
        return tracer != null && tracer.accepting;
    }

    public static String id(String prefix) {
        return enabled() ? prefix + "-" + IDS.incrementAndGet() : null;
    }

    public static TraceContext current() {
        TraceContext context = CONTEXT.get();
        return context == null ? TraceContext.EMPTY : context;
    }

    public static Scope scope(TraceContext context) {
        if (!enabled()) return NO_SCOPE;
        Scope scope = new Scope(CONTEXT.get(), true);
        CONTEXT.set(context);
        return scope;
    }

    public static final class Scope implements AutoCloseable {
        private final TraceContext previous;
        private final boolean active;
        private Scope(TraceContext previous, boolean active) { this.previous = previous; this.active = active; }
        @Override public void close() {
            if (active) {
                if (previous == null) CONTEXT.remove();
                else CONTEXT.set(previous);
            }
        }
    }

    public static void event(String type, String component, TraceContext context, Object... details) {
        EventTracer tracer = instance;
        if (tracer == null || !tracer.accepting) return;
        try {
            Map<String, Object> event = tracer.record(type, component, context, details);
            if (!tracer.queue.offer(event)) tracer.dropped.incrementAndGet();
        } catch (RuntimeException failure) {
            tracer.dropped.incrementAndGet();
        }
    }

    private Map<String, Object> record(String type, String component, TraceContext c, Object... details) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("schemaVersion", 1);
        event.put("runId", runId);
        event.put("timestamp", Instant.now().toString());
        event.put("monotonicNs", System.nanoTime() - origin);
        event.put("type", type);
        event.put("mode", mode);
        event.put("component", component);
        event.put("thread", Thread.currentThread().getName());
        if (c.connectionId != 0) event.put("connectionId", c.connectionId);
        if (c.sourceConnectionId != 0) event.put("sourceConnectionId", c.sourceConnectionId);
        put(event, "readTaskId", c.readTaskId);
        put(event, "taskId", c.taskId);
        put(event, "commandId", c.commandId);
        put(event, "deliveryId", c.deliveryId);
        put(event, "username", c.username);
        put(event, "channel", c.channel);
        Map<String, Object> attributes = new LinkedHashMap<>();
        for (int i = 0; i < details.length; i += 2) {
            Object value = details[i + 1];
            // Reject excessive observation metadata, never reject an application frame.
            if (value instanceof String && ((String) value).length() > 4096) throw new IllegalArgumentException();
            attributes.put((String) details[i], value);
        }
        if (!attributes.isEmpty()) event.put("details", attributes);
        return event;
    }

    private static void put(Map<String, Object> target, String key, String value) {
        if (value != null) {
            if (value.length() > 4096) throw new IllegalArgumentException();
            target.put(key, value);
        }
    }

    /** Wraps only observation: the actor pool still owns admission and execution decisions. */
    public static Runnable task(TraceContext context, String kind, Runnable work) {
        return enabled() ? new ObservedTask(context.task(), kind, work) : work;
    }

    public static void taskQueued(Runnable work) {
        if (work instanceof ObservedTask) ((ObservedTask) work).event("task.queued", "accepted");
    }

    private static final class ObservedTask implements Runnable {
        private final TraceContext context;
        private final String kind;
        private final Runnable work;
        ObservedTask(TraceContext context, String kind, Runnable work) {
            this.context = context; this.kind = kind; this.work = work;
        }
        void event(String type, String outcome) {
            EventTracer.event(type, "ActorThreadPool", context, "kind", kind, "outcome", outcome);
        }
        @Override public void run() {
            event("task.started", "running");
            String outcome = "failed";
            try (Scope ignored = scope(context)) {
                work.run();
                outcome = "returned";
            } finally { event("task.finished", outcome); }
        }
    }

    public static void stop(String reason) {
        EventTracer tracer = instance;
        if (tracer == null) return;
        tracer.accepting = false;
        tracer.stopReason = reason;
        tracer.stopping = true;
        if (Thread.currentThread() != tracer.writer) {
            try { tracer.writer.join(1500); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        }
    }

    private void write() {
        long sequence = 0, bytes = 0, reportedDrops = 0, unwritten = 0;
        try {
            Files.createDirectories(directory);
            retainRuns();
            Path file = directory.resolve(runId + ".jsonl");
            try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(file, StandardOpenOption.CREATE_NEW))) {
                Map<String, Object> header = record("trace.started", "EventTracer", TraceContext.EMPTY,
                        "producer", "stomp-visualizer-v1", "queueCapacity", capacity, "maxBytes", maxBytes);
                bytes += writeLine(out, header, ++sequence);
                while (!stopping || !queue.isEmpty()) {
                    Map<String, Object> event = queue.poll(100, TimeUnit.MILLISECONDS);
                    long lost = dropped.get();
                    if (lost != reportedDrops) {
                        byte[] line = line(record("trace.dropped", "EventTracer", TraceContext.EMPTY,
                                "total", lost, "sinceLast", lost - reportedDrops), sequence + 1);
                        if (bytes + line.length > maxBytes - 1024) {
                            stopReason = "size_limit";
                            if (event != null) unwritten++;
                            break;
                        }
                        out.write(line); bytes += line.length; sequence++; reportedDrops = lost;
                    }
                    if (event != null) {
                        byte[] line = line(event, sequence + 1);
                        if (bytes + line.length > maxBytes - 1024) { stopReason = "size_limit"; unwritten++; break; }
                        out.write(line); bytes += line.length; sequence++;
                    }
                    out.flush();
                }
                accepting = false;
                writeLine(out, record("trace.capture_stopped", "EventTracer", TraceContext.EMPTY,
                        "reason", stopReason, "droppedTotal", dropped.get(), "unwrittenEvents", queue.size() + unwritten), ++sequence);
            }
        } catch (IOException | RuntimeException | InterruptedException failure) {
            // One bounded diagnostic; no payload or exception message can leak credentials.
            System.err.println("[Trace] Capture disabled: trace writer failed");
        } finally {
            accepting = false;
            queue.clear();
        }
    }

    private void retainRuns() throws IOException {
        List<Path> owned = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            files.filter(path -> path.getFileName().toString().matches("stomp-trace-[0-9a-f-]{36}\\.jsonl"))
                .filter(path -> Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)).forEach(owned::add);
        }
        owned.sort(Comparator.comparingLong(path -> path.toFile().lastModified()));
        // Only the dedicated producer's named files are eligible. Unknown data is preserved.
        while (owned.size() >= 5) {
            Path candidate = owned.remove(0);
            try (java.io.BufferedReader reader = Files.newBufferedReader(candidate, StandardCharsets.UTF_8)) {
                String first = reader.readLine();
                if (first != null && first.contains("\"producer\":\"stomp-visualizer-v1\"")) Files.delete(candidate);
            }
        }
    }

    private static long writeLine(OutputStream out, Map<String, Object> event, long seq) throws IOException {
        byte[] line = line(event, seq); out.write(line); return line.length;
    }

    private static byte[] line(Map<String, Object> event, long seq) {
        event.put("seq", seq);
        return (json(event) + "\n").getBytes(StandardCharsets.UTF_8);
    }

    // The schema uses only maps, lists, strings, booleans, integers and null.
    private static String json(Object value) {
        if (value == null) return "null";
        if (value instanceof Number || value instanceof Boolean) return value.toString();
        if (value instanceof Map) {
            StringBuilder result = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (result.length() > 1) result.append(',');
                result.append(json(entry.getKey().toString())).append(':').append(json(entry.getValue()));
            }
            return result.append('}').toString();
        }
        if (value instanceof Iterable) {
            StringBuilder result = new StringBuilder("[");
            for (Object item : (Iterable<?>) value) {
                if (result.length() > 1) result.append(',');
                result.append(json(item));
            }
            return result.append(']').toString();
        }
        StringBuilder result = new StringBuilder("\"");
        String text = value.toString();
        for (int i = 0; i < text.length(); i++) {
            char ch = text.charAt(i);
            if (ch == '"' || ch == '\\') result.append('\\').append(ch);
            else if (ch < 32 || Character.isSurrogate(ch)) result.append(String.format("\\u%04x", (int) ch));
            else result.append(ch);
        }
        return result.append('"').toString();
    }
}
