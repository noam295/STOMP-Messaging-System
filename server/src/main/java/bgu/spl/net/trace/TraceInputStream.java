package bgu.spl.net.trace;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

/** Observes real underlying reads beneath BufferedInputStream; never changes read sizes. */
public final class TraceInputStream extends FilterInputStream {
    private final int connectionId;
    private TraceContext context = TraceContext.EMPTY;
    private int remaining, bytes;

    public TraceInputStream(InputStream input, int connectionId) {
        super(input);
        this.connectionId = connectionId;
    }

    @Override public int read(byte[] target, int offset, int length) throws IOException {
        int count = in.read(target, offset, length);
        observed(count);
        return count;
    }

    @Override public int read() throws IOException {
        int value = in.read();
        observed(value < 0 ? -1 : 1);
        return value;
    }

    private void observed(int count) {
        context = TraceContext.connection(connectionId).read().task();
        EventTracer.event("socket.read_completed", "BlockingConnectionHandler", context,
                "bytes", Math.max(0, count), "eof", count < 0, "layer", "underlying_input_stream");
        remaining = bytes = Math.max(0, count);
        if (count > 0) EventTracer.event("task.started", "BlockingConnectionHandler", context, "kind", "tpc_read");
    }

    public TraceContext context() { return context; }
    public boolean atReadEnd() { return remaining == 1; }

    /** Called after decoding/processing each byte, including a frame's final NUL. */
    public void consumedByte() {
        if (remaining > 0 && --remaining == 0) {
            EventTracer.event("task.finished", "BlockingConnectionHandler", context,
                    "kind", "tpc_read", "outcome", "returned", "processedBytes", bytes);
        }
    }

    public void finish() {
        if (remaining > 0) {
            EventTracer.event("task.finished", "BlockingConnectionHandler", context,
                    "kind", "tpc_read", "outcome", "interrupted", "processedBytes", bytes - remaining);
            remaining = 0;
        }
    }
}
