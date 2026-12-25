package bgu.spl.net.srv;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import bgu.spl.net.api.StompMessagingProtocol;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

public class NonBlockingConnectionHandler<T> implements ConnectionHandler<T> {

    private static final int BUFFER_ALLOCATION_SIZE = 1 << 13; //8k
    private static final int MAX_WRITES_PER_TURN = 64;
    // Resource policies, not STOMP frame-size or heartbeat requirements.
    private static final long MAX_QUEUED_BYTES = positiveProperty("spl.reactor.maxQueuedBytes", 16L << 20);
    private static final long MAX_QUEUED_FRAMES = positiveProperty("spl.reactor.maxQueuedFrames", 4096);
    private static final long DRAIN_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(
            positiveProperty("spl.reactor.drainTimeoutMillis", 30000));
    private static final ConcurrentLinkedQueue<ByteBuffer> BUFFER_POOL = new ConcurrentLinkedQueue<>();

    private final StompMessagingProtocol<T> protocol;
    private final MessageEncoderDecoder<T> encdec;
    private final Queue<PendingWrite> writeQueue = new ConcurrentLinkedQueue<>();
    private int traceConnectionId;
    /*package*/ void traceConnection(int id) { traceConnectionId = id; }
    /*package*/ int traceConnectionId() { return traceConnectionId; }

    /** Private metadata follows its buffer through every partial write. */
    private static final class PendingWrite {
        final ByteBuffer buffer;
        final TraceContext delivery;
        PendingWrite(ByteBuffer buffer, TraceContext delivery) { this.buffer = buffer; this.delivery = delivery; }
    }
    private final SocketChannel chan;
    private final Reactor<T> reactor;
    // Producers only append; the Selector alone advances and removes buffers.
    private final Object stateLock = new Object();
    // Workers may begin draining; the Selector observes these flags before reads/writes.
    private volatile boolean closing;
    // Published once by abort(); prevents duplicate transport cleanup and further sends.
    private volatile boolean closed;
    // EOF disables reads while earlier actor work and terminal writes finish.
    private volatile boolean inputClosed;
    // Selector sets this when leasing a buffer; its actor clears it only after processing.
    // OP_READ stays disabled meanwhile, bounding inbound work to one buffer per connection.
    private volatile boolean readInProgress;
    // Queue accounting is guarded by stateLock; socket writes never hold that lock.
    private long queuedBytes;
    private long queuedFrames;
    private long closingStartedNanos;

    public NonBlockingConnectionHandler(
            MessageEncoderDecoder<T> reader,
            StompMessagingProtocol<T> protocol,
            SocketChannel chan,
            Reactor<T> reactor) {
        this.chan = chan;
        this.encdec = reader;
        this.protocol = protocol;
        this.reactor = reactor;
    }

    public Runnable continueRead() {
        if (closed || closing || inputClosed || readInProgress || protocol.shouldTerminate()
                || (reactor != null && reactor.isStopping())) return null;
        // One leased read buffer per connection. TCP retains later bytes while
        // its actor is busy; pausing reads must not disable pending writes.
        readInProgress = true;
        requestInterestUpdate();
        ByteBuffer buf = leaseBuffer();
        int read;
        final TraceContext readContext = TraceContext.connection(traceConnectionId).read();
        try {
            read = chan.read(buf);
        } catch (IOException ex) {
            EventTracer.event("socket.read_failed", "NonBlockingConnectionHandler", readContext, "reason", "io_error");
            releaseBuffer(buf);
            readInProgress = false;
            abort();
            return null;
        }
        EventTracer.event("socket.read_completed", "NonBlockingConnectionHandler", readContext, "bytes", Math.max(0, read), "eof", read < 0);
        if (read > 0) {
            buf.flip();
            return EventTracer.task(readContext, "read", () -> {
                try {
                    while (buf.hasRemaining() && !closed && !closing && !protocol.shouldTerminate()
                            && (reactor == null || !reactor.isStopping())) {
                        T nextMessage = encdec.decodeNextByte(buf.get());
                        if (nextMessage != null) {
                            // Protocol processing belongs to the actor worker, not the Selector.
                             protocol.process(nextMessage);
                        }
                    }
                    if (!closed && protocol.shouldTerminate()) close();
                } catch (RuntimeException ex) {
                    abort();
                } finally {
                    if (encdec instanceof bgu.spl.net.impl.stomp.StompEncoderDecoder) {
                        int pending = ((bgu.spl.net.impl.stomp.StompEncoderDecoder) encdec).bufferedByteCount();
                        if (pending > 0) EventTracer.event("stomp.frame_pending", "NonBlockingConnectionHandler", EventTracer.current(), "bufferedBytes", pending);
                    }
                    finishRead(buf);
                }
            });
        } else {
            if (read == -1) inputClosed = true;
            finishRead(buf);
            if (read == -1) {
                // Let earlier received frames run before handling EOF, including
                // a DISCONNECT followed by a TCP output half-close.
                return EventTracer.task(readContext, "eof", () -> {
                    if (protocol.shouldTerminate()) close();
                    else abort();
                });
            }
            return null;
        }

    }

    private void finishRead(ByteBuffer buf) {
        releaseBuffer(buf);
        readInProgress = false;
        // Re-enable reads on the Selector; OP_WRITE and other connections were never paused.
        requestInterestUpdate();
    }

    // Normal termination drains RECEIPT/ERROR bytes. Server shutdown and failures abort.
    public void close() {
        if ((reactor != null && reactor.isStopping()) || !protocol.shouldTerminate()) {
            abort();
            return;
        }
        synchronized (stateLock) {
            if (closed || closing) return;
            closingStartedNanos = System.nanoTime();
            closing = true;
        }
        requestInterestUpdate();
    }

    /*package*/ void abort() {
        synchronized (stateLock) {
            if (closed) return;
            closed = true;
            closing = true;
            writeQueue.clear();
            queuedBytes = 0;
            queuedFrames = 0;
        }
        try {
            chan.close();
            EventTracer.event("connection.closed", "NonBlockingConnectionHandler", TraceContext.connection(traceConnectionId));
        } catch (IOException ex) {
            ex.printStackTrace();
        } finally {
            // Serialize cleanup behind an in-flight protocol call. Otherwise a
            // late CONNECT could authenticate after its session was cleaned up.
            if (reactor != null) reactor.connectionClosed(this, protocol);
            else protocol.connectionClosed();
        }
    }

    public boolean isClosed() {
        return closed;
    }

    public void continueWrite() {
        if (closed) return;
        for (int writes = 0; writes < MAX_WRITES_PER_TURN; writes++) {
            PendingWrite top = writeQueue.peek();
            if (top == null) break;
            try {
                int written = chan.write(top.buffer);
                EventTracer.event("delivery.write_progress", "NonBlockingConnectionHandler", top.delivery,
                        "bytesWritten", written, "remainingBytes", top.buffer.remaining());
                if (top.buffer.hasRemaining()) {
                    return;
                } else {
                    EventTracer.event("delivery.socket_write_completed", "NonBlockingConnectionHandler", top.delivery, "bytes", top.buffer.capacity());
                    synchronized (stateLock) {
                        PendingWrite sent = writeQueue.poll();
                        if (sent != null) {
                            // Retain the full allocation charge during partial writes.
                            queuedBytes -= sent.buffer.capacity();
                            queuedFrames--;
                        }
                    }
                }
            } catch (IOException ex) {
                abort();
                return;
            }
        }

        requestInterestUpdate();
    }

    /*package*/ void refreshInterestOps(SelectionKey key) {
        if (closed) return;
        if (!key.isValid()) {
            abort();
        } else if (closing && writeQueue.isEmpty()) {
            abort(); // All queued terminal bytes have been written.
        } else {
            int ops = closing || inputClosed || readInProgress || protocol.shouldTerminate() ? 0 : SelectionKey.OP_READ;
            if (!writeQueue.isEmpty()) ops |= SelectionKey.OP_WRITE;
            key.interestOps(ops);
        }
    }

    private void requestInterestUpdate() {
        if (reactor != null) reactor.updateInterestedOps(chan);
        else if (closing && writeQueue.isEmpty()) abort();
    }

    /*package*/ long remainingDrainNanos(long now) {
        if (!closing || closed) return Long.MAX_VALUE;
        return DRAIN_TIMEOUT_NANOS - (now - closingStartedNanos);
    }

    private static long positiveProperty(String name, long defaultValue) {
        long value = Long.parseLong(System.getProperty(name, Long.toString(defaultValue)));
        if (value <= 0) throw new IllegalArgumentException(name + " must be positive");
        return value;
    }

    private static ByteBuffer leaseBuffer() {
        ByteBuffer buff = BUFFER_POOL.poll();
        if (buff == null) {
            return ByteBuffer.allocateDirect(BUFFER_ALLOCATION_SIZE);
        }

        buff.clear();
        return buff;
    }

    private static void releaseBuffer(ByteBuffer buff) {
        BUFFER_POOL.add(buff);
    }

    @Override
    public void send(T msg) {
        enqueue(msg, false);
    }

    @Override
    public void sendAndClose(T msg) {
        if (msg == null) close();
        else enqueue(msg, true);
    }

    private void enqueue(T msg, boolean terminal) {
        if(msg!=null){
            boolean overflow;
            synchronized (stateLock) {
                if (closed || closing || (reactor != null && reactor.isStopping()))
                    throw new UncheckedIOException(new ClosedChannelException());
                byte[] encoded = encdec.encode(msg);
                overflow = queuedFrames >= MAX_QUEUED_FRAMES || encoded.length > MAX_QUEUED_BYTES - queuedBytes;
                if (!overflow) {
                    TraceContext delivery = EventTracer.current();
                    EventTracer.event("delivery.queued", "NonBlockingConnectionHandler", delivery, "bytes", encoded.length, "path", "reactor_queue");
                    writeQueue.add(new PendingWrite(ByteBuffer.wrap(encoded), delivery));
                    queuedBytes += encoded.length;
                    queuedFrames++;
                    if (terminal) {
                        // One admission lock makes this the last queued frame, even
                        // when a publisher still holds an older subscriber snapshot.
                        closingStartedNanos = System.nanoTime();
                        closing = true;
                    }
                }
            }
            if (overflow) {
                System.err.println("Closing connection: outgoing queue limit exceeded");
                abort();
                throw new UncheckedIOException(new IOException("Outgoing queue limit exceeded"));
            }
            requestInterestUpdate();
        }
    }
}
