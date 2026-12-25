package bgu.spl.net.srv;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import bgu.spl.net.api.StompMessagingProtocol;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.ClosedSelectorException;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class Reactor<T> implements Server<T> {

    private final int port;
    private final Supplier<StompMessagingProtocol<T>> protocolFactory;
    private final Supplier<MessageEncoderDecoder<T>> readerFactory;
    private final ActorThreadPool pool;
    private volatile Selector selector;

    private ConnectionsImpl<T> connections;

    private volatile Thread selectorThread;
    // close() may run on another thread; wakeup makes the Selector observe shutdown.
    private volatile boolean stopping;
    // Workers request interest changes; only the Selector applies them to current state.
    private final ConcurrentLinkedQueue<Runnable> selectorTasks = new ConcurrentLinkedQueue<>();

    public Reactor(
            int numThreads,
            int port,
            Supplier<StompMessagingProtocol<T>> protocolFactory,
            Supplier<MessageEncoderDecoder<T>> readerFactory) {

        this.pool = new ActorThreadPool(numThreads);
        this.port = port;
        this.protocolFactory = protocolFactory;
        this.readerFactory = readerFactory;
        this.connections = new ConnectionsImpl<>();
    }

    @Override
    public void serve() {
	selectorThread = Thread.currentThread();
        try (Selector selector = Selector.open();
                ServerSocketChannel serverSock = ServerSocketChannel.open()) {

            this.selector = selector;

            try {
                if (stopping) return;
                serverSock.bind(new InetSocketAddress(port));
                serverSock.configureBlocking(false);
                serverSock.register(selector, SelectionKey.OP_ACCEPT);
                System.out.println("Server started");
                EventTracer.event("server.started", "Reactor", TraceContext.EMPTY, "port", port);

                while (!stopping && !Thread.currentThread().isInterrupted()) {

                    selector.select(nextSelectTimeoutMillis());
                    if (stopping || Thread.currentThread().isInterrupted()) break;
                    runSelectionThreadTasks();

                    for (SelectionKey key : selector.selectedKeys()) {
                        if (stopping) break;
                        try {
                            if (!key.isValid()) {
                                continue;
                            } else if (key.isAcceptable()) {
                                handleAccept(serverSock, selector);
                            } else {
                                handleReadWrite(key);
                            }
                        } catch (CancelledKeyException ex) {
                            // A worker can close the channel between readiness checks.
                        }
                    }

                    selector.selectedKeys().clear();

                }
            } finally {
                stopping = true;
                // Global shutdown forces closure rather than waiting on slow readers.
                // Include terminal handlers already removed from the registry.
                for (SelectionKey key : selector.keys().toArray(new SelectionKey[0])) {
                    if (key.attachment() instanceof NonBlockingConnectionHandler) {
                        ((NonBlockingConnectionHandler<?>) key.attachment()).abort();
                    }
                    key.cancel();
                }
                connections.disconnectAll();
                synchronized (selectorTasks) {
                    selectorTasks.clear();
                }
            }

        } catch (ClosedSelectorException ex) {
            // The server was requested to close.
        } catch (IOException ex) {
            ex.printStackTrace();
        } finally {
            stopping = true;
            pool.shutdown();
        }

        System.out.println("server closed!!!");
    }

    private long nextSelectTimeoutMillis() {
        long remaining = Long.MAX_VALUE;
        long now = System.nanoTime();
        for (SelectionKey key : selector.keys()) {
            if (key.attachment() instanceof NonBlockingConnectionHandler) {
                NonBlockingConnectionHandler<?> handler = (NonBlockingConnectionHandler<?>) key.attachment();
                long timeout = handler.remainingDrainNanos(now);
                if (timeout <= 0) {
                    System.err.println("Closing connection: terminal response drain deadline exceeded");
                    handler.abort();
                } else {
                    remaining = Math.min(remaining, timeout);
                }
            }
        }
        // A zero timeout means an indefinite, event-driven wait when no drain is pending.
        return remaining == Long.MAX_VALUE ? 0 : Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining));
    }

    /*package*/ void updateInterestedOps(SocketChannel chan) {
        final Selector current = selector;
        if (stopping || current == null || !current.isOpen()) return;
        Runnable update = () -> {
            if (stopping || !current.isOpen() || !chan.isOpen()) return;
            SelectionKey key = chan.keyFor(current);
            if (key == null) return;
            @SuppressWarnings("unchecked")
            NonBlockingConnectionHandler<T> handler = (NonBlockingConnectionHandler<T>) key.attachment();
            try {
                // Read current state here, not when a worker queued this task.
                handler.refreshInterestOps(key);
            } catch (CancelledKeyException ex) {
                handler.abort();
            }
        };
        if (Thread.currentThread() == selectorThread) update.run();
        else {
            synchronized (selectorTasks) {
                if (stopping || !current.isOpen()) return;
                selectorTasks.add(update);
                current.wakeup();
            }
        }
    }

    /*package*/ void connectionClosed(NonBlockingConnectionHandler<T> handler, StompMessagingProtocol<T> protocol) {
        try {
            pool.submit(handler, EventTracer.task(TraceContext.connection(handler.traceConnectionId()), "cleanup", protocol::connectionClosed));
        } catch (RejectedExecutionException ex) {
            // Rejection is possible only after all actors have finished.
            protocol.connectionClosed();
        }
    }


    private void handleAccept(ServerSocketChannel serverChan, Selector selector) throws IOException {
        SocketChannel clientChan = serverChan.accept();
        if (clientChan == null) return;
        if (stopping) {
            clientChan.close();
            return;
        }
        clientChan.configureBlocking(false);
        StompMessagingProtocol<T> protocol = protocolFactory.get();
        final NonBlockingConnectionHandler<T> handler = new NonBlockingConnectionHandler<>(
                readerFactory.get(),
                protocol,
                clientChan,
                this);

        int connectionId = connections.connect(handler);
        handler.traceConnection(connectionId);
        EventTracer.event("connection.opened", "Reactor", TraceContext.connection(connectionId));
        clientChan.register(selector, SelectionKey.OP_READ, handler);
        // Same actor as all later reads: initialization completes before process.
        pool.submit(handler, EventTracer.task(TraceContext.connection(connectionId), "initialize", () -> {
            try {
                protocol.start(connectionId, connections);
            } catch (RuntimeException ex) {
                handler.abort();
            }
        }));
    }

    private void handleReadWrite(SelectionKey key) {
        @SuppressWarnings("unchecked")
        NonBlockingConnectionHandler<T> handler = (NonBlockingConnectionHandler<T>) key.attachment();

        if (key.isReadable()) {
            EventTracer.event("socket.read_ready", "Reactor", TraceContext.connection(handler.traceConnectionId()));
            Runnable task = handler.continueRead();
            if (task != null) {
                pool.submit(handler, task);
            }
        }

        if (key.isValid() && key.isWritable()) {
            handler.continueWrite();
        }
    }

    private void runSelectionThreadTasks() {
        while (!selectorTasks.isEmpty()) {
            selectorTasks.remove().run();
        }
    }

    @Override
    public void close() throws IOException {
        stopping = true;
        Selector current = selector;
        if (current != null && current.isOpen()) current.wakeup();
    }

    /*package*/ boolean isStopping() {
        return stopping;
    }
}
