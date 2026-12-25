package bgu.spl.net.srv;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import bgu.spl.net.api.MessageEncoderDecoder;
import bgu.spl.net.api.MessagingProtocol;
import bgu.spl.net.api.StompMessagingProtocol;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;


public class BlockingConnectionHandler<T> implements Runnable, ConnectionHandler<T> {

    private final StompMessagingProtocol<T> protocol;
    private final MessageEncoderDecoder<T> encdec;
    private final Socket sock;
    private int traceConnectionId;
    private bgu.spl.net.trace.TraceInputStream observedInput;
    /*package*/ void traceConnection(int id) { traceConnectionId = id; }

    private BufferedInputStream in;
    private BufferedOutputStream out;
    // The owner reads; concurrent publishers can fail a send and close this transport.
    // CAS ensures only one caller physically closes the socket.
    private final AtomicBoolean connected = new AtomicBoolean(true);

    public BlockingConnectionHandler(Socket sock, MessageEncoderDecoder<T> reader, StompMessagingProtocol<T> protocol) {
        this.sock = sock;
        this.encdec = reader;
        this.protocol = protocol;
    }

    @Override
    public void run() {
        try {
            int read;

            if (EventTracer.enabled()) {
                observedInput = new bgu.spl.net.trace.TraceInputStream(sock.getInputStream(), traceConnectionId);
                in = new BufferedInputStream(observedInput);
            } else in = new BufferedInputStream(sock.getInputStream());
            out = new BufferedOutputStream(sock.getOutputStream());

            while (!protocol.shouldTerminate() && connected.get() && (read = in.read()) >= 0) {
                try (EventTracer.Scope ignored = EventTracer.scope(observedInput == null ?
                        TraceContext.EMPTY : observedInput.context())) {
                    T nextMessage = encdec.decodeNextByte((byte) read);
                    if (nextMessage != null) protocol.process(nextMessage);
                    if (observedInput != null && encdec instanceof bgu.spl.net.impl.stomp.StompEncoderDecoder) {
                        int pending = ((bgu.spl.net.impl.stomp.StompEncoderDecoder) encdec).bufferedByteCount();
                        // Report once at an observed read boundary, not once per byte.
                        if (pending > 0 && observedInput.atReadEnd()) {
                            EventTracer.event("stomp.frame_pending", "BlockingConnectionHandler", EventTracer.current(), "bufferedBytes", pending);
                        }
                    }
                } finally { if (observedInput != null) observedInput.consumedByte(); }
            }

        } catch (IOException ex) {
            if (connected.get()) ex.printStackTrace();
        } finally {
            if (observedInput != null) observedInput.finish();
            try {
                close();
            } catch (IOException ex) {
                ex.printStackTrace();
            } finally {
                // Keep protocol cleanup on its owning worker, after processing has stopped.
                protocol.connectionClosed();
            }
        }

    }

    @Override
    public void close() throws IOException {
        if (connected.compareAndSet(true, false)) {
            sock.close();
            EventTracer.event("connection.closed", "BlockingConnectionHandler", TraceContext.connection(traceConnectionId));
        }
    }

   @Override
    public void send(T msg) {
        if(msg!=null){
            synchronized(this){
                try{
                    if (!connected.get() || out == null) {
                        throw new IOException("Connection is closed or not initialized");
                    }
                    byte[] encoded = encdec.encode(msg);
                    TraceContext delivery = EventTracer.current();
                    EventTracer.event("delivery.queued", "BlockingConnectionHandler", delivery, "bytes", encoded.length, "path", "synchronous");
                    out.write(encoded);
                    // TPC writes synchronously, so terminal frames reach the socket before close.
                    out.flush();
                    EventTracer.event("delivery.socket_write_completed", "BlockingConnectionHandler", delivery, "bytes", encoded.length);
                } catch(IOException e){
                    // Connections.send handles disconnection and reports failure to its caller.
                    throw new UncheckedIOException("Failed to send frame", e);
                }
            }
        }
    }

}
