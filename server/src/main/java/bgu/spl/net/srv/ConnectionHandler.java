package bgu.spl.net.srv;

import java.io.Closeable;
import java.io.IOException;

/**
 * The ConnectionHandler interface for Message of type T
 */
public interface ConnectionHandler<T> extends Closeable {

    void send(T msg);

    /** Send a final message before closure; blocking handlers serialize writers on this monitor. */
    default void sendAndClose(T msg) throws IOException {
        synchronized (this) {
            send(msg);
            close();
        }
    }

}
