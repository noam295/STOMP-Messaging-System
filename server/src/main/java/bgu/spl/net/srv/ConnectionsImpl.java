package bgu.spl.net.srv;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;

public class ConnectionsImpl<T> implements Connections<T> {

    private final ConcurrentMap<Integer, ConnectionHandler<T>> idToHandler;
    // Map: Channel Name -> {ConnectionID -> SubscriptionID}
    private final ConcurrentMap<String, ConcurrentMap<Integer, String>> channelToIds;
    // Map: ConnectionID -> {SubscriptionID -> Channel Name}
    private final ConcurrentMap<Integer, ConcurrentMap<String, String>> idToChannels;
    // A membership change updates both indexes under one lock; concurrent-map operations
    // alone cannot keep these two views consistent. Never do socket I/O under this lock.
    private final Object subscriptionLock = new Object();
    private final AtomicInteger counter; // IDs identify transports; authentication uses session UUIDs.

    public ConnectionsImpl() {
        idToHandler = new ConcurrentHashMap<>();
        channelToIds = new ConcurrentHashMap<>();
        idToChannels = new ConcurrentHashMap<>();
        counter = new AtomicInteger(0);
    }

    /**
     * Registers a new connection handler and generates a unique ID.
     * Called by the accepting server before protocol initialization.
     */
    public int connect(ConnectionHandler<T> handler) {
        int connectionId = counter.incrementAndGet();
        synchronized (subscriptionLock) {
            idToHandler.put(connectionId, handler);
            idToChannels.put(connectionId, new ConcurrentHashMap<>());
        }
        return connectionId;
    }

    /**
     * Sends a message to a specific client.
     * Delivery uses a handler obtained outside the membership lock; closure may race it.
     */
    @Override
    public boolean send(int connectionId, T msg) {
        return send(connectionId, msg, false);
    }

    /** Generic terminal delivery: the handler seals further sends before cleanup can race it. */
    public boolean sendAndClose(int connectionId, T msg) {
        return send(connectionId, msg, true);
    }

    private boolean send(int connectionId, T msg, boolean terminal) {
        TraceContext delivery = EventTracer.current().recipient(connectionId);
        try (EventTracer.Scope ignored = EventTracer.scope(delivery)) {
            ConnectionHandler<T> handler = idToHandler.get(connectionId);
            if (handler != null) {
                try {
                    if (terminal) handler.sendAndClose(msg);
                    else handler.send(msg);
                } catch (Exception e) {
                    EventTracer.event("delivery.rejected", "ConnectionsImpl", delivery, "reason", "send_failed");
                    System.out.println("[Connections:] Error while sending message to client: " + connectionId + " , disconnectingthe client.");
                    disconnect(connectionId);
                    return false;
                }
                return true;
            }
            EventTracer.event("delivery.rejected", "ConnectionsImpl", delivery, "reason", "connection_not_registered");
            return false;
        }
    }

    /**
     * Sends the same message, unchanged, to all subscribers of a channel.
     */
    @Override
    public void send(String channel, T msg) {
        getSubscribers(channel).keySet().forEach(connectionId -> send(connectionId, msg));
    }

    /**
     * Returns a detached, read-only view of connection IDs and subscription IDs.
     * Both subscription indexes remain consistent while this snapshot is copied.
     * Publication may race a later unsubscribe; the snapshot is not a delivery-order barrier.
     */
    public Map<Integer, String> getSubscribers(String channel) {
        synchronized (subscriptionLock) {
            ConcurrentMap<Integer, String> clients = channelToIds.get(channel);
            if (clients == null) return Collections.emptyMap();
            return Collections.unmodifiableMap(new HashMap<>(clients));
        }
    }

    /**
     * Subscribes a client to a channel.
     * Rejects a closed connection, a reused active ID, or a second subscription to the channel.
     */
    public boolean subscribe(int connectionId, String channel, String subscriptionId) {
        synchronized (subscriptionLock) {
            ConcurrentMap<String, String> subscriptions = idToChannels.get(connectionId);
            ConcurrentMap<Integer, String> subscribers = channelToIds.get(channel);
            if (subscriptions == null || !idToHandler.containsKey(connectionId)
                    || subscriptions.containsKey(subscriptionId)
                    || (subscribers != null && subscribers.containsKey(connectionId))) {
                return false;
            }
            channelToIds.computeIfAbsent(channel, k -> new ConcurrentHashMap<>()).put(connectionId, subscriptionId);
            subscriptions.put(subscriptionId, channel);
            EventTracer.event("subscription.added", "ConnectionsImpl", TraceContext.connection(connectionId), "channel", channel, "subscriptionId", subscriptionId);
            return true;
        }
    }

    /**
     * Unsubscribes a client from a specific subscription ID.
     * LOGIC: Removes the mapping and cleans up the channel map if it becomes empty.
     */
    public boolean unsubscribe(int connectionId, String subscriptionId) {
        synchronized (subscriptionLock) {
            ConcurrentMap<String, String> subscriptions = idToChannels.get(connectionId);
            if (subscriptions == null) return false;
            String channel = subscriptions.remove(subscriptionId);
            if (channel == null) return false;
            ConcurrentMap<Integer, String> clients = channelToIds.get(channel);
            if (clients != null) {
                clients.remove(connectionId);
                if (clients.isEmpty()) channelToIds.remove(channel);
            }
            EventTracer.event("subscription.removed", "ConnectionsImpl", TraceContext.connection(connectionId), "channel", channel, "subscriptionId", subscriptionId, "reason", "unsubscribe");
            return true;
        }
    }

    /**
     * Disconnects a client and cleans up all resources.
     * LOGIC: Closes the handler and removes all subscriptions across all channels.
     */
    @Override
    public void disconnect(int connectionId) {
        ConnectionHandler<T> toClose;
        synchronized (subscriptionLock) {
            toClose = idToHandler.remove(connectionId);
            ConcurrentMap<String, String> subscriptions = idToChannels.remove(connectionId);
            if (subscriptions != null) {
                subscriptions.forEach((subscriptionId, channel) -> {
                    EventTracer.event("subscription.removed", "ConnectionsImpl", TraceContext.connection(connectionId), "channel", channel, "subscriptionId", subscriptionId, "reason", "disconnect");
                    ConcurrentMap<Integer, String> clients = channelToIds.get(channel);
                    if (clients != null) {
                        clients.remove(connectionId);
                        if (clients.isEmpty()) channelToIds.remove(channel);
                    }
                });
            }
        }
        // Closing a handler may block; do it after releasing the subscription lock.
        if (toClose != null) {
            try {
                toClose.close();
            } catch (IOException e) {
                System.out.println("[Connections:] Error while closing the handler: " + e.getMessage());
            }
        }
    }

    /**
     * Checks if a specific client is subscribed to a specific channel.
     * Uses the same lock as subscription changes.
     */
    public boolean isSubscribed(String channel, int connectionId) {
        synchronized (subscriptionLock) {
            ConcurrentMap<Integer, String> subscribers = channelToIds.get(channel);
            return subscribers != null && subscribers.containsKey(connectionId);
        }
    }

    /** Disconnects the current registry snapshot without holding its lock during close. */
    public void disconnectAll() {
        Integer[] ids;
        synchronized (subscriptionLock) {
            ids = idToHandler.keySet().toArray(new Integer[0]);
        }
        for (Integer id : ids) disconnect(id);
    }

}
