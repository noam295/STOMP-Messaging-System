package bgu.spl.net.srv;

import bgu.spl.net.trace.EventTracer;
import bgu.spl.net.trace.TraceContext;

import java.util.LinkedList;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** FIFO execution per connection; unrelated connections share the worker pool. */
public class ActorThreadPool {

    // Each actor has a FIFO, but no permanent worker-thread assignment.
    private final Map<Object, Queue<Runnable>> acts;
    private final ReadWriteLock actsRWLock;
    // Membership means one task is running/scheduled; later tasks must queue.
    private final Set<Object> playingNow;
    private final ExecutorService threads;
    // Guarded by this monitor; queued actor continuations must drain before executor shutdown.
    private boolean shutdownRequested;

    public ActorThreadPool(int threads) {
        this.threads = Executors.newFixedThreadPool(threads);
        acts = new WeakHashMap<>();
        playingNow = ConcurrentHashMap.newKeySet();
        actsRWLock = new ReentrantReadWriteLock();
    }

    public synchronized void submit(Object act, Runnable r) {
        if (threads.isShutdown()) throw new RejectedExecutionException("Actor pool has stopped");
        EventTracer.taskQueued(r);
        synchronized (act) {
            // Reserve the actor before scheduling so two submitters cannot run it concurrently.
            if (!playingNow.contains(act)) {
                playingNow.add(act);
                execute(r, act);
            } else {
                pendingRunnablesOf(act).add(r);
            }
        }
    }

    public synchronized void shutdown() {
        shutdownRequested = true;
        // Actor queues live outside the executor. Keep it accepting their
        // continuations until the last actor finishes, including cleanup.
        if (playingNow.isEmpty()) threads.shutdown();
    }

    private Queue<Runnable> pendingRunnablesOf(Object act) {

        actsRWLock.readLock().lock();
        Queue<Runnable> pendingRunnables = acts.get(act);
        actsRWLock.readLock().unlock();

        if (pendingRunnables == null) {
            actsRWLock.writeLock().lock();
            acts.put(act, pendingRunnables = new LinkedList<>());
            actsRWLock.writeLock().unlock();
        }
        return pendingRunnables;
    }

    private void execute(Runnable r, Object act) {
        threads.execute(() -> {
            try {
                r.run();
            } finally {
                complete(act);
            }
        });
    }

    private synchronized void complete(Object act) {
        synchronized (act) {
            Queue<Runnable> pending = pendingRunnablesOf(act);
            if (pending.isEmpty()) {
                playingNow.remove(act);
            } else {
                // A different worker may run the next task, after this task has finished.
                execute(pending.poll(), act);
            }
        }
        if (shutdownRequested && playingNow.isEmpty()) threads.shutdown();
    }

}
