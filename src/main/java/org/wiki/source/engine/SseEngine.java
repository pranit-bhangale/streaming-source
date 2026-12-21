package org.wiki.source.engine;

import io.spring.streamsource.Source;

import java.io.IOException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * Framework-free core. Two virtual threads per stream: producer (reads) and writer (sends).
 */
public final class SseEngine {

    private static final System.Logger LOG = System.getLogger(SseEngine.class.getName());

    private final Semaphore permits;
    private final int queueCapacity;
    private final long heartbeatMillis;
    private final Set<Session<?, ?>> active = ConcurrentHashMap.newKeySet();
    private volatile boolean accepting = true;

    public SseEngine(int maxStreams, int queueCapacity, long heartbeatMillis) {
        this.permits = new Semaphore(maxStreams);
        this.queueCapacity = queueCapacity;
        this.heartbeatMillis = heartbeatMillis;
    }

    /**
     * Returns null when at capacity. A non-null session MUST be started.
     */
    public <T, E> Session<T, E> newSession(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel, Output<E> out
    ) {
        return newSession(opener, mapper, onCancel, out, Listener.NONE);
    }

    public <T, E> Session<T, E> newSession(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel, Output<E> out, Listener listener
    ) {
        return newSession(opener, mapper, onCancel, out, listener, Delivery.BUFFERED);
    }

    public <T, E> Session<T, E> newSession(
            Callable<? extends Source<T>> opener,
            Function<? super T, ? extends E> mapper,
            Runnable onCancel, Output<E> out,
            Listener listener, Delivery delivery
    ) {
        if (!accepting || !permits.tryAcquire()) return null;
        var session = new Session<T, E>(opener, mapper, onCancel, out, listener,
                delivery == Delivery.STRICT ? 1 : queueCapacity);
        active.add(session);
        if (!accepting) session.stop(); // shutdown() ran in between and may have missed it
        return session;
    }

    public int activeStreams() {
        return active.size();
    }

    public void open() {
        accepting = true;
    }

    public void shutdown() {
        accepting = false;
        active.forEach(Session::stop);
    }

    /**
     * BUFFERED: producer may run queueCapacity items ahead. STRICT: produce, consume, produce, consume.
     */
    public enum Delivery {BUFFERED, STRICT}

    public enum Outcome {COMPLETED, FAILED, CANCELLED}

    private enum Signal {DONE, FAILED, STOP}

    /**
     * Where frames go. Only the writer thread calls these.
     */
    public interface Output<E> {

        void data(E event) throws IOException;

        void heartbeat() throws IOException;

        void done() throws IOException;

        void failed() throws IOException;

        void close();
    }

    /**
     * Observes a stream. Must be quick and must not block.
     */
    public interface Listener {

        Listener NONE = new Listener() {
        };

        default void opened() {
        }

        default void produced(long seq) {
        }

        default void consumed(long seq) {
        }

        default void closed(Outcome outcome, long produced, long consumed) {
        }
    }

    public final class Session<T, E> {

        private final BlockingQueue<Object> queue;
        private final AtomicBoolean stopped = new AtomicBoolean();
        private final AtomicInteger running = new AtomicInteger(2);
        private final Callable<? extends Source<T>> opener;
        private final Function<? super T, ? extends E> mapper;
        private final Runnable onCancel;
        private final Output<E> out;

        /**
         * Credits: the producer takes one per item, the consumer returns it after sending.
         */
        private final Semaphore turn;
        private final Listener listener;
        private final AtomicLong produced = new AtomicLong();
        private final AtomicLong consumed = new AtomicLong();
        private Thread producer;
        private volatile Outcome outcome = Outcome.CANCELLED;

        private Session(
                Callable<? extends Source<T>> opener,
                Function<? super T, ? extends E> mapper,
                Runnable onCancel, Output<E> out,
                Listener listener, int window
        ) {
            this.listener = listener;
            this.queue = new ArrayBlockingQueue<>(window);
            this.turn = new Semaphore(window);
            this.opener = opener;
            this.mapper = mapper;
            this.onCancel = onCancel;
            this.out = out;
        }

        private void safely(Runnable call) {
            try {
                call.run();
            } catch (RuntimeException ex) {
                LOG.log(System.Logger.Level.WARNING, "Stream listener failed", ex);
            }
        }

        public void start() {
            safely(listener::opened);
            producer = Thread.ofVirtual().name("sse-producer").start(this::produce);
            Thread.ofVirtual().name("sse-writer").start(this::write);
        }

        /**
         * Safe from any thread, any number of times.
         */
        public void stop() {
            if (stopped.compareAndSet(false, true)) {
                queue.clear();
                if (!queue.offer(Signal.STOP)) {
                    LOG.log(System.Logger.Level.DEBUG, "Queue refilled; writer will see the stopped flag");
                }
            }
        }

        private void produce() {
            try {
                if (stopped.get()) return;
                // Opened and closed on this thread, so a source is never left behind.
                try (Source<T> source = opener.call()) {
                    while (!stopped.get()) {
                        turn.acquire(); // wait for the consumer before reading more
                        if (stopped.get() || !source.receiveNext()) break;
                        E event = Objects.requireNonNull(mapper.apply(source.next()));
                        long seq = produced.incrementAndGet();
                        safely(() -> listener.produced(seq)); // log before handing over
                        queue.put(event);
                    }
                    // after a cancel nobody is reading, so never block on a last signal
                    if (!stopped.get()) queue.put(Signal.DONE);
                }
            } catch (Throwable ex) {
                if (!stopped.get()) {
                    LOG.log(System.Logger.Level.WARNING, "SSE source failed", ex);
                    // also covers an interrupt we did not cause, which would otherwise hang the stream
                    try {
                        queue.put(Signal.FAILED);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            } finally {
                release();
            }
        }

        @SuppressWarnings("unchecked")
        private void write() {
            boolean sourceFinished = false;
            try {
                while (!stopped.get()) {
                    Object next = queue.poll(heartbeatMillis, TimeUnit.MILLISECONDS);
                    if (next == null) {
                        out.heartbeat(); // also how a dead idle client is detected
                    } else if (next == Signal.STOP) {
                        break;
                    } else if (next == Signal.DONE || next == Signal.FAILED) {
                        sourceFinished = true;
                        outcome = next == Signal.DONE ? Outcome.COMPLETED : Outcome.FAILED;
                        if (next == Signal.DONE) out.done();
                        else out.failed();
                        break;
                    } else {
                        out.data((E) next);
                        long seq = consumed.incrementAndGet();
                        safely(() -> listener.consumed(seq));
                        turn.release(); // only now may the producer continue
                    }
                }
                out.close();
            } catch (IOException | IllegalStateException disconnected) {
                LOG.log(System.Logger.Level.DEBUG, "SSE client gone", disconnected);
            } catch (InterruptedException ex) {
                out.close();
            } catch (RuntimeException ex) {
                LOG.log(System.Logger.Level.WARNING, "SSE write failed", ex);
                out.close();
            } finally {
                stopped.set(true);
                queue.clear();
                if (!sourceFinished && producer.isAlive()) {
                    producer.interrupt();
                    try {
                        onCancel.run();
                    } catch (RuntimeException ex) {
                        LOG.log(System.Logger.Level.WARNING, "onCancel failed", ex);
                    }
                }
                release();
            }
        }

        /**
         * The slot is freed only when BOTH threads have exited, so threads stay bounded.
         */
        private void release() {
            if (running.decrementAndGet() == 0) {
                active.remove(this);
                permits.release();
                safely(() -> listener.closed(outcome, produced.get(), consumed.get()));
            }
        }
    }
}