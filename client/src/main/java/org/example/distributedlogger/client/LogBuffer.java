package org.example.distributedlogger.client;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/*
  The events that wait to be sent. Limited by size rather than by number, because one event with a stack
  trace can be a hundred times as large as another.
 */
class LogBuffer {

    private final long maxBytes;
    private final int batchEvents;
    private final long batchBytes;

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition changed = lock.newCondition();
    private final Deque<byte[]> events = new ArrayDeque<>();
    private long bytes;
    private long dropped;
    private boolean closed;

    LogBuffer(long maxBytes, int batchEvents, long batchBytes) {
        this.maxBytes = maxBytes;
        this.batchEvents = batchEvents;
        this.batchBytes = batchBytes;
    }

    void add(byte[] event) {
        lock.lock();
        try {
            if (closed || bytes + event.length > maxBytes) {
                dropped++;
                return;
            }
            events.add(event);
            bytes += event.length;
            if (events.size() == 1 || isBatchFull()) {
                changed.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    /*
      Waits for events, and then a little longer for more, so that they are sent together. Returns an
      empty list once the buffer is closed and empty.
     */
    List<byte[]> take(Duration linger) throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (events.isEmpty() && !closed) {
                changed.await();
            }
            long nanos = linger.toNanos();
            while (!isBatchFull() && !closed && nanos > 0) {
                nanos = changed.awaitNanos(nanos);
            }
            List<byte[]> batch = new ArrayList<>();
            long size = 0;
            while (!events.isEmpty() && batch.size() < batchEvents
                    && (batch.isEmpty() || size + events.peek().length <= batchBytes)) {
                byte[] event = events.remove();
                size += event.length;
                batch.add(event);
            }
            bytes -= size;
            return batch;
        } finally {
            lock.unlock();
        }
    }


    long takeDropped() {
        lock.lock();
        try {
            long count = dropped;
            dropped = 0;
            return count;
        } finally {
            lock.unlock();
        }
    }

    int size() {
        lock.lock();
        try {
            return events.size();
        } finally {
            lock.unlock();
        }
    }

    // Waits for the given time, or until the buffer is closed.
    void pause(Duration time) throws InterruptedException {
        lock.lockInterruptibly();
        try {
            long nanos = time.toNanos();
            while (!closed && nanos > 0) {
                nanos = changed.awaitNanos(nanos);
            }
        } finally {
            lock.unlock();
        }
    }

    // Takes no more events. Those already here can still be taken out.
    void close() {
        lock.lock();
        try {
            closed = true;
            changed.signalAll();
        } finally {
            lock.unlock();
        }
    }

    boolean isClosed() {
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }

    private boolean isBatchFull() {
        return events.size() >= batchEvents || bytes >= batchBytes;
    }

}
