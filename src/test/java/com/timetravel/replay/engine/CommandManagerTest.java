package com.timetravel.replay.engine;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CommandManagerTest {

    private static final long TIMEOUT_SECONDS = 10;

    @Test
    void tasksRunInSubmissionOrderAndNeverConcurrently() throws Exception {
        try (CommandManager manager = new CommandManager()) {
            List<Integer> order = Collections.synchronizedList(new ArrayList<>());
            AtomicInteger running = new AtomicInteger();
            AtomicInteger maxRunning = new AtomicInteger();
            List<CompletableFuture<Integer>> futures = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                int n = i;
                futures.add(manager.submit(() -> {
                    maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
                    order.add(n);
                    running.decrementAndGet();
                    return n;
                }));
            }
            for (int i = 0; i < futures.size(); i++) {
                assertEquals(i, futures.get(i).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
            List<Integer> expected = new ArrayList<>();
            for (int i = 0; i < 200; i++) {
                expected.add(i);
            }
            assertEquals(expected, order);
            assertEquals(1, maxRunning.get());
        }
    }

    @Test
    void failurePropagatesExactCauseAndDoesNotPoisonLaterTasks() throws Exception {
        try (CommandManager manager = new CommandManager()) {
            IllegalStateException boom = new IllegalStateException("boom");
            CompletableFuture<String> failing = manager.submit(() -> {
                throw boom;
            });
            CompletableFuture<String> next = manager.submit(() -> "ok");

            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> failing.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(boom, e.getCause());
            assertTrue(failing.isCompletedExceptionally());
            assertEquals("ok", next.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
    }

    @Test
    void checkedExceptionsPropagate() {
        try (CommandManager manager = new CommandManager()) {
            Exception checked = new Exception("checked");
            ExecutionException e = assertThrows(ExecutionException.class, () -> manager.<String>submit(() -> {
                throw checked;
            }).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            assertSame(checked, e.getCause());
        }
    }

    @Test
    void allTasksRunOnOneDedicatedWriterThreadNotTheCaller() throws Exception {
        try (CommandManager manager = new CommandManager()) {
            Thread caller = Thread.currentThread();
            assertFalse(manager.onWriterThread());
            List<CompletableFuture<Thread>> futures = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                futures.add(manager.submit(Thread::currentThread));
            }
            Thread first = futures.get(0).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            assertNotSame(caller, first);
            for (CompletableFuture<Thread> f : futures) {
                assertSame(first, f.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            }
            assertTrue(manager.submit(manager::onWriterThread).get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        }
    }

    @Test
    void shutdownDrainsQueuedWorkThenRejectsNewSubmissions() throws Exception {
        CommandManager manager = new CommandManager();
        CountDownLatch gate = new CountDownLatch(1);
        CompletableFuture<String> blocked = manager.submit(() -> {
            gate.await();
            return "done";
        });
        CompletableFuture<String> queued = manager.submit(() -> "queued");

        manager.shutdown();
        assertTrue(manager.shutdownRequested());
        CompletableFuture<String> late = manager.submit(() -> "late");
        ExecutionException e = assertThrows(ExecutionException.class,
                () -> late.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, e.getCause());

        gate.countDown();
        assertEquals("done", blocked.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals("queued", queued.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(manager.awaitTermination(Duration.ofSeconds(TIMEOUT_SECONDS)));
        manager.close(); // idempotent
    }

    @Test
    void shutdownNowCancelsQueuedTasksSoNoFutureHangs() throws Exception {
        CommandManager manager = new CommandManager();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch never = new CountDownLatch(1);
        CompletableFuture<String> running = manager.submit(() -> {
            started.countDown();
            try {
                never.await();
            } catch (InterruptedException ignored) {
                // interrupted by shutdownNow
            }
            return "interrupted";
        });
        CompletableFuture<String> queued = manager.submit(() -> "never runs");
        assertTrue(started.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));

        manager.shutdownNow();

        assertEquals("interrupted", running.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertTrue(queued.isCancelled());
        assertTrue(manager.awaitTermination(Duration.ofSeconds(TIMEOUT_SECONDS)));
    }

    @Test
    void closeWaitsForQueuedWorkAndIsIdempotent() throws Exception {
        CommandManager manager = new CommandManager();
        CompletableFuture<Integer> f = manager.submit(() -> {
            Thread.sleep(50);
            return 7;
        });
        manager.close();
        assertTrue(f.isDone());
        assertEquals(7, f.get());
        assertTrue(manager.awaitTermination(Duration.ZERO));
        manager.close();
    }
}
