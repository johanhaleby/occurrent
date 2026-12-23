/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.subscription.blocking.durable.catchup;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxy;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code start(true)} that can't start a platform thread for a resume runs that resume on a virtual thread, so each
 * paused subscription is still resumed, and a resume whose checkpoint read doesn't answer holds up no other one.
 * <p>
 * A resume gets a thread only when the start puts it off until after its turn. It does so at once for a subscription whose
 * claim another thread holds during the turn, which these tests do from the test thread, and after ten seconds for one
 * whose checkpoint read doesn't answer.
 */
@DisplayName("StreamCatchupStartWhoseResumeThreadCannotBeStarted")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupStartWhoseResumeThreadCannotBeStartedTest {

    private static final String A = "a";
    private static final String Z = "z";
    private static final String X = "x";
    private static final String Y = "y";
    private static final String W = "w";
    // Longer than the ten seconds a start waits for its reads
    private static final Duration BOUND = Duration.ofSeconds(20);

    private final OutOfMemoryError threadStartFailure = new OutOfMemoryError("unable to create native thread");
    private final Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final Map<String, List<String>> delivered = new ConcurrentHashMap<>();
    private final AtomicBoolean actionOfACalled = new AtomicBoolean();
    private final CountDownLatch zPaused = new CountDownLatch(1);
    private final CountDownLatch heldThreadsMayRun = new CountDownLatch(1);
    private final Storage storage = new Storage();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model() {
        logged.start();
        catchupLog.addAppender(logged);
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        wrapped.beforePause = id -> {
            if (Z.equals(id)) {
                zPaused.countDown();
            }
        };
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(wrapped, eventStore, new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
    }

    @AfterEach
    void release_the_held_threads_and_shut_down() throws Exception {
        storage.answerAllReads();
        heldThreadsMayRun.countDown();
        try {
            CompletableFuture.runAsync(() -> {
                model.shutdown();
                inMemory.shutdown();
            }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
        } finally {
            catchupLog.detachAppender(logged);
        }
    }

    @Nested
    @DisplayName("when an action hands the start over")
    class When_an_action_hands_the_start_over {

        @Test
        void each_paused_subscription_is_resumed_once_when_the_second_thread_cannot_be_started() throws InterruptedException {
            // Given
            givenPaused(X, Y, W);
            givenTheActionOfAStartsTheModel();
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(2), 3);
            model.handedPerIdCallThreads = threads;

            // When
            boolean threadAskedForEachResume = whileClaimed(Duration.ofSeconds(5), () -> write(), threads, X, Y, W);
            boolean allRunning = becomes(() -> inMemory.isRunning(X) && inMemory.isRunning(Y) && inMemory.isRunning(W), Duration.ofSeconds(5));
            String writtenAfterwards = write();
            boolean allDelivered = becomes(() -> got(X, writtenAfterwards) && got(Y, writtenAfterwards) && got(W, writtenAfterwards));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForEachResume).as("a thread was asked for each of the three resumes").isTrue(),
                    () -> assertThat(allRunning).as("x, y and w run").isTrue(),
                    () -> assertThat(allDelivered).as("x, y and w got an event written once they ran").isTrue(),
                    () -> assertThat(wrapped.resumed).as("resumes in the live delegate").containsExactlyInAnyOrder(X, Y, W),
                    () -> assertThat(levelsTheThreadStartFailureWasLoggedAt()).as("levels the thread failure was logged at").containsExactly(Level.WARN)
            );
        }

        @Test
        void a_call_handed_over_after_the_start_waits_for_the_resumes_that_got_a_thread() throws InterruptedException {
            // Given the first thread started runs nothing until it is released
            givenPaused(X, Y, W);
            givenTheActionOfAStartsTheModelAndThenPausesZ();
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(2), 3, Set.of(1));
            model.handedPerIdCallThreads = threads;

            // When
            boolean threadAskedForEachResume = whileClaimed(Duration.ofSeconds(5), () -> write(), threads, X, Y, W);
            // The bounded wait gives a lifecycle thread that does not wait for the held resume the time to pause z
            boolean pausedWhileHeld = zPaused.await(2, TimeUnit.SECONDS);
            heldThreadsMayRun.countDown();
            boolean pausedOnceReleased = zPaused.await(5, TimeUnit.SECONDS);
            boolean allRunning = becomes(() -> inMemory.isRunning(X) && inMemory.isRunning(Y) && inMemory.isRunning(W));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForEachResume).as("a thread was asked for each of the three resumes").isTrue(),
                    () -> assertThat(pausedWhileHeld).as("z paused while a resume with a thread had not begun").isFalse(),
                    () -> assertThat(pausedOnceReleased).as("z paused once that resume could run").isTrue(),
                    () -> assertThat(allRunning).as("x, y and w run").isTrue()
            );
        }

        @Test
        void a_resume_without_a_thread_whose_read_hangs_holds_up_neither_another_resume_nor_a_later_handed_call() throws InterruptedException {
            // Given the read of x does not answer, and none of w, x and y gets a thread
            givenPaused(W, X, Y);
            givenTheActionOfAStartsTheModelAndThenPausesZ();
            storage.holdReadsOf(X);
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(1, 2, 3), 3);
            model.handedPerIdCallThreads = threads;

            // When
            whileClaimed(BOUND, () -> write(), threads, W, Y);
            boolean pausedWhileHeld = zPaused.await(BOUND.toSeconds(), TimeUnit.SECONDS);
            boolean othersRunningWhileHeld = becomes(() -> inMemory.isRunning(W) && inMemory.isRunning(Y), Duration.ofSeconds(5));
            boolean xPausedWhileHeld = inMemory.isPaused(X);
            String writtenWhileHeld = write();
            boolean othersDelivered = becomes(() -> got(W, writtenWhileHeld) && got(Y, writtenWhileHeld), Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(pausedWhileHeld).as("z paused by the call handed over after the start, with x still reading").isTrue(),
                    () -> assertThat(othersRunningWhileHeld).as("w and y run while x is still reading").isTrue(),
                    () -> assertThat(othersDelivered).as("w and y got an event written while x is still reading").isTrue(),
                    () -> assertThat(xPausedWhileHeld).as("x paused while its read has not answered").isTrue(),
                    () -> assertThat(levelsTheThreadStartFailureWasLoggedAt()).as("levels the thread failures were logged at").containsExactly(Level.WARN, Level.WARN, Level.WARN)
            );

            // When
            storage.answerReadsOf(X);
            boolean xRunning = becomes(() -> inMemory.isRunning(X));
            String writtenAfterwards = write();
            boolean xDelivered = becomes(() -> got(X, writtenAfterwards));

            // Then
            assertAll(
                    () -> assertThat(xRunning).as("x runs once its read answered").isTrue(),
                    () -> assertThat(xDelivered).as("x got an event written once it ran").isTrue(),
                    () -> assertThat(wrapped.resumed).as("resumes in the live delegate").containsExactlyInAnyOrder(W, X, Y)
            );
        }

        /**
         * A virtual thread needs no native thread, so a resume without a thread still runs on one. A resume that does not
         * return then keeps its own thread only, and not the lifecycle thread that runs the later handed over calls.
         */
        @Test
        void a_resume_without_a_thread_that_does_not_return_holds_up_no_later_handed_call() throws InterruptedException {
            // Given the read of x answers, x gets no thread, and the live delegate does not return from resuming x
            givenPaused(X);
            givenTheActionOfAStartsTheModelAndThenPausesZ();
            CountDownLatch resumeMayReturn = new CountDownLatch(1);
            wrapped.beforeResume = () -> HookedSubscriptionModel.awaitLatch(resumeMayReturn);
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(1), 1);
            model.handedPerIdCallThreads = threads;

            // When
            boolean threadAskedForTheResume = whileClaimed(Duration.ofSeconds(5), () -> write(), threads, X);
            // Shorter than the 30 seconds the live delegate holds the resume for
            boolean pausedWhileHeld = zPaused.await(BOUND.toSeconds(), TimeUnit.SECONDS);
            boolean resumeReachedTheDelegate = becomes(() -> wrapped.resumed.contains(X), Duration.ofSeconds(5));
            boolean xPausedWhileHeld = inMemory.isPaused(X);
            resumeMayReturn.countDown();
            boolean xRunning = becomes(() -> inMemory.isRunning(X));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForTheResume).as("a thread was asked for the resume").isTrue(),
                    () -> assertThat(pausedWhileHeld).as("z paused by the call handed over after the start, with the resume of x not returned").isTrue(),
                    () -> assertThat(resumeReachedTheDelegate).as("the resume of x reached the live delegate").isTrue(),
                    () -> assertThat(xPausedWhileHeld).as("x paused while the live delegate has not returned").isTrue(),
                    () -> assertThat(xRunning).as("x runs once the live delegate returned").isTrue()
            );
        }
    }

    @Nested
    @DisplayName("when a thread that runs no action makes the start")
    class When_a_thread_that_runs_no_action_makes_the_start {

        /**
         * A resume that can be given neither a platform thread nor a virtual thread runs on the thread that makes the
         * start, so the start does not return while its subscription is still paused.
         */
        @Test
        void each_paused_subscription_is_resumed_when_start_returns_although_no_resume_gets_a_thread_of_either_kind() throws InterruptedException {
            // Given neither w nor x gets a platform thread or a virtual thread
            givenPaused(W, X);
            ThreadsThatCannotAllBeStarted platformThreads = new ThreadsThatCannotAllBeStarted(Set.of(1, 2), 2);
            ThreadsThatCannotAllBeStarted virtualThreads = new ThreadsThatCannotAllBeStarted(Set.of(1, 2), 2);
            model.startResumeThreads = platformThreads;
            model.resumeWithoutThreadThreads = virtualThreads;
            AtomicReference<CompletableFuture<Void>> startMade = new AtomicReference<>();

            // When, with both claimed until the threads are asked for, so neither is resumed before that
            boolean threadAskedForEachResume = whileClaimed(BOUND,
                    () -> startMade.set(CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"))), platformThreads, W, X);
            Throwable startFailure = catchThrowable(() -> startMade.get().get(BOUND.toSeconds(), TimeUnit.SECONDS));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForEachResume).as("a platform thread was asked for each of the two resumes").isTrue(),
                    () -> assertThat(virtualThreads.allAskedFor.getCount()).as("resumes no virtual thread was asked for").isZero(),
                    () -> assertThat(inMemory.isRunning(W)).as("w runs once start has returned").isTrue(),
                    () -> assertThat(inMemory.isRunning(X)).as("x runs once start has returned").isTrue(),
                    () -> assertThat(inMemory.isPaused(W)).as("w is paused once start has returned").isFalse(),
                    () -> assertThat(inMemory.isPaused(X)).as("x is paused once start has returned").isFalse(),
                    () -> assertThat(startFailure).as("what start threw").isNull()
            );
        }

        @Test
        void resumes_whose_reads_answered_do_not_wait_for_one_whose_read_hangs_when_none_gets_a_thread() throws InterruptedException {
            // Given the read of x does not answer, and none of w, x and y gets a thread
            givenPaused(W, X, Y);
            storage.holdReadsOf(X);
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(1, 2, 3), 3);
            model.startResumeThreads = threads;
            AtomicReference<CompletableFuture<Void>> startMade = new AtomicReference<>();

            // When
            boolean threadAskedForEachResume = whileClaimed(BOUND,
                    () -> startMade.set(CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"))), threads, W, Y);
            CompletableFuture<Void> start = startMade.get();
            boolean othersRunningWhileHeld = becomes(() -> inMemory.isRunning(W) && inMemory.isRunning(Y), Duration.ofSeconds(5));
            boolean xPausedWhileHeld = inMemory.isPaused(X);
            boolean startDoneWhileHeld = start.isDone();
            String writtenWhileHeld = write();
            boolean othersDelivered = becomes(() -> got(W, writtenWhileHeld) && got(Y, writtenWhileHeld), Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForEachResume).as("a thread was asked for each of the three resumes").isTrue(),
                    () -> assertThat(othersRunningWhileHeld).as("w and y run while x is still reading").isTrue(),
                    () -> assertThat(othersDelivered).as("w and y got an event written while x is still reading").isTrue(),
                    () -> assertThat(xPausedWhileHeld).as("x paused while its read has not answered").isTrue(),
                    () -> assertThat(startDoneWhileHeld).as("start returned while x is still reading").isFalse()
            );

            // When
            storage.answerReadsOf(X);

            // Then
            assertThat(start).as("the start once the read of x answered").succeedsWithin(BOUND);
            String writtenAfterwards = write();
            boolean xDelivered = becomes(() -> got(X, writtenAfterwards));
            assertAll(
                    () -> assertThat(xDelivered).as("x got an event written once the start returned").isTrue(),
                    () -> assertThat(wrapped.resumed).as("resumes in the live delegate").containsExactlyInAnyOrder(W, X, Y),
                    () -> assertThat(levelsTheThreadStartFailureWasLoggedAt()).as("levels the thread failures were logged at").containsExactly(Level.WARN, Level.WARN, Level.WARN)
            );
        }

        /**
         * A resume without a thread runs on a virtual thread of its own, which needs no native thread. It waits for its
         * read there, so a pending read holds up no other resume, and the start still returns only once every resume has.
         */
        // Run once with each read answering first, since the order the start resumes x and y in is not fixed
        @ParameterizedTest(name = "when the read of {0} answers first")
        @ValueSource(strings = {X, Y})
        void a_resume_without_a_thread_does_not_wait_for_another_whose_read_is_pending(String answeredFirst) throws InterruptedException {
            // Given neither read answers, and neither x nor y gets a thread
            String stillReading = answeredFirst.equals(X) ? Y : X;
            givenPaused(X, Y);
            storage.holdReadsOf(X);
            storage.holdReadsOf(Y);
            ThreadsThatCannotAllBeStarted threads = new ThreadsThatCannotAllBeStarted(Set.of(1, 2), 2);
            model.startResumeThreads = threads;

            // When
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            boolean threadAskedForEachResume = threads.allAskedFor.await(BOUND.toSeconds(), TimeUnit.SECONDS);
            storage.answerReadsOf(answeredFirst);
            boolean answeredRunningWhileHeld = becomes(() -> inMemory.isRunning(answeredFirst), Duration.ofSeconds(5));
            boolean otherPausedWhileHeld = inMemory.isPaused(stillReading);
            boolean startDoneWhileHeld = start.isDone();
            String writtenWhileHeld = write();
            boolean answeredDelivered = becomes(() -> got(answeredFirst, writtenWhileHeld), Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(threadAskedForEachResume).as("a thread was asked for each of the two resumes").isTrue(),
                    () -> assertThat(answeredRunningWhileHeld).as("%s runs while %s is still reading", answeredFirst, stillReading).isTrue(),
                    () -> assertThat(answeredDelivered).as("%s got an event written while %s is still reading", answeredFirst, stillReading).isTrue(),
                    () -> assertThat(otherPausedWhileHeld).as("%s paused while its read has not answered", stillReading).isTrue(),
                    () -> assertThat(startDoneWhileHeld).as("start returned while %s is still reading", stillReading).isFalse()
            );

            // When
            storage.answerReadsOf(stillReading);

            // Then
            assertThat(start).as("the start once both reads answered").succeedsWithin(BOUND);
            String writtenAfterwards = write();
            boolean otherDelivered = becomes(() -> got(stillReading, writtenAfterwards));
            assertAll(
                    () -> assertThat(otherDelivered).as("%s got an event written once the start returned", stillReading).isTrue(),
                    () -> assertThat(wrapped.resumed).as("resumes in the live delegate").containsExactlyInAnyOrder(X, Y),
                    () -> assertThat(levelsTheThreadStartFailureWasLoggedAt()).as("levels the thread failures were logged at").containsExactly(Level.WARN, Level.WARN)
            );
        }
    }

    private void givenPaused(String... subscriptionIds) {
        for (String id : subscriptionIds) {
            model.subscribe(id, null, StartAt.dynamic(() -> null), event -> delivered.computeIfAbsent(id, key -> new CopyOnWriteArrayList<>()).add(event.getId()));
            model.pauseSubscription(id);
        }
    }

    // Holds the claims from this thread while the start takes its turn, and until it has asked for the threads. Answers
    // whether it asked for them within atMost. A resume gives up on a claim held for too long, so atMost stays short for
    // a start that waits for no read
    private boolean whileClaimed(Duration atMost, Runnable makeTheStart, ThreadsThatCannotAllBeStarted threads, String... subscriptionIds) throws InterruptedException {
        List<AbstractCatchupSubscriptionModel.Claim> claims = Arrays.stream(subscriptionIds).map(id -> model.claim(id)).toList();
        try {
            makeTheStart.run();
            return threads.allAskedFor.await(atMost.toSeconds(), TimeUnit.SECONDS);
        } finally {
            claims.forEach(AbstractCatchupSubscriptionModel.Claim::close);
        }
    }

    private void givenTheActionOfAStartsTheModel() {
        givenTheActionOfACalls(() -> model.start(true));
    }

    private void givenTheActionOfAStartsTheModelAndThenPausesZ() {
        model.subscribe(Z, null, StartAt.now(), event -> {
        });
        givenTheActionOfACalls(() -> {
            model.start(true);
            model.pauseSubscription(Z);
        });
    }

    private void givenTheActionOfACalls(Runnable calls) {
        model.subscribe(A, null, StartAt.now(), event -> {
            if (actionOfACalled.compareAndSet(false, true)) {
                calls.run();
            }
        });
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private boolean got(String subscriptionId, String eventId) {
        return Collections.frequency(delivered.getOrDefault(subscriptionId, List.of()), eventId) == 1;
    }

    private List<Level> levelsTheThreadStartFailureWasLoggedAt() {
        return List.copyOf(logged.list).stream()
                .filter(event -> event.getThrowableProxy() instanceof ThrowableProxy proxy && proxy.getThrowable() == threadStartFailure)
                .map(ILoggingEvent::getLevel)
                .toList();
    }

    private static boolean becomes(BooleanSupplier condition) {
        return becomes(condition, BOUND);
    }

    private static boolean becomes(BooleanSupplier condition, Duration atMost) {
        try {
            await().atMost(atMost).until(condition::getAsBoolean);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Numbers the threads asked for from 1. Those in failing throw from start(), and those in held run nothing until
    // heldThreadsMayRun is counted down
    private final class ThreadsThatCannotAllBeStarted implements ThreadFactory {
        private final Set<Integer> failing;
        private final Set<Integer> held;
        private final CountDownLatch allAskedFor;
        private final AtomicInteger asked = new AtomicInteger();

        private ThreadsThatCannotAllBeStarted(Set<Integer> failing, int resumes) {
            this(failing, resumes, Set.of());
        }

        private ThreadsThatCannotAllBeStarted(Set<Integer> failing, int resumes, Set<Integer> held) {
            this.failing = failing;
            this.held = held;
            this.allAskedFor = new CountDownLatch(resumes);
        }

        @Override
        public Thread newThread(Runnable task) {
            int number = asked.incrementAndGet();
            allAskedFor.countDown();
            if (failing.contains(number)) {
                return new Thread(task) {
                    @Override
                    public void start() {
                        throw threadStartFailure;
                    }
                };
            }
            return Thread.ofPlatform().daemon().unstarted(() -> {
                if (held.contains(number)) {
                    HookedSubscriptionModel.awaitLatch(heldThreadsMayRun);
                }
                task.run();
            });
        }
    }

    private static final class Storage extends InMemoryCheckpointStorage {
        private final Map<String, CountDownLatch> heldReads = new ConcurrentHashMap<>();

        private void holdReadsOf(String subscriptionId) {
            heldReads.put(subscriptionId, new CountDownLatch(1));
        }

        private void answerReadsOf(String subscriptionId) {
            heldReads.get(subscriptionId).countDown();
        }

        private void answerAllReads() {
            heldReads.values().forEach(CountDownLatch::countDown);
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            CountDownLatch held = heldReads.get(subscriptionId);
            if (held != null) {
                try {
                    held.await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }
    }
}
