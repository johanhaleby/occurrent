/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.subscription.reactor.durable;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A dynamic {@link StartAt} is asked on a thread of the model's own, and a pause cannot stop a function that blocks
 * and ignores interruption. A later start of the same subscription waits for that call to return instead of asking
 * the function again on another thread, so a loop that pauses and resumes a stuck subscription does not pile up
 * threads.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelOneStartPositionCallAtATimeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // Longer than every wait of a test, so a stuck function returns only once a test releases it
    private static final Duration LONGEST_BLOCK = Duration.ofSeconds(15);
    private static final String START_POSITION_THREAD_PREFIX = "occurrent-reactor-durable-dynamic-start-position-";

    private final CountDownLatch release = new CountDownLatch(1);
    // Releases the first of two stuck calls alone
    private final CountDownLatch releaseFirst = new CountDownLatch(1);
    private final AtomicInteger calls = new AtomicInteger();
    // A permit for each call of the stuck function and for each start that logs it waits for an earlier call
    private final Semaphore askedOrWaiting = new Semaphore(0);
    private final Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorDurableSubscriptionModel.class);
    private final WaitsLogged waitsLogged = new WaitsLogged();
    private final RecordingSubscriptionModel delegate = new RecordingSubscriptionModel("global");
    private final ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(delegate, new InMemoryCheckpointStorage());
    // Virtual threads are not listed by the JVM, so each one records itself when it calls a function or logs a wait
    private final Set<Thread> seenThreads = ConcurrentHashMap.newKeySet();

    @BeforeEach
    void recordLogs() {
        waitsLogged.start();
        modelLogger.addAppender(waitsLogged);
    }

    @AfterEach
    void releaseAndShutdown() {
        release.countDown();
        releaseFirst.countDown();
        modelLogger.detachAppender(waitsLogged);
        model.shutdown();
    }

    @Test
    void pausing_and_resuming_a_subscription_whose_start_position_is_stuck_asks_it_once_and_starts_once_it_returns() throws InterruptedException {
        model.subscribe("a", null, stuckUntilReleased(), __ -> Mono.empty());
        awaitAskedOrWaiting();

        for (int attempt = 0; attempt < 4; attempt++) {
            model.pauseSubscription("a");
            model.resumeSubscription("a");
            awaitAskedOrWaiting();
        }
        model.pauseSubscription("a");
        Subscription last = model.resumeSubscription("a");
        awaitAskedOrWaiting();

        assertThat(calls.get()).as("calls of the start position before it returns").isEqualTo(1);
        assertThat(liveStartPositionThreads()).as("live threads asking a start position").hasSize(1);

        release.countDown();
        last.waitUntilStarted().block(TIMEOUT);

        assertThat(model.isRunning("a")).isTrue();
        assertThat(delegate.startedAt).extracting(StartAt::toString).containsExactly("stored");
    }

    @Test
    void a_stuck_start_position_of_one_subscription_does_not_hold_up_the_start_of_another() throws InterruptedException {
        model.subscribe("a", null, stuckUntilReleased(), __ -> Mono.empty());
        awaitAskedOrWaiting();

        model.subscribe("b", null, StartAt.checkpoint(new StringBasedCheckpoint("concrete")), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);

        assertThat(model.isRunning("b")).isTrue();
        assertThat(liveStartPositionThreads()).as("live threads asking a start position").hasSize(1);
        assertThat(calls.get()).as("calls of the start position").isEqualTo(1);
    }

    @Test
    void a_cancel_while_a_start_waits_for_an_earlier_call_keeps_the_start_position_from_being_asked_again() throws InterruptedException {
        model.subscribe("a", null, stuckUntilReleased(), __ -> Mono.empty());
        awaitAskedOrWaiting();
        model.pauseSubscription("a");
        model.resumeSubscription("a");
        awaitAskedOrWaiting();
        List<Thread> stuckThreads = liveStartPositionThreads();
        assertThat(stuckThreads).as("threads in the stuck call").hasSize(1);

        model.cancelSubscription("a").block(TIMEOUT);
        release.countDown();
        // A start position asked again after the stuck call returns gets a thread before that call's thread ends
        stuckThreads.get(0).join(TIMEOUT.toMillis());

        assertThat(liveStartPositionThreads()).as("live threads asking a start position").isEmpty();
        // A thread asked again may not have called the function yet, but it has taken a number
        AtomicReference<Thread> probe = new AtomicReference<>();
        model.subscribe("probe", null, StartAt.dynamic(() -> {
            probe.set(Thread.currentThread());
            return StartAt.checkpoint(new StringBasedCheckpoint("probe"));
        }), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
        assertThat(threadNumber(probe.get())).as("number of the next thread to ask a start position").isEqualTo(threadNumber(stuckThreads.get(0)) + 1);
        assertThat(calls.get()).as("calls of the start position").isEqualTo(1);
    }

    @Test
    void a_subscribe_after_a_cancel_asks_its_own_start_position_at_once_while_the_cancelled_one_is_still_stuck() throws InterruptedException {
        // Replays, so the event reaches any subscribe of the wrapped model however late it comes
        Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
        delegate.events = written.asFlux();
        List<String> deliveredToCancelled = new CopyOnWriteArrayList<>();
        BlockingQueue<String> deliveredToResubscribed = new LinkedBlockingQueue<>();
        AtomicInteger healthyCalls = new AtomicInteger();
        StartAt healthy = healthyStartPosition(healthyCalls);
        model.subscribe("a", null, stuckUntilReleased(), event -> Mono.fromRunnable(() -> deliveredToCancelled.add(event.getId())));
        awaitAskedOrWaiting();
        List<Thread> stuckThreads = liveStartPositionThreads();

        model.cancelSubscription("a").block(TIMEOUT);
        Subscription resubscribed = model.subscribe("a", null, healthy, event -> Mono.fromRunnable(() -> deliveredToResubscribed.add(event.getId())));

        assertThatCode(() -> resubscribed.waitUntilStarted().block(TIMEOUT)).as("start of the new subscription while the cancelled call is stuck").doesNotThrowAnyException();
        assertThat(stuckThreads).as("threads still in the cancelled call").hasSize(1).allMatch(Thread::isAlive);
        written.tryEmitNext(eventWithId("1"));
        assertThat(deliveredToResubscribed.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("event delivered to the new action").isEqualTo("1");
        assertThat(healthyCalls.get()).as("calls of the new start position").isEqualTo(1);

        release.countDown();
        for (Thread thread : stuckThreads) {
            thread.join(TIMEOUT.toMillis());
        }

        assertThat(stuckThreads).as("threads of the cancelled call after it returned").noneMatch(Thread::isAlive);
        assertThat(deliveredToResubscribed.poll(500, MILLISECONDS)).as("further event delivered to the new action").isNull();
        assertThat(deliveredToCancelled).as("events delivered to the cancelled action").isEmpty();
        assertThat(healthyCalls.get()).as("calls of the new start position after the cancelled call returned").isEqualTo(1);
        assertThat(delegate.startedAt).extracting(StartAt::toString).containsExactly("healthy");
    }

    @Test
    void a_subscribe_does_not_ask_its_start_position_while_two_calls_of_cancelled_subscribes_have_not_returned() throws InterruptedException {
        // Given
        leaveTwoCallsOfAOutstanding();
        AtomicInteger healthyCalls = new AtomicInteger();

        // When
        Subscription third = model.subscribe("a", null, healthyStartPosition(healthyCalls), __ -> Mono.empty());

        // Then
        CompletableFuture<Void> started = third.waitUntilStarted().toFuture();
        assertThatThrownBy(() -> started.get(500, MILLISECONDS)).as("start of the subscription while both calls are outstanding").isInstanceOf(TimeoutException.class);
        assertThat(healthyCalls.get()).as("calls of the healthy start position").isZero();
        assertThat(calls.get()).as("calls of the stuck start positions").isEqualTo(2);
        assertThat(liveStartPositionThreads()).as("live threads asking a start position").hasSize(2);
    }

    @Test
    void a_subscription_with_two_outstanding_start_position_calls_does_not_hold_up_the_start_of_another() throws InterruptedException {
        // Given
        Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
        delegate.events = written.asFlux();
        BlockingQueue<String> deliveredToB = new LinkedBlockingQueue<>();
        leaveTwoCallsOfAOutstanding();
        Subscription third = model.subscribe("a", null, healthyStartPosition(new AtomicInteger()), __ -> Mono.empty());
        CompletableFuture<Void> started = third.waitUntilStarted().toFuture();
        assertThatThrownBy(() -> started.get(500, MILLISECONDS)).as("start of the subscription while both calls are outstanding").isInstanceOf(TimeoutException.class);

        // When
        Subscription b = model.subscribe("b", null, healthyStartPosition(new AtomicInteger()), event -> Mono.fromRunnable(() -> deliveredToB.add(event.getId())));

        // Then
        assertThatCode(() -> b.waitUntilStarted().block(TIMEOUT)).as("start of the other subscription").doesNotThrowAnyException();
        written.tryEmitNext(eventWithId("1"));
        assertThat(deliveredToB.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("event delivered to the other action").isEqualTo("1");
    }

    @Test
    void a_subscribe_that_finds_two_outstanding_calls_waits_and_starts_once_one_of_them_returns() throws InterruptedException {
        // Given
        Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
        delegate.events = written.asFlux();
        BlockingQueue<String> delivered = new LinkedBlockingQueue<>();
        AtomicInteger healthyCalls = new AtomicInteger();
        leaveTwoCallsOfAOutstanding();
        Subscription third = model.subscribe("a", null, healthyStartPosition(healthyCalls), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
        CompletableFuture<Void> started = third.waitUntilStarted().toFuture();
        assertThatThrownBy(() -> started.get(500, MILLISECONDS)).as("start of the subscription while both calls are outstanding").isInstanceOf(TimeoutException.class);
        assertThat(healthyCalls.get()).as("calls of the healthy start position while both calls are outstanding").isZero();

        // When
        releaseFirst.countDown();

        // Then
        assertThatCode(() -> started.get(TIMEOUT.toMillis(), MILLISECONDS)).as("start of the waiting subscribe once a call returned").doesNotThrowAnyException();
        written.tryEmitNext(eventWithId("1"));
        assertThat(delivered.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("event delivered to the action").isEqualTo("1");
        assertThat(healthyCalls.get()).as("calls of the healthy start position").isEqualTo(1);
        assertThat(model.isRunning("a")).isTrue();
    }

    @Test
    void a_cancel_of_a_subscribe_that_waits_for_one_of_two_outstanding_calls_keeps_its_start_position_from_being_asked() throws InterruptedException {
        // Given
        Sinks.Many<CloudEvent> written = Sinks.many().replay().all();
        delegate.events = written.asFlux();
        BlockingQueue<String> delivered = new LinkedBlockingQueue<>();
        AtomicInteger healthyCalls = new AtomicInteger();
        Thread firstCall = leaveTwoCallsOfAOutstanding();
        model.subscribe("a", null, healthyStartPosition(healthyCalls), event -> Mono.fromRunnable(() -> delivered.add(event.getId())));
        awaitAskedOrWaiting();

        // When
        model.cancelSubscription("a").block(TIMEOUT);
        releaseFirst.countDown();
        firstCall.join(TIMEOUT.toMillis());

        // Then
        assertThat(firstCall.isAlive()).as("thread of the released call").isFalse();
        written.tryEmitNext(eventWithId("1"));
        assertThat(delivered.poll(500, MILLISECONDS)).as("event delivered to the cancelled action").isNull();
        assertThat(healthyCalls.get()).as("calls of the healthy start position").isZero();
        assertThat(model.isRunning("a")).isFalse();
        assertThat(delegate.startedAt).extracting(StartAt::toString).doesNotContain("healthy");
    }

    // Leaves two calls of "a" outstanding, each from a cancelled subscribe, and returns the thread of the first one
    private Thread leaveTwoCallsOfAOutstanding() throws InterruptedException {
        model.subscribe("a", null, stuckUntil(releaseFirst), __ -> Mono.empty());
        awaitAskedOrWaiting();
        List<Thread> firstCall = liveStartPositionThreads();
        assertThat(firstCall).as("thread of the first call").hasSize(1);
        model.cancelSubscription("a").block(TIMEOUT);
        model.subscribe("a", null, stuckUntilReleased(), __ -> Mono.empty());
        awaitAskedOrWaiting();
        model.cancelSubscription("a").block(TIMEOUT);
        return firstCall.get(0);
    }

    private StartAt healthyStartPosition(AtomicInteger healthyCalls) {
        return StartAt.dynamic(() -> {
            seenThreads.add(Thread.currentThread());
            healthyCalls.incrementAndGet();
            return StartAt.checkpoint(new StringBasedCheckpoint("healthy"));
        });
    }

    private static CloudEvent eventWithId(String id) {
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("event-" + id));
    }

    private void awaitAskedOrWaiting() throws InterruptedException {
        assertThat(askedOrWaiting.tryAcquire(TIMEOUT.toMillis(), MILLISECONDS)).as("whether the start position was asked or a start waits for an earlier call").isTrue();
    }

    // Blocks until the test releases it, and ignores interruption, as a call stuck on a socket read does
    private StartAt stuckUntilReleased() {
        return stuckUntil(release);
    }

    private StartAt stuckUntil(CountDownLatch latch) {
        return StartAt.dynamic(() -> {
            seenThreads.add(Thread.currentThread());
            calls.incrementAndGet();
            askedOrWaiting.release();
            long deadline = System.nanoTime() + LONGEST_BLOCK.toNanos();
            boolean interrupted = false;
            while (true) {
                try {
                    latch.await(deadline - System.nanoTime(), NANOSECONDS);
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return StartAt.checkpoint(new StringBasedCheckpoint("stored"));
        });
    }

    private List<Thread> liveStartPositionThreads() {
        return seenThreads.stream()
                .filter(thread -> thread.isAlive() && thread.getName().startsWith(START_POSITION_THREAD_PREFIX))
                .toList();
    }

    // Counted over the whole JVM, one number for each thread the model creates to ask a start position
    private static long threadNumber(Thread thread) {
        return Long.parseLong(thread.getName().substring(START_POSITION_THREAD_PREFIX.length()));
    }

    // Gives a permit for each WARN that a start waits for an earlier call of its start position
    private final class WaitsLogged extends AppenderBase<ILoggingEvent> {
        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel().equals(Level.WARN) && event.getFormattedMessage().startsWith("Subscription a waits for an earlier call of its start position")) {
                // A start that waits on a thread of its own is counted with the threads asking
                seenThreads.add(Thread.currentThread());
                askedOrWaiting.release();
            }
        }
    }
}
