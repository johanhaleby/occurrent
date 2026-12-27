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
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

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
    private static final String START_POSITION_THREAD = "occurrent-reactor-durable-dynamic-start-position";

    private final CountDownLatch release = new CountDownLatch(1);
    private final AtomicInteger calls = new AtomicInteger();
    // A permit for each call of the stuck function and for each start that logs it waits for an earlier call
    private final Semaphore askedOrWaiting = new Semaphore(0);
    private final Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorDurableSubscriptionModel.class);
    private final WaitsLogged waitsLogged = new WaitsLogged();
    private final RecordingSubscriptionModel delegate = new RecordingSubscriptionModel("global");
    private final ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(delegate, new InMemoryCheckpointStorage());
    private Set<Thread> threadsBeforeTheTest;

    @BeforeEach
    void recordThreadsAndLogs() {
        threadsBeforeTheTest = startPositionThreads();
        waitsLogged.start();
        modelLogger.addAppender(waitsLogged);
    }

    @AfterEach
    void releaseAndShutdown() {
        release.countDown();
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
        assertThat(newStartPositionThreads()).as("live threads asking a start position").hasSize(1);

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
        assertThat(newStartPositionThreads()).as("live threads asking a start position").hasSize(1);
        assertThat(calls.get()).as("calls of the start position").isEqualTo(1);
    }

    @Test
    void a_cancel_while_a_start_waits_for_an_earlier_call_keeps_the_start_position_from_being_asked_again() throws InterruptedException {
        model.subscribe("a", null, stuckUntilReleased(), __ -> Mono.empty());
        awaitAskedOrWaiting();
        model.pauseSubscription("a");
        model.resumeSubscription("a");
        awaitAskedOrWaiting();

        model.cancelSubscription("a").block(TIMEOUT);
        release.countDown();
        // A start position asked again after the stuck call returns gets a thread before that call's thread ends
        for (Thread thread : newStartPositionThreads()) {
            thread.join(TIMEOUT.toMillis());
        }

        assertThat(newStartPositionThreads()).as("live threads asking a start position").isEmpty();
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
        StartAt healthy = StartAt.dynamic(() -> {
            healthyCalls.incrementAndGet();
            return StartAt.checkpoint(new StringBasedCheckpoint("healthy"));
        });
        model.subscribe("a", null, stuckUntilReleased(), event -> Mono.fromRunnable(() -> deliveredToCancelled.add(event.getId())));
        awaitAskedOrWaiting();
        List<Thread> stuckThreads = newStartPositionThreads();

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

    private static CloudEvent eventWithId(String id) {
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("event-" + id));
    }

    private void awaitAskedOrWaiting() throws InterruptedException {
        assertThat(askedOrWaiting.tryAcquire(TIMEOUT.toMillis(), MILLISECONDS)).as("whether the start position was asked or a start waits for an earlier call").isTrue();
    }

    // Blocks until the test releases it, and ignores interruption, as a call stuck on a socket read does
    private StartAt stuckUntilReleased() {
        return StartAt.dynamic(() -> {
            calls.incrementAndGet();
            askedOrWaiting.release();
            long deadline = System.nanoTime() + LONGEST_BLOCK.toNanos();
            boolean interrupted = false;
            while (true) {
                try {
                    release.await(deadline - System.nanoTime(), NANOSECONDS);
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

    private List<Thread> newStartPositionThreads() {
        return startPositionThreads().stream().filter(thread -> !threadsBeforeTheTest.contains(thread)).toList();
    }

    private static Set<Thread> startPositionThreads() {
        return Set.copyOf(Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.isAlive() && thread.getName().equals(START_POSITION_THREAD))
                .toList());
    }

    // Gives a permit for each WARN that a start waits for an earlier call of its start position
    private final class WaitsLogged extends AppenderBase<ILoggingEvent> {
        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel().equals(Level.WARN) && event.getFormattedMessage().startsWith("Subscription a waits for an earlier call of its start position")) {
                askedOrWaiting.release();
            }
        }
    }
}
