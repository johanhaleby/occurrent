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

package org.occurrent.broker.kafka.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.kafka.common.KafkaException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Owner;
import org.occurrent.broker.kafka.blocking.KafkaSourceContract.Spec;
import org.occurrent.broker.kafka.blocking.MockedKafkaClients.Blocker;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.broker.kafka.blocking.KafkaSourceContract.TIMEOUT;

/**
 * What a failed build of a Kafka source reports, and what it closes, when the consumer and the parking producer it
 * made are stand-ins whose {@code close()} a test controls. No broker is involved. A refusal is made the way it is
 * made for real: the owner's live feed was told it is ready and its catch-up read the store, so the build's own ready
 * is the late one. Written once for both source types. A concrete subclass says how to make an owner.
 */
public abstract class AbstractKafkaSourceTeardownContract {

    private static final String PARKING_TOPIC = "parking-topic";

    private final List<Owner> owners = new CopyOnWriteArrayList<>();
    private final List<BuildRun> runs = new CopyOnWriteArrayList<>();
    private final List<Blocker> blockers = new CopyOnWriteArrayList<>();

    protected abstract Owner newOwner();

    private Owner owner() {
        Owner owner = newOwner();
        owners.add(owner);
        return owner;
    }

    @AfterEach
    public void releaseEverythingThatIsHeld() {
        blockers.forEach(Blocker::release);
        runs.forEach(BuildRun::close);
        owners.forEach(Owner::shutdown);
    }

    @Test
    public void T43_a_consumer_close_that_throws_is_carried_by_the_refusal_as_suppressed_and_runs_on_the_loop_thread() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        RuntimeException closeFailure = new KafkaException("the consumer close failed");
        MockedKafkaClients clients = new MockedKafkaClients().onConsumerClose(() -> {
            throw closeFailure;
        });
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        Throwable thrown = build(owner, spec().loopThreadFactory(loop), clients).awaitFailure();

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasMessageStartingWith(owner.sourceType() + " for group \"");
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal").containsExactly(closeFailure);
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(loop.thread());
    }

    @Test
    public void T43_a_consumer_close_that_throws_an_error_is_carried_by_the_refusal_as_suppressed_and_ends_the_loop_thread_with_it() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        Error closeFailure = new TestError("the consumer close failed hard");
        MockedKafkaClients clients = new MockedKafkaClients().onConsumerClose(() -> {
            throw closeFailure;
        });
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        Throwable thrown = build(owner, spec().loopThreadFactory(loop), clients).awaitFailure();

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal").containsExactly(closeFailure);
        assertThat(loop.hasEnded()).as("the loop thread has ended").isTrue();
        assertThat(loop.diedWith()).as("what the loop thread died with").isSameAs(closeFailure);
    }

    @Test
    public void T43_a_consumer_close_that_blocks_past_closeTimeout_adds_a_note_that_names_the_loop_thread_that_holds_the_consumer() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        Blocker blocked = blocker();
        MockedKafkaClients clients = new MockedKafkaClients().onConsumerClose(blocked);
        LoopThreads loop = new LoopThreads("teardown-loop");
        Duration closeTimeout = Duration.ofMillis(200);

        // When
        Throwable thrown = build(owner, spec().closeTimeout(closeTimeout).loopThreadFactory(loop), clients).awaitFailure();

        // Then
        await("the loop thread is inside the consumer close").atMost(TIMEOUT).until(blocked::hasEntered);
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal").singleElement().satisfies(note ->
                assertThat(note).isExactlyInstanceOf(IllegalStateException.class)
                        .hasMessage("The consumer close was not reported within closeTimeout (" + closeTimeout + "), thread \"teardown-loop\" holds the consumer."));
        blocked.release();
        assertThat(loop.hasEnded()).as("the loop thread ended once the close was released").isTrue();
    }

    @Test
    public void T43_a_build_interrupted_while_it_waits_for_the_consumer_close_throws_the_refusal_with_a_note_and_keeps_its_interrupt_flag() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        Blocker blocked = blocker();
        MockedKafkaClients clients = new MockedKafkaClients().onConsumerClose(blocked);
        LoopThreads loop = new LoopThreads("teardown-loop");
        BuildRun run = build(owner, spec().closeTimeout(Duration.ofHours(1)).loopThreadFactory(loop), clients);
        await().atMost(TIMEOUT).until(() -> run.isWaitingForTheConsumerClose() && blocked.hasEntered());

        // When
        run.interruptTheBuild();
        Throwable thrown = run.awaitFailure();

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal").singleElement().satisfies(note -> {
            assertThat(note).isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage("The build was interrupted while it waited for thread \"teardown-loop\" to close the consumer, so the close was not waited for.");
            assertThat(note).hasCauseInstanceOf(InterruptedException.class);
        });
        assertThat(run.interruptFlagWhenTheBuildEnded()).as("the interrupt flag of the build's thread").isTrue();
        blocked.release();
        assertThat(loop.hasEnded()).as("the loop thread ended once the close was released").isTrue();
    }

    @Test
    public void T43_a_parking_producer_whose_close_throws_leaves_the_refusal_without_it_and_the_failure_is_logged() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        RuntimeException producerFailure = new KafkaException("the producer close failed");
        MockedKafkaClients clients = new MockedKafkaClients().onProducerClose(() -> {
            throw producerFailure;
        });
        LoopThreads loop = new LoopThreads("teardown-loop");
        ch.qos.logback.classic.Logger sourceLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(owner.sourceClass());
        ListAppender<ILoggingEvent> log = new ListAppender<>();
        log.start();
        sourceLogger.addAppender(log);

        try {
            // When
            Throwable thrown = build(owner, spec().parkingTopic(PARKING_TOPIC).loopThreadFactory(loop), clients).awaitFailure();
            assertThat(loop.hasEnded()).as("the loop thread has ended").isTrue();

            // Then
            assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
            assertThat(thrown.getSuppressed()).as("suppressed on the refusal").isEmpty();
            assertThat(clients.producerClosedOn()).as("threads that closed the parking producer").containsExactly(loop.thread());
            assertThat(log.list).as("what the source logged").anySatisfy(logged -> {
                assertThat(logged.getLevel()).isEqualTo(Level.WARN);
                assertThat(logged.getFormattedMessage()).contains("Failed to close the parking producer");
                assertThat(logged.getThrowableProxy().getMessage()).isEqualTo("the producer close failed");
            });
        } finally {
            sourceLogger.detachAppender(log);
            log.stop();
        }
    }

    @Test
    public void T43_a_parking_producer_whose_close_blocks_does_not_hold_the_refusal_back_and_the_consumer_is_closed_before_it() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        Blocker blocked = blocker();
        MockedKafkaClients clients = new MockedKafkaClients().onProducerClose(blocked);
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        Throwable thrown = build(owner, spec().parkingTopic(PARKING_TOPIC).closeTimeout(Duration.ofHours(1)).loopThreadFactory(loop), clients).awaitFailure();

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal, so no note that the consumer is open").isEmpty();
        await("the loop thread is inside the parking producer's close").atMost(TIMEOUT).until(blocked::hasEntered);
        assertThat(clients.closeOrder()).as("the order the closes started in").containsExactly("consumer close", "producer close");
        blocked.release();
        assertThat(loop.hasEnded()).as("the loop thread ended once the close was released").isTrue();
    }

    @Test
    public void T43_a_parking_producer_whose_close_throws_an_error_leaves_the_refusal_without_a_note_and_the_consumer_was_closed_on_the_loop_thread() throws Exception {
        // Given
        Owner owner = owner();
        owner.readyAndCatchUp();
        Error producerFailure = new TestError("the producer close failed hard");
        MockedKafkaClients clients = new MockedKafkaClients().onProducerClose(() -> {
            throw producerFailure;
        });
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        Throwable thrown = build(owner, spec().parkingTopic(PARKING_TOPIC).loopThreadFactory(loop), clients).awaitFailure();

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("suppressed on the refusal").isEmpty();
        assertThat(loop.hasEnded()).as("the loop thread has ended").isTrue();
        assertThat(loop.diedWith()).as("what the loop thread died with").isSameAs(producerFailure);
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(loop.thread());
    }

    @Test
    public void T43_an_error_from_subscribe_before_the_loop_thread_started_is_thrown_unchanged_after_the_builders_own_thread_closed_the_consumer() throws Exception {
        // Given
        Owner owner = owner();
        Error subscribeFailure = new TestError("subscribe failed hard");
        MockedKafkaClients clients = new MockedKafkaClients().onSubscribe(() -> {
            throw subscribeFailure;
        });
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        BuildRun run = build(owner, spec().loopThreadFactory(loop), clients);
        Throwable thrown = run.awaitFailure();

        // Then
        assertThat(thrown).isSameAs(subscribeFailure);
        assertThat(thrown.getSuppressed()).as("suppressed on the failure").isEmpty();
        assertThat(loop.thread()).as("the loop thread the source asked for").isNull();
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(run.thread());
    }

    @Test
    public void T43_a_subscribe_that_fails_after_the_parking_producer_was_made_closes_both_and_suppresses_the_consumers_close_failure() throws Exception {
        // Given
        Owner owner = owner();
        RuntimeException subscribeFailure = new IllegalStateException("subscribe failed");
        RuntimeException consumerCloseFailure = new KafkaException("the consumer close failed");
        MockedKafkaClients clients = new MockedKafkaClients()
                .onSubscribe(() -> {
                    throw subscribeFailure;
                })
                .onConsumerClose(() -> {
                    throw consumerCloseFailure;
                });
        LoopThreads loop = new LoopThreads("teardown-loop");

        // When
        BuildRun run = build(owner, spec().parkingTopic(PARKING_TOPIC).loopThreadFactory(loop), clients);
        Throwable thrown = run.awaitFailure();

        // Then
        assertThat(thrown).isSameAs(subscribeFailure);
        assertThat(thrown.getSuppressed()).as("suppressed on the failure").containsExactly(consumerCloseFailure);
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(run.thread());
        assertThat(clients.producerClosedOn()).as("threads that closed the parking producer").containsExactly(run.thread());
    }

    @Test
    public void T43_a_loop_thread_that_cannot_start_leaves_both_closes_to_the_build_and_suppresses_both_failures_in_the_order_they_ran() throws Exception {
        // Given
        Owner owner = owner();
        RuntimeException startFailure = new IllegalStateException("the loop thread cannot start");
        RuntimeException consumerCloseFailure = new KafkaException("the consumer close failed");
        Error producerCloseFailure = new TestError("the producer close failed hard");
        MockedKafkaClients clients = new MockedKafkaClients()
                .onConsumerClose(() -> {
                    throw consumerCloseFailure;
                })
                .onProducerClose(() -> {
                    throw producerCloseFailure;
                });
        LoopThreads loop = new LoopThreads("teardown-loop").failToStartWith(startFailure);

        // When
        BuildRun run = build(owner, spec().parkingTopic(PARKING_TOPIC).loopThreadFactory(loop), clients);
        Throwable thrown = run.awaitFailure();

        // Then
        assertThat(thrown).isSameAs(startFailure);
        assertThat(thrown.getSuppressed()).as("suppressed on the failure, in the order the closes ran").containsExactly(consumerCloseFailure, producerCloseFailure);
        assertThat(clients.closeOrder()).as("the order the closes started in").containsExactly("consumer close", "producer close");
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(run.thread());
        assertThat(clients.producerClosedOn()).as("threads that closed the parking producer").containsExactly(run.thread());
        assertThat(owner.isLiveFeedReady()).as("live feed ready after a build that never reached its ready").isFalse();
    }

    @Test
    public void T43_a_loop_thread_that_cannot_start_because_of_an_error_throws_that_error_after_the_consumer_was_closed_by_the_build() throws Exception {
        // Given
        Owner owner = owner();
        Error startFailure = new TestError("the loop thread cannot start");
        MockedKafkaClients clients = new MockedKafkaClients();
        LoopThreads loop = new LoopThreads("teardown-loop").failToStartWith(startFailure);

        // When
        BuildRun run = build(owner, spec().loopThreadFactory(loop), clients);
        Throwable thrown = run.awaitFailure();

        // Then
        assertThat(thrown).isSameAs(startFailure);
        assertThat(thrown.getSuppressed()).as("suppressed on the failure").isEmpty();
        assertThat(clients.consumerClosedOn()).as("threads that closed the consumer").containsExactly(run.thread());
    }

    private static Spec spec() {
        return new Spec("localhost:1", "group-" + UUID.randomUUID(), "teardown-topic");
    }

    private Blocker blocker() {
        Blocker blocker = new Blocker();
        blockers.add(blocker);
        return blocker;
    }

    private BuildRun build(Owner owner, Spec spec, MockedKafkaClients clients) {
        BuildRun run = new BuildRun(owner, spec, clients);
        runs.add(run);
        return run;
    }

    private static final class TestError extends Error {
        private TestError(String message) {
            super(message);
        }
    }

    /**
     * A build on a thread of its own, since the stand-ins are made on the thread that constructs the consumer and a
     * test may need to interrupt the build. The thread keeps the stand-ins' scope open until the run is closed.
     */
    private static final class BuildRun implements AutoCloseable {

        private final CountDownLatch finished = new CountDownLatch(1);
        private final CountDownLatch mayClose = new CountDownLatch(1);
        private final Thread builder;
        private volatile Throwable failure;
        private volatile boolean interruptFlagWhenTheBuildEnded;

        private BuildRun(Owner owner, Spec spec, MockedKafkaClients clients) {
            this.builder = new Thread(() -> {
                try (MockedKafkaClients.Scope ignored = clients.open()) {
                    try {
                        owner.build(spec);
                    } catch (Throwable t) {
                        failure = t;
                    }
                    interruptFlagWhenTheBuildEnded = Thread.interrupted();
                    finished.countDown();
                    awaitUninterruptibly(mayClose);
                }
            }, "teardown-builder");
            this.builder.setDaemon(true);
            this.builder.start();
        }

        Throwable awaitFailure() throws InterruptedException {
            assertThat(finished.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the build ended").isTrue();
            assertThat(failure).as("what the build threw").isNotNull();
            return failure;
        }

        Thread thread() {
            return builder;
        }

        boolean isWaitingForTheConsumerClose() {
            return builder.getState() == Thread.State.TIMED_WAITING && Arrays.stream(builder.getStackTrace())
                    .anyMatch(frame -> frame.getMethodName().equals("awaitConsumerClose"));
        }

        void interruptTheBuild() {
            builder.interrupt();
        }

        boolean interruptFlagWhenTheBuildEnded() {
            return interruptFlagWhenTheBuildEnded;
        }

        @Override
        public void close() {
            mayClose.countDown();
        }

        private static void awaitUninterruptibly(CountDownLatch latch) {
            while (true) {
                try {
                    latch.await();
                    return;
                } catch (InterruptedException ignored) {
                    // Still holding the stand-ins' scope open
                }
            }
        }
    }
}
