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

package org.occurrent.broker.rabbitmq.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.ShutdownSignalException;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.Test;
import org.occurrent.retry.RetryStrategy;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * The contract of a source's build when an attempt fails and is retried, after the ready was accepted and before it,
 * of a caller's retry strategy that is not Occurrent's, of a source that dies before it is handed out again, and of
 * what an attempt's cleanup does when a step of it fails. Written once for both source types.
 */
public abstract class AbstractRabbitMqSourceRetryContract extends RabbitMqSourceContractSupport {

    /**
     * {@code true} when stopping the subscription of the owner also stops the live consumer of a source built on it.
     */
    protected abstract boolean stoppingTheSubscriptionStopsTheLiveConsumer();

    protected interface Action {
        void run() throws Exception;
    }

    protected static void quietly(Action action) {
        try {
            action.run();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    protected static <T> T quietlyGet(Callable<T> callable) {
        try {
            return callable.call();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    protected final void publishQuietly(String routingKey, String id) {
        quietly(() -> publish(routingKey, id));
    }

    protected final void awaitHandledContaining(Owner owner, String id) {
        await().atMost(TIMEOUT).until(() -> owner.handled().contains(id));
    }

    // Retry after the ready was accepted

    @Test
    public void T23_a_success_listener_sees_the_model_ready_and_gets_a_message_it_publishes_handled_while_it_waits() {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicBoolean readyInTheListener = new AtomicBoolean();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                readyInTheListener.set(owner.isLiveFeedReady());
                publishQuietly(TYPE, "from-the-listener");
                awaitHandledContaining(owner, "from-the-listener");
            }
        });

        // When
        owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(readyInTheListener).as("the model was ready inside the success listener").isTrue();
        assertThat(owner.handled()).containsExactly("from-the-listener");
    }

    @Test
    public void T23_a_success_listener_that_throws_once_is_run_again_for_the_same_source_without_a_second_channel() {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicInteger runs = new AtomicInteger();
        AtomicReference<Long> consumersInTheFirstRun = new AtomicReference<>();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                int run = runs.incrementAndGet();
                publishQuietly(TYPE, "run-" + run);
                awaitHandledContaining(owner, "run-" + run);
                if (run == 1) {
                    consumersInTheFirstRun.set(quietlyGet(() -> consumerCount(queue)));
                    throw new IllegalStateException("expected, the success listener fails once");
                }
            }
        });

        // When
        Built built = owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(runs).as("runs of the success listener").hasValue(2);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel(), the failed one and the one that built").isEqualTo(2);
        assertThat(consumersInTheFirstRun).as("consumers of the queue while the listener ran the first time").hasValue(1L);
        awaitConsumerCount(queue, 1);
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(owner.handled()).contains("run-1", "run-2");
        assertThat(wrapped.channel(0).acknowledgedTags()).as("deliveries acknowledged on the channel of the attempt that built").isNotEmpty();
    }

    @Test
    public void T23_a_strategy_outside_occurrent_that_calls_the_supplier_again_is_given_the_same_source() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        RetryStrategy strategy = customStrategy(supplier -> {
            Object first = supplier.get();
            Object second = supplier.get();
            assertThat(second).as("the source of the second call").isSameAs(first);
            return second;
        });

        // When
        owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy));

        // Then
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
    }

    @Test
    public void T23_the_liveness_limit_a_callback_that_waits_for_a_delivery_behind_a_blocked_handler_ends_on_its_own_bound() {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        CountDownLatch e1Entered = new CountDownLatch(1);
        CountDownLatch releaseE1 = new CountDownLatch(1);
        owner.onHandle(id -> {
            if (id.equals("E1")) {
                e1Entered.countDown();
                quietly(() -> releaseE1.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            }
        });
        AtomicInteger runs = new AtomicInteger();
        AtomicBoolean e2HandledWithinTheBound = new AtomicBoolean();
        AtomicReference<Long> readyMessagesWhenTheBoundEnded = new AtomicReference<>();
        AtomicReference<Long> consumersWhenTheBoundEnded = new AtomicReference<>();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                owner.catchUpAndWait();
                if (runs.incrementAndGet() == 1) {
                    publishQuietly(TYPE, "E1");
                    quietly(() -> e1Entered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
                    throw new IllegalStateException("expected, the first run of the success listener fails");
                }
                publishQuietly(TYPE, "E2");
                try {
                    // The one timed wait of this test: the listener's own bound, which pins that the limit is documented and not raced
                    await().atMost(Duration.ofSeconds(2)).until(() -> owner.handled().contains("E2"));
                    e2HandledWithinTheBound.set(true);
                } catch (ConditionTimeoutException expected) {
                    readyMessagesWhenTheBoundEnded.set(quietlyGet(() -> messageCount(queue)));
                    consumersWhenTheBoundEnded.set(quietlyGet(() -> consumerCount(queue)));
                }
            }
        });

        // When
        owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry));
        releaseE1.countDown();

        // Then
        assertThat(e2HandledWithinTheBound).as("E2 handled while E1's handler was blocked").isFalse();
        assertThat(readyMessagesWhenTheBoundEnded).as("messages the broker held back behind E1").hasValue(1L);
        assertThat(consumersWhenTheBoundEnded).as("consumers of the queue").hasValue(1L);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(2);
        awaitHandled(owner, "E1", "E2");
    }

    @Test
    public void T24_a_success_listener_that_waits_for_the_catch_up_of_the_owner_it_builds_on_returns_and_the_source_handles_events() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                owner.catchUpAndWait();
            }
        });

        // When
        owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));
        publishQuietly(TYPE, "after");

        // Then
        assertThat(owner.reader().hasRead()).as("the catch-up read").isTrue();
        awaitHandled(owner, "after");
    }

    @Test
    public void T24_a_success_listener_that_waits_for_a_catch_up_run_by_an_executor_that_existed_before_the_build_returns() {
        // Given
        Owner owner = owner();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
            RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
                if (info.wasSuccessfulRetryAttempt()) {
                    quietly(() -> executor.submit(owner::catchUpAndWait).get());
                }
            });

            // When
            assertTimeoutPreemptively(TIMEOUT, () -> owner.build(spec().connection(wrapped.connection()).retryStrategy(retry)));
            publishQuietly(TYPE, "after");

            // Then
            assertThat(owner.reader().hasRead()).as("the catch-up read").isTrue();
            awaitHandled(owner, "after");
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void T24_a_nested_build_whose_success_listener_waits_for_the_catch_up_of_the_first_owner_returns() {
        // Given
        Owner first = owner();
        Owner second = owner();
        RabbitMqInstrumentedConnection wrappedFirst = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RabbitMqInstrumentedConnection wrappedSecond = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RetryStrategy nested = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                first.catchUpAndWait();
            }
        });
        RetryStrategy outer = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                second.build(spec().connection(wrappedSecond.connection()).retryStrategy(nested));
            }
        });

        // When
        first.build(spec().connection(wrappedFirst.connection()).retryStrategy(outer));
        publishQuietly(TYPE, "after");

        // Then
        assertThat(first.reader().hasRead()).as("the catch-up of the first owner read").isTrue();
        awaitHandled(first, "after");
    }

    @Test
    public void T25_a_success_listener_may_run_the_catch_up_of_an_owner_whose_other_source_is_already_ready() {
        // Given
        Owner owner = owner();
        owner.build(spec());
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                owner.catchUpAndWait();
            }
        });

        // When
        Built second = owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(second.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(owner.reader().hasRead()).as("the catch-up read inside the listener").isTrue();
    }

    @Test
    public void T46_a_success_listener_that_catches_up_publishes_and_then_throws_leaves_a_source_that_handles_the_event() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicInteger runs = new AtomicInteger();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt() && runs.incrementAndGet() == 1) {
                owner.catchUpAndWait();
                owner.storeEvent("E");
                publishQuietly(TYPE, "E");
                throw new IllegalStateException("expected, the success listener fails once");
            }
        });

        // When
        Built built = owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(2);
        assertThat(owner.reader().hasRead()).as("the catch-up read").isTrue();
        awaitHandledContaining(owner, "E");
    }

    @Test
    public void T47_a_build_that_gives_up_after_the_ready_leaves_its_source_consuming_and_the_source_is_stopped_by_the_way_out_of_its_type() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        Connection sourceConnection = newConnection();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(sourceConnection).failNextOpenChannelCalls(1);
        IllegalStateException failure = new IllegalStateException("expected, the success listener fails and the retry gives up");
        RetryStrategy retry = retryEverything().maxAttempts(2).onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                awaitConsumerCount(queue, 1);
                throw failure;
            }
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry)));

        // Then the source is left consuming and handles an event that is published after build() threw
        assertThat(thrown).isSameAs(failure);
        assertThat(owner.isLiveFeedReady()).as("ready").isTrue();
        assertThat(wrapped.channel(0).channel().isOpen()).as("the channel of the attempt that built").isTrue();
        awaitConsumerCount(queue, 1);
        publish(TYPE, "E1");
        awaitHandled(owner, "E1");
        await().atMost(TIMEOUT).until(() -> !wrapped.channel(0).acknowledgedTags().isEmpty());

        // And a build after the catch-up read is refused, with the left source still feeding the owner
        assertThatThrownBy(() -> owner.build(spec())).isExactlyInstanceOf(IllegalStateException.class);
        publish(TYPE, "E2");
        awaitHandled(owner, "E1", "E2");

        // And the two ways out differ by source type
        owner.stopTheSubscription();
        if (stoppingTheSubscriptionStopsTheLiveConsumer()) {
            awaitConsumerCount(queue, 0);
            publish(TYPE, "E3");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(messageCount(queue)).as("ready messages on the queue").isEqualTo(1));
            assertThat(owner.handled()).as("ids the stopped source's handler received").doesNotContain("E3");
            Owner fresh = owner();
            fresh.startCatchUp();
            fresh.build(spec(queue));
            awaitHandled(fresh, "E3");
        } else {
            // The stop leaves the live feed live, so the left source goes on feeding the owner until its connection closes
            awaitConsumerCount(queue, 1);
            publish(TYPE, "E3");
            awaitHandled(owner, "E1", "E2", "E3");
            sourceConnection.close();
            awaitConsumerCount(queue, 0);
        }
    }

    @Test
    public void T47_a_build_that_gives_up_after_the_ready_before_any_catch_up_leaves_the_ready_and_a_second_build_returns() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        IllegalStateException failure = new IllegalStateException("expected, the success listener fails and the retry gives up");
        RetryStrategy retry = retryEverything().maxAttempts(2).onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                throw failure;
            }
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(retry)));

        // Then
        assertThat(thrown).isSameAs(failure);
        assertThat(owner.isLiveFeedReady()).as("ready").isTrue();
        assertThat(wrapped.channel(0).channel().isOpen()).as("the channel of the attempt that built").isTrue();
        assertThat(owner.build(spec()).status()).as("status of a second build before any catch-up").isEqualTo(RabbitMqSourceStatus.OPEN);
    }

    @Test
    public void T51_a_failure_callback_that_waits_for_the_catch_up_with_a_bound_of_its_own_leaves_the_catch_up_waiting_until_the_build_returns() throws Exception {
        // Given
        Owner owner = owner();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
            AtomicReference<Future<?>> catchUp = new AtomicReference<>();
            AtomicBoolean waitTimedOut = new AtomicBoolean();
            AtomicBoolean readInTheCallback = new AtomicBoolean();
            RetryStrategy retry = retryEverything().onError(error -> {
                Future<?> future = executor.submit(owner::catchUpAndWait);
                catchUp.set(future);
                try {
                    // The one timed wait of this test: the callback's own bound. It pins that the catch-up waits at the fence, it races nothing
                    future.get(2, TimeUnit.SECONDS);
                } catch (TimeoutException expected) {
                    waitTimedOut.set(true);
                    readInTheCallback.set(owner.reader().hasRead());
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            });

            // When
            owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

            // Then
            assertThat(waitTimedOut).as("the callback's wait ended on its bound").isTrue();
            assertThat(readInTheCallback).as("the catch-up had read while the callback waited").isFalse();
            catchUp.get().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(owner.reader().hasRead()).as("the catch-up read once the build returned").isTrue();
        } finally {
            executor.shutdownNow();
        }
    }

    // A late build and a caller's strategy

    private Owner ownerWithAReadCatchUp() {
        Owner owner = owner();
        owner.build(spec());
        owner.catchUpAndWait();
        return owner;
    }

    @Test
    public void T48_a_late_build_with_a_strategy_that_retries_everything_ends_on_the_refusal_after_one_channel() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        AtomicInteger errorListenerCalls = new AtomicInteger();
        AtomicInteger afterRetryCalls = new AtomicInteger();
        RetryStrategy retry = retryEverything().onError(error -> errorListenerCalls.incrementAndGet()).onAfterRetry(error -> afterRetryCalls.incrementAndGet());

        // When
        Throwable thrown = assertTimeoutPreemptively(TIMEOUT, () -> catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(retry))));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
        assertThat(errorListenerCalls).as("calls of the error listener when the first attempt was refused").hasValue(1);
        assertThat(afterRetryCalls).as("calls of the after-retry listener when the first attempt was refused").hasValue(0);
    }

    @Test
    public void T48_a_late_build_refused_on_its_second_attempt_runs_the_error_listener_then_the_failed_after_retry_listener() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicInteger errorListenerCalls = new AtomicInteger();
        AtomicInteger failedAfterRetryCalls = new AtomicInteger();
        AtomicInteger successfulAfterRetryCalls = new AtomicInteger();
        RetryStrategy retry = retryEverything().onError(error -> errorListenerCalls.incrementAndGet()).onAfterRetry((info, error) -> {
            (info.wasSuccessfulRetryAttempt() ? successfulAfterRetryCalls : failedAfterRetryCalls).incrementAndGet();
        });

        // When
        Throwable thrown = assertTimeoutPreemptively(TIMEOUT, () -> catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(retry))));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel(), the failed one and the refused one").isEqualTo(2);
        assertThat(errorListenerCalls).as("calls of the error listener").hasValue(2);
        assertThat(failedAfterRetryCalls).as("calls of the after-retry listener for a failed retry").hasValue(1);
        assertThat(successfulAfterRetryCalls).as("calls of the after-retry listener for a successful retry").hasValue(0);
    }

    @Test
    public void T48_an_error_mapper_that_replaces_the_refusal_is_suppressed_on_the_refusal_build_throws() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RuntimeException mapped = new RuntimeException("expected, the mapper's replacement");
        RetryStrategy retry = retryEverything().mapError(error -> mapped);

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().retryStrategy(retry)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("what is suppressed on the refusal").containsExactly(mapped);
    }

    @Test
    public void T48_an_error_listener_that_throws_ends_the_retry_before_the_mapper_and_is_suppressed_on_the_refusal() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RuntimeException listenerFailure = new RuntimeException("expected, the error listener fails");
        AtomicBoolean mapperRan = new AtomicBoolean();
        RetryStrategy retry = retryEverything().onError(error -> {
            throw listenerFailure;
        }).mapError(error -> {
            mapperRan.set(true);
            return error;
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().retryStrategy(retry)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("what is suppressed on the refusal").containsExactly(listenerFailure);
        assertThat(mapperRan).as("the mapper ran").isFalse();
    }

    @Test
    public void T48_a_strategy_outside_occurrent_that_calls_the_supplier_five_times_gets_the_same_refusal_after_one_channel() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        List<Throwable> seen = new CopyOnWriteArrayList<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            for (int i = 0; i < 5; i++) {
                try {
                    supplier.get();
                } catch (Throwable t) {
                    seen.add(t);
                }
            }
            throw seen.get(seen.size() - 1);
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy)));

        // Then
        assertThat(seen).as("what the five calls threw").hasSize(5).allSatisfy(t -> assertThat(t).isSameAs(seen.get(0)));
        assertThat(thrown).isSameAs(seen.get(0));
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
    }

    @Test
    public void T48_a_strategy_outside_occurrent_that_swallows_the_refusal_still_gets_it_from_build() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        AtomicReference<Throwable> swallowed = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            try {
                return supplier.get();
            } catch (Throwable t) {
                swallowed.set(t);
                return null;
            }
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().retryStrategy(strategy)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).isSameAs(swallowed.get());
    }

    @Test
    public void T48_a_strategy_outside_occurrent_that_swallows_another_failure_makes_build_say_it_returned_without_a_source() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RetryStrategy strategy = customStrategy(supplier -> {
            try {
                return supplier.get();
            } catch (Throwable t) {
                return null;
            }
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy)));

        // Then
        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("returned without a built source");
    }

    @Test
    public void T48_a_refusal_of_a_nested_build_does_not_end_the_retry_of_the_build_it_ran_in() {
        // Given
        Owner outer = owner();
        Owner readOwner = ownerWithAReadCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicInteger runs = new AtomicInteger();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt() && runs.incrementAndGet() == 1) {
                readOwner.build(spec());
            }
        });

        // When
        Built built = outer.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(runs).as("runs of the success listener").hasValue(2);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel(), the failed one and the one that built").isEqualTo(2);
    }

    @Test
    public void T48_two_calls_of_the_supplier_at_once_get_one_source_and_one_channel() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        CountDownLatch release = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).parkOpenChannelUntil(release);
        AtomicReference<Object> first = new AtomicReference<>();
        AtomicReference<Object> second = new AtomicReference<>();
        AtomicInteger channelCallsWhenTheSecondWasParked = new AtomicInteger();
        RetryStrategy strategy = customStrategy(supplier -> {
            Thread one = new Thread(() -> first.set(supplier.get()), "supplier-call-1");
            one.start();
            await().atMost(TIMEOUT).until(() -> wrapped.openChannelCalls() == 1);
            Thread two = new Thread(() -> second.set(supplier.get()), "supplier-call-2");
            two.start();
            awaitParked(two);
            channelCallsWhenTheSecondWasParked.set(wrapped.openChannelCalls());
            release.countDown();
            one.join();
            two.join();
            return first.get();
        });

        // When
        owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(strategy));

        // Then
        assertThat(channelCallsWhenTheSecondWasParked).as("calls of openChannel() while the second call waited at the holder's lock").hasValue(1);
        assertThat(second.get()).as("the source of the second call").isNotNull().isSameAs(first.get());
        assertThat(wrapped.channels()).as("channels handed out").hasSize(1);
        awaitConsumerCount(queue, 1);
    }

    @Test
    public void T48_two_calls_of_the_supplier_at_once_on_a_late_build_throw_the_same_refusal_after_one_channel() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        CountDownLatch release = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).parkOpenChannelUntil(release);
        AtomicReference<Throwable> first = new AtomicReference<>();
        AtomicReference<Throwable> second = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            Thread one = new Thread(() -> first.set(catchThrowable(supplier::get)), "supplier-call-1");
            one.start();
            await().atMost(TIMEOUT).until(() -> wrapped.openChannelCalls() == 1);
            Thread two = new Thread(() -> second.set(catchThrowable(supplier::get)), "supplier-call-2");
            two.start();
            awaitParked(two);
            release.countDown();
            one.join();
            two.join();
            throw first.get();
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).isSameAs(first.get());
        assertThat(second.get()).as("what the second call threw").isSameAs(first.get());
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
    }

    @Test
    public void T48_a_second_call_after_a_transient_failure_runs_its_own_attempt_after_the_first_channel_was_closed() {
        // Given
        Owner owner = owner();
        CountDownLatch release = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection())
                .parkOpenChannelUntil(release)
                .onChannelOpened(channel -> {
                    if (channel.number() == 1) {
                        channel.failing("basicQos", new IOException("expected, the first attempt fails after its channel opened"));
                    }
                });
        AtomicReference<Object> second = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            Thread one = new Thread(() -> catchThrowable(supplier::get), "supplier-call-1");
            one.start();
            await().atMost(TIMEOUT).until(() -> wrapped.openChannelCalls() == 1);
            Thread two = new Thread(() -> second.set(supplier.get()), "supplier-call-2");
            two.start();
            awaitParked(two);
            release.countDown();
            one.join();
            two.join();
            return second.get();
        });

        // When
        owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy));

        // Then
        assertThat(second.get()).as("the source the second call built").isNotNull();
        assertThat(wrapped.events()).as("the first channel was closed before the second call opened its own")
                .containsSubsequence("opened:1", "closed:1", "enter:2", "opened:2");
    }

    @Test
    public void T48_a_kept_supplier_opens_nothing_after_build_returned() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        AtomicReference<java.util.function.Supplier<Object>> kept = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            kept.set(supplier);
            return supplier.get();
        });
        owner.startCatchUp();
        owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(strategy));
        awaitConsumerCount(queue, 1);

        // When
        Throwable thrown = catchThrowable(() -> kept.get().get());

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining(queue).hasMessageContaining("has ended");
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
        assertThat(quietlyGet(() -> consumerCount(queue))).as("consumers of the queue").isEqualTo(1);
    }

    @Test
    public void T48_a_kept_supplier_opens_nothing_after_build_threw_the_refusal() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        AtomicReference<java.util.function.Supplier<Object>> kept = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            kept.set(supplier);
            return supplier.get();
        });
        assertThatThrownBy(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy))).isExactlyInstanceOf(IllegalStateException.class);

        // When
        Throwable thrown = catchThrowable(() -> kept.get().get());

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("has ended");
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(1);
    }

    @Test
    public void T48_a_kept_supplier_opens_nothing_after_build_threw_because_the_strategy_never_called_it() {
        // Given
        Owner owner = owner();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection());
        AtomicReference<java.util.function.Supplier<Object>> kept = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            kept.set(supplier);
            return null;
        });
        assertThatThrownBy(() -> owner.build(spec().connection(wrapped.connection()).retryStrategy(strategy)))
                .isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("returned without a built source");

        // When
        Throwable thrown = catchThrowable(() -> kept.get().get());

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class).hasMessageContaining("has ended");
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isZero();
    }

    @Test
    public void T48_a_call_in_flight_when_the_strategy_returns_is_waited_for_and_its_source_is_what_build_returns() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        CountDownLatch release = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).parkOpenChannelUntil(release);
        RetryStrategy strategy = customStrategy(supplier -> {
            Thread call = new Thread(supplier::get, "supplier-call-in-flight");
            call.setDaemon(true);
            call.start();
            await().atMost(TIMEOUT).until(() -> wrapped.openChannelCalls() == 1);
            return null;
        });
        ExecutorService builder = Executors.newSingleThreadExecutor(r -> new Thread(r, "build-caller"));
        try {
            Thread[] buildThread = new Thread[1];
            Future<Built> build = builder.submit(() -> {
                buildThread[0] = Thread.currentThread();
                return owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(strategy));
            });
            await().atMost(TIMEOUT).until(() -> buildThread[0] != null);
            awaitParked(buildThread[0]);
            assertThat(build.isDone()).as("build() returned while a call of the supplier was in flight").isFalse();
            assertThat(wrapped.openChannelCalls()).as("calls of openChannel() while build() waited").isEqualTo(1);

            // When
            release.countDown();

            // Then
            assertThat(build.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).status()).isEqualTo(RabbitMqSourceStatus.OPEN);
            awaitConsumerCount(queue, 1);
        } finally {
            builder.shutdownNow();
        }
    }

    @Test
    public void T48_a_call_in_flight_when_the_strategy_throws_is_waited_for_and_its_source_keeps_consuming() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        CountDownLatch release = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).parkOpenChannelUntil(release);
        IllegalStateException strategyFailure = new IllegalStateException("expected, the strategy fails while a call is in flight");
        RetryStrategy strategy = customStrategy(supplier -> {
            Thread call = new Thread(supplier::get, "supplier-call-in-flight");
            call.setDaemon(true);
            call.start();
            await().atMost(TIMEOUT).until(() -> wrapped.openChannelCalls() == 1);
            throw strategyFailure;
        });
        ExecutorService builder = Executors.newSingleThreadExecutor(r -> new Thread(r, "build-caller"));
        try {
            Thread[] buildThread = new Thread[1];
            Future<Throwable> build = builder.submit(() -> {
                buildThread[0] = Thread.currentThread();
                return catchThrowable(() -> owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(strategy)));
            });
            await().atMost(TIMEOUT).until(() -> buildThread[0] != null);
            awaitParked(buildThread[0]);
            assertThat(build.isDone()).as("build() ended while a call of the supplier was in flight").isFalse();

            // When
            release.countDown();

            // Then
            assertThat(build.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).isSameAs(strategyFailure);
            awaitConsumerCount(queue, 1);
            publish(TYPE, "E");
            awaitHandled(owner, "E");
        } finally {
            builder.shutdownNow();
        }
    }

    // A source that dies before it is handed out again

    // The poller of a source may be inside basicConsume on its channel. The client queues a call made after a broken RPC
    // behind it and never answers it, which these tests must not exercise, so basicConsume waits for the break to be done
    private static RabbitMqInstrumentedConnection aroundHoldingBackBasicConsume(Connection connection, CountDownLatch brokenChannel) {
        return RabbitMqInstrumentedConnection.around(connection).onChannelOpened(channel -> channel.holdingBack("basicConsume", brokenChannel));
    }

    private static RabbitMqInstrumentedConnection.RecordedChannel breakTheChannel(RabbitMqInstrumentedConnection.RecordedChannel channel, CountDownLatch brokenChannel) {
        try {
            assertThatThrownBy(() -> channel.delegate().queueDeclarePassive("does-not-exist-" + java.util.UUID.randomUUID())).isInstanceOf(IOException.class);
        } finally {
            brokenChannel.countDown();
        }
        return channel;
    }

    @Test
    public void T52_a_source_whose_channel_the_broker_closed_during_the_backoff_is_not_handed_out_and_build_throws_the_stopped_failure() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        CountDownLatch brokenChannel = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = aroundHoldingBackBasicConsume(connection(), brokenChannel).failNextOpenChannelCalls(1);
        AtomicInteger runs = new AtomicInteger();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt() && runs.incrementAndGet() == 1) {
                throw new IllegalStateException("expected, the success listener fails once");
            }
        }).onError(error -> {
            errors.add(error);
            if (errors.size() == 2) {
                breakTheChannel(wrapped.channel(0), brokenChannel);
                await().atMost(TIMEOUT).until(() -> wrapped.channel(0).allShutdownListenersHaveRun());
            }
        });

        // When
        Throwable thrown = assertTimeoutPreemptively(TIMEOUT, () -> catchThrowable(() -> owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry))));

        // Then
        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class)
                .hasMessageContaining(queue).hasMessageContaining("liveFeedReady() accepted").hasMessageContaining("stopped for good").hasMessageContaining("Restart the application")
                .hasCauseInstanceOf(ShutdownSignalException.class);
        assertThat(errors).as("what the error listener was handed").hasSize(3);
        assertThat(errors.get(2)).as("the third failure the error listener saw").isSameAs(thrown);
        assertThat(wrapped.channels()).as("channels handed out").hasSize(1);
        awaitConsumerCount(queue, 0);
    }

    @Test
    public void T52_after_a_dead_source_a_second_build_on_an_owner_no_catch_up_has_read_returns_and_handles_what_waited() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        CountDownLatch brokenChannel = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = aroundHoldingBackBasicConsume(connection(), brokenChannel);
        RetryStrategy retry = customStrategy(supplier -> {
            supplier.get();
            breakTheChannel(wrapped.channel(0), brokenChannel);
            await().atMost(TIMEOUT).until(() -> wrapped.channel(0).allShutdownListenersHaveRun());
            return supplier.get();
        });
        assertThatThrownBy(() -> owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry))).isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("stopped for good");
        publishQuietly(TYPE, "waited");

        // When
        Built second = owner.build(spec(queue));
        owner.startCatchUp();

        // Then
        assertThat(second.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        awaitHandled(owner, "waited");
    }

    @Test
    public void T52_after_a_dead_source_a_second_build_on_an_owner_a_catch_up_has_read_is_refused() throws Exception {
        // Given
        Owner owner = owner();
        owner.startCatchUp();
        String queue = newQueue();
        CountDownLatch brokenChannel = new CountDownLatch(1);
        RabbitMqInstrumentedConnection wrapped = aroundHoldingBackBasicConsume(connection(), brokenChannel);
        RetryStrategy retry = customStrategy(supplier -> {
            supplier.get();
            breakTheChannel(wrapped.channel(0), brokenChannel);
            await().atMost(TIMEOUT).until(() -> wrapped.channel(0).allShutdownListenersHaveRun());
            return supplier.get();
        });
        assertThatThrownBy(() -> owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry))).isInstanceOf(RabbitMqSourceException.class);
        assertThat(owner.reader().awaitFirstRead(TIMEOUT)).as("the catch-up read").isTrue();

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec(queue)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
    }

    @Test
    public void T52_a_source_the_strategy_closed_is_not_handed_out_again_and_the_stopped_failure_says_closed() {
        // Given
        Owner owner = owner();
        AtomicReference<Throwable> second = new AtomicReference<>();
        AtomicReference<Throwable> third = new AtomicReference<>();
        RetryStrategy strategy = customStrategy(supplier -> {
            quietly(() -> ((AutoCloseable) supplier.get()).close());
            second.set(catchThrowable(supplier::get));
            third.set(catchThrowable(supplier::get));
            throw second.get();
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().retryStrategy(strategy)));

        // Then
        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("been closed").isSameAs(second.get());
        assertThat(third.get()).as("what the third call threw").isSameAs(second.get());
    }

    @Test
    public void T52_a_source_the_strategy_closed_and_returned_is_not_returned_by_build() {
        // Given
        Owner owner = owner();
        RetryStrategy strategy = customStrategy(supplier -> {
            Object source = supplier.get();
            quietly(() -> ((AutoCloseable) source).close());
            return source;
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().retryStrategy(strategy)));

        // Then
        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class).hasMessageContaining("been closed");
    }

    // The cleanup of an attempt

    @Test
    public void T26_a_channel_that_cannot_be_closed_on_a_late_build_is_suppressed_on_the_refusal_and_the_other_steps_still_ran() throws Exception {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        IOException closeFailure = new IOException("expected, the channel cannot be closed");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> channel.failing("close", closeFailure));
        ParkedPollScheduler parked = new ParkedPollScheduler();

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection()).pollScheduler(() -> parked)));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("what is suppressed on the refusal").hasSize(1);
        assertThat(thrown.getSuppressed()[0]).isInstanceOf(RabbitMqSourceException.class).hasCause(closeFailure).hasMessageContaining("Attempt 1").hasMessageContaining("consume channel");
        assertThat(parked.isShutdown()).as("the scheduler was shut down").isTrue();
        parked.pollThread().join(TIMEOUT.toMillis());
        assertThat(parked.pollThread().isAlive()).as("the poll thread is still parked at the gate").isFalse();
    }

    @Test
    public void T26_an_error_after_the_channel_opened_is_rethrown_as_it_is_and_the_channel_is_closed() {
        // Given
        Owner owner = owner();
        Error error = new AssertionError("expected, basicQos throws an Error");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> channel.failing("basicQos", error));

        // When
        Throwable thrown = catchThrowable(() -> owner.build(spec().connection(wrapped.connection())));

        // Then
        assertThat(thrown).isSameAs(error);
        assertThat(wrapped.channel(0).channel().isOpen()).as("the channel of the attempt is open").isFalse();
    }

    @Test
    public void T26_an_error_that_the_strategy_retries_is_followed_by_an_attempt_on_a_fresh_channel_after_the_first_was_closed() {
        // Given
        Owner owner = owner();
        Error error = new AssertionError("expected, basicQos throws an Error");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> {
            if (channel.number() == 1) {
                channel.failing("basicQos", error);
            }
        });

        // When
        Built built = owner.build(spec().connection(wrapped.connection()).retryStrategy(retryEverything()));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(wrapped.events()).containsSubsequence("opened:1", "closed:1", "enter:2", "opened:2");
    }

    @Test
    public void T26_an_error_whose_cleanup_fails_too_carries_the_close_failure_and_the_next_attempt_still_runs() {
        // Given
        Owner owner = owner();
        Error error = new AssertionError("expected, basicQos throws an Error");
        IOException closeFailure = new IOException("expected, the channel cannot be closed");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> {
            if (channel.number() == 1) {
                channel.failing("basicQos", error).failing("close", closeFailure);
            }
        });
        AtomicReference<Throwable> handedToTheErrorListener = new AtomicReference<>();
        RetryStrategy retry = retryEverything().onError(failure -> handedToTheErrorListener.compareAndSet(null, failure));

        // When
        Built built = owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(handedToTheErrorListener.get()).isSameAs(error);
        assertThat(error.getSuppressed()).as("what is suppressed on the Error").hasSize(1);
        assertThat(error.getSuppressed()[0]).isInstanceOf(RabbitMqSourceException.class).hasCause(closeFailure);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(2);
    }

    @Test
    public void T26_a_retry_that_succeeds_after_a_close_failure_logs_one_warn_line_that_says_cleanup_was_attempted() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        IOException closeFailure = new IOException("expected, the channel cannot be closed");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> {
            if (channel.number() == 1) {
                channel.failing("basicQos", new IOException("expected, the first attempt fails")).failing("close", closeFailure);
            }
        });
        ch.qos.logback.classic.Logger logger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("org.occurrent.broker.rabbitmq.blocking");
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try {
            // When
            owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retryEverything()));

            // Then
            List<ILoggingEvent> warnings = appender.list.stream()
                    .filter(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains("Failed to close the consume channel"))
                    .toList();
            assertThat(warnings).as("warn lines about the consume channel").hasSize(1);
            assertThat(warnings.get(0).getFormattedMessage()).contains(queue).contains("attempt 1").contains("consume channel").contains("isOpen() answered true");
        } finally {
            logger.detachAppender(appender);
        }
    }

    // The cleanup of the parking publisher

    private Spec parking(Spec spec) {
        return spec.parkOnDeliveryFailure(destination(exchange, TYPE + ".parked"));
    }

    @Test
    public void T50_an_error_from_confirm_select_of_the_parking_channel_is_rethrown_and_both_channels_are_closed() {
        // Given
        Owner owner = owner();
        Error error = new AssertionError("expected, confirmSelect throws an Error");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> channel.failing("confirmSelect", error));

        // When
        Throwable thrown = catchThrowable(() -> owner.build(parking(spec().connection(wrapped.connection()))));

        // Then
        assertThat(thrown).isSameAs(error);
        assertThat(wrapped.channels()).as("channels the attempt opened").hasSize(2).allSatisfy(channel -> assertThat(channel.channel().isOpen()).as(channel + " is open").isFalse());
    }

    @Test
    public void T50_a_failure_from_add_return_listener_of_the_parking_channel_is_rethrown_and_both_channels_are_closed() {
        // Given
        Owner owner = owner();
        RuntimeException failure = new IllegalStateException("expected, addReturnListener throws");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> channel.failing("addReturnListener", failure));

        // When
        Throwable thrown = catchThrowable(() -> owner.build(parking(spec().connection(wrapped.connection())).retryStrategy(RetryStrategy.none())));

        // Then
        assertThat(thrown).isSameAs(failure);
        assertThat(wrapped.channels()).as("channels the attempt opened").hasSize(2).allSatisfy(channel -> assertThat(channel.channel().isOpen()).as(channel + " is open").isFalse());
    }

    @Test
    public void T50_a_rollback_close_that_fails_too_is_suppressed_on_the_attempts_failure_and_the_next_attempt_runs() {
        // Given
        Owner owner = owner();
        Error error = new AssertionError("expected, confirmSelect throws an Error");
        IOException closeFailure = new IOException("expected, the channel cannot be closed");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> {
            if (channel.number() <= 2) {
                channel.failing("confirmSelect", error).failing("close", closeFailure);
            }
        });
        AtomicReference<Throwable> handedToTheErrorListener = new AtomicReference<>();
        RetryStrategy retry = retryEverything().onError(failure -> handedToTheErrorListener.compareAndSet(null, failure));

        // When
        Built built = owner.build(parking(spec().connection(wrapped.connection())).retryStrategy(retry));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(handedToTheErrorListener.get()).isSameAs(error);
        assertThat(error.getSuppressed()).as("what is suppressed on the attempt's failure").hasSize(2)
                .anySatisfy(suppressed -> assertThat(suppressed).as("the parking channel's close failure").isSameAs(closeFailure))
                .anySatisfy(suppressed -> assertThat(suppressed).as("the note of the consume channel").isExactlyInstanceOf(RabbitMqSourceException.class)
                        .hasCause(closeFailure).hasMessageContainingAll("Attempt 1", "consume channel"));
    }

    @Test
    public void T50_a_parking_channel_that_cannot_be_closed_on_a_late_build_is_logged_and_not_suppressed_on_the_refusal() {
        // Given
        Owner owner = ownerWithAReadCatchUp();
        IOException closeFailure = new IOException("expected, the parking channel cannot be closed");
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).onChannelOpened(channel -> {
            if (channel.number() == 2) {
                channel.failing("close", closeFailure);
            }
        });

        // When
        Throwable thrown = catchThrowable(() -> owner.build(parking(spec().connection(wrapped.connection()))));

        // Then
        assertThat(thrown).isExactlyInstanceOf(IllegalStateException.class);
        assertThat(thrown.getSuppressed()).as("what is suppressed on the refusal").isEmpty();
    }

    @Test
    public void T50_a_channel_the_broker_closed_after_a_404_carries_the_close_failure_with_the_note_that_it_no_longer_answered_open() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        AtomicInteger errors = new AtomicInteger();
        RetryStrategy retry = retryEverything().onError(error -> {
            firstFailure.compareAndSet(null, error);
            if (errors.incrementAndGet() == 1) {
                quietly(() -> declareQueue(queue, TYPE));
            }
        });

        // When
        Built built = owner.build(spec(queue).declareTopology(false).retryStrategy(retry));

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(firstFailure.get()).hasMessageContaining("Failed to declare topology");
        assertThat(firstFailure.get().getSuppressed()).as("what is suppressed on the 404's failure").hasSize(1);
        assertThat(firstFailure.get().getSuppressed()[0]).hasMessageContaining("isOpen() answered false");
    }

    protected final Connection newConnection() throws Exception {
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        Connection connection = factory.newConnection();
        connectionsToClose.add(connection);
        return connection;
    }

    private final List<Connection> connectionsToClose = new CopyOnWriteArrayList<>();

    @org.junit.jupiter.api.AfterEach
    protected void closeTheConnectionsOfTheTest() {
        connectionsToClose.forEach(connection -> {
            try {
                connection.close();
            } catch (Exception ignored) {
                // Closed by the test
            }
        });
    }
}
