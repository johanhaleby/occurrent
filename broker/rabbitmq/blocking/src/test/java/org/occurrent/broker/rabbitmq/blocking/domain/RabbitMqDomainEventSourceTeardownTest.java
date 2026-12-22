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

package org.occurrent.broker.rabbitmq.blocking.domain;

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import com.rabbitmq.client.AMQP.BasicProperties;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.InOrder;
import org.mockito.stubbing.Answer;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.broker.rabbitmq.blocking.ThreadSafeListAppender;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Closing the consume channel is what puts a delivery this source is holding back on the queue. Releasing it first
 * only makes that happen sooner. So every way this source stops or closes has to reach the channel close, whatever
 * the steps in front of it throw, and these throw from each of those steps against a mocked {@link Channel}.
 * <p>
 * Each test catches what the source throws before asserting, since the {@code Error} still propagates once the
 * teardown is done. Without that the test would fail on the {@code Error} reaching it rather than on the close.
 */
class RabbitMqDomainEventSourceTeardownTest {

    private static final long HELD_DELIVERY_TAG = 42L;
    private static final long HANDLED_DELIVERY_TAG = 7L;
    private static final Duration SHORT_CLOSE_TIMEOUT = Duration.ofMillis(200);
    private static final Duration TEARDOWN_BOUND = SHORT_CLOSE_TIMEOUT.plusSeconds(3);
    private static final String CLOSE_THREAD = "rabbitmq-domainevent-source-close-queue";

    /**
     * A permanent stop nacks nothing it holds, since the channel close requeues it. It makes the client forget the
     * tracked consumer first, so recovery does not bring it back, and it never asks the broker to cancel it.
     */
    @Test
    void a_permanent_stop_forgets_the_consumer_and_then_closes_the_channel_without_cancelling_it() throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        RabbitMqDomainEventSource<Object> source = sourceWithRegisteredConsumer(channel);

        Throwable thrown = catchThrowable(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG + 1, new BasicProperties(), new byte[0]));

        assertThat(thrown).isNull();
        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).deleteRecordedConsumer("consumer-tag-1");
        inOrder.verify(channel).close();
        verify(channel, never()).basicCancel(anyString());
    }

    @Test
    void a_permanent_stop_only_closes_a_channel_that_does_not_record_consumers_and_never_cancels() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDomainEventSource<Object> source = sourceWithRegisteredConsumer(channel);

        Throwable thrown = catchThrowable(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG + 1, new BasicProperties(), new byte[0]));

        assertThat(thrown).isNull();
        verify(channel).close();
        verify(channel, never()).basicCancel(anyString());
    }

    @Test
    void a_permanent_stop_forgets_the_consumer_and_then_closes_the_channel_on_the_close_thread_when_the_broker_never_answers() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        List<String> calls = new CopyOnWriteArrayList<>();
        Channel channel = channelThatNeverAnswersRecording(brokerAnswers, calls);
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));
        CompletableFuture<Void> stopping = CompletableFuture.runAsync(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG, new BasicProperties(), new byte[0]));
        try {
            assertThat(stopping).as("the permanent stop did not return within the close timeout plus %s with a broker that never answers", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);
        } finally {
            brokerAnswers.countDown();
            stopping.get(5, TimeUnit.SECONDS);
        }

        verify(channel, timeout(5000)).close();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(calls).as("a permanent stop calls deleteRecordedConsumer(tag) and then close(), both on the close thread, and never basicCancel")
                .containsExactly("deleteRecordedConsumer(consumer-tag-1)@" + CLOSE_THREAD, "close()@" + CLOSE_THREAD));
    }

    @ParameterizedTest
    @EnumSource(value = RoutingOutcome.class, names = {"DEFERRED", "NOT_DELIVERABLE"})
    void a_permanent_stop_nacks_no_held_delivery_and_still_closes_the_channel(RoutingOutcome held) throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, DeliveryFailurePolicy.REDELIVER);
        source.route(held, HELD_DELIVERY_TAG, new BasicProperties(), new byte[0]);

        Throwable thrown = catchThrowable(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG + 1, new BasicProperties(), new byte[0]));

        assertThat(thrown).isNull();
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(channel).close();
    }

    @ParameterizedTest
    @EnumSource(value = RoutingOutcome.class, names = {"DEFERRED", "NOT_DELIVERABLE"})
    void close_nacks_no_held_delivery_and_still_closes_the_channel(RoutingOutcome held) throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, DeliveryFailurePolicy.REDELIVER);
        source.route(held, HELD_DELIVERY_TAG, new BasicProperties(), new byte[0]);

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isNull();
        verify(channel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(channel).close();
    }

    /**
     * The failure action is a mock, since closing it is what closes the parking publisher under {@code PARK}.
     */
    @Test
    void an_error_closing_the_consume_channel_still_closes_the_parking_publisher() throws Exception {
        Channel channel = mock(Channel.class);
        doThrow(new StackOverflowError("close")).when(channel).close();
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, failureAction);

        Throwable thrown = catchThrowable(source::close);

        verify(failureAction).close();
        assertThat(thrown).isInstanceOf(StackOverflowError.class);
    }

    /**
     * A close timeout of 300 years passes the builder's check but overflows a {@code long} of nanoseconds, which used
     * to make {@code close()} throw before anything else in it had run.
     */
    @Test
    void a_close_timeout_too_large_for_nanoseconds_still_closes_the_channel() throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDeliveryFailureAction failureAction = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceTeardownTest.class));
        RabbitMqDomainEventSource<Object> source = new RabbitMqDomainEventSource<>(null, channel, "queue", 1, Duration.ofSeconds(1), failureAction, Duration.ofDays(365L * 300));

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isNull();
        verify(channel, times(1)).close();
    }

    @ParameterizedTest
    @MethodSource("closeTimeouts")
    void close_with_any_close_timeout_closes_the_channel_and_the_failure_action_once_and_throws_nothing(Duration closeTimeout) throws Exception {
        Channel channel = mock(Channel.class);
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        RabbitMqDomainEventSource<Object> source = new RabbitMqDomainEventSource<>(null, channel, "queue", 1, Duration.ofSeconds(1), failureAction, closeTimeout);

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isNull();
        verify(channel, times(1)).close();
        verify(failureAction, times(1)).close();
    }

    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @MethodSource("waitingCloseTimeouts")
    void close_with_any_close_timeout_that_waits_forgets_the_consumer_and_then_closes_the_channel_without_cancelling_it(Duration closeTimeout) throws Exception {
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        Channel delegate = mock(Channel.class);
        Map<String, RecordedConsumer> recordedConsumers = new ConcurrentHashMap<>();
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(connection.getRecordedConsumers()).thenReturn(recordedConsumers);
        when(channel.getDelegate()).thenReturn(delegate);
        when(delegate.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenReturn("consumer-tag-1");
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        RabbitMqDomainEventSource<Object> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(20))
                .closeTimeout(closeTimeout)
                .build();
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> assertThat(recordedConsumers).containsKey("consumer-tag-1"));

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isNull();
        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).deleteRecordedConsumer("consumer-tag-1");
        inOrder.verify(channel).close();
        verify(channel, never()).basicCancel(anyString());
    }

    /**
     * The projection is still running when {@code close()} starts. A deadline that had wrapped into the past would
     * interrupt it at once and fence the acknowledgement it makes afterwards. A timeout this long has to read as a
     * wait with no practical end instead, so the projection is left alone and its delivery is acknowledged.
     */
    @SuppressWarnings("unchecked")
    @ParameterizedTest
    @MethodSource("hugeCloseTimeouts")
    void close_with_a_huge_close_timeout_waits_for_a_running_projection_without_interrupting_it_and_lets_it_acknowledge(Duration closeTimeout) throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        AtomicReference<Consumer> consumer = new AtomicReference<>();
        when(channel.basicConsume(anyString(), anyBoolean(), any(Consumer.class))).thenAnswer(invocation -> {
            consumer.set(invocation.getArgument(2));
            return "consumer-tag-1";
        });
        CountDownLatch projectionEntered = new CountDownLatch(1);
        CountDownLatch releaseProjection = new CountDownLatch(1);
        AtomicBoolean projectionInterrupted = new AtomicBoolean();
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            projectionEntered.countDown();
            try {
                releaseProjection.await();
            } catch (InterruptedException e) {
                projectionInterrupted.set(true);
                Thread.currentThread().interrupt();
            }
            return RoutingOutcome.DELIVERED;
        });
        RabbitMqDomainEventSource<Object> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(20))
                .closeTimeout(closeTimeout)
                .build();
        AtomicReference<Throwable> closeFailure = new AtomicReference<>();
        try {
            verify(channel, timeout(2000)).basicConsume(anyString(), anyBoolean(), any(Consumer.class));
            Delivery handled = delivery(HANDLED_DELIVERY_TAG);
            consumer.get().handleDelivery("consumer-tag-1", handled.getEnvelope(), handled.getProperties(), handled.getBody());
            assertThat(projectionEntered.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> closeFailure.set(catchThrowable(source::close)));
            Thread.sleep(300);
            assertThat(closing).as("close() waits while the projection is still running").isNotDone();
            assertThat(projectionInterrupted).as("close() leaves the running projection alone").isFalse();
            verify(channel, never()).close();
            releaseProjection.countDown();

            closing.get(5, TimeUnit.SECONDS);
            assertThat(closeFailure.get()).isNull();
            assertThat(projectionInterrupted).isFalse();
            verify(channel).basicAck(HANDLED_DELIVERY_TAG, false);
            verify(channel).close();
        } finally {
            releaseProjection.countDown();
        }
    }

    /**
     * The channel close fails first with an {@code Error}, then closing the failure action fails with something else.
     * The close failure is the one that leaves close().
     */
    @Test
    void an_exception_closing_the_failure_action_does_not_replace_the_failure_already_leaving_close() throws Exception {
        Channel channel = mock(Channel.class);
        StackOverflowError primary = new StackOverflowError("close");
        IllegalStateException actionFailure = new IllegalStateException("action");
        doThrow(primary).when(channel).close();
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        doThrow(actionFailure).when(failureAction).close();
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, failureAction));

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isSameAs(primary);
        assertThat(thrown.getSuppressed()).containsExactly(actionFailure);
        verify(channel).close();
        verify(failureAction).close();
    }

    @Test
    void with_no_failure_already_leaving_close_the_channel_close_failure_leaves_it_with_the_failure_action_failure_suppressed() throws Exception {
        Channel channel = mock(Channel.class);
        IllegalStateException channelFailure = new IllegalStateException("channel");
        IllegalArgumentException actionFailure = new IllegalArgumentException("action");
        doThrow(channelFailure).when(channel).close();
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        doThrow(actionFailure).when(failureAction).close();
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, failureAction);

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isSameAs(channelFailure);
        assertThat(thrown.getSuppressed()).containsExactly(actionFailure);
        verify(channel).close();
        verify(failureAction).close();
    }

    @Test
    void the_channel_close_throwing_the_very_failure_already_leaving_close_does_not_suppress_it_on_itself() throws Exception {
        Channel channel = mock(Channel.class);
        StackOverflowError primary = new StackOverflowError("shared");
        doThrow(primary).when(channel).close();
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        doThrow(primary).when(failureAction).close();
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, failureAction));

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isSameAs(primary);
        assertThat(thrown.getSuppressed()).isEmpty();
        verify(failureAction).close();
    }

    /**
     * Everything the stop does after the channel close still has to happen when that close fails with an
     * {@code Error}, and the lock has to be free for the next thread, which a following {@code close()} on another
     * thread shows by completing.
     */
    @Test
    void an_error_closing_the_channel_on_a_permanent_stop_propagates_and_the_stop_completes() throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        LinkageError closeFailure = new LinkageError("close");
        doThrow(closeFailure).doNothing().when(channel).close();
        RabbitMqDomainEventSource<Object> source = sourceWithRegisteredConsumer(channel);

        Throwable thrown = catchThrowable(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG + 1, new BasicProperties(), new byte[0]));

        assertThat(thrown).isSameAs(closeFailure);
        assertThat(schedulerOf(source).isShutdown()).as("the poll is stopped").isTrue();
        assertThat(workerAcceptsWork(source)).as("the worker accepts work").isFalse();
        Throwable closeOnAnotherThread = CompletableFuture.supplyAsync(() -> catchThrowable(source::close)).get(5, TimeUnit.SECONDS);
        assertThat(closeOnAnotherThread).isNull();
        InOrder inOrder = inOrder(channel);
        inOrder.verify(channel).deleteRecordedConsumer("consumer-tag-1");
        inOrder.verify(channel).close();
        verify(channel, times(1)).close();
        verify(channel, never()).basicCancel(anyString());
    }

    /**
     * Fails on its first attempt, so the exception that leaves build() is the one start() threw rather than one of the
     * two that the teardown after it throws. PARK, so that the failure action has a parking channel to close.
     */
    @Test
    void a_failed_build_throws_its_own_failure_with_the_teardown_failures_suppressed_on_it() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        Channel parkingChannel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel), Optional.of(parkingChannel));
        IOException qosFailure = new IOException("qos");
        IllegalStateException channelCloseFailure = new IllegalStateException("channel close");
        IllegalArgumentException parkingCloseFailure = new IllegalArgumentException("parking close");
        doThrow(qosFailure).when(channel).basicQos(1);
        doThrow(channelCloseFailure).when(channel).close();
        doThrow(parkingCloseFailure).when(parkingChannel).close();
        RabbitMqDomainEventSource.Builder<Object> builder = RabbitMqDomainEventSource.builder(connection, feed(), "queue")
                .declareTopology(false)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of("parking-exchange", "parked"))
                .retryStrategy(RetryStrategy.none());

        Throwable thrown = catchThrowable(builder::build);

        assertThat(thrown).isInstanceOf(RabbitMqSourceException.class).hasCause(qosFailure);
        assertThat(thrown.getSuppressed()).hasSize(2);
        Throwable channelCloseNote = thrown.getSuppressed()[0];
        assertThat(channelCloseNote).isInstanceOf(RabbitMqSourceException.class).hasCause(channelCloseFailure)
                .hasMessageContainingAll("Attempt 1", "consume channel", "isOpen()");
        assertThat(thrown.getSuppressed()[1]).isSameAs(parkingCloseFailure);
        verify(channel).close();
        verify(parkingChannel).close();
    }

    @Test
    void a_failed_build_whose_channel_close_throws_the_very_failure_build_is_throwing_does_not_suppress_it_on_itself() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        IllegalStateException shared = new IllegalStateException("shared");
        doThrow(shared).when(channel).basicQos(1);
        doThrow(shared).when(channel).close();
        RabbitMqDomainEventSource.Builder<Object> builder = RabbitMqDomainEventSource.builder(connection, feed(), "queue")
                .declareTopology(false)
                .retryStrategy(RetryStrategy.none());

        Throwable thrown = catchThrowable(builder::build);

        assertThat(thrown).isSameAs(shared);
        assertThat(thrown.getSuppressed()).isEmpty();
        verify(channel).close();
    }

    /**
     * A broker that never replies to {@code channel.close} leaves it blocked. Closing the channel on its own thread
     * bounds how long close() waits for it. Forgetting the consumer and the close both run on that thread.
     */
    @Test
    void close_returns_within_the_close_timeout_plus_a_grace_when_the_broker_never_answers_the_channel_close() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        Channel channel = channelThatNeverAnswers(brokerAnswers);
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));
        CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
        try {
            assertThat(closing).as("close() did not return within the close timeout plus %s with a broker that never answers", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);
        } finally {
            brokerAnswers.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }
        verify(channel, timeout(5000)).close();
    }

    @Test
    void close_logs_that_it_stopped_waiting_for_the_channel_when_the_broker_never_answers_the_channel_close() throws Exception {
        ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        sourceLog.addAppender(logged);
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        Channel channel = channelThatNeverAnswers(brokerAnswers);
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));
        CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
        try {
            closing.get(TEARDOWN_BOUND.toMillis(), TimeUnit.MILLISECONDS);

            assertThat(logged.list).filteredOn(event -> event.getLevel() == Level.WARN)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .anySatisfy(message -> assertThat(message).startsWith("Stopped waiting for the channel of the source on queue"));
        } finally {
            sourceLog.detachAppender(logged);
            brokerAnswers.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }
        verify(channel, timeout(5000)).close();
    }

    @Test
    void close_returns_within_the_bound_and_logs_that_it_stopped_waiting_for_the_parking_sink_when_closing_it_never_returns() throws Exception {
        ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        sourceLog.addAppender(logged);
        CountDownLatch sinkCloses = new CountDownLatch(1);
        Channel channel = mock(Channel.class);
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        doAnswer(invocation -> {
            sinkCloses.await();
            return null;
        }).when(failureAction).close();
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, failureAction, SHORT_CLOSE_TIMEOUT);
        CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
        try {
            assertThat(closing).as("close() did not return within the close timeout plus %s with a parking sink that never closes", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);

            assertThat(logged.list).filteredOn(event -> event.getLevel() == Level.WARN)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .as("the warnings logged by close()")
                    .anySatisfy(message -> assertThat(message).startsWith("Stopped waiting for the parking sink of the source on queue"));
            verify(failureAction, timeout(5000)).close();
        } finally {
            sourceLog.detachAppender(logged);
            sinkCloses.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void close_forgets_the_consumer_and_then_closes_the_channel_on_the_close_thread_when_the_broker_never_answers() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        List<String> calls = new CopyOnWriteArrayList<>();
        Channel channel = channelThatNeverAnswersRecording(brokerAnswers, calls);
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));
        CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
        try {
            assertThat(closing).as("close() did not return within the close timeout plus %s with a broker that never answers", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);
        } finally {
            brokerAnswers.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }

        verify(channel, timeout(5000)).close();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(calls).as("close() calls deleteRecordedConsumer(tag) and then close(), both on the close thread, and never basicCancel")
                .containsExactly("deleteRecordedConsumer(consumer-tag-1)@" + CLOSE_THREAD, "close()@" + CLOSE_THREAD));
    }

    @Test
    void an_error_forgetting_the_consumer_still_closes_the_channel() throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        Error forgetFailure = new Error("forget failed");
        doThrow(forgetFailure).when(channel).deleteRecordedConsumer("consumer-tag-1");
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));

        Throwable thrown = catchThrowable(source::close);

        verify(channel).deleteRecordedConsumer("consumer-tag-1");
        verify(channel, timeout(5000)).close();
        assertThat(thrown).isSameAs(forgetFailure);
    }

    @Test
    void a_failure_forgetting_the_consumer_stays_the_one_thrown_with_a_failed_channel_close_suppressed_on_it() throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        Error forgetFailure = new Error("forget failed");
        IllegalStateException closeFailure = new IllegalStateException("close failed");
        doThrow(forgetFailure).when(channel).deleteRecordedConsumer("consumer-tag-1");
        doThrow(closeFailure).when(channel).close();
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));

        Throwable thrown = catchThrowable(source::close);

        assertThat(thrown).isSameAs(forgetFailure);
        assertThat(thrown.getSuppressed()).contains(closeFailure);
    }

    @Test
    void close_waits_for_the_channel_and_the_parking_sink_against_one_shared_wait_end_and_logs_that_it_stopped_waiting_for_both() throws Exception {
        ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        sourceLog.addAppender(logged);
        CountDownLatch release = new CountDownLatch(1);
        Channel channel = mock(Channel.class);
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        Answer<Void> blockUntilReleased = invocation -> {
            release.await();
            return null;
        };
        doAnswer(blockUntilReleased).when(channel).close();
        doAnswer(blockUntilReleased).when(failureAction).close();
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, failureAction, SHORT_CLOSE_TIMEOUT);
        AtomicReference<Duration> closeTook = new AtomicReference<>();
        CompletableFuture<Void> closing = CompletableFuture.runAsync(() -> {
            long startedAt = System.nanoTime();
            source.close();
            closeTook.set(Duration.ofNanos(System.nanoTime() - startedAt));
        });
        try {
            assertThat(closing).as("close() did not return within %s with a channel and a parking sink that never close", Duration.ofSeconds(5)).succeedsWithin(Duration.ofSeconds(5));

            // The shared wait end is 1 s after the channel wait starts, so close() returns after about 1 s. Two separate waits of 1 s each would take about 2 s, so 1.7 s leaves 0.7 s of slack for a slow CI machine and still fails on two waits.
            assertThat(closeTook.get()).as("close() waited for the channel and the parking sink one after the other instead of against one shared wait end")
                    .isLessThan(Duration.ofMillis(1700));
            verify(failureAction, timeout(5000)).close();
            assertThat(logged.list).filteredOn(event -> event.getLevel() == Level.WARN)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .as("the warnings logged by close()")
                    .anySatisfy(message -> assertThat(message).startsWith("Stopped waiting for the channel of the source on queue"))
                    .anySatisfy(message -> assertThat(message).startsWith("Stopped waiting for the parking sink of the source on queue"));
        } finally {
            sourceLog.detachAppender(logged);
            release.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_failure_closing_the_channel_after_close_stopped_waiting_is_logged_with_its_exception() throws Exception {
        ch.qos.logback.classic.Logger sourceLog = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        sourceLog.addAppender(logged);
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        IllegalStateException late = new IllegalStateException("late");
        Channel channel = mock(Channel.class);
        doAnswer(invocation -> {
            brokerAnswers.await();
            throw late;
        }).when(channel).close();
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT);
        CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
        try {
            assertThat(closing).as("close() did not return within the close timeout plus %s with a channel close that is still blocked", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);
            brokerAnswers.countDown();

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline && lateFailureLogged(logged) == null) {
                Thread.sleep(10);
            }
            ILoggingEvent event = lateFailureLogged(logged);
            assertThat(event).as("a WARN starting with \"Closing the channel of the source on queue\" was not logged after the channel close failed late").isNotNull();
            assertThat(event.getThrowableProxy()).as("the late failure is attached to the warning").isNotNull();
            assertThat(event.getThrowableProxy().getMessage()).isEqualTo("late");
            assertThat(event.getThrowableProxy().getClassName()).isEqualTo(IllegalStateException.class.getName());
        } finally {
            sourceLog.detachAppender(logged);
            brokerAnswers.countDown();
            closing.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void a_second_close_waits_on_the_close_already_running_and_closes_neither_the_channel_nor_the_parking_sink_again() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        Channel channel = mock(Channel.class);
        doAnswer(invocation -> {
            brokerAnswers.await();
            return null;
        }).when(channel).close();
        RabbitMqDeliveryFailureAction failureAction = mock(RabbitMqDeliveryFailureAction.class);
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, failureAction, SHORT_CLOSE_TIMEOUT);
        CompletableFuture<Void> firstClose = CompletableFuture.runAsync(source::close);
        CompletableFuture<Void> secondClose = null;
        AtomicReference<Duration> secondCloseTook = new AtomicReference<>();
        try {
            assertThat(firstClose).as("the first close() did not return within %s", TEARDOWN_BOUND).succeedsWithin(TEARDOWN_BOUND);
            secondClose = CompletableFuture.runAsync(() -> {
                long startedAt = System.nanoTime();
                source.close();
                secondCloseTook.set(Duration.ofNanos(System.nanoTime() - startedAt));
            });
            assertThat(secondClose).as("the second close() did not return within %s while the channel close is still running", TEARDOWN_BOUND).succeedsWithin(TEARDOWN_BOUND);

            assertThat(secondCloseTook.get()).as("the second close() returned at once instead of waiting on the channel close that is still running, which its own wait end is at least 1 s out")
                    .isGreaterThanOrEqualTo(Duration.ofMillis(800));
            verify(channel, times(1)).close();
            verify(failureAction, atMost(1)).close();
        } finally {
            brokerAnswers.countDown();
            firstClose.get(5, TimeUnit.SECONDS);
            if (secondClose != null) {
                secondClose.get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void a_close_after_a_permanent_stop_with_a_channel_close_still_running_does_not_close_the_channel_again() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        Channel channel = mock(Channel.class);
        doAnswer(invocation -> {
            brokerAnswers.await();
            return null;
        }).when(channel).close();
        RabbitMqDomainEventSource<Object> source = sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT);
        CompletableFuture<Void> stopping = CompletableFuture.runAsync(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG, new BasicProperties(), new byte[0]));
        CompletableFuture<Void> closing = null;
        AtomicReference<Duration> closeTook = new AtomicReference<>();
        try {
            assertThat(stopping).as("the permanent stop did not return within %s", TEARDOWN_BOUND).succeedsWithin(TEARDOWN_BOUND);
            closing = CompletableFuture.runAsync(() -> {
                long startedAt = System.nanoTime();
                source.close();
                closeTook.set(Duration.ofNanos(System.nanoTime() - startedAt));
            });
            assertThat(closing).as("close() after the permanent stop did not return within %s while the channel close is still running", TEARDOWN_BOUND).succeedsWithin(TEARDOWN_BOUND);

            assertThat(closeTook.get()).as("close() after the permanent stop returned at once instead of waiting on the channel close that is still running, which its own wait end is at least 1 s out")
                    .isGreaterThanOrEqualTo(Duration.ofMillis(800));
            verify(channel, times(1)).close();
        } finally {
            brokerAnswers.countDown();
            stopping.get(5, TimeUnit.SECONDS);
            if (closing != null) {
                closing.get(5, TimeUnit.SECONDS);
            }
        }
        verify(channel, times(1)).close();
    }

    @Test
    void a_permanent_stop_returns_within_the_close_timeout_plus_a_grace_when_the_broker_never_answers_the_channel_close() throws Exception {
        CountDownLatch brokerAnswers = new CountDownLatch(1);
        Channel channel = channelThatNeverAnswers(brokerAnswers);
        RabbitMqDomainEventSource<Object> source = withRegisteredConsumer(sourceOver(channel, mock(RabbitMqDeliveryFailureAction.class), SHORT_CLOSE_TIMEOUT));
        CompletableFuture<Void> stopping = CompletableFuture.runAsync(() -> source.route(RoutingOutcome.REFUSED, HELD_DELIVERY_TAG, new BasicProperties(), new byte[0]));
        try {
            assertThat(stopping).as("the permanent stop did not return within the close timeout plus %s with a broker that never answers", TEARDOWN_BOUND)
                    .succeedsWithin(TEARDOWN_BOUND);
            assertThat(schedulerOf(source).isShutdown()).as("the poll is stopped").isTrue();
            assertThat(workerAcceptsWork(source)).as("the worker accepts work").isFalse();
        } finally {
            brokerAnswers.countDown();
            stopping.get(5, TimeUnit.SECONDS);
        }
        verify(channel, timeout(5000)).close();
    }

    private static Channel channelThatNeverAnswersRecording(CountDownLatch brokerAnswers, List<String> calls) throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        doAnswer(invocation -> {
            calls.add("deleteRecordedConsumer(" + invocation.getArgument(0) + ")@" + Thread.currentThread().getName());
            return null;
        }).when(channel).deleteRecordedConsumer(anyString());
        doAnswer(invocation -> {
            calls.add("basicCancel(" + invocation.getArgument(0) + ")@" + Thread.currentThread().getName());
            brokerAnswers.await();
            return null;
        }).when(channel).basicCancel(anyString());
        doAnswer(invocation -> {
            calls.add("close()@" + Thread.currentThread().getName());
            brokerAnswers.await();
            return null;
        }).when(channel).close();
        return channel;
    }

    private static ILoggingEvent lateFailureLogged(ListAppender<ILoggingEvent> logged) {
        return logged.list.stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .filter(event -> event.getFormattedMessage().startsWith("Closing the channel of the source on queue"))
                .findFirst()
                .orElse(null);
    }

    private static Channel channelThatNeverAnswers(CountDownLatch brokerAnswers) throws Exception {
        AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
        Answer<Void> blockUntilTheBrokerAnswers = invocation -> {
            brokerAnswers.await();
            return null;
        };
        doAnswer(blockUntilTheBrokerAnswers).when(channel).basicCancel(anyString());
        doAnswer(blockUntilTheBrokerAnswers).when(channel).close();
        return channel;
    }

    private static RabbitMqDomainEventSource<Object> sourceOver(Channel channel, RabbitMqDeliveryFailureAction failureAction, Duration closeTimeout) {
        return new RabbitMqDomainEventSource<>(null, channel, "queue", 1, Duration.ofSeconds(1), failureAction, closeTimeout);
    }

    private static Stream<Duration> hugeCloseTimeouts() {
        return Stream.of(
                Duration.ofSeconds(Long.MAX_VALUE, 999_999_999),
                ChronoUnit.FOREVER.getDuration(),
                Duration.ofNanos(Long.MAX_VALUE),
                Duration.ofNanos(Long.MAX_VALUE).plusNanos(1));
    }

    private static Stream<Duration> waitingCloseTimeouts() {
        return Stream.concat(hugeCloseTimeouts(), Stream.of(Duration.ofNanos(Long.MAX_VALUE / 2 - 1)));
    }

    // Zero is left out of waitingCloseTimeouts() because close() then waits for no handler, only for the channel close
    private static Stream<Duration> closeTimeouts() {
        return Stream.concat(waitingCloseTimeouts(), Stream.of(Duration.ZERO));
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<Object> feed() {
        return mock(DomainEventFeed.class);
    }

    private static ScheduledExecutorService schedulerOf(RabbitMqDomainEventSource<Object> source) throws ReflectiveOperationException {
        Field field = RabbitMqDomainEventSource.class.getDeclaredField("scheduler");
        field.setAccessible(true);
        return (ScheduledExecutorService) field.get(source);
    }

    /**
     * Hands the worker a task that cannot finish until released. A worker that accepted it is not idle until then, and
     * one that has stopped dropped it, which leaves it idle at once.
     */
    private static boolean workerAcceptsWork(RabbitMqDomainEventSource<Object> source) throws ReflectiveOperationException {
        Field field = RabbitMqDomainEventSource.class.getDeclaredField("worker");
        field.setAccessible(true);
        RabbitMqDeliveryWorker worker = (RabbitMqDeliveryWorker) field.get(source);
        CountDownLatch release = new CountDownLatch(1);
        try {
            worker.submit(HANDLED_DELIVERY_TAG, () -> {
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            return !worker.isIdle();
        } finally {
            release.countDown();
        }
    }

    private static Delivery delivery(long deliveryTag) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("id-1")
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"),
                RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private static RabbitMqDomainEventSource<Object> sourceWithRegisteredConsumer(Channel channel) throws ReflectiveOperationException {
        return withRegisteredConsumer(sourceOver(channel, DeliveryFailurePolicy.REDELIVER));
    }

    /**
     * Gives the source the consumer tag a poll would have recorded, so a stop or a close has a consumer to cancel.
     */
    @SuppressWarnings("unchecked")
    private static RabbitMqDomainEventSource<Object> withRegisteredConsumer(RabbitMqDomainEventSource<Object> source) throws ReflectiveOperationException {
        Field field = RabbitMqDomainEventSource.class.getDeclaredField("consumerTag");
        field.setAccessible(true);
        ((AtomicReference<String>) field.get(source)).set("consumer-tag-1");
        return source;
    }

    private static RabbitMqDomainEventSource<Object> sourceOver(Channel channel, DeliveryFailurePolicy policy) {
        return sourceOver(channel, new RabbitMqDeliveryFailureAction(channel, policy, null, null,
                LoggerFactory.getLogger(RabbitMqDomainEventSourceTeardownTest.class)));
    }

    private static RabbitMqDomainEventSource<Object> sourceOver(Channel channel, RabbitMqDeliveryFailureAction failureAction) {
        return new RabbitMqDomainEventSource<>(null, channel, "queue", 1, Duration.ofSeconds(1), failureAction, Duration.ofSeconds(1));
    }
}
