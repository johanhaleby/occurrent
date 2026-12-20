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

import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConfirmPublisher;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.AMQConnection;
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.params.provider.Arguments.argumentSet;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

/**
 * Unit tests for {@link RabbitMqDeliveryFailureAction} against mocked RabbitMQ client types and a mocked
 * {@link RabbitMqConfirmPublisher}, for behaviour a real broker has no way to force on demand. Confirm-publish
 * correctness itself, retirement on timeout and the confirmSelect-failure cleanup, lives in
 * {@link RabbitMqConfirmPublisherTest} now that both parking paths share one implementation of it.
 */
class RabbitMqDeliveryFailureActionTest {

    /**
     * {@link DeliveryFailurePolicy#REDELIVER} never publishes anywhere, so {@code create(...)} must not open a
     * parking channel at all, even when a {@code parkingDestination} happens to be supplied alongside it. Opening
     * one anyway would waste a channel nothing will ever use, and could fail startup for a resource the source
     * never needed.
     */
    @Test
    void create_opens_no_parking_resources_when_the_policy_is_REDELIVER_even_with_a_parkingDestination_given() {
        Connection connection = mock(Connection.class);
        Channel consumeChannel = mock(Channel.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");

        RabbitMqDeliveryFailureAction.create(connection, consumeChannel, DeliveryFailurePolicy.REDELIVER,
                parkingDestination, LoggerFactory.getLogger(getClass()));

        verifyNoInteractions(connection);
    }

    /**
     * A parking publish that failed with no copy parked returns FAILED instead of letting the exception escape
     * {@code apply}, and sends neither a negative nor a positive acknowledgement, leaving the delivery for the source
     * to hold.
     */
    @Test
    void apply_returns_FAILED_without_nacking_when_the_parking_publish_fails_with_no_copy_parked() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");
        doThrow(new RabbitMqPublishException("publish failed"))
                .when(parkingPublisher).publish("exchange", "routingKey", new BasicProperties(), new byte[0]);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, LoggerFactory.getLogger(getClass()));

        RabbitMqHeldWindow.Outcome outcome = action.apply(42L, new BasicProperties(), new byte[0], () -> true);

        assertThat(outcome).isEqualTo(RabbitMqHeldWindow.Outcome.FAILED);
        verify(consumeChannel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(consumeChannel, never()).basicAck(anyLong(), anyBoolean());
    }

    /**
     * A park that may have written its copy before failing cannot be told apart from one that did not, so it returns
     * UNCERTAIN and acknowledges nothing.
     */
    @Test
    void apply_returns_UNCERTAIN_without_acknowledging_when_the_parking_publish_fails_with_a_shutdown() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");
        doThrow(new ShutdownSignalException(false, false, null, null))
                .when(parkingPublisher).publish("exchange", "routingKey", new BasicProperties(), new byte[0]);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, LoggerFactory.getLogger(getClass()));

        RabbitMqHeldWindow.Outcome outcome = action.apply(42L, new BasicProperties(), new byte[0], () -> true);

        assertThat(outcome).isEqualTo(RabbitMqHeldWindow.Outcome.UNCERTAIN);
        verify(consumeChannel, never()).basicNack(anyLong(), anyBoolean(), anyBoolean());
        verify(consumeChannel, never()).basicAck(anyLong(), anyBoolean());
    }

    /**
     * A {@code basicAck} failure on a confirmed park propagates rather than being swallowed, and the log line
     * claiming the original was acknowledged never runs, since {@code ack(...)} throws before reaching it.
     */
    @Test
    void apply_never_logs_the_parked_and_acknowledged_line_when_basicAck_itself_fails() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");
        doThrow(new IOException("ack failed")).when(consumeChannel).basicAck(42L, false);
        Logger log = mock(Logger.class);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, log);

        assertThatThrownBy(() -> action.apply(42L, new BasicProperties(), new byte[0], () -> true))
                .isInstanceOf(RabbitMqSourceException.class);

        verifyNoInteractions(log);
    }

    /**
     * A confirmed park says what was done. A copy went to the parking destination and the acknowledgement for the
     * original was sent. It does not claim anything about what the broker did with that acknowledgement.
     */
    @Test
    void apply_logs_that_a_copy_was_parked_and_the_acknowledgement_sent_without_claiming_nothing_consumed_it() {
        // Given
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");
        Logger log = LoggerFactory.getLogger("RabbitMqDeliveryFailureActionTest.park");
        ListAppender<ILoggingEvent> logged = captureLogOf(log);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, log);

        // When
        action.apply(42L, new BasicProperties(), new byte[0], () -> true);

        // Then
        assertThat(logged.list).singleElement().satisfies(event -> assertAll(
                () -> assertThat(event.getLevel()).isEqualTo(Level.WARN),
                () -> assertThat(event.getFormattedMessage())
                        .contains("42", "\"exchange\"", "\"routingKey\"", "sent the acknowledgement for the original")
                        .doesNotContain("nothing consumed")));
    }

    /**
     * A failed delivery that is put back says that a negative acknowledgement with requeue was sent for it. It does
     * not claim the delivery was redelivered or that nothing consumed it, since the broker decides that.
     */
    @Test
    void redeliverFailure_logs_that_a_negative_acknowledgement_with_requeue_was_sent_without_claiming_a_redelivery() {
        // Given
        Channel consumeChannel = mock(Channel.class);
        Logger log = LoggerFactory.getLogger("RabbitMqDeliveryFailureActionTest.redeliver");
        ListAppender<ILoggingEvent> logged = captureLogOf(log);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.REDELIVER,
                null, null, log);

        // When
        action.redeliverFailure(42L);

        // Then
        assertThat(logged.list).singleElement().satisfies(event -> assertAll(
                () -> assertThat(event.getLevel()).isEqualTo(Level.WARN),
                () -> assertThat(event.getFormattedMessage())
                        .contains("42", "negative acknowledgement with requeue")
                        .doesNotContain("Redelivered", "nothing consumed")));
    }

    /**
     * A {@code basicNack} failure on {@link RabbitMqDeliveryFailureAction#redeliverFailure(long)} propagates rather
     * than being swallowed, and the failure warning never runs, since {@code redeliver(...)} throws before reaching
     * it.
     */
    @Test
    void redeliverFailure_never_logs_the_failure_warning_when_basicNack_itself_fails() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        doThrow(new IOException("nack failed")).when(consumeChannel).basicNack(42L, false, true);
        Logger log = mock(Logger.class);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.REDELIVER,
                null, null, log);

        assertThatThrownBy(() -> action.redeliverFailure(42L))
                .isInstanceOf(RabbitMqSourceException.class);

        verifyNoInteractions(log);
    }

    /**
     * {@link DeliveryFailurePolicy#PARK} republishes the delivery's own raw {@code properties} unchanged, a
     * caller-supplied {@code correlationId} included, rather than rebuilding them from a decoded {@code CloudEvent}
     * and losing every AMQP field outside the CloudEvents mapping.
     */
    @Test
    void apply_parks_the_original_properties_unchanged_preserving_metadata_outside_the_cloudEvents_mapping() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey");
        BasicProperties originalProperties = new BasicProperties.Builder().correlationId("caller-correlation-id").build();
        byte[] originalBody = "payload".getBytes();
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, LoggerFactory.getLogger(getClass()));

        action.apply(42L, originalProperties, originalBody, () -> true);

        verify(parkingPublisher).publish("exchange", "routingKey", originalProperties, originalBody);
    }

    /**
     * {@code parkingDestination}'s own configured headers reach the parked message alongside the delivery's
     * original AMQP fields, rather than being dropped in favor of the raw properties alone.
     */
    @Test
    void apply_merges_the_parking_destinations_own_headers_onto_the_original_properties() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey")
                .withHeaders(Map.of("parked-reason", "handler-failure"));
        BasicProperties originalProperties = new BasicProperties.Builder()
                .correlationId("caller-correlation-id")
                .headers(Map.of("tenant", "acme"))
                .build();
        byte[] originalBody = "payload".getBytes();
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, LoggerFactory.getLogger(getClass()));

        action.apply(42L, originalProperties, originalBody, () -> true);

        ArgumentCaptor<BasicProperties> parkedPropertiesCaptor = ArgumentCaptor.forClass(BasicProperties.class);
        verify(parkingPublisher).publish(eq("exchange"), eq("routingKey"), parkedPropertiesCaptor.capture(), eq(originalBody));
        BasicProperties parkedProperties = parkedPropertiesCaptor.getValue();
        assertThat(parkedProperties.getCorrelationId()).isEqualTo("caller-correlation-id");
        assertThat(parkedProperties.getHeaders())
                .containsEntry("tenant", "acme")
                .containsEntry("parked-reason", "handler-failure");
    }

    /**
     * On a colliding key, {@code parkingDestination}'s own header value wins over the delivery's original one,
     * matching {@link RabbitMqDeliveryFailureAction}'s documented merge order. Disjoint keys alone cannot tell a
     * correct merge from one whose precedence is silently reversed.
     */
    @Test
    void apply_lets_the_parking_destinations_header_win_over_the_originals_on_a_colliding_key() throws Exception {
        Channel consumeChannel = mock(Channel.class);
        RabbitMqConfirmPublisher parkingPublisher = mock(RabbitMqConfirmPublisher.class);
        RabbitMqDestination parkingDestination = RabbitMqDestination.of("exchange", "routingKey")
                .withHeaders(Map.of("parked-reason", "destination-value"));
        BasicProperties originalProperties = new BasicProperties.Builder()
                .headers(Map.of("parked-reason", "original-value"))
                .build();
        byte[] originalBody = "payload".getBytes();
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(consumeChannel, DeliveryFailurePolicy.PARK,
                parkingPublisher, parkingDestination, LoggerFactory.getLogger(getClass()));

        action.apply(42L, originalProperties, originalBody, () -> true);

        ArgumentCaptor<BasicProperties> parkedPropertiesCaptor = ArgumentCaptor.forClass(BasicProperties.class);
        verify(parkingPublisher).publish(eq("exchange"), eq("routingKey"), parkedPropertiesCaptor.capture(), eq(originalBody));
        assertThat(parkedPropertiesCaptor.getValue().getHeaders())
                .containsEntry("parked-reason", "destination-value");
    }

    /**
     * Only a failure the client recovers the connection from lets a source wait for the delivery to arrive again
     * instead of stopping. For each other case here that wait would be for a channel that never comes back.
     */
    @Test
    void isLostToConnectionRecovery_is_true_only_for_a_connection_failure_the_client_recovers_from() {
        RabbitMqDeliveryFailureAction recovering = new RabbitMqDeliveryFailureAction(mock(Channel.class, withSettings().extraInterfaces(Recoverable.class)),
                DeliveryFailurePolicy.REDELIVER, null, null, LoggerFactory.getLogger(getClass()));
        RabbitMqDeliveryFailureAction notRecovering = new RabbitMqDeliveryFailureAction(mock(Channel.class),
                DeliveryFailurePolicy.REDELIVER, null, null, LoggerFactory.getLogger(getClass()));
        ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, null);

        assertThat(recovering.isLostToConnectionRecovery(new AlreadyClosedException(connectionDropped))).isTrue();
        assertThat(recovering.isLostToConnectionRecovery(connectionDropped)).isTrue();
        assertThat(recovering.isLostToConnectionRecovery(new RabbitMqSourceException("ack failed", new IOException("broken pipe")))).isTrue();

        assertThat(recovering.isLostToConnectionRecovery(new ShutdownSignalException(true, true, null, null))).as("connection closed by the application").isFalse();
        assertThat(recovering.isLostToConnectionRecovery(new AlreadyClosedException(new ShutdownSignalException(false, false, null, null)))).as("channel closed by the broker").isFalse();
        assertThat(recovering.isLostToConnectionRecovery(new RabbitMqSourceException("no cause"))).isFalse();
        assertThat(recovering.isLostToConnectionRecovery(new IllegalStateException("unrelated"))).isFalse();
        assertThat(recovering.isLostToConnectionRecovery(new OutOfMemoryError())).isFalse();
        assertThat(notRecovering.isLostToConnectionRecovery(new AlreadyClosedException(connectionDropped))).as("connection without automatic recovery").isFalse();
    }

    /**
     * After a dropped connection a {@code Recoverable} channel is reopened, so that close ends nothing. On a wrapper
     * around the client's own channel a recovery underneath may reopen it without telling the source, so that close
     * isn't final there either. The client's own channel has no recovery underneath, so every close is final.
     */
    @ParameterizedTest
    @MethodSource("closesByChannelKind")
    void isClosedForGood_is_false_only_for_a_close_a_recovery_may_reopen_the_channel_after(Channel channel, ShutdownSignalException close, boolean closedForGood) {
        assertThat(actionOn(channel).isClosedForGood(close)).isEqualTo(closedForGood);
    }

    /**
     * The client doesn't expose the condition a connection was built with, so the source is given it. A close the
     * condition rejects is never recovered, whatever amqp-client's default would have said, and a close it accepts is.
     */
    @Test
    void isLostToConnectionRecovery_follows_the_given_recovery_condition_for_a_connection_close() {
        ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, null);
        ShutdownSignalException connectionClosedByApplication = new ShutdownSignalException(true, true, null, null);
        RabbitMqDeliveryFailureAction rejecting = actionOn(recoverable(), close -> false);
        RabbitMqDeliveryFailureAction accepting = actionOn(recoverable(), close -> true);

        assertAll(
                () -> assertThat(rejecting.isLostToConnectionRecovery(connectionDropped)).as("rejected close, shutdown").isFalse(),
                () -> assertThat(rejecting.isLostToConnectionRecovery(new AlreadyClosedException(connectionDropped))).as("rejected close, already closed").isFalse(),
                () -> assertThat(accepting.isLostToConnectionRecovery(connectionDropped)).as("accepted close, shutdown").isTrue(),
                () -> assertThat(accepting.isLostToConnectionRecovery(new AlreadyClosedException(connectionDropped))).as("accepted close, already closed").isTrue(),
                () -> assertThat(accepting.isLostToConnectionRecovery(connectionClosedByApplication)).as("close the application started, whatever the condition says").isFalse(),
                () -> assertThat(accepting.isLostToConnectionRecovery(new AlreadyClosedException(connectionClosedByApplication))).as("close the application started, already closed").isFalse(),
                () -> assertThat(accepting.isLostToConnectionRecovery(new ShutdownSignalException(false, false, null, null))).as("channel close is never recovered").isFalse(),
                () -> assertThat(rejecting.isLostToConnectionRecovery(new RabbitMqSourceException("ack failed", new IOException("broken pipe")))).as("an I/O failure is not a close the condition judges").isTrue());
    }

    @Test
    void isLostToConnectionRecovery_keeps_amqp_clients_default_condition_when_none_is_given() {
        RabbitMqDeliveryFailureAction defaulted = actionOn(recoverable());

        assertAll(
                () -> assertThat(defaulted.isLostToConnectionRecovery(new ShutdownSignalException(true, false, null, null))).isTrue(),
                () -> assertThat(defaulted.isLostToConnectionRecovery(new ShutdownSignalException(true, true, null, null))).isFalse());
    }

    /**
     * The client never recovers from a close or an abort the application called on the connection, whatever its
     * recovery triggering condition says, so a source that waited for a recovery would sit idle for ever.
     */
    @Test
    void a_connection_close_the_application_started_is_closed_for_good_and_not_lost_to_recovery_even_when_the_condition_accepts_every_close() {
        ShutdownSignalException closedByApplication = new ShutdownSignalException(true, true, null, mock(Connection.class));
        RabbitMqDeliveryFailureAction action = actionOn(recoverable(), close -> true);

        assertAll(
                () -> assertThat(action.isClosedForGood(closedByApplication)).as("closed for good").isTrue(),
                () -> assertThat(action.isLostToConnectionRecovery(closedByApplication)).as("lost to recovery").isFalse());
    }

    /**
     * The shutdown listener sees the close itself and an acknowledgement that raced it sees an
     * {@code AlreadyClosedException} the client built from it. Both are one close, so a condition that tells the two
     * kinds of exception apart must give both the same answer.
     */
    @Test
    void a_close_and_the_AlreadyClosedException_of_an_acknowledgement_that_raced_it_get_the_same_answer_when_the_close_arrives_first() {
        ShutdownSignalException original = new ShutdownSignalException(true, false, null, mock(Connection.class));
        Channel channel = recoverable();
        when(channel.getCloseReason()).thenReturn(original);
        RabbitMqDeliveryFailureAction action = actionOn(channel, close -> !(close instanceof AlreadyClosedException));

        assertAll(
                () -> assertThat(action.isClosedForGood(original)).as("closed for good, the close").isFalse(),
                () -> assertThat(action.isLostToConnectionRecovery(original)).as("lost to recovery, the close").isTrue(),
                () -> assertThat(action.isLostToConnectionRecovery(new AlreadyClosedException(original))).as("lost to recovery, the acknowledgement").isTrue());
    }

    @Test
    void a_close_and_the_AlreadyClosedException_of_an_acknowledgement_that_raced_it_get_the_same_answer_when_the_exception_arrives_first() {
        ShutdownSignalException original = new ShutdownSignalException(true, false, null, mock(Connection.class));
        Channel channel = recoverable();
        when(channel.getCloseReason()).thenReturn(original);
        RabbitMqDeliveryFailureAction action = actionOn(channel, close -> !(close instanceof AlreadyClosedException));

        assertAll(
                () -> assertThat(action.isLostToConnectionRecovery(new AlreadyClosedException(original))).as("lost to recovery, the acknowledgement").isTrue(),
                () -> assertThat(action.isLostToConnectionRecovery(original)).as("lost to recovery, the close").isTrue(),
                () -> assertThat(action.isClosedForGood(original)).as("closed for good, the close").isFalse());
    }

    @ParameterizedTest
    @MethodSource("connectionDropsByChannelKindAndCondition")
    void isClosedForGood_for_a_dropped_connection_follows_the_given_recovery_condition(Channel channel, Predicate<ShutdownSignalException> condition, boolean closedForGood) {
        ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, mock(Connection.class));

        assertThat(actionOn(channel, condition).isClosedForGood(connectionDropped)).isEqualTo(closedForGood);
    }

    /**
     * The shutdown listener and a delivery worker whose acknowledgement failed on the closed channel see the same close
     * on two threads. The condition may be a call to something slow, so the second thread has to wait for the first
     * one's answer and reuse it rather than ask again.
     */
    @Test
    void the_recovery_condition_is_asked_once_for_a_close_two_threads_see_at_the_same_time_and_both_get_its_answer() throws Exception {
        ShutdownSignalException original = new ShutdownSignalException(true, false, null, mock(Connection.class));
        Channel channel = recoverable();
        when(channel.getCloseReason()).thenReturn(original);
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch firstAsked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        Predicate<ShutdownSignalException> condition = close -> {
            asked.incrementAndGet();
            firstAsked.countDown();
            awaitOrFail(release);
            return true;
        };
        RabbitMqDeliveryFailureAction action = actionOn(channel, condition);
        AtomicReference<Boolean> shutdownListenerAnswer = new AtomicReference<>();
        AtomicReference<Boolean> deliveryWorkerAnswer = new AtomicReference<>();
        Thread shutdownListener = daemon(() -> shutdownListenerAnswer.set(action.isLostToConnectionRecovery(original)));
        Thread deliveryWorker = daemon(() -> deliveryWorkerAnswer.set(action.isLostToConnectionRecovery(new AlreadyClosedException(original))));

        try {
            shutdownListener.start();
            awaitOrFail(firstAsked);
            deliveryWorker.start();
            // Either the second thread waits for the first one's answer, or it has entered the condition itself
            await().atMost(Duration.ofSeconds(10)).until(() -> asked.get() > 1
                    || deliveryWorker.getState() == Thread.State.BLOCKED || deliveryWorker.getState() == Thread.State.WAITING);
        } finally {
            release.countDown();
            shutdownListener.join(10_000);
            deliveryWorker.join(10_000);
        }

        assertAll(
                () -> assertThat(asked).as("times the condition was asked").hasValue(1),
                () -> assertThat(shutdownListenerAnswer.get()).as("shutdown listener's answer").isTrue(),
                () -> assertThat(deliveryWorkerAnswer.get()).as("delivery worker's answer").isTrue());
    }

    @Test
    void a_recovery_condition_that_throws_is_asked_once_for_a_close_seen_twice_and_gives_the_answer_that_the_client_does_not_recover() {
        ShutdownSignalException original = new ShutdownSignalException(true, false, null, mock(Connection.class));
        Channel channel = recoverable();
        when(channel.getCloseReason()).thenReturn(original);
        AtomicInteger asked = new AtomicInteger();
        Predicate<ShutdownSignalException> throwing = close -> {
            asked.incrementAndGet();
            throw new IllegalStateException("the condition failed");
        };
        Logger log = LoggerFactory.getLogger(getClass().getName() + ".throwing-condition");
        ListAppender<ILoggingEvent> logged = captureLogOf(log);
        RabbitMqDeliveryFailureAction action = new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, log,
                RabbitMqSourceListenerCalls.none(), throwing);

        assertAll(
                () -> assertThat(action.isLostToConnectionRecovery(original)).as("lost to recovery, the close").isFalse(),
                () -> assertThat(action.isLostToConnectionRecovery(new AlreadyClosedException(original))).as("lost to recovery, the acknowledgement").isFalse(),
                () -> assertThat(action.isClosedForGood(original)).as("closed for good, the close").isTrue(),
                () -> assertThat(asked).as("times the condition was asked").hasValue(1),
                () -> assertThat(logged.list).as("warnings logged").extracting(ILoggingEvent::getLevel).containsExactly(Level.WARN));
    }

    /**
     * The connection driver hands an exception handler the connection underneath the {@code AutorecoveringConnection},
     * and a close of that one carries the initiated-by-application mark although the outer connection's manual-close
     * flag stays unset. The client recovers from it when its condition accepts, so the condition decides.
     */
    @Test
    void a_close_with_the_application_mark_that_the_outer_connection_did_not_start_follows_the_recovery_condition() throws Exception {
        ShutdownSignalException closedUnderneath = new ShutdownSignalException(true, true, null, mock(Connection.class));
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        setManuallyClosed(connection, false);
        Channel channel = recoverable();
        when(channel.getConnection()).thenReturn(connection);
        AtomicInteger asked = new AtomicInteger();
        RabbitMqDeliveryFailureAction accepting = actionOn(channel, close -> {
            asked.incrementAndGet();
            return true;
        });

        assertAll(
                () -> assertThat(accepting.isLostToConnectionRecovery(closedUnderneath)).as("lost to recovery").isTrue(),
                () -> assertThat(accepting.isClosedForGood(closedUnderneath)).as("closed for good").isFalse(),
                () -> assertThat(asked).as("times the condition was asked").hasValue(1));
    }

    @Test
    void a_close_with_the_application_mark_that_the_outer_connection_started_is_closed_for_good_without_asking_the_recovery_condition() throws Exception {
        ShutdownSignalException closedByApplication = new ShutdownSignalException(true, true, null, mock(Connection.class));
        AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
        setManuallyClosed(connection, true);
        Channel channel = recoverable();
        when(channel.getConnection()).thenReturn(connection);
        AtomicInteger asked = new AtomicInteger();
        RabbitMqDeliveryFailureAction accepting = actionOn(channel, close -> {
            asked.incrementAndGet();
            return true;
        });

        assertAll(
                () -> assertThat(accepting.isLostToConnectionRecovery(closedByApplication)).as("lost to recovery").isFalse(),
                () -> assertThat(accepting.isClosedForGood(closedByApplication)).as("closed for good").isTrue(),
                () -> assertThat(asked).as("times the condition was asked").hasValue(0));
    }

    /**
     * The client's own recovering channel hands out the connection underneath, never the {@code AutorecoveringConnection}
     * the application holds, so the manual-close flag is read from the connection the action is given.
     */
    @Test
    void a_close_with_the_application_mark_follows_the_recovery_condition_when_the_given_connection_did_not_start_it_and_the_channel_hands_out_the_connection_underneath() throws Exception {
        ShutdownSignalException closedUnderneath = new ShutdownSignalException(true, true, null, mock(Connection.class));
        AutorecoveringConnection given = mock(AutorecoveringConnection.class);
        setManuallyClosed(given, false);
        Channel channel = recoverable();
        when(channel.getConnection()).thenReturn(mock(AMQConnection.class));
        AtomicInteger asked = new AtomicInteger();
        RabbitMqDeliveryFailureAction accepting = actionOn(channel, close -> {
            asked.incrementAndGet();
            return true;
        }, given);

        assertAll(
                () -> assertThat(accepting.isLostToConnectionRecovery(closedUnderneath)).as("lost to recovery").isTrue(),
                () -> assertThat(accepting.isClosedForGood(closedUnderneath)).as("closed for good").isFalse(),
                () -> assertThat(asked).as("times the condition was asked").hasValue(1));
    }

    @Test
    void a_close_with_the_application_mark_is_closed_for_good_without_asking_the_recovery_condition_when_the_given_connection_started_it_and_the_channel_hands_out_the_connection_underneath() throws Exception {
        ShutdownSignalException closedByApplication = new ShutdownSignalException(true, true, null, mock(Connection.class));
        AutorecoveringConnection given = mock(AutorecoveringConnection.class);
        setManuallyClosed(given, true);
        Channel channel = recoverable();
        when(channel.getConnection()).thenReturn(mock(AMQConnection.class));
        AtomicInteger asked = new AtomicInteger();
        RabbitMqDeliveryFailureAction accepting = actionOn(channel, close -> {
            asked.incrementAndGet();
            return true;
        }, given);

        assertAll(
                () -> assertThat(accepting.isLostToConnectionRecovery(closedByApplication)).as("lost to recovery").isFalse(),
                () -> assertThat(accepting.isClosedForGood(closedByApplication)).as("closed for good").isTrue(),
                () -> assertThat(asked).as("times the condition was asked").hasValue(0));
    }

    @Test
    void the_constructor_and_create_reject_a_null_recovery_condition() {
        Channel channel = recoverable();

        assertAll(
                () -> assertThatThrownBy(() -> new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null,
                        LoggerFactory.getLogger(getClass()), RabbitMqSourceListenerCalls.none(), null))
                        .isInstanceOf(NullPointerException.class).hasMessageContaining("recoveryCondition"),
                () -> assertThatThrownBy(() -> RabbitMqDeliveryFailureAction.create(mock(Connection.class), channel, DeliveryFailurePolicy.REDELIVER, null,
                        LoggerFactory.getLogger(getClass()), RabbitMqSourceListenerCalls.none(), null))
                        .isInstanceOf(NullPointerException.class).hasMessageContaining("recoveryCondition"));
    }

    @Test
    void mayHideRecovery_is_true_only_for_a_channel_that_is_neither_recoverable_nor_the_clients_own() {
        assertThat(actionOn(mock(Channel.class, withSettings().extraInterfaces(Recoverable.class))).mayHideRecovery()).as("Recoverable channel").isFalse();
        assertThat(actionOn(mock(ChannelN.class)).mayHideRecovery()).as("the client's own channel").isFalse();
        assertThat(actionOn(mock(Channel.class)).mayHideRecovery()).as("wrapper channel").isTrue();
    }

    private static Stream<Arguments> closesByChannelKind() {
        ShutdownSignalException channelClosedByBroker = new ShutdownSignalException(false, false, null, mock(Channel.class));
        ShutdownSignalException channelClosedByApplication = new ShutdownSignalException(false, true, null, mock(Channel.class));
        ShutdownSignalException connectionDropped = new ShutdownSignalException(true, false, null, mock(Connection.class));
        ShutdownSignalException connectionClosedByApplication = new ShutdownSignalException(true, true, null, mock(Connection.class));
        return Stream.of(
                argumentSet("Recoverable, channel closed by the broker", recoverable(), channelClosedByBroker, true),
                argumentSet("Recoverable, channel closed by the application", recoverable(), channelClosedByApplication, true),
                argumentSet("Recoverable, connection closed by the application", recoverable(), connectionClosedByApplication, true),
                argumentSet("Recoverable, connection dropped", recoverable(), connectionDropped, false),
                argumentSet("client's own, channel closed by the broker", mock(ChannelN.class), channelClosedByBroker, true),
                argumentSet("client's own, channel closed by the application", mock(ChannelN.class), channelClosedByApplication, true),
                argumentSet("client's own, connection closed by the application", mock(ChannelN.class), connectionClosedByApplication, true),
                argumentSet("client's own, connection dropped", mock(ChannelN.class), connectionDropped, true),
                argumentSet("wrapper, channel closed by the broker", mock(Channel.class), channelClosedByBroker, true),
                argumentSet("wrapper, channel closed by the application", mock(Channel.class), channelClosedByApplication, true),
                argumentSet("wrapper, connection closed by the application", mock(Channel.class), connectionClosedByApplication, true),
                argumentSet("wrapper, connection dropped", mock(Channel.class), connectionDropped, false)
        );
    }

    private static void setManuallyClosed(AutorecoveringConnection connection, boolean manuallyClosed) throws ReflectiveOperationException {
        Field field = AutorecoveringConnection.class.getDeclaredField("manuallyClosed");
        field.setAccessible(true);
        field.setBoolean(connection, manuallyClosed);
    }

    private static Thread daemon(Runnable task) {
        Thread thread = new Thread(task);
        thread.setDaemon(true);
        return thread;
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).as("latch released in time").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Channel recoverable() {
        return mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));
    }

    private static Stream<Arguments> connectionDropsByChannelKindAndCondition() {
        Predicate<ShutdownSignalException> rejecting = close -> false;
        Predicate<ShutdownSignalException> accepting = close -> true;
        return Stream.of(
                argumentSet("Recoverable, condition rejects", recoverable(), rejecting, true),
                argumentSet("Recoverable, condition accepts", recoverable(), accepting, false),
                argumentSet("wrapper, condition rejects", mock(Channel.class), rejecting, true),
                argumentSet("wrapper, condition accepts", mock(Channel.class), accepting, false),
                argumentSet("client's own, condition accepts", mock(ChannelN.class), accepting, true)
        );
    }

    private RabbitMqDeliveryFailureAction actionOn(Channel channel, Predicate<ShutdownSignalException> recoveryCondition) {
        return new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, LoggerFactory.getLogger(getClass()),
                RabbitMqSourceListenerCalls.none(), recoveryCondition);
    }

    private RabbitMqDeliveryFailureAction actionOn(Channel channel, Predicate<ShutdownSignalException> recoveryCondition, Connection connection) {
        return new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, LoggerFactory.getLogger(getClass()),
                RabbitMqSourceListenerCalls.none(), recoveryCondition, connection);
    }

    private RabbitMqDeliveryFailureAction actionOn(Channel channel) {
        return new RabbitMqDeliveryFailureAction(channel, DeliveryFailurePolicy.REDELIVER, null, null, LoggerFactory.getLogger(getClass()));
    }

    private static ListAppender<ILoggingEvent> captureLogOf(Logger log) {
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        ((ch.qos.logback.classic.Logger) log).addAppender(logged);
        return logged;
    }
}
