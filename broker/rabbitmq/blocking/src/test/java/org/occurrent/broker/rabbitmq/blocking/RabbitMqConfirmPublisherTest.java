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
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.AlreadyClosedException;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownSignalException;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.as;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link RabbitMqConfirmPublisher} is the one confirmed-publish implementation both {@link RabbitMqCloudEventSink}
 * and the consume-side parking path in {@link RabbitMqDeliveryFailureAction} share. Its confirm-wait timeout,
 * interruption and channel-retirement behaviour are already exercised through the sink's own public API in
 * {@code RabbitMqCloudEventSinkChannelRetirementTest}, unchanged by the extraction since this class is exactly what
 * that test already ran against. This class covers the two things that test does not: a failure opening the
 * channel after it was already created, and a plain, direct publish of already-built properties and a body, the
 * shape the parking path calls with.
 */
class RabbitMqConfirmPublisherTest {

    /**
     * {@code connection.openChannel()} can succeed and {@code channel.confirmSelect()} can still fail. Before this,
     * the channel that call already opened was never closed, since only the case where {@code openChannel()} itself
     * fails was handled.
     */
    @Test
    void a_confirmSelect_failure_closes_the_channel_that_was_already_opened() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        doThrow(new IOException("confirmSelect failed")).when(channel).confirmSelect();

        assertThatThrownBy(() -> new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5)))
                .isInstanceOf(RabbitMqPublishException.class);

        verify(channel).close();
    }

    @Test
    void publish_sends_the_given_properties_and_body_unchanged_to_the_given_exchange_and_routingKey() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        when(channel.waitForConfirms(anyLong())).thenReturn(true);
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));
        byte[] body = "raw body".getBytes(StandardCharsets.UTF_8);
        BasicProperties properties = new BasicProperties.Builder().contentType("text/plain").build();

        publisher.publish("exchange", "routingKey", properties, body);

        verify(channel).basicPublish(eq("exchange"), eq("routingKey"), eq(true), any(BasicProperties.class), eq(body));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("failingReplacements")
    void publishForParking_returns_a_retryable_failure_and_sends_nothing_when_the_closed_channel_cannot_be_replaced(
            String name, ChannelReplacement replacement, String expectedMessage) throws Exception {
        Connection connection = mock(Connection.class);
        Channel closedChannel = mock(Channel.class);
        Channel replacementChannel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(closedChannel));
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));
        replacement.arrange(connection, replacementChannel);
        var result = new AtomicReference<Object>();

        Throwable thrown = catchThrowable(() ->
                result.set(publisher.publishForParking("exchange", "routingKey", new BasicProperties(), new byte[0])));

        assertAll(
                () -> assertThat(thrown).as("thrown, which a source takes as an unknown outcome").isNull(),
                () -> assertThat(result.get()).as("retryable failure").isNotNull()
                        .extracting("cause", as(InstanceOfAssertFactories.THROWABLE))
                        .isInstanceOf(RabbitMqPublishException.class)
                        .hasMessage(expectedMessage),
                () -> verify(closedChannel, never()).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class)),
                () -> verify(replacementChannel, never()).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class)));
    }

    private static Stream<Arguments> failingReplacements() {
        String failed = "Failed to create a confirm-mode RabbitMQ channel";
        return Stream.of(
                arguments("no channel number",
                        (ChannelReplacement) (connection, channel) -> when(connection.openChannel()).thenReturn(Optional.empty()),
                        "No RabbitMQ channel number was available to create a confirm-mode channel on"),
                arguments("openChannel throws an IOException",
                        (ChannelReplacement) (connection, channel) -> when(connection.openChannel()).thenThrow(new IOException("open failed")),
                        failed),
                arguments("confirmSelect throws an IOException",
                        (ChannelReplacement) (connection, channel) -> {
                            when(connection.openChannel()).thenReturn(Optional.of(channel));
                            doThrow(new IOException("confirmSelect failed")).when(channel).confirmSelect();
                        },
                        failed),
                arguments("the connection is shut down",
                        (ChannelReplacement) (connection, channel) -> when(connection.openChannel())
                                .thenThrow(new ShutdownSignalException(true, false, null, connection)),
                        failed + " because the connection is shut down"));
    }

    private interface ChannelReplacement {
        void arrange(Connection connection, Channel replacement) throws IOException;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lostConfirms")
    void publishForParking_returns_a_failure_that_may_be_parked_and_retires_the_channel_when_the_confirm_is_lost(
            String name, ChannelFailure failure, Class<? extends RuntimeException> expectedCause) throws Exception {
        // Given
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        Channel replacement = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel), Optional.of(replacement));
        when(channel.isOpen()).thenReturn(true);
        failure.arrange(channel);
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));
        var result = new AtomicReference<Object>();

        // When
        Throwable thrown = catchThrowable(() ->
                result.set(publisher.publishForParking("exchange", "routingKey", new BasicProperties(), new byte[0])));

        // Then
        assertAll(
                () -> assertThat(thrown).as("thrown, which a source takes as an unknown outcome").isNull(),
                () -> assertThat(result.get()).as("retryable failure").isNotNull()
                        .extracting("cause", as(InstanceOfAssertFactories.THROWABLE))
                        .isInstanceOf(expectedCause),
                () -> assertThat(result.get()).extracting("mayBeParked").isEqualTo(true),
                () -> assertThat(result.get()).extracting("nacked").isEqualTo(false),
                () -> verify(channel).basicPublish(eq("exchange"), eq("routingKey"), eq(true), any(BasicProperties.class), any(byte[].class)),
                () -> verify(channel, timeout(2000)).close(),
                () -> verify(connection, times(2)).openChannel(),
                () -> verify(replacement, never()).close());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("lostConfirms")
    void publish_throws_the_cause_of_a_lost_confirm_to_a_sink(
            String name, ChannelFailure failure, Class<? extends RuntimeException> expectedCause) throws Exception {
        // Given
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel), Optional.of(mock(Channel.class)));
        when(channel.isOpen()).thenReturn(true);
        failure.arrange(channel);
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        // When
        Throwable thrown = catchThrowable(() -> publisher.publish("exchange", "routingKey", new BasicProperties(), new byte[0]));

        // Then
        assertThat(thrown).isExactlyInstanceOf(expectedCause);
    }

    private static Stream<Arguments> lostConfirms() {
        return Stream.of(
                arguments("the confirm wait times out",
                        (ChannelFailure) channel -> when(channel.waitForConfirms(anyLong())).thenThrow(new TimeoutException("expected, no confirm came")),
                        RabbitMqPublishTimeoutException.class),
                arguments("the channel shuts down during the confirm wait",
                        (ChannelFailure) channel -> when(channel.waitForConfirms(anyLong()))
                                .thenThrow(new ShutdownSignalException(false, false, null, channel)),
                        RabbitMqPublishException.class),
                arguments("the connection shuts down during the send",
                        (ChannelFailure) channel -> doThrow(new ShutdownSignalException(true, false, null, channel))
                                .when(channel).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class)),
                        RabbitMqPublishException.class),
                arguments("the send fails with an IOException",
                        (ChannelFailure) channel -> doThrow(new IOException("expected, the socket write failed"))
                                .when(channel).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class)),
                        RabbitMqPublishException.class));
    }

    private interface ChannelFailure {
        void arrange(Channel channel) throws Exception;
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("clientSideSendFailures")
    void publishForParking_rethrows_what_the_client_throws_on_its_own_side_of_the_send_and_retires_the_channel(
            String name, Throwable clientFailure) throws Exception {
        // Given
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel), Optional.of(mock(Channel.class)));
        when(channel.isOpen()).thenReturn(true);
        doThrow(clientFailure).when(channel).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class));
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        // When
        Throwable thrown = catchThrowable(() -> publisher.publishForParking("exchange", "routingKey", new BasicProperties(), new byte[0]));

        // Then
        assertAll(
                () -> assertThat(thrown).isSameAs(clientFailure),
                () -> verify(channel, timeout(2000)).close(),
                () -> verify(connection, times(2)).openChannel());
    }

    private static Stream<Arguments> clientSideSendFailures() {
        return Stream.of(
                arguments("a metrics hook throws a RuntimeException", new IllegalStateException("expected, a MetricsCollector hook threw")),
                arguments("a metrics hook throws an Error", new Error("expected, a MetricsCollector hook threw")));
    }

    @Test
    void throws_RabbitMqPublishException_from_publishForParking_when_interrupted_waiting_for_the_confirm() throws Exception {
        // Given
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel), Optional.of(mock(Channel.class)));
        when(channel.isOpen()).thenReturn(true);
        when(channel.waitForConfirms(anyLong())).thenThrow(new InterruptedException("expected, the source is closing"));
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        // When
        Throwable thrown = catchThrowable(() -> publisher.publishForParking("exchange", "routingKey", new BasicProperties(), new byte[0]));
        boolean interruptRestored = Thread.interrupted();

        // Then
        assertAll(
                () -> assertThat(thrown).isExactlyInstanceOf(RabbitMqPublishException.class)
                        .hasMessageContaining("Interrupted while waiting")
                        .hasCauseInstanceOf(InterruptedException.class),
                () -> assertThat(interruptRestored).as("interrupt status set again").isTrue(),
                () -> verify(channel, timeout(2000)).close());
    }

    @ParameterizedTest
    @MethodSource("invalidPublishDestinations")
    void an_unencodable_publish_destination_fails_before_basicPublish_without_retiring_the_channel(
            String exchange, String routingKey, Class<? extends RuntimeException> expectedFailure) throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        var publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        assertThatThrownBy(() -> publisher.publish(exchange, routingKey, new BasicProperties(), new byte[0]))
                .isExactlyInstanceOf(expectedFailure);

        verify(channel, never()).basicPublish(any(), any(), anyBoolean(), any(), any(byte[].class));
        verify(channel, never()).close();
        verify(connection).openChannel();
    }

    private static Stream<Arguments> invalidPublishDestinations() {
        String tooLong = "é".repeat(128);
        return Stream.of(
                arguments(tooLong, "routingKey", IllegalArgumentException.class),
                arguments("exchange", tooLong, IllegalArgumentException.class),
                arguments(null, "routingKey", IllegalStateException.class),
                arguments("exchange", null, IllegalStateException.class));
    }

    /**
     * This publisher needs its own per-publish token to match a {@code basic.return} (which carries no delivery tag)
     * back to the publish it belongs to, but that token used to be written into the AMQP {@code correlationId}
     * property itself, overwriting whatever the caller put there. The parking path in
     * {@link RabbitMqDeliveryFailureAction} republishes a delivery's own original properties through this publisher,
     * so an application {@code correlationId} on the most-likely-to-be-traced messages, the ones nothing could
     * decode, was lost on exactly the path an operator most needs it. The token now lives in its own header instead.
     */
    @Test
    void publish_preserves_a_caller_supplied_correlationId_instead_of_overwriting_it_with_its_own_return_matching_token() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.isOpen()).thenReturn(true);
        when(channel.waitForConfirms(anyLong())).thenReturn(true);
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));
        byte[] body = "raw body".getBytes(StandardCharsets.UTF_8);
        BasicProperties properties = new BasicProperties.Builder().correlationId("application-correlation-id").build();

        publisher.publish("exchange", "routingKey", properties, body);

        ArgumentCaptor<BasicProperties> published = ArgumentCaptor.forClass(BasicProperties.class);
        verify(channel).basicPublish(eq("exchange"), eq("routingKey"), eq(true), published.capture(), eq(body));
        assertThat(published.getValue().getCorrelationId()).isEqualTo("application-correlation-id");
    }

    @Test
    void close_closes_the_channel() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        publisher.close();

        verify(channel).close();
    }

    @Test
    void close_returns_normally_when_the_channel_close_throws_AlreadyClosedException() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        doThrow(alreadyClosed(channel)).when(channel).close();
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        assertThatCode(publisher::close).doesNotThrowAnyException();

        verify(channel).close();
    }

    /**
     * {@code ChannelN.close} rethrows a plain {@link ShutdownSignalException}, not an {@link AlreadyClosedException},
     * when the connection drops after the close request was sent and before the broker's reply arrived.
     */
    @Test
    void close_returns_normally_when_the_channel_close_throws_a_plain_ShutdownSignalException() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        doThrow(new ShutdownSignalException(true, false, null, channel)).when(channel).close();
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        assertThatCode(publisher::close).doesNotThrowAnyException();

        verify(channel).close();
    }

    @Test
    void close_propagates_an_unrelated_IOException_and_leaves_the_publisher_closed() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        IOException closeFailure = new IOException("close failed");
        doThrow(closeFailure).when(channel).close();
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        assertThatThrownBy(publisher::close).isSameAs(closeFailure);
        assertThatThrownBy(() -> publisher.publish("exchange", "routingKey", new BasicProperties(), new byte[0]))
                .isInstanceOf(RabbitMqPublishException.class)
                .hasMessageContaining("this publisher is closed");
        verify(connection).openChannel();
    }

    @Test
    void close_propagates_an_unrelated_TimeoutException() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        TimeoutException closeFailure = new TimeoutException("close timed out");
        doThrow(closeFailure).when(channel).close();
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofSeconds(5));

        assertThatThrownBy(publisher::close).isSameAs(closeFailure);
    }

    /**
     * Reproduces, deterministically enough for a regression test, a {@code close()} racing a timed-out publish's
     * own channel retirement. {@code retireChannel()} reassigns the channel field in two steps, retire the old one
     * and open its replacement, and a {@code close()} landing between those two steps used to read the field
     * before the replacement was assigned, closing the channel about to be retired anyway and never seeing the
     * replacement at all, which leaked it. Forces the interleaving by blocking the retirement's own
     * {@code openChannel()} call on a latch, starting {@code close()} on its own thread while that is still
     * blocked, and confirming it has not returned yet before releasing the latch.
     */
    @Test
    void close_racing_a_timed_out_publishs_channel_retirement_closes_the_replacement_not_the_retiring_channel() throws Exception {
        Connection connection = mock(Connection.class);
        Channel retiringChannel = mock(Channel.class);
        Channel replacementChannel = mock(Channel.class);
        AtomicInteger openChannelCalls = new AtomicInteger();
        CountDownLatch retirementBlocked = new CountDownLatch(1);
        CountDownLatch releaseRetirement = new CountDownLatch(1);
        when(connection.openChannel()).thenAnswer(invocation -> {
            if (openChannelCalls.incrementAndGet() == 2) {
                retirementBlocked.countDown();
                releaseRetirement.await(5, TimeUnit.SECONDS);
                return Optional.of(replacementChannel);
            }
            return Optional.of(retiringChannel);
        });
        when(retiringChannel.isOpen()).thenReturn(true);
        when(retiringChannel.waitForConfirms(anyLong())).thenThrow(new TimeoutException("confirm timed out"));
        RabbitMqConfirmPublisher publisher = new RabbitMqConfirmPublisher(connection, Duration.ofMillis(50));
        BasicProperties properties = new BasicProperties.Builder().contentType("text/plain").build();

        Thread timedOutPublish = new Thread(() -> {
            try {
                publisher.publish("exchange", "routingKey", properties, "body".getBytes(StandardCharsets.UTF_8));
            } catch (RabbitMqPublishTimeoutException ignored) {
                // Expected. This is the failure retireChannel() runs to recover from.
            }
        });
        timedOutPublish.start();
        assertThat(retirementBlocked.await(2, TimeUnit.SECONDS)).as("the retirement's openChannel() call should be blocked").isTrue();

        Thread closeCall = new Thread(() -> {
            try {
                publisher.close();
            } catch (IOException | TimeoutException ignored) {
                // Nothing to assert on here; the outcome this test checks is which channel actually got closed.
            }
        });
        closeCall.start();
        // close() shares publishLock with the still-in-flight publish/retirement, so it must still be blocked too.
        closeCall.join(500);
        assertThat(closeCall.isAlive()).as("close() must wait for the in-flight retirement rather than racing it").isTrue();
        verify(replacementChannel, never()).close();

        releaseRetirement.countDown();
        timedOutPublish.join(TimeUnit.SECONDS.toMillis(5));
        closeCall.join(TimeUnit.SECONDS.toMillis(5));

        assertThat(timedOutPublish.isAlive()).isFalse();
        assertThat(closeCall.isAlive()).isFalse();
        // The replacement retireChannel() assigned is the one close() must close, not the one it retired.
        verify(replacementChannel, timeout(2000)).close();
    }

    private static AlreadyClosedException alreadyClosed(Channel channel) {
        return new AlreadyClosedException(new ShutdownSignalException(true, true, null, channel));
    }
}
