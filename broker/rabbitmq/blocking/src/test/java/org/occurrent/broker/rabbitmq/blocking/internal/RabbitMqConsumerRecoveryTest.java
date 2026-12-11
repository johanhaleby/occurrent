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

package org.occurrent.broker.rabbitmq.blocking.internal;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AlreadyClosedException; import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery.UNFINISHED_RECOVERY_WARNING_NANOS;

/**
 * Unit tests for {@link RabbitMqConsumerRecovery} against a mocked {@link AutorecoveringConnection}, driving the recovery
 * listener it registers and the shutdown listener calls of a source in the order the client makes them. The real client is covered against a broker by the
 * consumer recovery tests of the two sources.
 */
class RabbitMqConsumerRecoveryTest {

    private static final String QUEUE = "the-queue";

    private final AtomicReference<String> consumerTag = new AtomicReference<>();
    private final AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
    private final AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
    private final Channel underneath = mock(Channel.class);
    private final ch.qos.logback.classic.Logger log = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("consumer-recovery-test");
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(consumerTag, QUEUE, log);

    @BeforeEach
    void attachLogAppender() {
        when(channel.getDelegate()).thenReturn(underneath);
        logged.start();
        log.addAppender(logged);
    }

    @AfterEach
    void detachLogAppender() {
        log.detachAppender(logged);
    }

    @Test
    void a_source_without_a_tag_when_the_recovery_started_still_has_none_after_it_and_logs_nothing() {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(logged.list).isEmpty());
    }

    @Test
    void a_recovery_that_runs_topology_recovery_leaves_the_held_tag_alone_and_logs_nothing() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-1"),
                () -> assertThat(logged.list).isEmpty(),
                () -> verifyNoInteractions(channel));
    }

    @Test
    void consume_holds_the_tag_when_no_shutdown_overlapped_it() throws Exception {
        recovery.attachTo(connection, channel);

        recovery.consume(channel, ignored -> "tag-1");

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-1"),
                () -> verify(channel, never()).basicCancel(any()));
    }

    @Test
    void consume_registers_nothing_while_a_recovery_runs() throws Exception {
        recovery.attachTo(connection, channel);
        capturedRecoveryListener().handleRecoveryStarted(connection);

        recovery.consume(channel, ignored -> {
            throw new AssertionError("registered a consumer while a recovery ran");
        });

        assertThat(consumerTag.get()).isNull();
    }

    @Test
    void consume_registers_again_once_the_recovery_has_ended() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        recovery.consume(channel, ignored -> "tag-1");

        assertThat(consumerTag.get()).isEqualTo("tag-1");
    }

    @Test
    void consume_holds_a_tag_registered_after_an_earlier_shutdown() throws Exception {
        recovery.attachTo(connection, channel);
        consumerTag.set("tag-1");
        recovery.channelShutDown(channel);

        recovery.consume(channel, ignored -> "tag-2");

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-2"),
                () -> verify(channel, never()).basicCancel("tag-2"));
    }

    @Test
    void a_shutdown_during_consume_does_not_wait_for_basicConsume_and_consume_then_cancels_its_tag() throws Exception {
        recovery.attachTo(connection, channel);

        ShutdownDuringConsume shutdown = consumeWhileTheChannelShutsDown("tag-registered-as-the-channel-shut-down");

        assertAll(
                () -> assertThat(shutdown.finishedWhileConsuming()).as("the shutdown finished while basicConsume was still running").isTrue(),
                () -> verify(underneath).basicCancel("tag-registered-as-the-channel-shut-down"),
                () -> assertThat(consumerTag.get()).isNull());
    }

    @Test
    void a_consumer_cancelled_by_a_shutdown_during_consume_is_not_left_for_cancelRetired() throws Exception {
        recovery.attachTo(connection, channel);
        consumeWhileTheChannelShutsDown("tag-1");

        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(underneath, times(1)).basicCancel("tag-1"),
                () -> verify(channel, never()).basicCancel(any()));
    }

    @Test
    void a_failed_cancel_of_a_consumer_registered_as_the_channel_shut_down_is_not_thrown() throws Exception {
        recovery.attachTo(connection, channel);
        doThrow(new AlreadyClosedException(new ShutdownSignalException(false, false, null, channel))).when(underneath).basicCancel("tag-1");

        Throwable thrown = catchThrowable(() -> consumeWhileTheChannelShutsDown("tag-1"));

        assertAll(
                () -> assertThat(thrown).isNull(),
                () -> assertThat(consumerTag.get()).isNull());
    }

    @Test
    void a_shutdown_leaves_the_held_consumer_alone_and_still_cancels_a_retired_one_when_the_connection_is_not_recoverable() throws Exception {
        Connection plain = mock(Connection.class);
        recovery.attachTo(plain, channel);
        consumerTag.set("tag-held");
        recovery.retire("tag-retired");

        recovery.channelShutDown(channel);

        assertAll(
                () -> assertThat(recovery.cancelsAtShutdown()).isFalse(),
                () -> assertThat(consumerTag.get()).isEqualTo("tag-held"),
                () -> verify(channel).basicCancel("tag-retired"),
                () -> verify(channel, never()).basicCancel("tag-held"));
    }

    @Test
    void a_recoverable_connection_that_is_not_the_clients_own_keeps_the_held_consumer_at_a_shutdown() throws Exception {
        // Given
        Connection wrapper = recoverableWrapper();
        Channel wrappedChannel = mock(Channel.class);
        recovery.attachTo(wrapper, wrappedChannel);
        consumerTag.set("tag-held");

        // When
        recovery.channelShutDown(wrappedChannel);

        // Then
        assertAll(
                () -> assertThat(recovery.cancelsAtShutdown()).isFalse(),
                () -> assertThat(consumerTag.get()).isEqualTo("tag-held"),
                () -> verify(wrappedChannel, never()).basicCancel(any()));
    }

    @Test
    void a_recoverable_wrapper_of_the_clients_own_channel_does_not_make_the_shutdown_cancel_the_held_consumer() throws Exception {
        // Given
        recovery.attachTo(recoverableWrapper(), channel);
        consumerTag.set("tag-held");

        // When
        recovery.channelShutDown(channel);

        // Then
        assertAll(
                () -> assertThat(recovery.cancelsAtShutdown()).isFalse(),
                () -> assertThat(consumerTag.get()).isEqualTo("tag-held"),
                () -> verify(channel, never()).basicCancel(any()));
    }

    @Test
    void on_a_recoverable_wrapper_a_consumer_registered_as_the_channel_shut_down_is_retired_and_cancelled_once_the_recovery_has_ended() throws Exception {
        // Given
        Connection wrapper = recoverableWrapper();
        Channel wrappedChannel = mock(Channel.class);
        recovery.attachTo(wrapper, wrappedChannel);
        RecoveryListener recoveryListener = capturedRecoveryListener((Recoverable) wrapper);

        // When
        consumeWhileTheChannelShutsDown(wrappedChannel, "tag-registered-as-the-channel-shut-down");
        recoveryListener.handleRecoveryStarted((Recoverable) wrapper);
        boolean noneLeftDuringRecovery = recovery.cancelRetired(wrappedChannel);
        verify(wrappedChannel, never()).basicCancel(any());
        recoveryListener.handleTopologyRecoveryStarted((Recoverable) wrapper);
        recoveryListener.handleRecovery((Recoverable) wrapper);
        boolean noneLeftAfterRecovery = recovery.cancelRetired(wrappedChannel);

        // Then
        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(noneLeftDuringRecovery).isFalse(),
                () -> assertThat(noneLeftAfterRecovery).isTrue(),
                () -> verify(wrappedChannel, times(1)).basicCancel("tag-registered-as-the-channel-shut-down"));
    }

    @Test
    void on_a_recoverable_wrapper_a_recovery_without_topology_recovery_retires_the_held_consumer_and_cancelRetired_cancels_it() throws Exception {
        // Given
        Connection wrapper = recoverableWrapper();
        Channel wrappedChannel = mock(Channel.class);
        recovery.attachTo(wrapper, wrappedChannel);
        RecoveryListener recoveryListener = capturedRecoveryListener((Recoverable) wrapper);
        consumerTag.set("tag-held");

        // When
        recovery.channelShutDown(wrappedChannel);
        recoveryListener.handleRecoveryStarted((Recoverable) wrapper);
        recoveryListener.handleRecovery((Recoverable) wrapper);
        boolean noneLeft = recovery.cancelRetired(wrappedChannel);

        // Then
        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(wrappedChannel).basicCancel("tag-held"));
    }

    @Test
    void on_a_recoverable_wrapper_a_recovery_that_runs_topology_recovery_leaves_the_held_consumer_alone() throws Exception {
        // Given
        Connection wrapper = recoverableWrapper();
        Channel wrappedChannel = mock(Channel.class);
        recovery.attachTo(wrapper, wrappedChannel);
        RecoveryListener recoveryListener = capturedRecoveryListener((Recoverable) wrapper);
        consumerTag.set("tag-held");

        // When
        recovery.channelShutDown(wrappedChannel);
        recoveryListener.handleRecoveryStarted((Recoverable) wrapper);
        recoveryListener.handleTopologyRecoveryStarted((Recoverable) wrapper);
        recoveryListener.handleRecovery((Recoverable) wrapper);
        recovery.cancelRetired(wrappedChannel);

        // Then
        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-held"),
                () -> verify(wrappedChannel, never()).basicCancel(any()));
    }

    @Test
    void channelShutDown_cancels_the_held_consumer_and_stops_holding_it() throws Exception {
        recovery.attachTo(connection, channel);
        consumerTag.set("tag-1");

        recovery.channelShutDown(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> verify(channel).basicCancel("tag-1"));
    }

    @Test
    void channelShutDown_cancels_the_held_consumer_and_every_retired_one() throws Exception {
        recovery.attachTo(connection, channel);
        consumerTag.set("tag-3");
        recovery.retire("tag-1");
        recovery.retire("tag-2");

        recovery.channelShutDown(channel);

        assertAll(
                () -> verify(channel).basicCancel("tag-1"),
                () -> verify(channel).basicCancel("tag-2"),
                () -> verify(channel).basicCancel("tag-3"));
    }

    @Test
    void channelShutDown_leaves_nothing_for_cancelRetired() throws Exception {
        recovery.retire("tag-1");
        recovery.channelShutDown(channel);

        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel, times(1)).basicCancel("tag-1"));
    }

    @Test
    void channelShutDown_cancels_even_while_a_recovery_runs() throws Exception {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        capturedRecoveryListener().handleRecoveryStarted(connection);

        recovery.channelShutDown(channel);

        verify(channel).basicCancel("tag-1");
    }

    @Test
    void channelShutDown_still_cancels_the_rest_when_the_closed_channel_refuses_a_cancel() throws Exception {
        recovery.attachTo(connection, channel);
        recovery.retire("tag-1");
        recovery.retire("tag-2");
        consumerTag.set("tag-3");
        doThrow(new AlreadyClosedException(new ShutdownSignalException(false, false, null, channel))).when(channel).basicCancel("tag-1");
        doThrow(new IOException("thrown by a TrafficListener written in Kotlin")).when(channel).basicCancel("tag-2");

        Throwable thrown = catchThrowable(() -> recovery.channelShutDown(channel));

        assertAll(
                () -> assertThat(thrown).isNull(),
                () -> verify(channel).basicCancel("tag-3"),
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(warnings()).isEmpty());
    }

    @Test
    void channelShutDown_with_nothing_held_or_retired_cancels_nothing() {
        recovery.channelShutDown(channel);

        verifyNoInteractions(channel);
    }

    @Test
    void a_retired_consumer_is_not_cancelled_while_a_recovery_runs_and_is_once_it_has_ended() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        recoveryListener.handleRecoveryStarted(connection);

        boolean noneLeftDuringRecovery = recovery.cancelRetired(channel);
        verify(channel, never()).basicCancel(any());
        recoveryListener.handleRecovery(connection);
        boolean noneLeftAfterRecovery = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeftDuringRecovery).isFalse(),
                () -> assertThat(noneLeftAfterRecovery).isTrue(),
                () -> verify(channel).basicCancel("tag-1"));
    }

    @Test
    void a_cancel_for_a_consumer_the_channel_no_longer_has_forgets_it() throws Exception {
        recovery.retire("tag-1");
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel("tag-1");

        boolean noneLeft = recovery.cancelRetired(channel);
        recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel).basicCancel("tag-1"));
    }

    /**
     * {@code AutorecoveringChannel.basicCancel} deletes its record of the consumer before the call, so after a cancel
     * that failed before the frame was written the consumer is still registered at the broker, and only a cancel the
     * source makes again removes it.
     */
    @Test
    void a_cancel_that_fails_with_an_io_exception_from_a_traffic_listener_keeps_the_consumer_and_throws() throws Exception {
        recovery.retire("tag-1");
        IOException failure = new IOException("thrown by a TrafficListener written in Kotlin");
        doThrow(failure).doNothing().when(channel).basicCancel("tag-1");

        Throwable thrown = catchThrowable(() -> recovery.cancelRetired(channel));
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(thrown).isSameAs(failure),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel, times(2)).basicCancel("tag-1"));
    }

    @Test
    void a_cancel_whose_reply_was_ended_by_a_shutdown_forgets_the_consumer() throws Exception {
        recovery.retire("tag-1");
        IOException failure = new IOException(null, new ShutdownSignalException(false, false, null, channel));
        doThrow(failure).when(channel).basicCancel("tag-1");

        Throwable thrown = catchThrowable(() -> recovery.cancelRetired(channel));
        Throwable thrownAgain = catchThrowable(() -> recovery.cancelRetired(channel));

        assertAll(
                () -> assertThat(thrown).isNull(),
                () -> assertThat(thrownAgain).isNull(),
                () -> verify(channel).basicCancel("tag-1"));
    }

    @Test
    void a_cancel_whose_reply_timed_out_keeps_the_consumer_and_throws() throws Exception {
        recovery.retire("tag-1");
        ChannelContinuationTimeoutException timeout = new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null);
        doThrow(timeout).doNothing().when(channel).basicCancel("tag-1");

        Throwable thrown = catchThrowable(() -> recovery.cancelRetired(channel));
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(thrown).isSameAs(timeout),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel, times(2)).basicCancel("tag-1"));
    }

    @Test
    void a_cancel_that_fails_in_a_way_that_says_nothing_about_the_consumer_keeps_it_and_throws() throws Exception {
        recovery.retire("tag-1");
        IllegalStateException failure = new IllegalStateException("thrown by a TrafficListener");
        doThrow(failure).doNothing().when(channel).basicCancel("tag-1");

        Throwable thrown = catchThrowable(() -> recovery.cancelRetired(channel));
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(thrown).isSameAs(failure),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel, times(2)).basicCancel("tag-1"));
    }

    @Test
    void retire_clears_a_tag_equal_to_the_held_one_that_is_a_separate_string() throws Exception {
        consumerTag.set(new String("amq.ctag-1"));

        recovery.retire(new String("amq.ctag-1"));
        recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> verify(channel).basicCancel("amq.ctag-1"));
    }

    @Test
    void retire_clears_the_tag_only_when_the_source_holds_that_one() {
        consumerTag.set("tag-2");

        recovery.retire("tag-1");

        assertThat(consumerTag.get()).isEqualTo("tag-2");
    }

    @Test
    void attachTo_registers_one_recovery_listener_and_no_consumer_recovery_listener() {
        recovery.attachTo(connection, channel);

        assertAll(
                () -> verify(connection, times(1)).addRecoveryListener(any()),
                () -> verify(connection, never()).addConsumerRecoveryListener(any()));
    }

    @Test
    void attachTo_twice_registers_only_once() {
        recovery.attachTo(connection, channel);
        recovery.attachTo(connection, channel);

        verify(connection, times(1)).addRecoveryListener(any());
    }

    @Test
    void attachTo_registers_nothing_on_a_connection_that_does_not_recover_by_itself() {
        Connection plainConnection = mock(Connection.class);

        assertThatCode(() -> recovery.attachTo(plainConnection, channel)).doesNotThrowAnyException();

        verifyNoInteractions(plainConnection);
        verifyNoInteractions(connection);
    }

    @Test
    void attachTo_logs_nothing_for_a_connection_that_does_not_recover() {
        recovery.attachTo(mock(Connection.class), mock(Channel.class));

        assertThat(logged.list).isEmpty();
    }

    /**
     * A {@code Connection} that wraps an {@code AutorecoveringConnection}, for metrics or tracing, hands out the
     * client's recovering channels but calls no recovery listener, so with topology recovery off the source would stop
     * consuming after a recovery with nothing logged.
     */
    @Test
    void attachTo_logs_a_warning_naming_the_queue_for_a_connection_that_wraps_a_recovering_one() {
        Channel recoveringChannel = mock(Channel.class, withSettings().extraInterfaces(Recoverable.class));

        recovery.attachTo(mock(Connection.class), recoveringChannel);

        assertThat(warnings()).singleElement().satisfies(event -> assertThat(event.getFormattedMessage()).contains(QUEUE));
    }

    /**
     * The client stops calling {@code handleRecovery} at the first listener that throws, and the source then waits for a
     * recovery that never ends.
     */
    @Test
    void a_recovery_the_client_never_reports_ended_is_logged_at_warn_once_after_the_channel_has_been_open_for_a_minute() throws Exception {
        AtomicLong now = new AtomicLong();
        RabbitMqConsumerRecovery clocked = new RabbitMqConsumerRecovery(consumerTag, QUEUE, log, now::get);
        clocked.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        when(channel.isOpen()).thenReturn(true);

        recoveryListener.handleRecoveryStarted(connection);
        clocked.cancelRetired(channel);
        now.addAndGet(UNFINISHED_RECOVERY_WARNING_NANOS - 1);
        clocked.cancelRetired(channel);
        List<ILoggingEvent> beforeAMinute = List.copyOf(warnings());
        now.addAndGet(1);
        clocked.cancelRetired(channel);
        clocked.cancelRetired(channel);

        assertAll(
                () -> assertThat(beforeAMinute).isEmpty(),
                () -> assertThat(warnings()).singleElement().satisfies(event -> assertThat(event.getFormattedMessage()).contains(QUEUE)));
    }

    @Test
    void a_recovery_that_waits_for_the_broker_logs_nothing_however_long_it_takes() throws Exception {
        AtomicLong now = new AtomicLong();
        RabbitMqConsumerRecovery clocked = new RabbitMqConsumerRecovery(consumerTag, QUEUE, log, now::get);
        clocked.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        for (int minute = 0; minute < 10; minute++) {
            clocked.cancelRetired(channel);
            now.addAndGet(UNFINISHED_RECOVERY_WARNING_NANOS);
        }

        assertThat(warnings()).isEmpty();
    }

    @Test
    void attachTo_throws_NullPointerException_for_a_null_connection() {
        assertThatThrownBy(() -> recovery.attachTo(null, channel)).isInstanceOf(NullPointerException.class);
    }

    @Test
    void detach_removes_the_listener_that_attachTo_registered_and_nothing_else() {
        recovery.attachTo(connection, channel);
        RecoveryListener registeredRecoveryListener = capturedRecoveryListener();

        recovery.detach();

        ArgumentCaptor<RecoveryListener> removedRecoveryListener = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(connection, times(1)).removeRecoveryListener(removedRecoveryListener.capture());
        assertAll(
                () -> assertThat(removedRecoveryListener.getValue()).isSameAs(registeredRecoveryListener),
                () -> verify(connection, never()).removeConsumerRecoveryListener(any()));
    }

    @Test
    void detach_is_idempotent() {
        recovery.attachTo(connection, channel);

        recovery.detach();
        recovery.detach();

        verify(connection, times(1)).removeRecoveryListener(any());
    }

    @Test
    void detach_throws_the_failure_of_the_removal_that_failed() {
        recovery.attachTo(connection, channel);
        IllegalStateException failure = new IllegalStateException("connection closed");
        doThrow(failure).when(connection).removeRecoveryListener(any());

        Throwable thrown = catchThrowable(recovery::detach);

        assertThat(thrown).isSameAs(failure);
    }

    @Test
    void a_second_detach_after_a_failed_one_does_nothing() {
        recovery.attachTo(connection, channel);
        doThrow(new IllegalStateException("connection closed")).when(connection).removeRecoveryListener(any());
        catchThrowable(recovery::detach);

        assertThatCode(recovery::detach).doesNotThrowAnyException();

        verify(connection, times(1)).removeRecoveryListener(any());
    }

    @Test
    void detach_before_attachTo_does_nothing_and_does_not_throw() {
        assertThatCode(recovery::detach).doesNotThrowAnyException();

        verifyNoInteractions(connection);
    }

    @Test
    void attachTo_after_detach_registers_nothing() {
        recovery.detach();

        recovery.attachTo(connection, channel);

        verify(connection, never()).addRecoveryListener(any());
    }

    @Test
    void a_late_recovery_callback_from_a_listener_that_was_detached_does_not_throw() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recovery.detach();

        assertThatCode(() -> {
            recoveryListener.handleRecovery(connection);
            recoveryListener.handleRecoveryStarted(connection);
            recoveryListener.handleRecovery(connection);
        }).doesNotThrowAnyException();
    }

    @Test
    void a_basicConsume_on_the_clients_own_channel_still_running_when_the_recovery_ends_is_logged_at_warn_naming_the_queue_and_the_channel() throws Exception {
        // Given
        when(channel.getChannelNumber()).thenReturn(7);
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        CountDownLatch basicConsumeMayReturn = new CountDownLatch(1);
        Thread consuming = consumeUntilReleased(channel, basicConsumeMayReturn);

        // When
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);
        List<ILoggingEvent> warnedAtTheEndOfTheRecovery = List.copyOf(warnings());
        basicConsumeMayReturn.countDown();
        consuming.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertThat(warnedAtTheEndOfTheRecovery).singleElement()
                .satisfies(event -> assertThat(event.getFormattedMessage()).contains("queue \"" + QUEUE + "\"", "channel 7"));
    }

    @Test
    void a_basicConsume_on_a_recoverable_wrapper_still_running_when_the_recovery_ends_is_logged_at_warn_naming_the_queue_and_the_channel() throws Exception {
        // Given
        Connection wrapper = recoverableWrapper();
        Channel wrappedChannel = mock(Channel.class);
        when(wrappedChannel.getChannelNumber()).thenReturn(3);
        recovery.attachTo(wrapper, wrappedChannel);
        RecoveryListener recoveryListener = capturedRecoveryListener((Recoverable) wrapper);
        CountDownLatch basicConsumeMayReturn = new CountDownLatch(1);
        Thread consuming = consumeUntilReleased(wrappedChannel, basicConsumeMayReturn);

        // When
        recoveryListener.handleRecoveryStarted((Recoverable) wrapper);
        recoveryListener.handleRecovery((Recoverable) wrapper);
        List<ILoggingEvent> warnedAtTheEndOfTheRecovery = List.copyOf(warnings());
        basicConsumeMayReturn.countDown();
        consuming.join(TimeUnit.SECONDS.toMillis(10));

        // Then
        assertThat(warnedAtTheEndOfTheRecovery).singleElement()
                .satisfies(event -> assertThat(event.getFormattedMessage()).contains("queue \"" + QUEUE + "\"", "channel 3"));
    }

    /**
     * Starts {@code consume} on another thread with a {@code basicConsume} that waits for {@code mayReturn}, and returns
     * once {@code basicConsume} has been entered.
     */
    private Thread consumeUntilReleased(Channel on, CountDownLatch mayReturn) throws InterruptedException {
        CountDownLatch entered = new CountDownLatch(1);
        Thread consuming = new Thread(() -> {
            try {
                recovery.consume(on, ignored -> {
                    entered.countDown();
                    try {
                        mayReturn.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return "tag-1";
                });
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }, "consuming");
        consuming.start();
        assertThat(entered.await(5, TimeUnit.SECONDS)).as("basicConsume was entered").isTrue();
        return consuming;
    }

    private List<ILoggingEvent> warnings() {
        return logged.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
    }

    @Test
    void a_failure_adding_the_recovery_listener_is_thrown_and_leaves_nothing_for_detach_to_remove() {
        IllegalStateException failure = new IllegalStateException("expected, the connection is closed");
        doThrow(failure).when(connection).addRecoveryListener(any());

        Throwable thrown = catchThrowable(() -> recovery.attachTo(connection, channel));
        recovery.detach();

        assertAll(
                () -> assertThat(thrown).isSameAs(failure),
                () -> verify(connection, never()).removeRecoveryListener(any()));
    }

    private RecoveryListener capturedRecoveryListener() {
        return capturedRecoveryListener(connection);
    }

    private static RecoveryListener capturedRecoveryListener(Recoverable recoverable) {
        ArgumentCaptor<RecoveryListener> captor = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(recoverable).addRecoveryListener(captor.capture());
        return captor.getValue();
    }

    private static Connection recoverableWrapper() {
        return mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
    }

    /**
     * Calls {@code consume} with a {@code basicConsume} that starts the shutdown of the channel on another thread, gives it
     * five seconds to finish while {@code basicConsume} is still running, and then returns {@code tag}.
     */
    private ShutdownDuringConsume consumeWhileTheChannelShutsDown(String tag) throws Exception {
        return consumeWhileTheChannelShutsDown(channel, tag);
    }

    private ShutdownDuringConsume consumeWhileTheChannelShutsDown(Channel on, String tag) throws Exception {
        AtomicBoolean finishedWhileConsuming = new AtomicBoolean();
        Thread shutdown = new Thread(() -> recovery.channelShutDown(on), "channel-shutdown");
        recovery.consume(on, ignored -> {
            shutdown.start();
            try {
                shutdown.join(TimeUnit.SECONDS.toMillis(5));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            finishedWhileConsuming.set(!shutdown.isAlive());
            return tag;
        });
        shutdown.join(TimeUnit.SECONDS.toMillis(5));
        return new ShutdownDuringConsume(finishedWhileConsuming.get());
    }

    private record ShutdownDuringConsume(boolean finishedWhileConsuming) {
    }
}
