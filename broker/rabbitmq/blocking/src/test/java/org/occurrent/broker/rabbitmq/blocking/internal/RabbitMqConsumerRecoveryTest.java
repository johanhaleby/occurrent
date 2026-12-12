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
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.ChannelContinuationTimeoutException;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.ConsumerRecoveryListener;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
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
 * Unit tests for {@link RabbitMqConsumerRecovery} against a mocked {@link AutorecoveringConnection}, driving the two
 * listeners it registers in the order the client calls them. The real client is covered against a broker by the
 * consumer recovery tests of the two sources.
 */
class RabbitMqConsumerRecoveryTest {

    private static final String QUEUE = "the-queue";

    private final AtomicReference<String> consumerTag = new AtomicReference<>();
    private final AutorecoveringConnection connection = mock(AutorecoveringConnection.class);
    private final Map<String, RecordedConsumer> recorded = new HashMap<>();
    private final AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
    private final ch.qos.logback.classic.Logger log = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger("consumer-recovery-test");
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(consumerTag, QUEUE, log);

    @BeforeEach
    void dropTheRecordOfACancelledConsumer() throws IOException {
        doAnswer(invocation -> {
            recorded.remove(invocation.<String>getArgument(0));
            return null;
        }).when(channel).basicCancel(anyString());
    }

    @BeforeEach
    void attachLogAppender() {
        logged.start();
        log.addAppender(logged);
    }

    @AfterEach
    void detachLogAppender() {
        log.detachAppender(logged);
    }

    @Test
    void topology_recovery_off_clears_the_tag_when_the_recovery_finishes_without_re_registering_the_consumer() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertThat(consumerTag.get()).isNull();
    }

    @Test
    void the_tag_is_still_held_until_the_recovery_has_finished() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);

        assertThat(consumerTag.get()).isEqualTo("tag-1");
    }

    @Test
    void clearing_the_tag_logs_once_at_info_naming_the_queue_and_the_tag() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertThat(logged.list).hasSize(1);
        ILoggingEvent event = logged.list.get(0);
        assertAll(
                () -> assertThat(event.getLevel()).isEqualTo(Level.INFO),
                () -> assertThat(event.getFormattedMessage()).contains(QUEUE).contains("tag-1"));
    }

    @Test
    void topology_recovery_on_updates_the_tag_to_the_one_the_client_registered_and_does_not_clear_it() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-2"),
                () -> assertThat(logged.list).isEmpty());
    }

    @Test
    void a_recovered_consumer_that_is_not_this_sources_does_not_count_as_this_sources_being_re_registered() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        consumerListener.consumerRecovered("another-consumers-old-tag", "another-consumers-new-tag");
        recoveryListener.handleRecovery(connection);

        assertThat(consumerTag.get()).isNull();
    }

    @Test
    void a_recovered_consumer_that_is_not_this_sources_leaves_the_tag_alone_while_the_recovery_runs() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        consumerListener.consumerRecovered("another-consumers-old-tag", "another-consumers-new-tag");

        assertThat(consumerTag.get()).isEqualTo("tag-1");
    }

    @Test
    void a_consumer_registered_after_the_recovery_started_is_not_cleared() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        consumerTag.set("tag-registered-by-the-poll");
        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-registered-by-the-poll"),
                () -> assertThat(logged.list).isEmpty());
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
    void a_source_without_a_tag_when_the_recovery_started_keeps_one_registered_during_the_recovery() {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        consumerTag.set("tag-registered-by-the-poll");
        recoveryListener.handleRecovery(connection);

        assertThat(consumerTag.get()).isEqualTo("tag-registered-by-the-poll");
    }

    @Test
    void a_recovery_that_re_registered_the_consumer_does_not_stop_the_next_recovery_from_clearing_a_tag_that_was_not() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertThat(consumerTag.get()).isNull();
    }

    @Test
    void a_second_handleRecovery_without_a_new_start_does_not_clear_a_tag_registered_in_between() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);
        consumerTag.set("tag-registered-by-the-poll");

        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-registered-by-the-poll"),
                () -> assertThat(logged.list).hasSize(1));
    }

    /**
     * Topology recovery registers the consumer again under its recorded tag, and the client keeps reporting the tag
     * {@code basicConsume} first returned as the old one, also on the second recovery. By then the source holds the
     * tag the first recovery reported as the new one, which the client decoded from a frame of its own, so it is equal
     * to the old one without being the same {@code String}.
     */
    @Test
    void topology_recovery_on_keeps_the_tag_across_two_recoveries_that_report_it_as_separate_strings() throws Exception {
        String registered = new String("amq.ctag-1");
        consumerTag.set(registered);
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        for (int recoveries = 1; recoveries <= 2; recoveries++) {
            recoveryListener.handleRecoveryStarted(connection);
            recordedConsumers("amq.ctag-1");
            consumerListener.consumerRecovered(registered, new String("amq.ctag-1"));
            recoveryListener.handleRecovery(connection);
        }
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("amq.ctag-1"),
                () -> assertThat(logged.list).isEmpty(),
                () -> assertThat(noneLeft).isTrue(),
                () -> verifyNoInteractions(channel));
    }

    @Test
    void a_consumer_whose_registration_a_recovery_started_during_is_not_held_and_the_next_cancel_removes_it() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recovery.consume(() -> {
            recoveryListener.handleRecoveryStarted(connection);
            return "tag-registered-as-the-recovery-started";
        });
        recoveryListener.handleRecovery(connection);
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel).basicCancel("tag-registered-as-the-recovery-started"));
    }

    @Test
    void consume_holds_the_tag_when_no_recovery_overlapped_it() throws Exception {
        recovery.attachTo(connection, channel);

        recovery.consume(() -> "tag-1");

        assertThat(consumerTag.get()).isEqualTo("tag-1");
    }

    @Test
    void consume_registers_nothing_while_a_recovery_runs() throws Exception {
        recovery.attachTo(connection, channel);
        capturedRecoveryListener().handleRecoveryStarted(connection);

        recovery.consume(() -> {
            throw new AssertionError("registered a consumer while a recovery ran");
        });

        assertThat(consumerTag.get()).isNull();
    }

    @Test
    void a_consume_whose_reply_timed_out_holds_no_tag_and_throws() throws Exception {
        recovery.attachTo(connection, channel);
        ChannelContinuationTimeoutException timeout = new ChannelContinuationTimeoutException(new TimeoutException("no reply"), channel, 1, null);

        Throwable thrown = catchThrowable(() -> recovery.consume(() -> {
            throw timeout;
        }));
        boolean noneRetired = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(thrown).isSameAs(timeout),
                () -> assertThat(consumerTag.get()).isNull(),
                () -> assertThat(noneRetired).isTrue(),
                () -> verify(channel, never()).basicCancel(anyString()));
    }

    @Test
    void a_broker_cancel_at_the_first_release_of_the_lock_after_basicConsume_returned_leaves_the_tag_retired() throws Exception {
        RabbitMqConsumeReturnGate gate = new RabbitMqConsumeReturnGate(recovery);

        gate.run(() -> recovery.consume(() -> {
            gate.beforeReturn();
            return "tag-1";
        }), () -> recovery.retireIfOwned(new String("tag-1")));
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).as("held tag").isNull(),
                () -> assertThat(noneLeft).isTrue(),
                () -> verify(channel).basicCancel("tag-1"));
    }

    @Test
    void a_held_tag_topology_recovery_did_not_report_registered_again_stays_held_and_is_not_cancelled() throws Exception {
        consumerTag.set("tag-1");
        recordedConsumers("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);
        boolean noneRetired = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(consumerTag.get()).isEqualTo("tag-1"),
                () -> assertThat(noneRetired).isTrue(),
                () -> verify(channel, never()).basicCancel(anyString()));
    }

    @Test
    void a_held_tag_topology_recovery_did_not_report_registered_again_is_the_unconfirmed_replay() {
        consumerTag.set("tag-1");
        recordedConsumers("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        consumerListener.consumerRecovered("another-consumers-old-tag", "another-consumers-new-tag");
        recoveryListener.handleRecovery(connection);

        assertThat(recovery.unconfirmedReplay()).isEqualTo("tag-1");
    }

    @Test
    void a_retired_tag_topology_recovery_did_not_report_registered_again_is_the_unconfirmed_replay() {
        consumerTag.set("tag-1");
        recordedConsumers("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertThat(recovery.unconfirmedReplay()).isEqualTo("tag-1");
    }

    /**
     * {@code AutorecoveringChannel.basicCancel} deletes its record of the consumer before the cancel is written, so a
     * recovery that starts while the cancel runs has no record to replay and registers nothing under the tag.
     */
    @Test
    void a_retired_tag_the_client_no_longer_records_is_not_the_unconfirmed_replay_and_is_cancelled_before_one_consumer_is_registered() throws Exception {
        consumerTag.set("tag-1");
        recordedConsumers();
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel("tag-1");

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);
        boolean noneRetired = recovery.cancelRetired(channel);
        recovery.consume(() -> "tag-2");

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(noneRetired).as("no retired consumer left").isTrue(),
                () -> assertThat(consumerTag.get()).as("held tag").isEqualTo("tag-2"),
                () -> verify(channel).basicCancel("tag-1"));
    }

    /**
     * A replay the client did not confirm may have left a consumer at the broker that the client has no record of, so
     * a cancel failing with {@code Unknown consumerTag} would not prove it gone.
     */
    @Test
    void a_retired_consumer_is_not_cancelled_once_a_replay_is_unconfirmed() throws Exception {
        consumerTag.set("tag-1");
        recordedConsumers("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        boolean noneRetired = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-1"),
                () -> assertThat(noneRetired).as("no retired consumer left").isFalse(),
                () -> verify(channel, never()).basicCancel(anyString()));
    }

    @Test
    void consume_registers_nothing_once_a_replay_is_unconfirmed() throws Exception {
        consumerTag.set("tag-1");
        recordedConsumers("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);
        AtomicBoolean registered = new AtomicBoolean();

        recovery.consume(() -> {
            registered.set(true);
            return "tag-2";
        });

        assertAll(
                () -> assertThat(registered).as("basicConsume called").isFalse(),
                () -> assertThat(consumerTag.get()).as("held tag").isNull());
    }

    @Test
    void a_held_tag_topology_recovery_reported_registered_again_leaves_no_unconfirmed_replay() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).isNull(),
                () -> assertThat(consumerTag.get()).isEqualTo("tag-2"));
    }

    @Test
    void a_recovery_with_topology_recovery_off_leaves_no_unconfirmed_replay() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();

        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        assertThat(recovery.unconfirmedReplay()).isNull();
    }

    @Test
    void a_tag_cleared_by_a_recovery_with_topology_recovery_off_is_cancelled_by_the_next_cancel() throws Exception {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        recovery.cancelRetired(channel);

        verify(channel).basicCancel("tag-1");
    }

    @Test
    void a_consumer_retired_while_a_recovery_runs_is_cancelled_under_the_tag_the_recovery_registered_it_with() throws Exception {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);

        recovery.retire("tag-1");
        boolean noneLeftDuringRecovery = recovery.cancelRetired(channel);
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);
        boolean noneLeftAfterRecovery = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeftDuringRecovery).isFalse(),
                () -> assertThat(noneLeftAfterRecovery).isTrue(),
                () -> assertThat(consumerTag.get()).isNull(),
                () -> verify(channel).basicCancel("tag-2"),
                () -> verify(channel, never()).basicCancel("tag-1"));
    }

    @Test
    void a_cancel_that_a_recovery_overlapped_is_made_again_after_the_recovery() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        doAnswer(invocation -> {
            recoveryListener.handleRecoveryStarted(connection);
            return null;
        }).doNothing().when(channel).basicCancel("tag-1");

        boolean noneLeftAfterOverlap = recovery.cancelRetired(channel);
        recoveryListener.handleRecovery(connection);
        boolean noneLeftAfterRecovery = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(noneLeftAfterOverlap).isFalse(),
                () -> assertThat(noneLeftAfterRecovery).isTrue(),
                () -> verify(channel, times(2)).basicCancel("tag-1"));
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
    void a_cancel_whose_reply_was_ended_by_a_shutdown_reports_the_consumer_forgotten() throws Exception {
        recovery.retire("tag-1");
        doThrow(new IOException(null, new ShutdownSignalException(false, false, null, channel))).when(channel).basicCancel("tag-1");
        AtomicInteger reported = new AtomicInteger();

        recovery.cancelRetired(channel, reported::incrementAndGet);

        assertThat(reported).hasValue(1);
    }

    @Test
    void a_cancel_that_keeps_the_consumer_reports_nothing() throws Exception {
        recovery.retire("tag-1");
        doThrow(new IOException("thrown by a TrafficListener written in Kotlin")).when(channel).basicCancel("tag-1");
        AtomicInteger reported = new AtomicInteger();

        catchThrowable(() -> recovery.cancelRetired(channel, reported::incrementAndGet));

        assertThat(reported).hasValue(0);
    }

    @Test
    void a_cancel_that_a_recovery_overlapped_reports_nothing() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recovery.retire("tag-1");
        doAnswer(invocation -> {
            recoveryListener.handleRecoveryStarted(connection);
            return null;
        }).when(channel).basicCancel("tag-1");
        AtomicInteger reported = new AtomicInteger();

        boolean noneLeft = recovery.cancelRetired(channel, reported::incrementAndGet);

        assertAll(
                () -> assertThat(noneLeft).isFalse(),
                () -> assertThat(reported).hasValue(0));
    }

    @Test
    void each_forgotten_consumer_is_reported_once() throws Exception {
        recovery.retire("tag-1");
        recovery.retire("tag-2");
        doThrow(new IOException("Unknown consumerTag")).when(channel).basicCancel("tag-2");
        AtomicInteger reported = new AtomicInteger();

        boolean noneLeft = recovery.cancelRetired(channel, reported::incrementAndGet);
        recovery.cancelRetired(channel, reported::incrementAndGet);

        assertAll(
                () -> assertThat(noneLeft).isTrue(),
                () -> assertThat(reported).hasValue(2));
    }

    @Test
    void retireIfOwned_retires_the_held_tag() throws Exception {
        consumerTag.set(new String("amq.ctag-1"));

        boolean retired = recovery.retireIfOwned(new String("amq.ctag-1"));
        recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(retired).isTrue(),
                () -> assertThat(consumerTag.get()).isNull(),
                () -> verify(channel).basicCancel("amq.ctag-1"));
    }

    @Test
    void retireIfOwned_owns_a_retired_tag_until_its_cancel_forgets_it() throws Exception {
        recovery.retire("tag-1");

        boolean ownedBeforeTheCancel = recovery.retireIfOwned("tag-1");
        recovery.cancelRetired(channel);
        boolean ownedAfterTheCancel = recovery.retireIfOwned("tag-1");

        assertAll(
                () -> assertThat(ownedBeforeTheCancel).isTrue(),
                () -> assertThat(ownedAfterTheCancel).isFalse());
    }

    @Test
    void retireIfOwned_ignores_a_tag_the_source_never_held() throws Exception {
        consumerTag.set("tag-2");

        boolean retired = recovery.retireIfOwned("tag-1");
        boolean noneLeft = recovery.cancelRetired(channel);

        assertAll(
                () -> assertThat(retired).isFalse(),
                () -> assertThat(consumerTag.get()).isEqualTo("tag-2"),
                () -> assertThat(noneLeft).isTrue(),
                () -> verifyNoInteractions(channel));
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
    void attachTo_registers_one_recovery_listener_and_one_consumer_recovery_listener_that_are_the_same_instance() {
        recovery.attachTo(connection, channel);

        assertThat(capturedRecoveryListener()).isSameAs(capturedConsumerRecoveryListener());
    }

    @Test
    void attachTo_twice_registers_only_once() {
        recovery.attachTo(connection, channel);
        recovery.attachTo(connection, channel);

        verify(connection, times(1)).addRecoveryListener(any());
        verify(connection, times(1)).addConsumerRecoveryListener(any());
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
    void detach_removes_the_two_listeners_that_attachTo_registered_and_nothing_else() {
        recovery.attachTo(connection, channel);
        RecoveryListener registeredRecoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener registeredConsumerListener = capturedConsumerRecoveryListener();

        recovery.detach();

        ArgumentCaptor<RecoveryListener> removedRecoveryListener = ArgumentCaptor.forClass(RecoveryListener.class);
        ArgumentCaptor<ConsumerRecoveryListener> removedConsumerListener = ArgumentCaptor.forClass(ConsumerRecoveryListener.class);
        verify(connection, times(1)).removeRecoveryListener(removedRecoveryListener.capture());
        verify(connection, times(1)).removeConsumerRecoveryListener(removedConsumerListener.capture());
        assertAll(
                () -> assertThat(removedRecoveryListener.getValue()).isSameAs(registeredRecoveryListener),
                () -> assertThat(removedConsumerListener.getValue()).isSameAs(registeredConsumerListener));
    }

    @Test
    void detach_is_idempotent() {
        recovery.attachTo(connection, channel);

        recovery.detach();
        recovery.detach();

        verify(connection, times(1)).removeRecoveryListener(any());
        verify(connection, times(1)).removeConsumerRecoveryListener(any());
    }

    @Test
    void detach_still_removes_the_consumer_recovery_listener_when_removing_the_recovery_listener_throws() {
        recovery.attachTo(connection, channel);
        ConsumerRecoveryListener registeredConsumerListener = capturedConsumerRecoveryListener();
        doThrow(new IllegalStateException("connection closed")).when(connection).removeRecoveryListener(any());

        catchThrowable(recovery::detach);

        verify(connection, times(1)).removeConsumerRecoveryListener(registeredConsumerListener);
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
        verify(connection, times(1)).removeConsumerRecoveryListener(any());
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
        verify(connection, never()).addConsumerRecoveryListener(any());
    }

    @Test
    void a_late_recovery_callback_from_a_listener_that_was_detached_does_not_throw() {
        consumerTag.set("tag-1");
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recovery.detach();

        assertThatCode(() -> {
            consumerListener.consumerRecovered("tag-1", "tag-2");
            recoveryListener.handleRecovery(connection);
            recoveryListener.handleRecoveryStarted(connection);
            recoveryListener.handleRecovery(connection);
        }).doesNotThrowAnyException();
    }

    private List<ILoggingEvent> warnings() {
        return logged.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
    }

    @Test
    void a_failure_adding_the_consumer_recovery_listener_removes_the_recovery_listener_added_first_and_is_rethrown() {
        IllegalStateException failure = new IllegalStateException("expected, the connection is closed");
        doThrow(failure).when(connection).addConsumerRecoveryListener(any());

        Throwable thrown = catchThrowable(() -> recovery.attachTo(connection, channel));

        assertThat(thrown).as("what attachTo threw").isSameAs(failure);
        assertThat(thrown.getSuppressed()).as("suppressed on it").isEmpty();
        RecoveryListener added = capturedRecoveryListener();
        verify(connection).removeRecoveryListener(added);
    }

    @Test
    void a_removal_that_fails_too_is_suppressed_on_the_failure_adding_the_consumer_recovery_listener() {
        IllegalStateException failure = new IllegalStateException("expected, the connection is closed");
        IllegalStateException removalFailure = new IllegalStateException("expected, the removal fails too");
        doThrow(failure).when(connection).addConsumerRecoveryListener(any());
        doThrow(removalFailure).when(connection).removeRecoveryListener(any());

        Throwable thrown = catchThrowable(() -> recovery.attachTo(connection, channel));

        assertThat(thrown).as("what attachTo threw").isSameAs(failure);
        assertThat(thrown.getSuppressed()).as("suppressed on it").containsExactly(removalFailure);
    }

    @Test
    void a_detach_after_a_failed_attach_has_nothing_left_to_remove() {
        doThrow(new IllegalStateException("expected, the connection is closed")).when(connection).addConsumerRecoveryListener(any());
        catchThrowable(() -> recovery.attachTo(connection, channel));

        recovery.detach();

        verify(connection, times(1)).removeRecoveryListener(any());
        verify(connection, never()).removeConsumerRecoveryListener(any());
    }

    @Test
    void consume_registers_again_once_the_recovery_has_ended() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleRecovery(connection);

        recovery.consume(() -> "tag-1");

        assertThat(consumerTag.get()).isEqualTo("tag-1");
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
    void a_failure_adding_the_recovery_listener_is_thrown_and_leaves_nothing_for_detach_to_remove() {
        IllegalStateException failure = new IllegalStateException("expected, the connection is closed");
        doThrow(failure).when(connection).addRecoveryListener(any());

        Throwable thrown = catchThrowable(() -> recovery.attachTo(connection, channel));
        recovery.detach();

        assertAll(
                () -> assertThat(thrown).isSameAs(failure),
                () -> verify(connection, never()).removeRecoveryListener(any()),
                () -> verify(connection, never()).removeConsumerRecoveryListener(any()));
    }

    @Test
    void a_recovery_that_started_and_ended_while_basicConsume_ran_leaves_the_recorded_tag_as_an_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();

        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
        }));

        assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-1");
    }

    @Test
    void no_second_consumer_is_registered_after_a_recovery_that_started_and_ended_while_basicConsume_ran() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
        }));

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void a_recovery_that_started_while_basicConsume_ran_and_ends_after_it_returned_leaves_the_recorded_tag_as_an_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
        }));

        recoveryListener.handleRecovery(connection);

        assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-1");
    }

    @Test
    void no_second_consumer_is_registered_after_a_recovery_that_started_while_basicConsume_ran_and_ends_after_it_returned() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
        }));
        recoveryListener.handleRecovery(connection);

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void a_replay_reported_while_basicConsume_ran_leaves_no_unconfirmed_replay_and_a_new_consumer_replaces_it() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recordedConsumers("tag-2");
            consumerListener.consumerRecovered("tag-1", "tag-2");
            recoveryListener.handleRecovery(connection);
        }));

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-3", () -> {
        }));

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2));
    }

    @Test
    void a_replay_reported_while_basicConsume_ran_is_cancelled_under_the_tag_the_client_reported() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recovery.consume(registering(new AtomicInteger(), "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recordedConsumers("tag-2");
            consumerListener.consumerRecovered("tag-1", "tag-2");
            recoveryListener.handleRecovery(connection);
        }));

        recovery.cancelRetired(channel);

        verify(channel).basicCancel("tag-2");
    }

    @Test
    void a_replay_reported_after_basicConsume_returned_while_the_recovery_runs_leaves_no_unconfirmed_replay_and_is_cancelled_before_a_new_consumer_registers() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
        }));
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-3", () -> {
        }));

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> verify(channel).basicCancel("tag-2"),
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2));
    }

    @Test
    void a_recovery_without_topology_recovery_that_ended_while_basicConsume_ran_leaves_no_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();

        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            recoveryListener.handleRecoveryStarted(connection);
            recoveryListener.handleRecovery(connection);
        }));
        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2));
    }

    @Test
    void a_tag_the_client_no_longer_records_when_the_recovery_ends_is_no_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();

        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers();
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
        }));
        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2));
    }

    @Test
    void a_report_from_a_recovery_that_a_later_recovery_superseded_does_not_confirm_the_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recovery.consume(registering(new AtomicInteger(), "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recordedConsumers("tag-2");
            consumerListener.consumerRecovered("tag-1", "tag-2");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
        }));

        assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-2");
    }

    @Test
    void two_recoveries_that_rename_the_consumer_while_basicConsume_ran_cancel_the_latest_tag_before_a_second_consumer_registers() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        AtomicInteger callsWhenTheLatestTagIsCancelled = countingBasicConsumeCallsWhenCancelled("tag-3", basicConsumeCalls);
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            renamedByTwoRecoveries(recoveryListener, consumerListener);
        }));

        recovery.consume(registering(basicConsumeCalls, "tag-4", () -> {
        }));
        recovery.cancelRetired(channel);

        assertAll(
                () -> verify(channel).basicCancel("tag-3"),
                () -> assertThat(callsWhenTheLatestTagIsCancelled).as("basicConsume calls when tag-3 is cancelled").hasValue(1));
    }

    @Test
    void a_second_recovery_that_does_not_report_the_renamed_consumer_while_basicConsume_ran_leaves_the_renamed_tag_as_an_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();

        recovery.consume(registering(new AtomicInteger(), "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
            recoveryListener.handleRecovery(connection);
        }));

        assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-2");
    }

    @Test
    void no_second_consumer_is_registered_after_a_second_recovery_that_does_not_report_the_renamed_consumer_while_basicConsume_ran() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
            recoveryListener.handleRecovery(connection);
        }));

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-3", () -> {
        }));

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void a_second_recovery_that_does_not_report_the_renamed_consumer_and_ends_after_basicConsume_returned_leaves_the_renamed_tag_as_an_unconfirmed_replay() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recovery.consume(registering(new AtomicInteger(), "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
        }));

        recoveryListener.handleRecovery(connection);

        assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-2");
    }

    @Test
    void no_second_consumer_is_registered_after_a_second_recovery_that_does_not_report_the_renamed_consumer_and_ends_after_basicConsume_returned() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
        }));
        recoveryListener.handleRecovery(connection);

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-3", () -> {
        }));

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void a_second_recovery_that_renames_the_consumer_again_after_basicConsume_returned_cancels_the_latest_tag() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        AtomicInteger callsWhenTheLatestTagIsCancelled = countingBasicConsumeCallsWhenCancelled("tag-3", basicConsumeCalls);
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
        }));
        recordedConsumers("tag-3");
        consumerListener.consumerRecovered("tag-2", "tag-3");
        recoveryListener.handleRecovery(connection);

        recovery.consume(registering(basicConsumeCalls, "tag-4", () -> {
        }));
        recovery.cancelRetired(channel);

        assertAll(
                () -> verify(channel).basicCancel("tag-3"),
                () -> assertThat(callsWhenTheLatestTagIsCancelled).as("basicConsume calls when tag-3 is cancelled").hasValue(1));
    }

    @Test
    void no_second_consumer_is_registered_after_a_second_recovery_records_a_consumer_it_does_not_report_while_basicConsume_ran() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        clientKnowsConsumers("tag-3");
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
            recordedConsumers("tag-3");
            recoveryListener.handleRecovery(connection);
        }));

        pollThreeTimes(basicConsumeCalls);

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void no_second_consumer_is_registered_after_a_second_recovery_records_a_consumer_it_does_not_report_for_a_held_tag() throws Exception {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        clientKnowsConsumers("tag-3");
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
        }));
        renamedByOneRecoveryThenRecoveredWithoutReport(recoveryListener, consumerListener);
        recordedConsumers("tag-3");
        recoveryListener.handleRecovery(connection);

        pollThreeTimes(basicConsumeCalls);

        assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(1);
    }

    @Test
    void a_consumer_of_another_channel_renamed_by_a_recovery_while_basicConsume_ran_is_never_cancelled() throws Exception {
        AutorecoveringChannel otherChannel = mock(AutorecoveringChannel.class);
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        recovery.consume(registering(new AtomicInteger(), "tag-1", () -> {
            recordedConsumersOn(otherChannel, "tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            consumerListener.consumerRecovered("tag-1", "tag-2");
            recordedConsumersOn(otherChannel, "tag-2");
            recoveryListener.handleRecovery(connection);
        }));

        recovery.cancelRetired(channel);

        assertAll(
                () -> verify(channel).basicCancel("tag-1"),
                () -> verify(channel, never()).basicCancel("tag-2"));
    }

    @Test
    void consume_registers_nothing_and_leaves_the_recorded_tag_as_an_unconfirmed_replay_when_the_client_records_a_consumer_on_the_channel_of_a_source_that_holds_none() throws Exception {
        recovery.attachTo(connection, channel);
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recordedConsumers("tag-1");

        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(0),
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isEqualTo("tag-1"));
    }

    @Test
    void a_retired_tag_the_client_records_on_another_channel_is_let_go_without_a_cancel_and_its_record_stays() throws Exception {
        AutorecoveringChannel otherChannel = mock(AutorecoveringChannel.class);
        recovery.attachTo(connection, channel);
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
        }));
        recovery.retire("tag-1");
        recordedConsumersOn(otherChannel, "tag-1");

        recovery.cancelRetired(channel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> verify(channel, never()).basicCancel("tag-1"),
                () -> assertThat(recorded).as("client records").containsKey("tag-1"),
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2),
                () -> assertThat(consumerTag).as("held tag").hasValue("tag-2"));
    }

    @Test
    void switching_to_a_new_channel_after_a_recovery_during_basicConsume_left_the_replay_unconfirmed_and_a_later_one_confirmed_it_lets_consume_register_there() throws Exception {
        AutorecoveringChannel newChannel = mock(AutorecoveringChannel.class);
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
            startRecoveryWithTopologyRecovery(recoveryListener);
            consumerListener.consumerRecovered("tag-1", "tag-1");
            recoveryListener.handleRecovery(connection);
        }));
        recordedConsumersOn(newChannel);

        recovery.switchTo(newChannel);
        recovery.cancelRetired(newChannel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2),
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(consumerTag).as("held tag").hasValue("tag-2"),
                () -> verify(channel, never()).basicCancel(anyString()),
                () -> verify(newChannel, never()).basicCancel(anyString()));
    }

    @Test
    void switching_to_a_new_channel_after_a_recovery_during_basicConsume_left_the_replay_unconfirmed_and_one_after_it_returned_confirmed_it_lets_consume_register_there() throws Exception {
        AutorecoveringChannel newChannel = mock(AutorecoveringChannel.class);
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        ConsumerRecoveryListener consumerListener = capturedConsumerRecoveryListener();
        AtomicInteger basicConsumeCalls = new AtomicInteger();
        recovery.consume(registering(basicConsumeCalls, "tag-1", () -> {
            recordedConsumers("tag-1");
            startRecoveryWithTopologyRecovery(recoveryListener);
            recoveryListener.handleRecovery(connection);
        }));
        startRecoveryWithTopologyRecovery(recoveryListener);
        consumerListener.consumerRecovered("tag-1", "tag-1");
        recoveryListener.handleRecovery(connection);
        recordedConsumersOn(newChannel);

        recovery.switchTo(newChannel);
        recovery.cancelRetired(newChannel);
        recovery.consume(registering(basicConsumeCalls, "tag-2", () -> {
        }));

        assertAll(
                () -> assertThat(basicConsumeCalls).as("basicConsume calls").hasValue(2),
                () -> assertThat(recovery.unconfirmedReplay()).as("unconfirmed replay").isNull(),
                () -> assertThat(consumerTag).as("held tag").hasValue("tag-2"),
                () -> verify(channel, never()).basicCancel(anyString()),
                () -> verify(newChannel, never()).basicCancel(anyString()));
    }

    @Test
    void recoveries_is_odd_while_a_recovery_runs_and_changes_with_its_start_and_its_end() {
        recovery.attachTo(connection, channel);
        RecoveryListener recoveryListener = capturedRecoveryListener();
        long before = recovery.recoveries();

        recoveryListener.handleRecoveryStarted(connection);
        long during = recovery.recoveries();
        recoveryListener.handleRecovery(connection);
        long after = recovery.recoveries();

        assertAll(
                () -> assertThat(before % 2).as("parity before").isZero(),
                () -> assertThat(during % 2).as("parity during").isOne(),
                () -> assertThat(after % 2).as("parity after").isZero(),
                () -> assertThat(after).as("after").isNotEqualTo(before));
    }

    private AtomicInteger countingBasicConsumeCallsWhenCancelled(String tag, AtomicInteger basicConsumeCalls) throws IOException {
        AtomicInteger callsWhenCancelled = new AtomicInteger(-1);
        clientKnowsConsumers(tag);
        doAnswer(invocation -> {
            callsWhenCancelled.set(basicConsumeCalls.get());
            recorded.remove(tag);
            return null;
        }).when(channel).basicCancel(tag);
        return callsWhenCancelled;
    }

    private void pollThreeTimes(AtomicInteger basicConsumeCalls) throws IOException {
        for (int i = 0; i < 3; i++) {
            recovery.cancelRetired(channel);
            recovery.consume(registering(basicConsumeCalls, "tag-4", () -> {
            }));
        }
    }

    private void renamedByTwoRecoveries(RecoveryListener recoveryListener, ConsumerRecoveryListener consumerListener) {
        recordedConsumers("tag-1");
        startRecoveryWithTopologyRecovery(recoveryListener);
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);
        startRecoveryWithTopologyRecovery(recoveryListener);
        recordedConsumers("tag-3");
        consumerListener.consumerRecovered("tag-2", "tag-3");
        recoveryListener.handleRecovery(connection);
    }

    private void renamedByOneRecoveryThenRecoveredWithoutReport(RecoveryListener recoveryListener, ConsumerRecoveryListener consumerListener) {
        recordedConsumers("tag-1");
        startRecoveryWithTopologyRecovery(recoveryListener);
        recordedConsumers("tag-2");
        consumerListener.consumerRecovered("tag-1", "tag-2");
        recoveryListener.handleRecovery(connection);
        startRecoveryWithTopologyRecovery(recoveryListener);
    }

    private void startRecoveryWithTopologyRecovery(RecoveryListener recoveryListener) {
        recoveryListener.handleRecoveryStarted(connection);
        recoveryListener.handleTopologyRecoveryStarted(connection);
    }

    private static RabbitMqConsumerRecovery.Consume registering(AtomicInteger basicConsumeCalls, String tag, Runnable whileConsuming) {
        return () -> {
            basicConsumeCalls.incrementAndGet();
            whileConsuming.run();
            return tag;
        };
    }

    private void recordedConsumers(String... tags) {
        recordedConsumersOn(channel, tags);
    }

    private void recordedConsumersOn(AutorecoveringChannel on, String... tags) {
        recorded.clear();
        for (String tag : tags) {
            recorded.put(tag, new RecordedConsumer(on, QUEUE).consumerTag(tag));
        }
        when(connection.getRecordedConsumers()).thenReturn(recorded);
    }

    // ChannelN throws this for a tag the client has no consumer for
    private void clientKnowsConsumers(String... tags) throws IOException {
        List<String> known = List.of(tags);
        doAnswer(invocation -> {
            if (!known.contains(invocation.<String>getArgument(0))) {
                throw new IOException("Unknown consumerTag");
            }
            return null;
        }).when(channel).basicCancel(anyString());
    }

    private RecoveryListener capturedRecoveryListener() {
        ArgumentCaptor<RecoveryListener> captor = ArgumentCaptor.forClass(RecoveryListener.class);
        verify(connection).addRecoveryListener(captor.capture());
        return captor.getValue();
    }

    private ConsumerRecoveryListener capturedConsumerRecoveryListener() {
        ArgumentCaptor<ConsumerRecoveryListener> captor = ArgumentCaptor.forClass(ConsumerRecoveryListener.class);
        verify(connection).addConsumerRecoveryListener(captor.capture());
        return captor.getValue();
    }
}
