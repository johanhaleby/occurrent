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
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.impl.ChannelN;
import com.rabbitmq.client.impl.ShutdownNotifierComponent;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import com.rabbitmq.client.impl.recovery.RecordedConsumer;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

public abstract class AbstractRabbitMqSourceCallbackOrderContract extends RabbitMqClientCallbackOrderTestSupport {
    private static final List<String> FOUR_EVENTS = List.of("e1", "e2", "e3", "e4");

    protected final SourceProbe probe = new SourceProbe();

    /**
     * Starts a source on {@link #queue} whose model or feed hands every event to {@link #probe}, answering
     * {@code DEFERRED} while {@link SourceProbe#defers(String)} says so and {@code UNAVAILABLE} while {@link #pause()}
     * is in effect.
     */
    protected abstract StartedSource startSource(Connection connection, SourceOptions options);

    /**
     * The class whose logger the source logs to.
     */
    protected abstract Class<?> sourceClass();

    /**
     * Pauses the subscription of a model, or takes the projection off a feed, so the source stops consuming.
     */
    protected abstract void pause();

    protected abstract void resume();

    protected final StartedSource startSource(Connection connection, int prefetchCount) {
        return startSource(connection, SourceOptions.prefetch(prefetchCount));
    }

    protected final StartedSource startSource(Connection connection, int prefetchCount, RabbitMqInboundMapper inboundMapper) {
        return startSource(connection, SourceOptions.prefetch(prefetchCount).withInboundMapper(inboundMapper));
    }

    @Test
    void a_delivery_behind_a_failed_one_at_prefetch_three_is_neither_mapped_nor_handled_until_the_failed_one_succeeds() throws Exception {
        probe.failuresLeft.put("e1", new AtomicInteger(3));
        RecordingMapper mapper = new RecordingMapper(probe);
        publishAll(FOUR_EVENTS);

        try (Connection connection = plainConnectionFactory().newConnection();
             AutoCloseable ignored = startSource(connection, 3, mapper)) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).hasSize(4));

            assertThat(probe.applied).as("applied").containsExactlyElementsOf(FOUR_EVENTS);
            assertThat(probe.attempted).as("handled").containsExactly("e1", "e1", "e1", "e1", "e2", "e3", "e4");
            assertThat(mapper.mappingsOf("e2").get(0).appliedBefore()).as("applied when e2 was first mapped").contains("e1");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(unacknowledged()).isZero());
        }
    }

    @Test
    void a_delivery_the_model_defers_at_prefetch_three_is_offered_again_locally_and_applied_before_the_ones_behind_it() throws Exception {
        probe.deferralsLeft.put("e1", new AtomicInteger(3));
        RecordingMapper mapper = new RecordingMapper(probe);
        publishAll(FOUR_EVENTS);

        try (Connection connection = plainConnectionFactory().newConnection();
             AutoCloseable ignored = startSource(connection, 3, mapper)) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).hasSize(4));

            assertThat(probe.applied).as("applied").containsExactlyElementsOf(FOUR_EVENTS);
            assertThat(probe.deferred).as("deferred").containsExactly("e1", "e1", "e1");
            assertThat(mapper.mappingsOf("e1")).as("x-delivery-count of every attempt at e1, the broker never got it back")
                    .hasSize(4).extracting(Mapping::deliveryCount).containsOnlyNulls();
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(unacknowledged()).isZero());
        }
    }

    @Test
    void a_pause_with_a_held_window_returns_it_in_order_and_the_resume_applies_it_in_order() throws Exception {
        AtomicInteger e1Failures = new AtomicInteger(Integer.MAX_VALUE);
        probe.failuresLeft.put("e1", e1Failures);
        publishAll(FOUR_EVENTS);

        try (Connection connection = plainConnectionFactory().newConnection();
             AutoCloseable ignored = startSource(connection, 3)) {
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.attempted).as("handled").contains("e1");
                assertThat(unacknowledged()).as("e1 held with e2 and e3 behind it").isEqualTo(3);
            });
            assertThat(probe.applied).as("applied before the pause").isEmpty();

            pause();
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(consumerCount()).as("consumers while paused").isZero();
                assertThat(unacknowledged()).as("unacknowledged while paused").isZero();
            });
            assertThat(probe.applied).as("applied while paused").isEmpty();
            e1Failures.set(0);
            resume();

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).hasSize(4));
            assertThat(probe.applied).as("applied after the resume").containsExactlyElementsOf(FOUR_EVENTS);
        }
    }

    @Test
    void a_cancel_from_before_recovery_holds_the_deliveries_behind_a_failed_one_unapplied_and_handles_them_in_order_once_it_succeeds() throws Exception {
        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, 5)) {
            AtomicInteger recoveries = countRecoveries(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            Gate staleCancel = consumerExecutor.holdNext();
            deleteQueue();
            try {
                assertThat(staleCancel.awaitEntered()).isTrue();
                declareQueue();
                forceCloseAllConnections();
                await().atMost(TIMEOUT).until(() -> recoveries.get() == 1 && consumerCount() == 1);
                for (int i = 0; i < 5; i++) {
                    publish("d" + i);
                }
                await().atMost(TIMEOUT).untilAsserted(() -> {
                    assertThat(probe.attempted).contains("d0");
                    assertThat(probe.applied).containsExactly("warm-up");
                    assertThat(unacknowledged()).isEqualTo(5);
                });
            } finally {
                staleCancel.release();
            }
            assertThat(staleCancel.awaitRan()).isTrue();
            probe.fail.set(false);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0", "d1", "d2", "d3", "d4");
                assertThat(unacknowledged()).isZero();
                assertThat(consumerCount()).isOne();
            });
        }
    }

    @Test
    void a_cancel_from_before_recovery_whose_cancel_by_the_poll_returned_keeps_the_failed_delivery_held_until_its_cancel_ok_with_the_delivery_ahead_of_that_behind_it() throws Exception {
        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, 5)) {
            AtomicInteger recoveries = countRecoveries(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            Gate staleCancel = consumerExecutor.holdNext();
            deleteQueue();
            assertThat(staleCancel.awaitEntered()).isTrue();
            declareQueue();
            forceCloseAllConnections();
            await().atMost(TIMEOUT).until(() -> recoveries.get() == 1 && consumerCount() == 1);
            publish("d0");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.attempted).contains("d0");
                assertThat(unacknowledged()).isOne();
            });
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 1);
            // d1 and then the handleCancelOk of the poll's cancel wait in one task of the recovered channel
            Gate cancelOk = consumerExecutor.holdNext();
            publish("d1");
            try {
                assertThat(cancelOk.awaitEntered()).isTrue();
                staleCancel.release();
                assertThat(staleCancel.awaitRan()).isTrue();
                // The client forgets its record of a consumer when a cancel is sent, while the broker went on counting
                // the cancelled one with d0 and d1 unacknowledged
                Map<String, RecordedConsumer> recorded = ((AutorecoveringConnection) connection).getRecordedConsumers();
                await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(1)).until(recorded::isEmpty);
                await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                    assertThat(recorded).as("consumers registered before the handleCancelOk").isEmpty();
                    assertThat(ready()).as("returned before the handleCancelOk").isZero();
                });
                probe.fail.set(false);
            } finally {
                staleCancel.release();
                cancelOk.release();
            }
            assertThat(cancelOk.awaitRan()).isTrue();
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0", "d1");
                assertThat(unacknowledged()).isZero();
                assertThat(consumerCount()).isOne();
            });
        }
    }

    @Test
    void a_consume_ok_from_before_recovery_that_runs_after_the_window_cancelled_the_recovered_consumer_keeps_the_failed_delivery_held_until_its_cancel_ok_with_the_delivery_ahead_of_that_behind_it() throws Exception {
        // The handleConsumeOk of the first channel, and later the broker cancel of the deleted queue, wait in one task
        Gate staleConsumeOk = consumerExecutor.holdNext();
        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             StartedSource source = startSource(connection, SourceOptions.prefetch(5).withLocalRetryWindow(Duration.ofSeconds(5)))) {
            AtomicInteger recoveries = countRecoveries(connection);
            Map<String, RecordedConsumer> recorded = ((AutorecoveringConnection) connection).getRecordedConsumers();
            RabbitMqHeldWindow heldWindow = sourceField(source, "heldWindow", RabbitMqHeldWindow.class);
            Gate cancelOk = null;
            try {
                assertThat(staleConsumeOk.awaitEntered()).isTrue();
                await().atMost(TIMEOUT).until(() -> consumerCount() == 1);
                Map<?, ?> replacedChannelConsumers = clientConsumersOf(((AutorecoveringChannel) consumeChannelOf(source)).getDelegate());
                deleteQueue();
                await().atMost(TIMEOUT).until(replacedChannelConsumers::isEmpty);
                declareQueue();
                forceCloseAllConnections();
                await().atMost(TIMEOUT).until(() -> recoveries.get() == 1 && consumerCount() == 1);
                publish("warm-up");
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).containsExactly("warm-up"));
                publish("d0");
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.attempted).contains("d0"));
                await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 1);
                // d1 and then the handleCancelOk of the poll's cancel at the end of the window wait in one task of the
                // recovered channel
                cancelOk = consumerExecutor.holdNext();
                publish("d1");
                assertThat(cancelOk.awaitEntered()).isTrue();
                await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(1))
                        .until(() -> recorded.isEmpty() && heldWindow.uncancelledConsumers().isEmpty());
                staleConsumeOk.release();
                assertThat(staleConsumeOk.awaitRan()).isTrue();
                await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                    assertThat(recorded).as("consumers registered before the handleCancelOk").isEmpty();
                    assertThat(ready()).as("returned before the handleCancelOk").isZero();
                });
                probe.fail.set(false);
            } finally {
                staleConsumeOk.release();
                if (cancelOk != null) {
                    cancelOk.release();
                }
            }
            assertThat(cancelOk.awaitRan()).isTrue();
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0", "d1");
                assertThat(unacknowledged()).isZero();
                assertThat(consumerCount()).isOne();
            });
        }
    }

    @Test
    void a_shutdown_listener_of_a_replaced_channel_that_runs_after_the_recovery_keeps_the_failed_delivery_held_with_the_next_one_behind_it() throws Exception {
        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             StartedSource source = startSource(connection, 5)) {
            AtomicInteger recoveries = countRecoveries(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up");
                assertThat(unacknowledged()).isZero();
            });
            Channel replaced = ((AutorecoveringChannel) consumeChannelOf(source)).getDelegate();

            forceCloseAllConnections();
            await().atMost(TIMEOUT).until(() -> recoveries.get() == 1 && consumerCount() == 1);
            publish("d0");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.attempted).contains("d0");
                assertThat(unacknowledged()).isOne();
            });
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            // The replaced channel's listeners run again, as when the client calls them only after the recovery
            ((ShutdownNotifierComponent) replaced).notifyListeners();
            Gate nextDelivery = consumerExecutor.holdNext();
            publish("d1");
            try {
                assertThat(nextDelivery.awaitEntered()).isTrue();
            } finally {
                nextDelivery.release();
            }
            assertThat(nextDelivery.awaitRan()).isTrue();

            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(probe.applied).as("applied while d0 is held").containsExactly("warm-up"));
            probe.fail.set(false);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0", "d1");
                assertThat(unacknowledged()).isZero();
            });
        }
    }

    @Test
    void a_shutdown_listener_of_a_replaced_channel_that_runs_after_the_swap_and_before_the_recovery_starts_keeps_its_late_delivery_from_the_handler_while_the_failed_one_is_held() throws Exception {
        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             StartedSource source = startSource(connection, 5)) {
            AtomicInteger recoveries = countRecoveries(connection);
            RabbitMqDeliveryWorker worker = sourceField(source, "worker", RabbitMqDeliveryWorker.class);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up");
                assertThat(unacknowledged()).isZero();
            });
            publish("d0");
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.attempted).contains("d0");
                assertThat(unacknowledged()).isOne();
            });
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);
            AutorecoveringChannel channel = (AutorecoveringChannel) consumeChannelOf(source);
            Channel replaced = channel.getDelegate();
            // The worker's listener runs on the replaced channel only once the recovery has swapped in the replacement,
            // as when the thread that closed the channel calls its listeners late
            ShutdownListener lateShutdownListener = shutdownListenerOf(replaced, RabbitMqDeliveryWorker.class);
            replaced.removeShutdownListener(lateShutdownListener);
            AtomicReference<Throwable> stagingFailure = new AtomicReference<>();
            Gate lateDelivery = consumerExecutor.holdNext();
            publish("d1");
            try {
                assertThat(lateDelivery.awaitEntered()).isTrue();
                // Ahead of the worker's recovery listener, so the late delivery reaches the worker before that one runs
                recoveryListenersOf(channel).add(0, new RecoveryListener() {
                    @Override
                    public void handleRecoveryStarted(Recoverable recoverable) {
                        try {
                            lateShutdownListener.shutdownCompleted(replaced.getCloseReason());
                            lateDelivery.release();
                            assertThat(lateDelivery.awaitRan()).isTrue();
                            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                            while (!worker.isIdle() && System.nanoTime() < deadline) {
                                Thread.sleep(10);
                            }
                        } catch (Throwable e) {
                            stagingFailure.set(e);
                        }
                    }

                    @Override
                    public void handleRecovery(Recoverable recoverable) {
                    }
                });
                forceCloseAllConnections();
                await().atMost(TIMEOUT).until(() -> recoveries.get() == 1 && consumerCount() == 1);
            } finally {
                lateDelivery.release();
            }
            assertThat(stagingFailure.get()).as("staging in the recovery listener").isNull();

            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(probe.attempted).as("handled while d0 is held").doesNotContain("d1");
                assertThat(probe.applied).as("applied while d0 is held").containsExactly("warm-up");
            });
            probe.fail.set(false);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0", "d1");
                assertThat(unacknowledged()).isZero();
            });
        }
    }

    @Test
    void a_delivery_callback_the_client_runs_after_its_channel_shut_down_starts_no_attempt_before_the_recovery_and_is_handled_after_it() throws Exception {
        try (Connection connection = recoveringConnectionFactory(true, 0, Duration.ofSeconds(5)).newConnection();
             AutoCloseable ignored = startSource(connection, 5)) {
            AtomicInteger recoveryStarts = countRecoveryStarts(connection);
            CountDownLatch shutDown = awaitableShutdown(connection);
            publish("warm-up");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).containsExactly("warm-up"));
            await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

            Gate lateDelivery = consumerExecutor.holdNext();
            publish("d0");
            try {
                assertThat(lateDelivery.awaitEntered()).isTrue();
                forceCloseAllConnections();
                assertThat(shutDown.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).isTrue();
            } finally {
                lateDelivery.release();
            }
            assertThat(lateDelivery.awaitRan()).isTrue();
            // A first attempt starts within milliseconds of the callback and a local retry on the next poll
            Thread.sleep(POLL_INTERVAL.toMillis() * 10);

            assertThat(recoveryStarts.get()).as("the window closes before the recovery starts").isZero();
            assertThat(probe.attempted).as("attempts before the recovery").doesNotContain("d0");

            probe.fail.set(false);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d0");
                assertThat(unacknowledged()).isZero();
                assertThat(consumerCount()).isOne();
            });
            assertThat(recoveryStarts.get()).isOne();
        }
    }

    @Test
    void a_delivery_callback_the_client_runs_after_a_broker_cancel_is_returned_behind_the_held_window_in_tag_order() throws Exception {
        probe.failuresLeft.put("e1", new AtomicInteger(Integer.MAX_VALUE));
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setSharedExecutor(consumerExecutor);

        try (Connection connection = connectionFactory.newConnection()) {
            RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection);
            try (AutoCloseable ignored = startSource(instrumented.connection(), 5)) {
                publishAll(List.of("e1", "e2"));
                await().atMost(TIMEOUT).untilAsserted(() -> {
                    assertThat(probe.attempted).as("handled").contains("e1");
                    assertThat(unacknowledged()).as("e1 held with e2 behind it").isEqualTo(2);
                });
                await().atMost(TIMEOUT).until(() -> consumerExecutor.unfinished() == 0);

                Gate lateDelivery = consumerExecutor.holdNext();
                publish("e3");
                try {
                    assertThat(lateDelivery.awaitEntered()).isTrue();
                    deleteQueue();
                    declareQueue();
                } finally {
                    lateDelivery.release();
                }
                assertThat(lateDelivery.awaitRan()).isTrue();

                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(negativelyAcknowledgedTags(instrumented))
                        .as("tags returned after the cancel").containsExactly(1L, 2L, 3L));
                await().atMost(TIMEOUT).until(() -> consumerCount() == 1);
                publish("e4");
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).containsExactly("e4"));
                assertThat(probe.attempted).as("handled").doesNotContain("e2", "e3");
            }
        }
    }

    @Test
    void a_connection_drop_with_a_held_window_at_prefetch_three_offers_nothing_from_the_old_window_and_applies_the_redelivered_one_in_order() throws Exception {
        AtomicInteger e1Failures = new AtomicInteger(Integer.MAX_VALUE);
        probe.failuresLeft.put("e1", e1Failures);
        publishAll(FOUR_EVENTS);

        try (Connection connection = recoveringConnectionFactory(true, 0).newConnection();
             AutoCloseable ignored = startSource(connection, 3)) {
            AtomicInteger recoveries = countRecoveries(connection);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.attempted).as("handled").contains("e1");
                assertThat(unacknowledged()).as("e1 held with e2 and e3 behind it").isEqualTo(3);
            });

            forceCloseAllConnections();
            await().atMost(TIMEOUT).until(() -> recoveries.get() == 1);
            int attemptsAtRecovery = probe.attempted.size();
            await().atMost(TIMEOUT).untilAsserted(() -> {
                List<String> attempted = List.copyOf(probe.attempted);
                assertThat(attempted.subList(attemptsAtRecovery, attempted.size())).as("handled since the recovery").contains("e1");
                assertThat(unacknowledged()).as("the redelivered e1 held with e2 and e3 behind it").isEqualTo(3);
            });
            e1Failures.set(0);

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(probe.applied).hasSize(4));
            assertThat(probe.applied).as("applied").containsExactlyElementsOf(FOUR_EVENTS);
            assertThat(probe.attempted).as("handled other than e1").filteredOn(id -> !id.equals("e1")).containsExactly("e2", "e3", "e4");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(unacknowledged()).isZero());
        }
    }

    @Test
    void a_failed_delivery_whose_park_keeps_coming_back_unroutable_is_handled_once_and_stays_held_with_the_one_behind_it() throws Exception {
        String parkingExchange = "test-parking-" + UUID.randomUUID();
        probe.failuresLeft.put("e1", new AtomicInteger(Integer.MAX_VALUE));
        publishAll(List.of("e1", "e2"));

        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel();
             Connection connection = plainConnectionFactory().newConnection()) {
            channel.exchangeDeclare(parkingExchange, "topic", false, false, null);
            RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection);
            try (AutoCloseable ignored = startSource(instrumented.connection(), SourceOptions.prefetch(3).withParkingDestination(RabbitMqDestination.of(parkingExchange, "parked")))) {
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(publishes(instrumented)).as("parks of e1").isGreaterThanOrEqualTo(4));

                assertAll(
                        () -> assertThat(probe.attempted).as("handled").containsExactly("e1"),
                        () -> assertThat(probe.applied).as("applied").isEmpty(),
                        () -> assertThat(acknowledgedTags(instrumented)).as("acknowledged").isEmpty());
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(unacknowledged()).as("e1 held with e2 behind it").isEqualTo(2));
            } finally {
                channel.exchangeDelete(parkingExchange);
            }
        }
    }

    @Test
    void a_failed_delivery_whose_park_succeeds_after_coming_back_unroutable_is_parked_and_acknowledged_once_without_being_handled_again() throws Exception {
        String parkingExchange = "test-parking-" + UUID.randomUUID();
        AtomicInteger e1Failures = new AtomicInteger(Integer.MAX_VALUE);
        probe.failuresLeft.put("e1", e1Failures);
        publishAll(List.of("e1", "e2"));

        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel();
             Connection connection = plainConnectionFactory().newConnection()) {
            channel.exchangeDeclare(parkingExchange, "topic", false, false, null);
            String parkingQueue = channel.queueDeclare().getQueue();
            RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection);
            try (AutoCloseable ignored = startSource(instrumented.connection(), SourceOptions.prefetch(3).withParkingDestination(RabbitMqDestination.of(parkingExchange, "parked")))) {
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(publishes(instrumented)).as("parks of e1").isGreaterThanOrEqualTo(2));
                // Handling e1 again from here on would succeed and acknowledge it without a parked copy
                e1Failures.set(0);
                channel.queueBind(parkingQueue, parkingExchange, "parked");

                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(acknowledgedTags(instrumented)).as("acknowledged").hasSize(2));
                assertAll(
                        () -> assertThat(probe.attempted).as("handled").containsExactly("e1", "e2"),
                        () -> assertThat(probe.applied).as("applied").containsExactly("e2"),
                        () -> assertThat(takeEverythingOn(channel, parkingQueue)).as("parked").containsExactly("e1"),
                        () -> assertThat(acknowledgedTags(instrumented)).as("acknowledged").containsExactly(1L, 2L));
            } finally {
                channel.exchangeDelete(parkingExchange);
            }
        }
    }

    @Test
    void a_held_delivery_redelivered_at_the_count_the_source_stops_at_stops_it_and_leaves_the_window_on_the_queue_in_order() throws Exception {
        deleteQueue();
        declareQueue(Map.of("x-delivery-limit", 2));
        probe.failuresLeft.put("e1", new AtomicInteger(Integer.MAX_VALUE));
        publishAll(FOUR_EVENTS);
        Logger sourceLog = (Logger) LoggerFactory.getLogger(sourceClass());
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        sourceLog.addAppender(logged);

        try (Connection connection = plainConnectionFactory().newConnection();
             StartedSource source = startSource(connection, SourceOptions.prefetch(3).withLocalRetryWindow(Duration.ofSeconds(1)).withStopAtDeliveryCount(1))) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(source.status()).as("status").isEqualTo(RabbitMqSourceStatus.STOPPED));

            assertThat(logged.list).as("errors logged").filteredOn(event -> event.getLevel() == Level.ERROR)
                    .extracting(ILoggingEvent::getFormattedMessage)
                    .anySatisfy(message -> assertThat(message).contains("\"" + queue + "\"").contains("x-delivery-count of 1"));
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(consumerCount()).as("consumers after the stop").isZero();
                assertThat(unacknowledged()).as("unacknowledged after the stop").isZero();
            });
            assertThat(probe.applied).as("applied").isEmpty();
            assertThat(takeEverythingOnTheQueue()).as("on the queue after the stop").containsExactlyElementsOf(FOUR_EVENTS);
        } finally {
            sourceLog.detachAppender(logged);
        }
    }

    private void publishAll(List<String> ids) throws Exception {
        for (String id : ids) {
            publish(id);
        }
    }

    private static Channel consumeChannelOf(StartedSource started) throws ReflectiveOperationException {
        return sourceField(started, "consumeChannel", Channel.class);
    }

    private static <T> T sourceField(StartedSource started, String name, Class<T> type) throws ReflectiveOperationException {
        Field field = started.source().getClass().getDeclaredField(name);
        field.setAccessible(true);
        return type.cast(field.get(started.source()));
    }

    // The client's own map of the consumers it has on a channel, which a broker cancel removes a consumer from before
    // the client calls it back
    private static Map<?, ?> clientConsumersOf(Channel channel) throws ReflectiveOperationException {
        Field consumers = ChannelN.class.getDeclaredField("_consumers");
        consumers.setAccessible(true);
        return (Map<?, ?>) consumers.get(channel);
    }

    private static ShutdownListener shutdownListenerOf(Channel channel, Class<?> owner) throws ReflectiveOperationException {
        Field listeners = ShutdownNotifierComponent.class.getDeclaredField("shutdownListeners");
        listeners.setAccessible(true);
        List<?> added = List.copyOf((List<?>) listeners.get(channel));
        List<ShutdownListener> owned = added.stream()
                .filter(listener -> listener.getClass().getName().startsWith(owner.getName() + "$$"))
                .map(ShutdownListener.class::cast)
                .toList();
        assertThat(owned).as("shutdown listeners of " + owner.getSimpleName()).hasSize(1);
        return owned.get(0);
    }

    @SuppressWarnings("unchecked")
    private static List<RecoveryListener> recoveryListenersOf(AutorecoveringChannel channel) throws ReflectiveOperationException {
        Field listeners = AutorecoveringChannel.class.getDeclaredField("recoveryListeners");
        listeners.setAccessible(true);
        return (List<RecoveryListener>) listeners.get(channel);
    }

    private static List<Long> negativelyAcknowledgedTags(RabbitMqInstrumentedConnection connection) {
        return connection.channels().stream().flatMap(channel -> channel.negativelyAcknowledgedTags().stream()).toList();
    }

    private static List<Long> acknowledgedTags(RabbitMqInstrumentedConnection connection) {
        return connection.channels().stream().flatMap(channel -> channel.acknowledgedTags().stream()).toList();
    }

    // Only the parking publisher publishes on the source's connection
    private static long publishes(RabbitMqInstrumentedConnection connection) {
        return connection.channels().stream().mapToLong(channel -> channel.calls("basicPublish")).sum();
    }

    private List<String> takeEverythingOnTheQueue() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return takeEverythingOn(channel, queue);
        }
    }

    private static List<String> takeEverythingOn(Channel channel, String queueName) throws IOException {
        List<String> ids = new ArrayList<>();
        GetResponse response;
        while ((response = channel.basicGet(queueName, true)) != null) {
            ids.add(RabbitMqInboundMapper.cloudEventHeaders().toCloudEvent(response.getProps(), response.getBody()).getId());
        }
        return ids;
    }

    /**
     * What the source is built with besides its queue. A {@code null} {@code localRetryWindow} or
     * {@code stopAtDeliveryCount} keeps the builder's default, and a {@code parkingDestination} switches the source to
     * {@code DeliveryFailurePolicy.PARK}.
     */
    public record SourceOptions(int prefetchCount, RabbitMqInboundMapper inboundMapper, Duration localRetryWindow,
                                   Integer stopAtDeliveryCount, RabbitMqDestination parkingDestination) {
        static SourceOptions prefetch(int prefetchCount) {
            return new SourceOptions(prefetchCount, RabbitMqInboundMapper.cloudEventHeaders(), null, null, null);
        }

        SourceOptions withInboundMapper(RabbitMqInboundMapper inboundMapper) {
            return new SourceOptions(prefetchCount, inboundMapper, localRetryWindow, stopAtDeliveryCount, parkingDestination);
        }

        SourceOptions withLocalRetryWindow(Duration localRetryWindow) {
            return new SourceOptions(prefetchCount, inboundMapper, localRetryWindow, stopAtDeliveryCount, parkingDestination);
        }

        SourceOptions withStopAtDeliveryCount(int stopAtDeliveryCount) {
            return new SourceOptions(prefetchCount, inboundMapper, localRetryWindow, stopAtDeliveryCount, parkingDestination);
        }

        SourceOptions withParkingDestination(RabbitMqDestination parkingDestination) {
            return new SourceOptions(prefetchCount, inboundMapper, localRetryWindow, stopAtDeliveryCount, parkingDestination);
        }
    }

    public record StartedSource(AutoCloseable source, Supplier<RabbitMqSourceStatus> statusReader) implements AutoCloseable {
        RabbitMqSourceStatus status() {
            return statusReader.get();
        }

        @Override
        public void close() throws Exception {
            source.close();
        }
    }

    protected static final class SourceProbe {
        final AtomicBoolean fail = new AtomicBoolean(true);
        final List<String> attempted = new CopyOnWriteArrayList<>();
        final List<String> applied = new CopyOnWriteArrayList<>();
        final List<String> deferred = new CopyOnWriteArrayList<>();
        final Map<String, AtomicInteger> failuresLeft = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> deferralsLeft = new ConcurrentHashMap<>();

        public void handle(String id) {
            attempted.add(id);
            AtomicInteger failures = failuresLeft.get(id);
            if ((id.equals("d0") && fail.get()) || (failures != null && failures.getAndDecrement() > 0)) {
                throw new IllegalStateException("handler failed");
            }
            applied.add(id);
        }

        /**
         * Whether the model or feed answers {@code DEFERRED} for {@code id} this time, before the handler is called.
         */
        public boolean defers(String id) {
            AtomicInteger deferrals = deferralsLeft.get(id);
            if (deferrals != null && deferrals.getAndDecrement() > 0) {
                deferred.add(id);
                return true;
            }
            return false;
        }
    }

    protected record Mapping(String id, Object deliveryCount, List<String> appliedBefore) {
    }

    /**
     * The default mapper, recording on every attempt the id, its {@code x-delivery-count} and what the probe had
     * applied by then.
     */
    protected static final class RecordingMapper implements RabbitMqInboundMapper {
        private final RabbitMqInboundMapper delegate = RabbitMqInboundMapper.cloudEventHeaders();
        private final SourceProbe probe;
        private final List<Mapping> mappings = new CopyOnWriteArrayList<>();

        RecordingMapper(SourceProbe probe) {
            this.probe = probe;
        }

        @Override
        public CloudEvent toCloudEvent(BasicProperties properties, byte[] body) {
            CloudEvent cloudEvent = delegate.toCloudEvent(properties, body);
            Map<String, Object> headers = properties.getHeaders();
            mappings.add(new Mapping(cloudEvent.getId(), headers == null ? null : headers.get("x-delivery-count"), List.copyOf(probe.applied)));
            return cloudEvent;
        }

        List<Mapping> mappingsOf(String id) {
            return mappings.stream().filter(mapping -> mapping.id().equals(id)).toList();
        }
    }
}
