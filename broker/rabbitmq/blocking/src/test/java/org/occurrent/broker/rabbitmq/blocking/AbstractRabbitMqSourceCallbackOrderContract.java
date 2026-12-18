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

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Connection;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public abstract class AbstractRabbitMqSourceCallbackOrderContract extends RabbitMqClientCallbackOrderTestSupport {
    private static final List<String> FOUR_EVENTS = List.of("e1", "e2", "e3", "e4");

    protected final SourceProbe probe = new SourceProbe();

    /**
     * Starts a source on {@link #queue} whose model or feed hands every event to {@link #probe}, answering
     * {@code DEFERRED} while {@link SourceProbe#defers(String)} says so and {@code UNAVAILABLE} while {@link #pause()}
     * is in effect.
     */
    protected abstract AutoCloseable startSource(Connection connection, int prefetchCount, RabbitMqInboundMapper inboundMapper);

    /**
     * Pauses the subscription of a model, or takes the projection off a feed, so the source stops consuming.
     */
    protected abstract void pause();

    protected abstract void resume();

    protected final AutoCloseable startSource(Connection connection, int prefetchCount) {
        return startSource(connection, prefetchCount, RabbitMqInboundMapper.cloudEventHeaders());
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

    private void publishAll(List<String> ids) throws Exception {
        for (String id : ids) {
            publish(id);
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
