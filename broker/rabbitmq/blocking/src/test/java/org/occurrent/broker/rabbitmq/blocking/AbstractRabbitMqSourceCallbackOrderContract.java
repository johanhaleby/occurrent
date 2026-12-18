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

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public abstract class AbstractRabbitMqSourceCallbackOrderContract extends RabbitMqClientCallbackOrderTestSupport {
    protected final SourceProbe probe = new SourceProbe();

    protected abstract AutoCloseable startSource(Connection connection, int prefetchCount);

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

    protected static final class SourceProbe {
        final AtomicBoolean fail = new AtomicBoolean(true);
        final List<String> attempted = new CopyOnWriteArrayList<>();
        final List<String> applied = new CopyOnWriteArrayList<>();

        public void handle(String id) {
            attempted.add(id);
            if (id.equals("d0") && fail.get()) {
                throw new IllegalStateException("handler failed");
            }
            applied.add(id);
        }
    }
}
