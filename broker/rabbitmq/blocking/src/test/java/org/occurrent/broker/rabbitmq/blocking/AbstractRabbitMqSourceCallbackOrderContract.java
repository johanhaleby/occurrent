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

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public abstract class AbstractRabbitMqSourceCallbackOrderContract extends RabbitMqClientCallbackOrderTestSupport {
    protected final SourceProbe probe = new SourceProbe();

    protected abstract AutoCloseable startSource(Connection connection, int prefetchCount);

    @Test
    void a_cancel_from_before_recovery_leaves_successful_deliveries_acknowledged_and_releases_a_failed_delivery() throws Exception {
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
                    assertThat(probe.applied).containsExactly("warm-up", "d1", "d2", "d3", "d4");
                    assertThat(unacknowledged()).isOne();
                });
            } finally {
                staleCancel.release();
            }
            assertThat(staleCancel.awaitRan()).isTrue();
            probe.fail.set(false);
            await().atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(probe.applied).containsExactly("warm-up", "d1", "d2", "d3", "d4", "d0");
                assertThat(unacknowledged()).isZero();
                assertThat(consumerCount()).isOne();
            });
        }
    }

    protected static final class SourceProbe {
        final AtomicBoolean fail = new AtomicBoolean(true);
        final List<String> applied = new CopyOnWriteArrayList<>();

        public void handle(String id) {
            if (id.equals("d0") && fail.get()) {
                throw new IllegalStateException("handler failed");
            }
            applied.add(id);
        }
    }
}
