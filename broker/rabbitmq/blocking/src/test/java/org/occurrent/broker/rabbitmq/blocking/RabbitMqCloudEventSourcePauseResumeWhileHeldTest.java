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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Pausing and resuming the subscription while a failing head is held must neither lose the head nor let the broker
 * send more than {@code prefetchCount} deliveries, and the order holds once the head succeeds.
 */
class RabbitMqCloudEventSourcePauseResumeWhileHeldTest extends RabbitMqHeldHeadTestSupport {

    private static final int MESSAGES = 6;

    @ParameterizedTest(name = "{0} queue, prefetchCount {1}")
    @MethodSource("org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport#queueTypesAndPrefetch")
    void repeated_pause_and_resume_while_the_head_is_held_keeps_unacknowledged_within_prefetch_and_applies_everything_in_order(QueueType type, int prefetchCount) throws Exception {
        String queue = declareQueue(type);
        for (int i = 0; i < MESSAGES; i++) {
            publish("d" + i);
        }
        AtomicBoolean d0Fails = new AtomicBoolean(true);
        AtomicInteger d0Failures = new AtomicInteger();
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            attempted.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("d0") && d0Fails.get()) {
                d0Failures.incrementAndGet();
                throw new IllegalStateException("d0 fails for now");
            }
            applied.add(cloudEvent.getId());
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(prefetchCount)
                .build()) {
            await().atMost(TIMEOUT).until(() -> d0Failures.get() >= 2);

            for (int round = 0; round < 5; round++) {
                model.pauseSubscription("sub");
                sleepPolls(3);
                assertUnacknowledgedWithinPrefetch(queue, applied, prefetchCount);
                model.resumeSubscription("sub");
                sleepPolls(3);
                assertUnacknowledgedWithinPrefetch(queue, applied, prefetchCount);
                assertThat(applied).as("nothing is applied while the head fails").isEmpty();
            }

            d0Fails.set(false);

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d0", "d1", "d2", "d3", "d4", "d5"));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());
            assertThat(attempted).as("no successor was tried before d0 succeeded").filteredOn(id -> !id.equals("d0")).containsExactly("d1", "d2", "d3", "d4", "d5");
            assertThat(attempted.lastIndexOf("d0")).isLessThan(attempted.indexOf("d1"));
        }
    }

    private void assertUnacknowledgedWithinPrefetch(String queue, List<String> applied, int prefetchCount) throws Exception {
        long unacknowledged = MESSAGES - applied.size() - ready(queue);
        assertThat(unacknowledged).as("published minus applied minus ready, never more than prefetchCount").isLessThanOrEqualTo(prefetchCount);
    }
}
