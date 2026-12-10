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

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The domain-source twin of {@code RabbitMqCloudEventSourceHeldHeadOrderTest}. A delivery whose view keeps failing
 * stays at the head of the source, and nothing queued behind it reaches the view until it succeeds.
 */
class RabbitMqDomainEventSourceHeldHeadOrderTest extends RabbitMqDomainHeldHeadTestSupport {

    @ParameterizedTest(name = "{0} queue, prefetchCount {1}")
    @MethodSource("org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport#queueTypesAndPrefetch")
    void a_failing_head_keeps_every_successor_from_the_view_and_the_order_holds_once_it_succeeds(QueueType type, int prefetchCount) throws Exception {
        String queue = declareQueue(type);
        for (String id : List.of("d0", "d1", "d2", "d3", "d4")) {
            publish(id);
        }
        AtomicBoolean d0Fails = new AtomicBoolean(true);
        AtomicInteger d0Failures = new AtomicInteger();
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> applied = new CopyOnWriteArrayList<>();

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(connection(), liveFeed(event -> {
            attempted.add(event.id());
            if (event.id().equals("d0") && d0Fails.get()) {
                d0Failures.incrementAndGet();
                throw new IllegalStateException("d0 fails for now");
            }
            applied.add(event.id());
        }), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(prefetchCount)
                .build()) {
            await().atMost(TIMEOUT).until(() -> d0Failures.get() > 5);

            await().during(POLL_INTERVAL.multipliedBy(10)).atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(attempted).as("only the head is ever tried while it fails").containsOnly("d0");
                assertThat(applied).isEmpty();
                long unacked = 5 - applied.size() - ready(queue);
                assertThat(unacked).as("the head and what the broker already sent behind it stay with the source, within prefetchCount")
                        .isBetween(1L, (long) prefetchCount);
            });

            d0Fails.set(false);

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d0", "d1", "d2", "d3", "d4"));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());
            assertThat(attempted).filteredOn(id -> !id.equals("d0")).as("no successor was tried before d0 succeeded").containsExactly("d1", "d2", "d3", "d4");
            assertThat(attempted.lastIndexOf("d0")).isLessThan(attempted.indexOf("d1"));
        }
    }
}
