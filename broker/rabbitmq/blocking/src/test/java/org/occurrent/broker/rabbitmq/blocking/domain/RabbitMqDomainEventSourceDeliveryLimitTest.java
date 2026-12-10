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

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The domain-source twin of {@code RabbitMqCloudEventSourceDeliveryLimitTest}. A view failing more often than the
 * quorum queue's {@code x-delivery-limit} must not cost the message, because the source never hands it back to the
 * broker.
 */
class RabbitMqDomainEventSourceDeliveryLimitTest extends RabbitMqDomainHeldHeadTestSupport {

    @Test
    void a_view_failing_more_often_than_the_delivery_limit_still_applies_the_message_and_the_broker_never_redelivers_it() throws Exception {
        String queue = declareQueue(QueueType.QUORUM, Map.of("x-delivery-limit", 2));
        publish("d0");
        AtomicInteger attempts = new AtomicInteger();
        List<String> applied = new CopyOnWriteArrayList<>();
        RecordingInboundMapper mapper = new RecordingInboundMapper();

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(connection(), liveFeed(event -> {
            if (attempts.incrementAndGet() <= 6) {
                throw new IllegalStateException("fails the first six attempts");
            }
            applied.add(event.id());
        }), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d0"));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());

            assertThat(mapper.attemptsFor("d0")).as("six failures and the success").hasSize(7);
            assertThat(mapper.attempts()).as("the broker never returned the message, so no attempt carried a delivery count")
                    .extracting(RecordingInboundMapper.Attempt::deliveryCount).containsOnlyNulls();
        }
    }
}
