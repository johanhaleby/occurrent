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

import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A quorum queue drops, or dead-letters, a message the broker has returned to it more than {@code x-delivery-limit}
 * times. A handler that fails more often than that must not cost the message, so the source keeps the failing delivery
 * and tries it again itself rather than handing it back to the broker.
 */
class RabbitMqCloudEventSourceDeliveryLimitTest extends RabbitMqHeldHeadTestSupport {

    @Test
    void a_handler_failing_more_often_than_the_delivery_limit_still_applies_the_message_and_the_broker_never_redelivers_it() throws Exception {
        String queue = declareQueue(QueueType.QUORUM, Map.of("x-delivery-limit", 2));
        publish("d0");
        AtomicInteger d0Attempts = new AtomicInteger();
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("d0") && d0Attempts.incrementAndGet() <= 6) {
                throw new IllegalStateException("fails the first six attempts");
            }
            applied.add(cloudEvent.getId());
        });
        RecordingInboundMapper mapper = new RecordingInboundMapper();

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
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
