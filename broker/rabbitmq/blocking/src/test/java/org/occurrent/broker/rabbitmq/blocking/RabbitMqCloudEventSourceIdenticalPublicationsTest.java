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
import io.cloudevents.CloudEvent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Two publications with the same bytes, properties and CloudEvent id are two messages. A source holding a failing head
 * must not treat the second as a repeat of the first.
 */
class RabbitMqCloudEventSourceIdenticalPublicationsTest extends RabbitMqHeldHeadTestSupport {

    @ParameterizedTest(name = "{0} queue")
    @MethodSource("org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport#queueTypes")
    void two_identical_publications_are_offered_separately_and_in_order_and_both_acknowledged(QueueType type) throws Exception {
        String queue = declareQueue(type);
        CloudEvent twin = cloudEvent("twin", "same-bytes".getBytes(StandardCharsets.UTF_8));
        BasicProperties twinProperties = RabbitMqCloudEventMapper.toBasicProperties(twin, Map.of());
        byte[] twinBody = RabbitMqCloudEventMapper.toBody(twin);
        publish("d0");
        publish(twinProperties, twinBody);
        publish(twinProperties, twinBody);
        AtomicInteger d0Failures = new AtomicInteger();
        List<String> effects = new CopyOnWriteArrayList<>();
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            if (cloudEvent.getId().equals("d0") && d0Failures.incrementAndGet() <= 3) {
                throw new IllegalStateException("d0 fails the first three attempts");
            }
            effects.add(cloudEvent.getId());
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(5)
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(effects).hasSize(3));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());

            assertThat(mapper.attemptsFor("twin")).as("each publication is offered to the model once, and not skipped as a repeat").hasSize(2);
            // The model keeps no record of what it delivered, so every offer is one handler call
            assertThat(effects).as("d0 first, then one handler effect per twin publication").containsExactly("d0", "twin", "twin");
            assertThat(mapper.attempts()).extracting(RecordingInboundMapper.Attempt::id).as("d0 was tried until it succeeded, then the twins in order")
                    .containsExactly("d0", "d0", "d0", "d0", "twin", "twin");
        }
    }
}
