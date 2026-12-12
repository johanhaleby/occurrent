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

import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A park that the broker does not keep is not a park. While the parking destination refuses the copy, the original
 * must stay unacknowledged at the head so nothing is lost, and nothing queued behind it reaches the handler. Once the
 * destination keeps the copy, the park succeeds and the successors follow in order.
 */
class RabbitMqCloudEventSourceParkNotKeptTest extends RabbitMqHeldHeadTestSupport {

    enum Destination {
        UNROUTABLE_EXCHANGE, FULL_QUEUE_REJECTING_PUBLISHES
    }

    static Stream<Arguments> destinationsAndQueueTypes() {
        return Stream.of(Destination.values()).flatMap(destination -> Stream.of(QueueType.CLASSIC, QueueType.QUORUM).map(type -> Arguments.of(destination, type)));
    }

    @ParameterizedTest(name = "{0}, {1} queue")
    @MethodSource("destinationsAndQueueTypes")
    void the_original_stays_unacknowledged_while_the_park_is_not_kept_and_the_successors_follow_once_it_is(Destination destination, QueueType type) throws Exception {
        String queue = declareQueue(type);
        String parkingExchange = "parking-exchange-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(parkingExchange, "topic", false, false, null);
        String refusingQueue = "parking-refusing-" + UUID.randomUUID();
        if (destination == Destination.FULL_QUEUE_REJECTING_PUBLISHES) {
            adminChannel.queueDeclare(refusingQueue, true, false, false, Map.of("x-max-length", 0, "x-overflow", "reject-publish"));
            adminChannel.queueBind(refusingQueue, parkingExchange, "#");
        }
        for (String id : List.of("d0", "d1", "d2", "d3")) {
            publish(id);
        }
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> applied = new CopyOnWriteArrayList<>();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            attempted.add(cloudEvent.getId());
            if (cloudEvent.getId().equals("d0")) {
                throw new IllegalStateException("d0 can never be applied");
            }
            applied.add(cloudEvent.getId());
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(parkingExchange, "parked"))
                .build()) {
            await().atMost(TIMEOUT).until(() -> attempted.size() >= 5);

            await().during(POLL_INTERVAL.multipliedBy(10)).atMost(TIMEOUT).untilAsserted(() -> {
                assertThat(attempted).as("the park keeps failing, so only the head is ever tried").containsOnly("d0");
                assertThat(applied).isEmpty();
            });

            String keptQueue = "parking-kept-" + UUID.randomUUID();
            adminChannel.queueDeclare(keptQueue, true, false, false, null);
            if (destination == Destination.FULL_QUEUE_REJECTING_PUBLISHES) {
                adminChannel.queueUnbind(refusingQueue, parkingExchange, "#");
            }
            adminChannel.queueBind(keptQueue, parkingExchange, "#");

            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d1", "d2", "d3"));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());
            GetResponse parked = adminChannel.basicGet(keptQueue, true);
            assertThat(parked).as("the original was never lost, so d0 is parked once the destination keeps it").isNotNull();
            assertThat(RabbitMqCloudEventMapper.toCloudEvent(parked.getProps(), parked.getBody()).getId()).isEqualTo("d0");
            assertThat(adminChannel.basicGet(keptQueue, true)).as("parked once").isNull();
        }
    }
}
