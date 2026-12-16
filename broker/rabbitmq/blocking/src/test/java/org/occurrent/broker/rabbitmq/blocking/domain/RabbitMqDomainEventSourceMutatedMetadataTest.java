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

import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * An inbound mapper may change the timestamp and the header values of the properties it is given, and neither the next
 * attempt nor the parked copy sees that.
 */
class RabbitMqDomainEventSourceMutatedMetadataTest extends RabbitMqDomainHeldHeadTestSupport {

    @Test
    void a_retry_after_the_inbound_mapper_changed_the_metadata_it_was_given_sees_the_published_metadata_and_no_broker_redelivery() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        publishWithMutableMetadata("d0");
        List<String> applied = new CopyOnWriteArrayList<>();
        MetadataChangingInboundMapper mapper = new MetadataChangingInboundMapper();

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(connection(), liveFeed(event -> applied.add(event.id())), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(applied).containsExactly("d0"));

            assertThat(mapper.attempts()).extracting(MetadataChangingInboundMapper.Attempt::metadata).as("every attempt sees what was published")
                    .containsExactly(MetadataChangingInboundMapper.PUBLISHED, MetadataChangingInboundMapper.PUBLISHED);
            assertThat(mapper.attempts()).extracting(MetadataChangingInboundMapper.Attempt::deliveryCount).as("the second attempt is a local retry").containsOnlyNulls();
        }
    }

    @Test
    void the_parked_copy_carries_the_published_metadata_when_the_inbound_mapper_changed_the_metadata_it_was_given() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        String parkingExchange = "parking-exchange-" + UUID.randomUUID();
        String parkingQueue = "parking-queue-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(parkingExchange, "topic", false, true, null);
        adminChannel.queueDeclare(parkingQueue, true, false, false, null);
        adminChannel.queueBind(parkingQueue, parkingExchange, "#");
        publishWithMutableMetadata("d0");
        MetadataChangingInboundMapper mapper = new MetadataChangingInboundMapper();

        try (RabbitMqDomainEventSource<Placed> source = RabbitMqDomainEventSource.builder(connection(), liveFeed(event -> {
        }), queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(parkingExchange, "parked"))
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(parkingQueue)).isEqualTo(1));

            GetResponse parked = adminChannel.basicGet(parkingQueue, true);
            assertThat(parked).isNotNull();
            assertThat(MetadataChangingInboundMapper.Metadata.of(parked.getProps())).isEqualTo(MetadataChangingInboundMapper.PUBLISHED);
            assertThat(mapper.attempts()).hasSize(1);
        }
    }
}
