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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A handler may write into the bytes of the data it is given. The CloudEvent the default mapper builds wraps the array
 * it was handed, so what the handler writes would otherwise reach the next attempt and the parked copy. An inbound
 * mapper may likewise change the timestamp and the header values of the properties it is given, and neither the next
 * attempt nor the parked copy sees that either.
 */
class RabbitMqCloudEventSourceMutatedBodyTest extends RabbitMqHeldHeadTestSupport {

    private static final byte[] ORIGINAL = "original-data".getBytes(StandardCharsets.UTF_8);

    @Test
    void a_retry_after_a_handler_overwrote_the_data_sees_the_original_bytes_and_no_broker_redelivery() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        publish(cloudEvent("d0", ORIGINAL));
        AtomicBoolean firstAttempt = new AtomicBoolean(true);
        List<String> seenData = new CopyOnWriteArrayList<>();
        List<Boolean> dataIsTheArrayTheMapperWasGiven = new CopyOnWriteArrayList<>();
        RecordingInboundMapper mapper = new RecordingInboundMapper();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            byte[] data = cloudEvent.getData().toBytes();
            seenData.add(new String(data, StandardCharsets.UTF_8));
            List<RecordingInboundMapper.Attempt> attempts = mapper.attempts();
            dataIsTheArrayTheMapperWasGiven.add(data == attempts.get(attempts.size() - 1).bodyAsGiven());
            if (firstAttempt.getAndSet(false)) {
                Arrays.fill(data, (byte) 'X');
                throw new IllegalStateException("fails after overwriting the data");
            }
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(seenData).hasSize(2));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());

            assertThat(seenData).as("the second attempt sees what was published").containsExactly("original-data", "original-data");
            assertThat(mapper.attemptsFor("d0")).hasSize(2);
            assertThat(mapper.attemptsFor("d0")).extracting(RecordingInboundMapper.Attempt::deliveryCount).containsOnlyNulls();
            assertThat(dataIsTheArrayTheMapperWasGiven).as("control: the overwrite reaches the very array the mapper was given").containsExactly(true, true);
        }
    }

    @ParameterizedTest(name = "{0} queue")
    @MethodSource("org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport#queueTypes")
    void the_parked_copy_carries_the_original_bytes_when_the_handler_overwrote_the_data_before_failing(QueueType type) throws Exception {
        String queue = declareQueue(type);
        String parkingExchange = "parking-exchange-" + UUID.randomUUID();
        String parkingQueue = "parking-queue-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(parkingExchange, "topic", false, true, null);
        adminChannel.queueDeclare(parkingQueue, true, false, false, null);
        adminChannel.queueBind(parkingQueue, parkingExchange, "#");
        publish(cloudEvent("d0", ORIGINAL));
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
            Arrays.fill(cloudEvent.getData().toBytes(), (byte) 'X');
            throw new IllegalStateException("fails after overwriting the data");
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(parkingExchange, "parked"))
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(parkingQueue)).isEqualTo(1));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(ready(queue)).isZero());

            GetResponse parked = adminChannel.basicGet(parkingQueue, true);
            assertThat(parked).isNotNull();
            assertThat(RabbitMqCloudEventMapper.toCloudEvent(parked.getProps(), parked.getBody()).getData().toBytes()).isEqualTo(ORIGINAL);
        }
    }

    @Test
    void a_retry_after_the_inbound_mapper_changed_the_metadata_it_was_given_sees_the_published_metadata_and_no_broker_redelivery() throws Exception {
        String queue = declareQueue(QueueType.QUORUM);
        publishWithMutableMetadata("d0");
        List<String> handled = new CopyOnWriteArrayList<>();
        MetadataChangingInboundMapper mapper = new MetadataChangingInboundMapper();
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> handled.add(cloudEvent.getId()));

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .inboundMapper(mapper)
                .build()) {
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).containsExactly("d0"));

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
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", cloudEvent -> {
        });

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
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
