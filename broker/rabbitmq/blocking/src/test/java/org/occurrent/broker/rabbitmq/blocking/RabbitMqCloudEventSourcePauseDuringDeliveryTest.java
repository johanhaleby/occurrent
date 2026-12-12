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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The RabbitMQ half of {@code KafkaCloudEventSourcePauseDuringDeliveryTest}. A {@code pauseSubscription(id)} called
 * from inside a message handler while more messages are already queued behind it (prefetchCount == 1, so they
 * arrive one at a time) hands the source {@code RoutingOutcome.UNAVAILABLE} for the next message. Nothing about that
 * message is broken, so it must never be parked and acknowledged under {@link DeliveryFailurePolicy#PARK}. Only a
 * {@code NOT_DELIVERABLE} outcome, or a {@code RuntimeException} or {@code AssertionError} thrown out of
 * {@code acceptOrDefer(..)}, goes through the failure policy.
 * <p>
 * {@code UNAVAILABLE} is held like {@code DEFERRED}. The source keeps the message unacknowledged at the head of its
 * worker and tries it again every {@code pollInterval}, sending nothing back to the broker, so with
 * {@code prefetchCount == 1} the broker sends nothing further on this consumer until the subscription is resumed.
 * <p>
 * Publishes four messages, pauses the subscription from the first message's own handler, and asserts that none of the
 * remaining three ever reach the parking queue or the handler while paused, and that the held one stays unacknowledged
 * across several polls. Once the subscription is resumed all four have been handled in publish order.
 */
class RabbitMqCloudEventSourcePauseDuringDeliveryTest extends RabbitMqTestSupport {

    @Test
    void pausing_a_subscription_from_inside_a_handler_does_not_park_and_acknowledge_messages_already_queued_behind_it() throws Exception {
        String queue = declareAndBindQueue(OrderPlaced.class.getName());
        String parkingQueue = "parking-queue-" + UUID.randomUUID();
        String parkingExchange = "parking-exchange-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(parkingExchange, "topic", false, true, null);
        adminChannel.queueDeclare(parkingQueue, false, false, false, null);
        adminChannel.queueBind(parkingQueue, parkingExchange, "#");

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("sub", ce -> {
            handled.add(ce.getId());
            if (ce.getId().equals("id-1")) {
                // Paused from inside the very handler that is processing the first message.
                model.pauseSubscription("sub");
            }
        });

        // Long enough that the coarse poll cannot possibly have run yet by the time this test makes its first,
        // still-held assertions, short enough that a second assertion after this interval elapses can observe the
        // held message released back onto the original queue within the test's own timeout.
        Duration pollInterval = Duration.ofMillis(500);

        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(connection(), model, queue)
                .declareTopology(false)
                .pollInterval(pollInterval)
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(parkingExchange, "parked"))
                .build()) {
            publish(OrderPlaced.class.getName(), "id-1");
            publish(OrderPlaced.class.getName(), "id-2");
            publish(OrderPlaced.class.getName(), "id-3");
            publish(OrderPlaced.class.getName(), "id-4");

            // Long enough for the source to have fetched and attempted every message prefetchCount == 1 would
            // allow it to, short enough that the 500ms pollInterval has not yet had a chance to release anything.
            Thread.sleep(200);

            assertThat(handled).as("the first message is delivered before the pause takes effect").contains("id-1");
            assertThat(queueMessageCount(parkingQueue))
                    .as("a message paced behind a mid-delivery pause must never be parked, since nothing about it is broken")
                    .isZero();
            assertThat(queueMessageCount(queue))
                    .as("id-2 is held unacked rather than requeued yet, so with prefetchCount == 1 the broker never "
                            + "even sends id-3 or id-4: only id-3 and id-4 are visible as ready, id-2 is invisible")
                    .isEqualTo(2);

            await().during(pollInterval.multipliedBy(4)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(queueMessageCount(queue))
                        .as("polls came and went, and the held id-2 is still unacknowledged at the head, so nothing was "
                                + "requeued and id-3 and id-4 were never sent")
                        .isEqualTo(2);
                assertThat(queueMessageCount(parkingQueue)).as("still never parked, after the polls too").isZero();
                assertThat(handled).as("nothing behind the pause reaches the handler").containsExactly("id-1");
            });

            model.resumeSubscription("sub");

            await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                    assertThat(handled).as("once resumed, the held message and the ones behind it are handled in order")
                            .containsExactly("id-1", "id-2", "id-3", "id-4"));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(queueMessageCount(queue)).isZero());
            assertThat(queueMessageCount(parkingQueue)).as("never parked, after the resume too").isZero();
        }
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType(type)
                .withExtension("streamid", "s1")
                .build();
    }

    private String declareAndBindQueue(String routingKey) throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, null);
        adminChannel.queueBind(queue, exchange, routingKey);
        return queue;
    }

    private void publish(String type, String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(type)
                .withExtension("streamid", "stream-1")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        adminChannel.basicPublish(exchange, type, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private long queueMessageCount(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getMessageCount();
    }

    private static final class OrderPlaced {
    }
}
