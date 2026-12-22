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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A park that RabbitMQ refuses with a negative acknowledgement (nack), run against a RabbitMQ container. The parking
 * exchange routes to two queues, one of them full with {@code x-overflow} set to {@code reject-publish}.
 */
class RabbitMqDeliveryFailureActionRefusedParkTest extends RabbitMqTestSupport {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    /**
     * The queue with room gets the copy although the publish is nacked, so the log must not say that no copy was parked.
     */
    @Test
    @Timeout(60)
    void a_park_that_one_of_two_parking_queues_refuses_leaves_a_copy_in_the_other_and_the_original_unacknowledged() throws Exception {
        // Given
        String parkingExchange = "parking-exchange-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(parkingExchange, "direct", false, true, null);
        String fullQueue = declareQueue(Map.of("x-max-length", 1, "x-overflow", "reject-publish"));
        String queueWithRoom = declareQueue(Map.of());
        adminChannel.queueBind(fullQueue, parkingExchange, "parked");
        adminChannel.queueBind(queueWithRoom, parkingExchange, "parked");
        publishTo(fullQueue, "filler");
        await().atMost(TIMEOUT).until(() -> messageCount(fullQueue) == 1);

        String sourceQueue = declareQueue(Map.of());
        publishTo(sourceQueue, "original");
        Channel consumeChannel = connection().createChannel();
        GetResponse delivery = awaitMessage(consumeChannel, sourceQueue, false);

        ch.qos.logback.classic.Logger log = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(getClass());
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        log.addAppender(logged);

        // When
        RabbitMqHeldWindow.Outcome outcome;
        try (RabbitMqDeliveryFailureAction action = RabbitMqDeliveryFailureAction.create(connection(), consumeChannel,
                DeliveryFailurePolicy.PARK, RabbitMqDestination.of(parkingExchange, "parked"), log)) {
            outcome = action.apply(delivery.getEnvelope().getDeliveryTag(), delivery.getProps(), delivery.getBody(), () -> true);
        } finally {
            log.detachAppender(logged);
        }

        // Then
        await().atMost(TIMEOUT).until(() -> messageCount(queueWithRoom) == 1);
        List<String> inFullQueue = drain(fullQueue);
        List<String> inQueueWithRoom = drain(queueWithRoom);
        long readyInSourceQueueBeforeClose = messageCount(sourceQueue);
        // Closing the consume channel puts a delivery back only if it was never acknowledged
        consumeChannel.close();
        GetResponse returned = awaitMessage(adminChannel, sourceQueue, true);

        assertAll(
                () -> assertThat(outcome).isEqualTo(RabbitMqHeldWindow.Outcome.FAILED),
                () -> assertThat(inFullQueue).as("full parking queue").containsExactly("filler"),
                () -> assertThat(inQueueWithRoom).as("parking queue with room").containsExactly("original"),
                () -> assertThat(readyInSourceQueueBeforeClose).as("ready in the source queue before the close").isZero(),
                () -> assertThat(returned.getEnvelope().isRedeliver()).isTrue(),
                () -> assertThat(text(returned)).isEqualTo("original"),
                () -> assertThat(logged.list).singleElement().satisfies(event -> assertAll(
                        () -> assertThat(event.getLevel()).isEqualTo(Level.WARN),
                        () -> assertThat(event.getThrowableProxy().getMessage()).contains("negative acknowledgement"),
                        () -> assertThat(event.getFormattedMessage())
                                .contains("Failed to park delivery tag " + delivery.getEnvelope().getDeliveryTag(),
                                        "RabbitMQ refused the copy, and queues with room can still have got one",
                                        "The original was not acknowledged here")
                                .doesNotContain("no copy was parked"))));
    }

    private String declareQueue(Map<String, Object> arguments) throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, arguments);
        return queue;
    }

    private void publishTo(String queue, String body) throws Exception {
        adminChannel.confirmSelect();
        adminChannel.basicPublish("", queue, new BasicProperties(), body.getBytes(StandardCharsets.UTF_8));
        adminChannel.waitForConfirmsOrDie(TIMEOUT.toMillis());
    }

    private long messageCount(String queue) throws Exception {
        return adminChannel.queueDeclarePassive(queue).getMessageCount();
    }

    private static GetResponse awaitMessage(Channel channel, String queue, boolean autoAck) {
        return await().atMost(TIMEOUT).until(() -> channel.basicGet(queue, autoAck), Objects::nonNull);
    }

    private List<String> drain(String queue) throws Exception {
        List<String> bodies = new ArrayList<>();
        GetResponse response;
        // Bounded, so that a queue something keeps publishing to cannot hold the test
        while (bodies.size() < 10 && (response = adminChannel.basicGet(queue, true)) != null) {
            bodies.add(text(response));
        }
        return bodies;
    }

    private static String text(GetResponse response) {
        return new String(response.getBody(), StandardCharsets.UTF_8);
    }
}
