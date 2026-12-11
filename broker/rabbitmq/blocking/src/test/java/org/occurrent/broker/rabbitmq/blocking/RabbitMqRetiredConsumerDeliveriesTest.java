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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDeliveryWorker.Settlement;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A consumer that is retired and cancelled has deliveries the client already sent it. Its intake does not end at a
 * shutdown, so the worker still handles them and acknowledges them on a quorum queue.
 * <p>
 * No delivery is lost. A message the consumer never received stays ready on the queue.
 * <p>
 * Its own container, so the broker's counts belong to this test alone.
 */
@Testcontainers
class RabbitMqRetiredConsumerDeliveriesTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqRetiredConsumerDeliveriesTest.class);
    private static final int MESSAGES = 30;
    private static final int PREFETCH = 10;
    private static final int HANDLED_BEFORE_RETIRE = 3;
    private static final long HANDLING_MILLIS = 50;

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String queue;

    @BeforeEach
    void declareQuorumQueue() throws Exception {
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        }
    }

    @Test
    void deliveries_a_consumer_received_before_it_was_retired_and_cancelled_are_handled_once_and_acknowledged_when_its_intake_lasts_across_shutdowns() throws Exception {
        // Given
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("retired-consumer-deliveries-test", queue, log);
        try (Connection connection = recoveringConnectionFactory().newConnection(); Channel channel = connection.createChannel()) {
            channel.basicQos(PREFETCH);
            worker.discardOnShutdown(channel);
            RabbitMqDeliveryWorker.Intake intake = worker.intake(channel, false);
            RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(new AtomicReference<>(), queue, log);
            RabbitMqDeliveryWorker.Attempt attempt = delivery -> {
                try {
                    handled.add(new String(delivery.getBody(), StandardCharsets.UTF_8));
                    Thread.sleep(HANDLING_MILLIS);
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                    return Settlement.SETTLED;
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            };
            Consumer consumer = recovery.consumer((tag, delivery) -> {
                delivered.add(new String(delivery.getBody(), StandardCharsets.UTF_8));
                intake.submit(delivery, attempt);
            }, tag -> {
            });
            AtomicReference<String> consumerTag = new AtomicReference<>();
            recovery.consume(channel, ch -> {
                String tag = ch.basicConsume(queue, false, consumer);
                consumerTag.set(tag);
                return tag;
            });
            List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "message-" + i).toList();
            for (String id : ids) {
                publish(id);
            }
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(handled.size()).isGreaterThanOrEqualTo(HANDLED_BEFORE_RETIRE));

            // When
            int handledWhenRetired = handled.size();
            recovery.retire(consumerTag.get());
            boolean noRetiredConsumerLeft = recovery.cancelRetired(channel);

            // Then
            assertThat(noRetiredConsumerLeft).as("no retired consumer left after the cancel").isTrue();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(recovery.isCallingBack()).as("client still calls the consumer back").isFalse();
                assertThat(worker.isIdle()).as("worker idle").isTrue();
                assertThat(unacknowledged()).as("unacknowledged messages").isZero();
            });
            assertThat(handled).as("messages handled").doesNotHaveDuplicates().containsExactlyInAnyOrderElementsOf(delivered);
            assertThat(handled.size()).as("messages handled after the consumer was retired").isGreaterThan(handledWhenRetired);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(ready() + handled.size()).as("ready messages plus handled messages").isEqualTo(MESSAGES));
        } finally {
            worker.stop(Duration.ofSeconds(5));
        }
    }

    private int unacknowledged() throws Exception {
        return queueCount("messages_unacknowledged");
    }

    private int ready() throws Exception {
        return queueCount("messages_ready");
    }

    private int queueCount(String column) throws Exception {
        Container.ExecResult result = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "list_queues", "--quiet", "--no-table-headers", "name", column);
        assertThat(result.getExitCode()).as("rabbitmqctl list_queues, stderr: %s", result.getStderr()).isZero();
        return result.getStdout().lines()
                .map(line -> line.trim().split("\\s+"))
                .filter(columns -> columns.length == 2 && columns[0].equals(queue))
                .mapToInt(columns -> Integer.parseInt(columns[1]))
                .findFirst()
                .orElseThrow(() -> new AssertionError("queue " + queue + " missing from " + result.getStdout()));
    }

    private void publish(String id) throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish("", queue, null, id.getBytes(StandardCharsets.UTF_8));
        }
    }

    private static ConnectionFactory recoveringConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(500);
        return connectionFactory;
    }

    private static ConnectionFactory plainConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(false);
        return connectionFactory;
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }
}
