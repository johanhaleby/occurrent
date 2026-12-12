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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A consumer that is retired and cancelled has deliveries the client already sent it. The cancel returns normally, so
 * the worker still handles them and acknowledges them on a quorum queue, and reads as drained once it was handed them.
 * <p>
 * No delivery is lost. A message published after the cancel stays ready on the queue.
 * <p>
 * Its own container, so the broker's counts belong to this test alone.
 */
@Testcontainers
class RabbitMqRetiredConsumerDeliveriesTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqRetiredConsumerDeliveriesTest.class);
    private static final int PREFETCH = 10;
    private static final String HANDLED_AT_THE_CANCEL = "handled-at-the-cancel";
    private static final String QUEUED_AT_THE_CANCEL = "queued-at-the-cancel";
    private static final String PUBLISHED_AFTER_THE_CANCEL = "published-after-the-cancel";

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
    void a_delivery_queued_behind_the_one_being_handled_when_the_consumer_is_retired_and_cancelled_is_handled_once_and_acknowledged() throws Exception {
        // Given
        List<String> delivered = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        CountDownLatch handlingEntered = new CountDownLatch(1);
        CountDownLatch handlingMayFinish = new CountDownLatch(1);
        RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("retired-consumer-deliveries-test", queue, log);
        try (Connection connection = recoveringConnectionFactory().newConnection(); Channel channel = connection.createChannel()) {
            channel.basicQos(PREFETCH);
            worker.discardOnShutdown(channel);
            RabbitMqDeliveryWorker.Intake intake = worker.intake(channel);
            RabbitMqConsumerRecovery recovery = new RabbitMqConsumerRecovery(new AtomicReference<>(), queue, log);
            RabbitMqDeliveryWorker.Attempt attempt = delivery -> {
                String id = new String(delivery.getBody(), StandardCharsets.UTF_8);
                handled.add(id);
                if (id.equals(HANDLED_AT_THE_CANCEL)) {
                    handlingEntered.countDown();
                    awaitQuietly(handlingMayFinish);
                }
                try {
                    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                }
                return Settlement.SETTLED;
            };
            Consumer consumer = recordingDeliveries(intake.consumer(attempt, tag -> {
            }), delivered);
            AtomicReference<String> consumerTag = new AtomicReference<>();
            recovery.consume(() -> {
                String tag = channel.basicConsume(queue, false, consumer);
                consumerTag.set(tag);
                return tag;
            });
            publish(HANDLED_AT_THE_CANCEL);
            assertThat(handlingEntered.await(30, TimeUnit.SECONDS)).as("the first delivery is being handled").isTrue();
            publish(QUEUED_AT_THE_CANCEL);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(delivered).contains(QUEUED_AT_THE_CANCEL));

            // When
            recovery.retire(consumerTag.get());
            List<Boolean> unknownTags = new CopyOnWriteArrayList<>();
            boolean noRetiredConsumerLeft = recovery.cancelRetired(channel, unknownTag -> {
                unknownTags.add(unknownTag);
                worker.consumerCancelled(channel, unknownTag);
            });
            handlingMayFinish.countDown();
            publish(PUBLISHED_AFTER_THE_CANCEL);

            // Then
            assertThat(noRetiredConsumerLeft).as("no retired consumer left after the cancel").isTrue();
            assertThat(unknownTags).as("whether each cancel found no consumer for its tag").containsExactly(false);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                assertThat(worker.isDrained()).as("worker was handed every delivery of the cancelled consumer").isTrue();
                assertThat(worker.isIdle()).as("worker idle").isTrue();
                assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                assertThat(ready()).as("ready messages").isOne();
            });
            assertThat(handled).as("messages handled").containsExactly(HANDLED_AT_THE_CANCEL, QUEUED_AT_THE_CANCEL);
        } finally {
            handlingMayFinish.countDown();
            worker.stop(Duration.ofSeconds(5));
        }
    }

    private static Consumer recordingDeliveries(Consumer consumer, List<String> delivered) {
        return new Consumer() {
            @Override
            public void handleConsumeOk(String consumerTag) {
                consumer.handleConsumeOk(consumerTag);
            }

            @Override
            public void handleCancelOk(String consumerTag) {
                consumer.handleCancelOk(consumerTag);
            }

            @Override
            public void handleCancel(String consumerTag) throws IOException {
                consumer.handleCancel(consumerTag);
            }

            @Override
            public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
                consumer.handleShutdownSignal(consumerTag, sig);
            }

            @Override
            public void handleRecoverOk(String consumerTag) {
                consumer.handleRecoverOk(consumerTag);
            }

            @Override
            public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
                delivered.add(new String(body, StandardCharsets.UTF_8));
                consumer.handleDelivery(consumerTag, envelope, properties, body);
            }
        };
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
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
