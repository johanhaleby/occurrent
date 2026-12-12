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
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * An application declares a classic auto-delete queue on the same {@code AutorecoveringConnection} the source is built
 * with, and the source consumes it. The client keeps the queue in its recovery while a consumer it recorded is on it,
 * and it records the source's consumer.
 * <p>
 * Once the last source on that queue has stopped and the broker has deleted the queue, no recovery declares it again.
 * While a source still consumes it, a recovery declares it again and that source goes on consuming, also after another
 * source or the application's own consumer on the queue was cancelled.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceAutoDeleteQueueRecordTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final int MESSAGES = 20;
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final int NOT_FOUND = 404;

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String exchange;
    private String queue;

    @BeforeEach
    void declareExchange() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, false, null);
        }
    }

    @Test
    void an_auto_delete_queue_the_last_source_stopped_consuming_is_not_declared_again_by_a_recovery() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            RecoveryEnd recoveryEnd = new RecoveryEnd();
            recovering.addRecoveryListener(recoveryEnd);
            Channel application = recovering.createChannel();
            declareClassicAutoDeleteQueue(application);

            RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build();
            publish("before");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));
            source.close();
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(queueExists()).as("the queue exists after the source stopped").isFalse());

            // When
            forceCloseAllConnectionsOrFail();
            assertThat(recoveryEnd.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();

            // Then
            assertThat(recovering.getRecordedQueues()).as("queues the client records after the recovery").doesNotContainKey(queue);
            assertThat(queueExists()).as("the queue exists after the recovery").isFalse();
        }
    }

    @Test
    void an_auto_delete_queue_another_source_still_consumes_is_declared_again_by_a_recovery_and_that_source_drains_it() throws Exception {
        // Given
        PushSubscriptionModel stoppedModel = new PushSubscriptionModel(DataFieldReader.refusing());
        stoppedModel.subscribe("stopped", null, StartAt.subscriptionModelDefault(), ce -> { });
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            RecoveryEnd recoveryEnd = new RecoveryEnd();
            recovering.addRecoveryListener(recoveryEnd);
            Channel application = recovering.createChannel();
            declareClassicAutoDeleteQueue(application);

            RabbitMqCloudEventSource stopped = RabbitMqCloudEventSource.builder(sourceConnection, stoppedModel, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build();
            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumerCount()).as("consumers").isEqualTo(2));
                stopped.close();
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumerCount()).as("consumers").isOne());

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recoveryEnd.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                assertThat(queueExists()).as("the queue exists after the recovery").isTrue();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                    assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                    assertThat(consumerCount()).as("consumers").isOne();
                });
            }
        }
    }

    @Test
    void an_auto_delete_queue_a_source_still_consumes_is_declared_again_by_a_recovery_after_the_application_cancelled_its_own_consumer() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            RecoveryEnd recoveryEnd = new RecoveryEnd();
            recovering.addRecoveryListener(recoveryEnd);
            Channel application = recovering.createChannel();
            declareClassicAutoDeleteQueue(application);
            String applicationsConsumer = application.basicConsume(queue, true, (consumerTag, delivery) -> { }, consumerTag -> { });

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumerCount()).as("consumers").isEqualTo(2));
                application.basicCancel(applicationsConsumer);
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumerCount()).as("consumers").isOne());

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recoveryEnd.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                assertThat(queueExists()).as("the queue exists after the recovery").isTrue();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED));
            }
        }
    }

    private static final class RecoveryEnd implements RecoveryListener {
        private final CountDownLatch recovered = new CountDownLatch(1);

        @Override
        public void handleRecoveryStarted(Recoverable recoverable) {
        }

        @Override
        public void handleRecovery(Recoverable recoverable) {
            recovered.countDown();
        }
    }

    private void declareClassicAutoDeleteQueue(Channel channel) throws IOException {
        channel.queueDeclare(queue, true, false, true, Map.of("x-queue-type", "classic"));
        channel.queueBind(queue, exchange, TYPE);
    }

    private boolean queueExists() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection()) {
            Channel channel = admin.createChannel();
            Throwable thrown = catchThrowable(() -> channel.queueDeclarePassive(queue));
            if (thrown == null) {
                channel.close();
                return true;
            }
            assertThat(thrown).as("passive declare of the queue").isInstanceOf(IOException.class);
            assertThat(thrown.getCause()).isInstanceOfSatisfying(ShutdownSignalException.class,
                    signal -> assertThat(signal.getReason().toString()).as("reason the channel closed").contains("reply-code=" + NOT_FOUND));
            return false;
        }
    }

    private int consumerCount() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getConsumerCount();
        }
    }

    private int unacknowledged() throws Exception {
        Container.ExecResult result = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "list_queues", "--quiet", "--no-table-headers", "name", "messages_unacknowledged");
        assertThat(result.getExitCode()).as("rabbitmqctl list_queues, stderr: %s", result.getStderr()).isZero();
        return result.getStdout().lines()
                .map(line -> line.trim().split("\\s+"))
                .filter(columns -> columns.length == 2 && columns[0].equals(queue))
                .mapToInt(columns -> Integer.parseInt(columns[1]))
                .findFirst()
                .orElseThrow(() -> new AssertionError("queue " + queue + " missing from " + result.getStdout()));
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType(TYPE)
                .withExtension("streamid", "stream-1")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-auto-delete-queue-record-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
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
