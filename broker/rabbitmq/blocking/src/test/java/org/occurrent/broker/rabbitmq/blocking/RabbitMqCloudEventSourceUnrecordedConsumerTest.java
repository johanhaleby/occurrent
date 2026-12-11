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

import java.lang.reflect.Field;
import java.net.URI;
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
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A source built on the client's own {@code AutorecoveringConnection} registers its consumer on the channel underneath
 * the {@code AutorecoveringChannel}, so the client records no consumer of the source and a recovery with topology
 * recovery on registers none again. The source consumes again after the recovery on a consumer of its own, and does
 * not stop.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceUnrecordedConsumerTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String exchange;
    private String queue;

    @BeforeEach
    void declareExchangeAndQuorumQueue() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, true, null);
            channel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueBind(queue, exchange, TYPE);
        }
    }

    @Test
    void the_client_records_no_consumer_of_the_source_and_the_source_consumes_again_after_a_recovery_without_stopping() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .build()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            CountDownLatch recovered = new CountDownLatch(1);
            AtomicReference<Integer> recordedWhenTheRecoveryStarted = new AtomicReference<>();
            recovering.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    recordedWhenTheRecoveryStarted.compareAndSet(null, recovering.getRecordedConsumers().size());
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recovered.countDown();
                }
            });
            publish("before");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));
            String tagBefore = consumerTag(source);
            assertThat(tagBefore).as("the consumer the source holds").isNotNull();
            assertThat(recovering.getRecordedConsumers()).as("consumers the client recorded before the recovery").isEmpty();

            // When
            forceCloseAllConnectionsOrFail();
            assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
            publish("after");

            // Then
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("after"));
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertAll(
                    () -> assertThat(consumerCount()).as("consumers on the queue").isOne(),
                    () -> assertThat(source.status()).as("status of the source").isEqualTo(RabbitMqSourceStatus.OPEN),
                    () -> assertThat(recovering.getRecordedConsumers()).as("consumers the client recorded after the recovery").isEmpty()));
            assertAll(
                    () -> assertThat(recordedWhenTheRecoveryStarted.get()).as("consumers the client recorded when the recovery started").isZero(),
                    () -> assertThat(consumerTag(source)).as("the consumer the source registered after the recovery").isNotNull().isNotEqualTo(tagBefore));
        }
    }

    @SuppressWarnings("unchecked")
    private static String consumerTag(RabbitMqCloudEventSource source) throws ReflectiveOperationException {
        Field consumerTag = RabbitMqCloudEventSource.class.getDeclaredField("consumerTag");
        consumerTag.setAccessible(true);
        return ((AtomicReference<String>) consumerTag.get(source)).get();
    }

    private int consumerCount() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getConsumerCount();
        }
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
                "rabbitmqctl", "close_all_connections", "forced-by-unrecorded-consumer-test");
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
