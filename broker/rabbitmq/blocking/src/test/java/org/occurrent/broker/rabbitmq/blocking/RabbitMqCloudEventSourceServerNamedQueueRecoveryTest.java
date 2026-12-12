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

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * An application declares a server-named exclusive queue on the same {@code AutorecoveringConnection} the source is
 * built with, and the source consumes it. A recovery declares that queue again under a new name, and the source consumes
 * the queue under its new name.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceServerNamedQueueRecoveryTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final int MESSAGES = 20;
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String exchange;

    @BeforeEach
    void declareExchange() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, false, null);
        }
    }

    @Test
    void a_source_on_a_server_named_queue_consumes_it_under_the_name_a_recovery_gave_it() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            RecoveryEnd recoveryEnd = new RecoveryEnd();
            recovering.addRecoveryListener(recoveryEnd);
            AtomicReference<String> renamedTo = new AtomicReference<>();
            recovering.addQueueRecoveryListener((oldName, newName) -> renamedTo.set(newName));
            Channel application = recovering.createChannel();
            String queue = application.queueDeclare().getQueue();
            application.queueBind(queue, exchange, TYPE);

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                publish("before");
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recoveryEnd.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                assertThat(renamedTo.get()).as("name the recovery gave the queue").isNotNull().isNotEqualTo(queue);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(10)).untilAsserted(() ->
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
                "rabbitmqctl", "close_all_connections", "forced-by-server-named-queue-recovery-test");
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
