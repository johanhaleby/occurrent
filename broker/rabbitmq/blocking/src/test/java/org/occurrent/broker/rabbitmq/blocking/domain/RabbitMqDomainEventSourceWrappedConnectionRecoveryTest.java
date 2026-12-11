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
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.InvocationTargetException; import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A source built on a {@code Connection} that wraps the client's own {@code AutorecoveringConnection}, and hands out
 * wrapped channels, consumes from a quorum queue after a recovery with topology recovery on. Its channel shutdown
 * listener cancels its consumer through the wrapper, so the client's record of that consumer is gone before the
 * recovery starts and the recovery never registers it again.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqDomainEventSourceWrappedConnectionRecoveryTest {

    private static final String TYPE = TestOrderPlaced.class.getName();
    private static final int MESSAGES = 20;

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
    void the_old_consumer_is_no_longer_recorded_when_the_recovery_starts_and_the_queue_drains_after_it() throws Exception {
        // Given
        ConnectionFactory sourceConnectionFactory = plainConnectionFactory();
        sourceConnectionFactory.setAutomaticRecoveryEnabled(true);
        sourceConnectionFactory.setTopologyRecoveryEnabled(true);
        sourceConnectionFactory.setNetworkRecoveryInterval(500);
        List<String> received = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> received.add(event.orderId()), Filter.type(TYPE));
        feed.goLive("proj");

        try (Connection sourceConnection = sourceConnectionFactory.newConnection();
             RabbitMqDomainEventSource<TestOrderPlaced> ignored = RabbitMqDomainEventSource.builder(wrapping(sourceConnection), feed, queue)
                     .declareTopology(false)
                     .pollInterval(Duration.ofMillis(100))
                     .build()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            AtomicReference<Set<String>> recordedWhenTheRecoveryStarted = new AtomicReference<>();
            CountDownLatch recovered = new CountDownLatch(1);
            recovering.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    recordedWhenTheRecoveryStarted.compareAndSet(null, Set.copyOf(recovering.getRecordedConsumers().keySet()));
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recovered.countDown();
                }
            });
            publish("before");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));
            assertThat(recovering.getRecordedConsumers()).as("consumers recorded before the recovery").hasSize(1);
            String oldTag = recovering.getRecordedConsumers().keySet().iterator().next();

            // When
            forceCloseAllConnectionsOrFail();
            assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
            List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
            for (String id : ids) {
                publish(id);
            }

            // Then
            assertThat(recordedWhenTheRecoveryStarted.get()).as("consumers recorded when the recovery started").doesNotContain(oldTag);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                assertThat(consumerCount()).as("consumers").isOne();
            });
            assertThat(recovering.getRecordedConsumers()).as("consumers recorded after the recovery").hasSize(1).doesNotContainKey(oldTag);
        }
    }

    private static Connection wrapping(Connection connection) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (proxy, method, args) -> {
            Object result = invoke(connection, method, args);
            if (result instanceof Channel channel) {
                return wrapping(channel);
            }
            if (result instanceof Optional<?> optional) {
                return optional.map(value -> value instanceof Channel channel ? wrapping(channel) : value);
            }
            return result;
        });
    }

    private static Channel wrapping(Channel channel) {
        return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class},
                (proxy, method, args) -> invoke(channel, method, args));
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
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

    private void publish(String orderId) throws Exception {
        CloudEvent cloudEvent = new TestOrderPlacedConverter().toCloudEvent(new TestOrderPlaced(orderId));
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.basicPublish(exchange, TYPE, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-wrapped-connection-recovery-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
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

    private record TestOrderPlaced(String orderId) {
    }

    private static final class TestOrderPlacedConverter implements CloudEventConverter<TestOrderPlaced> {

        @Override
        public CloudEvent toCloudEvent(TestOrderPlaced domainEvent) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(TYPE)
                    .withDataContentType("text/plain")
                    .withData(domainEvent.orderId().getBytes(StandardCharsets.UTF_8))
                    .build();
        }

        @Override
        public TestOrderPlaced toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new TestOrderPlaced(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends TestOrderPlaced> type) {
            return TYPE;
        }
    }
}
