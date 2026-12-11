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

import com.rabbitmq.client.AMQP;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A source built on a {@code Connection} that wraps the client's own {@code AutorecoveringConnection}, and hands out
 * wrapped channels, consumes from a quorum queue after a recovery with topology recovery on, although the client's
 * topology recovery takes longer than the source's poll interval.
 * <p>
 * When the wrapper is not {@code Recoverable}, the source can't tell when a recovery ends. It leaves its consumer for the
 * client to recover, and registers no second one. When the wrapper is {@code Recoverable}, the source follows the
 * recovery, and registers its consumer only once the recovery has ended.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqDomainEventSourceWrappedConnectionRecoveryTest {

    private static final String TYPE = TestOrderPlaced.class.getName();
    private static final int MESSAGES = 20;
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final Duration TOPOLOGY_RECOVERY_DELAY = POLL_INTERVAL.multipliedBy(6);
    private static final int CONNECTION_FORCED = 320;
    private static final int NOT_ALLOWED = 530;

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
    void a_consumer_the_source_leaves_to_the_client_is_recovered_by_one_recovery_that_closes_no_connection_with_530_and_the_queue_drains() throws Exception {
        // Given
        List<String> received = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> received.add(event.orderId()), Filter.type(TYPE));
        feed.goLive("proj");

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            List<Integer> connectionCloseCodes = new CopyOnWriteArrayList<>();
            recovering.addShutdownListener(cause -> {
                if (cause.getReason() instanceof AMQP.Connection.Close close) {
                    connectionCloseCodes.add(close.getReplyCode());
                }
            });
            AtomicInteger recoveries = new AtomicInteger();
            AtomicReference<Set<String>> recordedWhenTheRecoveryStarted = new AtomicReference<>();
            CountDownLatch recovered = new CountDownLatch(1);
            recovering.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    recordedWhenTheRecoveryStarted.compareAndSet(null, Set.copyOf(recovering.getRecordedConsumers().keySet()));
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recoveries.incrementAndGet();
                    recovered.countDown();
                }
            });
            recovering.addRecoveryListener(slowTopologyRecovery());

            try (RabbitMqDomainEventSource<TestOrderPlaced> ignored = RabbitMqDomainEventSource.builder(wrapping(sourceConnection, false, new CopyOnWriteArrayList<>()), feed, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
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
                assertThat(recordedWhenTheRecoveryStarted.get()).as("consumers recorded when the recovery started").contains(oldTag);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                    assertThat(consumerCount()).as("consumers").isOne();
                    assertThat(recoveries).as("recoveries").hasValue(1);
                    assertThat(connectionCloseCodes).as("reply codes of the connection closes").contains(CONNECTION_FORCED).doesNotContain(NOT_ALLOWED);
                });
                assertThat(recovering.getRecordedConsumers()).as("consumers recorded after the recovery").hasSize(1);
            }
        }
    }

    @Test
    void a_source_that_follows_the_recovery_registers_no_consumer_until_the_recovery_has_ended_and_the_queue_drains() throws Exception {
        // Given
        List<String> received = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> received.add(event.orderId()), Filter.type(TYPE));
        feed.goLive("proj");

        try (Connection sourceConnection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            AtomicLong recoveryEndedAt = new AtomicLong(System.nanoTime());
            CountDownLatch recovered = new CountDownLatch(1);
            // Before the source's own listener, so the source can't register a consumer after the recovery ended and before this noted it
            recovering.addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recoveryEndedAt.set(System.nanoTime());
                    recovered.countDown();
                }
            });
            List<Long> consumeCalls = new CopyOnWriteArrayList<>();

            try (RabbitMqDomainEventSource<TestOrderPlaced> ignored = RabbitMqDomainEventSource.builder(wrapping(sourceConnection, true, consumeCalls), feed, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                AtomicLong recoveryStartedAt = new AtomicLong(System.nanoTime());
                // After the source's own listener, so the source has stopped registering consumers when this notes the start
                recovering.addRecoveryListener(new RecoveryListener() {
                    @Override
                    public void handleRecoveryStarted(Recoverable recoverable) {
                        recoveryStartedAt.set(System.nanoTime());
                    }

                    @Override
                    public void handleRecovery(Recoverable recoverable) {
                    }
                });
                recovering.addRecoveryListener(slowTopologyRecovery());
                publish("before");
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumeCalls.stream().filter(at -> at - recoveryEndedAt.get() > 0))
                        .as("consumers the source registered after the recovery").isNotEmpty());
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                List<Long> duringTheRecovery = consumeCalls.stream()
                        .filter(at -> at - recoveryStartedAt.get() >= 0 && at - recoveryEndedAt.get() <= 0)
                        .toList();
                assertThat(duringTheRecovery).as("basicConsume calls between the start and the end of the recovery").isEmpty();
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                    assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                    assertThat(consumerCount()).as("consumers").isOne();
                });
            }
        }
    }

    // The client's topology recovery starts after its channels are open again, so the source's poll runs during it
    private static RecoveryListener slowTopologyRecovery() {
        return new RecoveryListener() {
            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }

            @Override
            public void handleRecovery(Recoverable recoverable) {
            }

            @Override
            public void handleTopologyRecoveryStarted(Recoverable recoverable) {
                try {
                    Thread.sleep(TOPOLOGY_RECOVERY_DELAY.toMillis());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
    }

    // The connection is Recoverable only when asked to, so the source can follow the recovery through it
    private static Connection wrapping(Connection connection, boolean recoverable, List<Long> consumeCalls) {
        Class<?>[] interfaces = recoverable ? new Class<?>[]{Connection.class, Recoverable.class} : new Class<?>[]{Connection.class};
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), interfaces, (proxy, method, args) -> {
            Object result = invoke(connection, method, args);
            if (result instanceof Channel channel) {
                return wrapping(channel, consumeCalls);
            }
            if (result instanceof Optional<?> optional) {
                return optional.map(value -> value instanceof Channel channel ? wrapping(channel, consumeCalls) : value);
            }
            return result;
        });
    }

    private static Channel wrapping(Channel channel, List<Long> consumeCalls) {
        return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class}, (proxy, method, args) -> {
            if (method.getName().equals("basicConsume")) {
                consumeCalls.add(System.nanoTime());
            }
            return invoke(channel, method, args);
        });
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
