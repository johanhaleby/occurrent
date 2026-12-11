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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A source built on a {@code Recoverable} wrapper of the client's own {@code AutorecoveringConnection} keeps consuming
 * from a quorum queue after a connection recovery.
 * <p>
 * A {@code basicConsume} that is still running when the connection recovers does not hold up the client's recovery.
 * With topology recovery off, the source registers a new consumer once the recovery has ended.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceRecoverableWrapperRecoveryTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final int MESSAGES = 20;
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final Duration STALLED_CONSUME = Duration.ofSeconds(8);
    private static final Duration RECOVERY_LIMIT = Duration.ofMillis(2500);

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
    void a_basicConsume_still_running_when_the_connection_recovers_does_not_hold_up_the_recovery_and_the_queue_drains() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory(true).newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            Stall stall = Stall.theFirstBasicConsume();
            Connection wrapper = wrapping(sourceConnection, stall);

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(wrapper, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                // Added after the source's own listener, so the time it measures includes what the source's listener spends
                RecoveryTimer timer = new RecoveryTimer();
                recovering.addRecoveryListener(timer);
                assertThat(stall.started().await(15, TimeUnit.SECONDS)).as("the source entered basicConsume").isTrue();

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(timer.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                assertThat(timer.duration()).as("time from the start of the recovery to its end").isLessThan(RECOVERY_LIMIT);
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
    void with_topology_recovery_off_the_source_registers_a_new_consumer_after_the_recovery_and_the_queue_drains() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        List<String> received = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));

        try (Connection sourceConnection = recoveringConnectionFactory(false).newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) sourceConnection;
            RecoveryTimer timer = new RecoveryTimer();
            recovering.addRecoveryListener(timer);

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(wrapping(sourceConnection, Stall.none()), model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                publish("before");
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(received).contains("before"));

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(timer.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();
                List<String> ids = IntStream.rangeClosed(1, MESSAGES).mapToObj(i -> "after-" + i).toList();
                for (String id : ids) {
                    publish(id);
                }

                // Then
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(received).containsAll(ids));
                await().during(Duration.ofSeconds(2)).atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
                    assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                    assertThat(unacknowledged()).as("unacknowledged messages").isZero();
                    assertThat(consumerCount()).as("consumers").isOne();
                });
            }
        }
    }

    private static final class RecoveryTimer implements RecoveryListener {
        private final AtomicLong startedAt = new AtomicLong();
        private final AtomicLong endedAt = new AtomicLong();
        private final CountDownLatch recovered = new CountDownLatch(1);

        @Override
        public void handleRecoveryStarted(Recoverable recoverable) {
            startedAt.compareAndSet(0, System.nanoTime());
        }

        @Override
        public void handleRecovery(Recoverable recoverable) {
            endedAt.compareAndSet(0, System.nanoTime());
            recovered.countDown();
        }

        Duration duration() {
            return Duration.ofNanos(endedAt.get() - startedAt.get());
        }
    }

    // When armed, the first basicConsume signals that it has started, then waits until well after the connection has recovered
    private record Stall(AtomicBoolean armed, CountDownLatch started) {
        static Stall theFirstBasicConsume() {
            return new Stall(new AtomicBoolean(true), new CountDownLatch(1));
        }

        static Stall none() {
            return new Stall(new AtomicBoolean(false), new CountDownLatch(1));
        }
    }

    private static Connection wrapping(Connection connection, Stall stall) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class, Recoverable.class}, (proxy, method, args) -> {
            Object result = invoke(connection, method, args);
            if (result instanceof Channel channel) {
                return wrapping(channel, stall);
            }
            if (result instanceof Optional<?> optional) {
                return optional.map(value -> value instanceof Channel channel ? wrapping(channel, stall) : value);
            }
            return result;
        });
    }

    private static Channel wrapping(Channel channel, Stall stall) {
        return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class}, (proxy, method, args) -> {
            if (method.getName().equals("basicConsume") && stall.armed().compareAndSet(true, false)) {
                stall.started().countDown();
                Thread.sleep(STALLED_CONSUME.toMillis());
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
                "rabbitmqctl", "close_all_connections", "forced-by-recoverable-wrapper-recovery-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private static ConnectionFactory recoveringConnectionFactory(boolean topologyRecovery) throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(topologyRecovery);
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
