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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Two sources share one {@code AutorecoveringConnection}, each on a quorum queue of its own. When the connection drops
 * while one source's {@code basicConsume} never returns, the other source consumes again after the recovery. When it
 * drops while the {@code basicConsume} of each of two sources never returns, the recovery waits for both of them
 * together, not for each in turn.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
class RabbitMqCloudEventSourceSharedConnectionRecoveryTest {

    private static final String TYPE = "org.occurrent.test.OrderPlaced";
    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final int NETWORK_RECOVERY_INTERVAL_MILLIS = 1000;
    private static final int SHORT_NETWORK_RECOVERY_INTERVAL_MILLIS = 200;
    private static final Duration RESUME_BOUND = Duration.ofSeconds(25);
    // The wait for a basicConsume ends 5 seconds after the recovery started, and it is the same moment for every source
    private static final Duration OVERLAPPING_WAITS_AT_LEAST = Duration.ofMillis(4500);
    // Two waits of 5 seconds one after the other end at 10 seconds
    private static final Duration OVERLAPPING_WAITS_BELOW = Duration.ofSeconds(8);

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String exchange;
    private String blockedQueue;
    private String resumingQueue;
    private String secondBlockedQueue;

    @BeforeEach
    void declareExchangeAndQuorumQueues() throws Exception {
        exchange = "test-exchange-" + UUID.randomUUID();
        blockedQueue = "test-queue-blocked-" + UUID.randomUUID();
        resumingQueue = "test-queue-resuming-" + UUID.randomUUID();
        secondBlockedQueue = "test-queue-second-blocked-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.exchangeDeclare(exchange, "topic", false, true, null);
            channel.queueDeclare(blockedQueue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueDeclare(resumingQueue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueDeclare(secondBlockedQueue, true, false, false, Map.of("x-queue-type", "quorum"));
            channel.queueBind(resumingQueue, exchange, TYPE);
        }
    }

    @Test
    void a_source_on_the_same_connection_resumes_while_another_sources_consume_is_blocked() throws Exception {
        // Given
        BlockedConsume blockedConsume = new BlockedConsume();
        BlockingQueue<String> received = new LinkedBlockingQueue<>();

        try (Connection connection = recoveringConnectionFactory().newConnection()) {
            CountDownLatch topologyRecoveryStarted = new CountDownLatch(1);
            AtomicReference<Boolean> blockedConsumeInFlightAtTopologyRecovery = new AtomicReference<>();
            // Added before either source's listener, so it runs before the blocked source's wait
            ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                }

                @Override
                public void handleTopologyRecoveryStarted(Recoverable recoverable) {
                    blockedConsumeInFlightAtTopologyRecovery.compareAndSet(null, blockedConsume.isInFlight());
                    topologyRecoveryStarted.countDown();
                }
            });

            try (RabbitMqCloudEventSource ignoredResuming = RabbitMqCloudEventSource.builder(connection, subscribedModel(received), resumingQueue)
                         .declareTopology(false)
                         .pollInterval(POLL_INTERVAL)
                         .build();
                 RabbitMqCloudEventSource ignoredBlocked = RabbitMqCloudEventSource.builder(wrapping(connection, blockedConsume), subscribedModel(new LinkedBlockingQueue<>()), blockedQueue)
                         .declareTopology(false)
                         .pollInterval(POLL_INTERVAL)
                         .build();
                 AutoCloseable ignoredRelease = blockedConsume::release) {
                publish("before");
                assertThat(received.poll(15, TimeUnit.SECONDS)).as("received before the drop").isEqualTo("before");
                assertThat(blockedConsume.awaitEntered(Duration.ofSeconds(15))).as("blocked source entered basicConsume").isTrue();

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(topologyRecoveryStarted.await(30, TimeUnit.SECONDS)).as("topology recovery started").isTrue();
                publish("after");

                // Then
                List<String> receivedAfterTheDrop = receiveUntil("after", received, RESUME_BOUND);
                assertAll(
                        () -> assertThat(blockedConsumeInFlightAtTopologyRecovery.get()).as("blocked consume in flight when the topology recovery started").isTrue(),
                        () -> assertThat(receivedAfterTheDrop).as("received by the other source within %s after the topology recovery started", RESUME_BOUND).contains("after"),
                        () -> assertThat(blockedConsume.isInFlight()).as("blocked consume still in flight").isTrue()
                );
            }
        }
    }

    @Test
    void the_waits_of_two_sources_with_a_blocked_consume_on_one_connection_overlap_so_the_recovery_takes_about_one_wait() throws Exception {
        // Given
        BlockedConsume firstBlockedConsume = new BlockedConsume();
        BlockedConsume secondBlockedConsume = new BlockedConsume();
        AtomicLong recoveryStartedAt = new AtomicLong();
        AtomicLong recoveryEndedAt = new AtomicLong();
        CountDownLatch recovered = new CountDownLatch(1);

        try (Connection connection = shortRecoveryDelayConnectionFactory().newConnection()) {
            // Added before either source's listener, so the start is noted before any of their waits
            ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    recoveryStartedAt.compareAndSet(0, System.nanoTime());
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recoveryEndedAt.set(System.nanoTime());
                    recovered.countDown();
                }
            });

            try (RabbitMqCloudEventSource ignoredFirst = RabbitMqCloudEventSource.builder(wrapping(connection, firstBlockedConsume), subscribedModel(new LinkedBlockingQueue<>()), blockedQueue)
                         .declareTopology(false)
                         .pollInterval(POLL_INTERVAL)
                         .build();
                 RabbitMqCloudEventSource ignoredSecond = RabbitMqCloudEventSource.builder(wrapping(connection, secondBlockedConsume), subscribedModel(new LinkedBlockingQueue<>()), secondBlockedQueue)
                         .declareTopology(false)
                         .pollInterval(POLL_INTERVAL)
                         .build();
                 AutoCloseable ignoredRelease = () -> {
                     firstBlockedConsume.release();
                     secondBlockedConsume.release();
                 }) {
                assertThat(firstBlockedConsume.awaitEntered(Duration.ofSeconds(15))).as("first source entered basicConsume").isTrue();
                assertThat(secondBlockedConsume.awaitEntered(Duration.ofSeconds(15))).as("second source entered basicConsume").isTrue();

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recovered.await(60, TimeUnit.SECONDS)).as("connection recovered").isTrue();

                // Then
                Duration recovery = Duration.ofNanos(recoveryEndedAt.get() - recoveryStartedAt.get());
                assertAll(
                        () -> assertThat(firstBlockedConsume.isInFlight()).as("first blocked consume still in flight").isTrue(),
                        () -> assertThat(secondBlockedConsume.isInFlight()).as("second blocked consume still in flight").isTrue(),
                        () -> assertThat(recovery).as("from the start of the recovery to its end, with a wait for each of two blocked consumes")
                                .isGreaterThanOrEqualTo(OVERLAPPING_WAITS_AT_LEAST)
                                .isLessThan(OVERLAPPING_WAITS_BELOW));
            }
        }
    }

    // A redelivery of an earlier event may come first
    private static List<String> receiveUntil(String id, BlockingQueue<String> received, Duration timeout) throws InterruptedException {
        List<String> ids = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!ids.contains(id)) {
            long remaining = deadline - System.nanoTime();
            String next = remaining > 0 ? received.poll(remaining, TimeUnit.NANOSECONDS) : null;
            if (next == null) {
                break;
            }
            ids.add(next);
        }
        return ids;
    }

    private static PushSubscriptionModel subscribedModel(BlockingQueue<String> received) {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), ce -> received.add(ce.getId()));
        return model;
    }

    // Holds the first basicConsume until released, then passes it on
    private static final class BlockedConsume {
        private final AtomicBoolean armed = new AtomicBoolean(true);
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicBoolean returned = new AtomicBoolean();

        boolean blocksThisCall() {
            return armed.compareAndSet(true, false);
        }

        void block() throws InterruptedException {
            entered.countDown();
            try {
                released.await();
            } finally {
                returned.set(true);
            }
        }

        boolean awaitEntered(Duration timeout) throws InterruptedException {
            return entered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        }

        boolean isInFlight() {
            return entered.getCount() == 0 && !returned.get();
        }

        void release() {
            released.countDown();
        }
    }

    // Recoverable, so the source follows the recovery through the real connection
    private static Connection wrapping(Connection connection, BlockedConsume blockedConsume) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class, Recoverable.class}, (proxy, method, args) -> {
            Object result = invoke(connection, method, args);
            if (result instanceof Channel channel) {
                return wrapping(channel, blockedConsume);
            }
            if (result instanceof Optional<?> optional) {
                return optional.map(value -> value instanceof Channel channel ? wrapping(channel, blockedConsume) : value);
            }
            return result;
        });
    }

    private static Channel wrapping(Channel channel, BlockedConsume blockedConsume) {
        return (Channel) Proxy.newProxyInstance(Channel.class.getClassLoader(), new Class<?>[]{Channel.class}, (proxy, method, args) -> {
            if (method.getName().equals("basicConsume") && blockedConsume.blocksThisCall()) {
                blockedConsume.block();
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
                "rabbitmqctl", "close_all_connections", "forced-by-shared-connection-recovery-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private static ConnectionFactory recoveringConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setTopologyRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(NETWORK_RECOVERY_INTERVAL_MILLIS);
        return connectionFactory;
    }

    private static ConnectionFactory shortRecoveryDelayConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = recoveringConnectionFactory();
        connectionFactory.setNetworkRecoveryInterval(SHORT_NETWORK_RECOVERY_INTERVAL_MILLIS);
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
