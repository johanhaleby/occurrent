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
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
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

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * After the broker closes a source's channel with a channel error, it frees that channel number at once and the client
 * hands it to the next channel opened on the connection. Closing the failed channel afterwards must not take the
 * channel that now has the number out of the client's recovery registry, or that channel, and its consumer, is not
 * recovered after the next connection loss. This is the domain-feed twin of
 * {@code RabbitMqCloudEventSourceChannelNumberReuseTest}. See <a
 * href="https://github.com/johanhaleby/occurrent/issues/1668">occurrent#1668</a>.
 * <p>
 * Its own container and its own connection, rather than the one {@code RabbitMqTestSupport} shares, because
 * {@code rabbitmqctl close_all_connections} closes every connection on the broker. Each test fails outright when the
 * second channel did not get the number of the first, since a test that does not reproduce the reuse proves nothing.
 */
@Testcontainers
class RabbitMqDomainEventSourceChannelNumberReuseTest {

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private Connection connection;
    private Channel adminChannel;
    private String exchange;
    private final AtomicInteger recoveries = new AtomicInteger();
    private final AtomicLong recoveryDelayMillis = new AtomicLong(500);

    @BeforeEach
    void openConnectionAndScratchExchange() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setRecoveryDelayHandler(attempt -> recoveryDelayMillis.get());
        connection = connectionFactory.newConnection();
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                recoveries.incrementAndGet();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });
        adminChannel = connection.createChannel();
        exchange = "test-exchange-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(exchange, "topic", false, true, null);
    }

    @AfterEach
    void closeConnection() throws Exception {
        connection.close();
    }

    @Test
    void a_channel_that_took_the_number_of_a_consume_channel_the_broker_closed_is_recovered_after_the_source_stops_on_its_next_poll() throws Exception {
        assertThatAChannelThatTookTheNumberIsRecoveredAfter(source -> {
            Method reconcileConsumption = RabbitMqDomainEventSource.class.getDeclaredMethod("reconcileConsumption");
            reconcileConsumption.setAccessible(true);
            reconcileConsumption.invoke(source);
        });
    }

    @Test
    void a_channel_that_took_the_number_of_a_consume_channel_the_broker_closed_is_recovered_after_the_source_is_closed() throws Exception {
        assertThatAChannelThatTookTheNumberIsRecoveredAfter(RabbitMqDomainEventSource::close);
    }

    @Test
    void a_channel_that_took_the_number_of_a_consume_channel_the_broker_closed_is_recovered_when_the_source_is_closed_after_the_connection_dropped_and_before_it_recovered() throws Exception {
        recoveryDelayMillis.set(Duration.ofSeconds(8).toMillis());
        String sourceQueue = quorumQueue();
        String otherQueue = quorumQueue();
        adminChannel.queueBind(sourceQueue, exchange, TestOrderPlaced.class.getName());

        List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", handled::add, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection, feed, sourceQueue)
                .declareTopology(false)
                .pollInterval(Duration.ofMinutes(10))
                .build();
        try {
            publishToSource("order-1");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(handled).contains(new TestOrderPlaced("order-1")));

            Channel consumeChannel = consumeChannelOf(source);
            int consumeChannelNumber = consumeChannel.getChannelNumber();

            consumeChannel.basicAck(Long.MAX_VALUE, false);
            await().atMost(Duration.ofSeconds(15)).until(() -> !consumeChannel.isOpen());
            assertThat(connection.isOpen()).as("the connection is still open after the channel error").isTrue();

            Channel otherChannel = connection.createChannel();
            assertThat(otherChannel.getChannelNumber())
                    .as("the other channel must have reused the number of the consume channel the broker closed, or this test proves nothing")
                    .isEqualTo(consumeChannelNumber);
            List<String> receivedByOtherChannel = new CopyOnWriteArrayList<>();
            otherChannel.basicConsume(otherQueue, true,
                    (consumerTag, delivery) -> receivedByOtherChannel.add(new String(delivery.getBody(), StandardCharsets.UTF_8)),
                    consumerTag -> { });

            forceCloseAllConnectionsOrFail();
            await().atMost(Duration.ofSeconds(15)).until(() -> !connection.isOpen());

            source.close();

            assertThat(connection.isOpen())
                    .as("the connection is still down when the source is closed, or this test proves nothing")
                    .isFalse();
            assertThat(recoveries.get())
                    .as("the connection has not recovered when the source is closed, or this test proves nothing")
                    .isZero();

            await().atMost(Duration.ofSeconds(40)).until(() -> recoveries.get() == 1 && connection.isOpen());

            adminChannel.basicPublish("", otherQueue, null, "after-recovery".getBytes(StandardCharsets.UTF_8));
            await().atMost(Duration.ofSeconds(20))
                    .alias("the consumer of the channel that took the number of the closed consume channel receives a message published after the connection recovered")
                    .untilAsserted(() -> assertThat(receivedByOtherChannel).containsExactly("after-recovery"));
        } finally {
            source.close();
        }
    }

    private void assertThatAChannelThatTookTheNumberIsRecoveredAfter(SourceStop sourceStop) throws Exception {
        String sourceQueue = quorumQueue();
        String otherQueue = quorumQueue();
        adminChannel.queueBind(sourceQueue, exchange, TestOrderPlaced.class.getName());

        List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", handled::add, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        // A poll interval that no poll in this test waits for, so the source stops only when the test says so, after
        // the other channel has the number.
        RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection, feed, sourceQueue)
                .declareTopology(false)
                .pollInterval(Duration.ofMinutes(10))
                .build();
        try {
            publishToSource("order-1");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(handled).contains(new TestOrderPlaced("order-1")));

            Channel consumeChannel = consumeChannelOf(source);
            int consumeChannelNumber = consumeChannel.getChannelNumber();

            // An acknowledgement of a delivery tag that does not exist is a channel error, 406 PRECONDITION_FAILED
            consumeChannel.basicAck(Long.MAX_VALUE, false);
            await().atMost(Duration.ofSeconds(15)).until(() -> !consumeChannel.isOpen());
            assertThat(connection.isOpen()).as("the connection is still open after the channel error").isTrue();

            Channel otherChannel = connection.createChannel();
            assertThat(otherChannel.getChannelNumber())
                    .as("the other channel must have reused the number of the consume channel the broker closed, or this test proves nothing")
                    .isEqualTo(consumeChannelNumber);
            List<String> receivedByOtherChannel = new CopyOnWriteArrayList<>();
            otherChannel.basicConsume(otherQueue, true,
                    (consumerTag, delivery) -> receivedByOtherChannel.add(new String(delivery.getBody(), StandardCharsets.UTF_8)),
                    consumerTag -> { });

            sourceStop.stop(source);

            forceCloseAllConnectionsOrFail();
            await().atMost(Duration.ofSeconds(30)).until(() -> recoveries.get() == 1 && connection.isOpen());

            adminChannel.basicPublish("", otherQueue, null, "after-recovery".getBytes(StandardCharsets.UTF_8));
            await().atMost(Duration.ofSeconds(20))
                    .alias("the consumer of the channel that took the number of the closed consume channel receives a message published after the connection recovered")
                    .untilAsserted(() -> assertThat(receivedByOtherChannel).containsExactly("after-recovery"));
        } finally {
            source.close();
        }
    }

    private String quorumQueue() throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
        return queue;
    }

    private static Channel consumeChannelOf(RabbitMqDomainEventSource<?> source) throws ReflectiveOperationException {
        Field consumeChannel = RabbitMqDomainEventSource.class.getDeclaredField("consumeChannel");
        consumeChannel.setAccessible(true);
        return (Channel) consumeChannel.get(source);
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-channel-number-reuse-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections must succeed for this test to force the recovery it exists "
                        + "to exercise; stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private void publishToSource(String orderId) throws Exception {
        CloudEvent cloudEvent = new TestOrderPlacedConverter().toCloudEvent(new TestOrderPlaced(orderId));
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        adminChannel.basicPublish(exchange, TestOrderPlaced.class.getName(), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }

    @FunctionalInterface
    private interface SourceStop {
        void stop(RabbitMqDomainEventSource<TestOrderPlaced> source) throws Exception;
    }

    private record TestOrderPlaced(String orderId) {
    }

    private static final class TestOrderPlacedConverter implements CloudEventConverter<TestOrderPlaced> {

        @Override
        public CloudEvent toCloudEvent(TestOrderPlaced domainEvent) {
            return CloudEventBuilder.v1()
                    .withId(UUID.randomUUID().toString())
                    .withSource(URI.create("urn:test"))
                    .withType(TestOrderPlaced.class.getName())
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
            return TestOrderPlaced.class.getName();
        }
    }
}
