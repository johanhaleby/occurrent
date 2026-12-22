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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.GetResponse;
import com.rabbitmq.client.NoOpMetricsCollector;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

class RabbitMqParkingPublishTest extends RabbitMqTestSupport {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    @Test
    @Timeout(30)
    void a_metrics_callback_that_throws_after_the_park_send_stops_the_source_without_parking_again_or_acknowledging() throws Exception {
        String sourceQueue = "test-source-" + UUID.randomUUID();
        adminChannel.queueDeclare(sourceQueue, false, false, false, null);
        adminChannel.queueBind(sourceQueue, exchange, "original");
        String parkingQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.queueBind(parkingQueue, exchange, "parked");

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", event -> {
            throw new IllegalStateException("handler failed");
        });
        var metrics = new ParkingMetrics();
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        factory.setMetricsCollector(metrics);
        Logger log = (Logger) LoggerFactory.getLogger(RabbitMqCloudEventSource.class);
        ListAppender<ILoggingEvent> logged = new ThreadSafeListAppender();
        logged.start();
        log.addAppender(logged);

        RabbitMqSourceStatus status;
        try (Connection sourceConnection = factory.newConnection();
             RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, sourceQueue)
                     .declareTopology(false)
                     .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                     .parkingDestination(RabbitMqDestination.of(exchange, "parked"))
                     .pollInterval(Duration.ofMillis(50))
                     .localRetryWindow(Duration.ofMinutes(1))
                     .build()) {
            var original = CloudEventBuilder.v1().withId("original").withSource(URI.create("urn:test"))
                    .withType("test").build();
            BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(original, Map.of());
            adminChannel.basicPublish(exchange, "original", properties, RabbitMqCloudEventMapper.toBody(original));

            await().atMost(TIMEOUT).until(() -> source.status() == RabbitMqSourceStatus.STOPPED || metrics.parks.get() >= 2);
            status = source.status();
        } finally {
            log.detachAppender(logged);
        }

        GetResponse original = await().atMost(TIMEOUT).until(() -> adminChannel.basicGet(sourceQueue, true), response -> response != null);
        int parkedCopies = await().atMost(TIMEOUT).until(() -> adminChannel.queueDeclarePassive(parkingQueue).getMessageCount(),
                count -> count > 0);
        GetResponse parked = adminChannel.basicGet(parkingQueue, true);

        assertAll(
                () -> assertThat(status).isEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> assertThat(metrics.parks).hasValue(1),
                () -> assertThat(parkedCopies).isEqualTo(1),
                () -> assertThat(parked.getProps().getHeaders().get("cloudEvents_id")).hasToString("original"),
                () -> assertThat(metrics.acks).hasValue(0),
                () -> assertThat(original.getEnvelope().isRedeliver()).isTrue(),
                () -> assertThat(original.getProps().getHeaders().get("cloudEvents_id")).hasToString("original"),
                () -> assertThat(logged.list).extracting(ILoggingEvent::getFormattedMessage)
                        .anyMatch(message -> message.contains("may or may not be parked"))
                        .noneMatch(message -> message.contains("no copy was parked")));
    }

    @Test
    @Timeout(30)
    void a_parking_channel_that_cannot_be_replaced_is_retried_until_the_original_is_parked_once_and_acknowledged() throws Exception {
        String sourceQueue = "test-source-" + UUID.randomUUID();
        adminChannel.queueDeclare(sourceQueue, false, false, false, null);
        adminChannel.queueBind(sourceQueue, exchange, "original");
        String parkingQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.queueBind(parkingQueue, exchange, "parked");

        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("sub", event -> {
            throw new IllegalStateException("handler failed");
        });
        ConnectionFactory factory = new ConnectionFactory();
        factory.setUri(amqpUrl());
        // A source refuses a Connection wrapper whose channels can recover
        factory.setAutomaticRecoveryEnabled(false);

        RabbitMqSourceStatus status;
        var noChannelNumberLeft = new AtomicBoolean();
        var refusedReplacements = new AtomicInteger();
        RabbitMqInstrumentedConnection instrumented;
        try (Connection sourceConnection = factory.newConnection()) {
            instrumented = RabbitMqInstrumentedConnection.around(sourceConnection);
            Connection opening = instrumented.connection();
            Connection wrapped = mock(Connection.class, delegatesTo(opening));
            doAnswer(call -> {
                if (noChannelNumberLeft.compareAndSet(true, false)) {
                    refusedReplacements.incrementAndGet();
                    return Optional.empty();
                }
                return opening.openChannel();
            }).when(wrapped).openChannel();

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(wrapped, model, sourceQueue)
                    .declareTopology(false)
                    .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                    .parkingDestination(RabbitMqDestination.of(exchange, "parked"))
                    .pollInterval(Duration.ofMillis(50))
                    .build()) {
                assertThat(instrumented.channels()).hasSize(2);
                assertThat(instrumented.channel(1).calls("confirmSelect")).isEqualTo(1);
                instrumented.channel(1).channel().close();
                noChannelNumberLeft.set(true);

                var original = CloudEventBuilder.v1().withId("original").withSource(URI.create("urn:test"))
                        .withType("test").build();
                adminChannel.basicPublish(exchange, "original", RabbitMqCloudEventMapper.toBasicProperties(original, Map.of()),
                        RabbitMqCloudEventMapper.toBody(original));

                await().atMost(TIMEOUT).until(() -> source.status() == RabbitMqSourceStatus.STOPPED
                        || !instrumented.channel(0).acknowledgedTags().isEmpty());
                status = source.status();
            }
        }

        long parkPublishes = instrumented.channels().stream().mapToLong(channel -> channel.calls("basicPublish")).sum();
        int parkedCopies = adminChannel.queueDeclarePassive(parkingQueue).getMessageCount();
        int originalsLeft = adminChannel.queueDeclarePassive(sourceQueue).getMessageCount();

        assertAll(
                () -> assertThat(refusedReplacements).as("failed replacements of the parking channel").hasValue(1),
                () -> assertThat(status).as("source status").isNotEqualTo(RabbitMqSourceStatus.STOPPED),
                () -> assertThat(parkPublishes).as("basicPublish calls").isEqualTo(1),
                () -> assertThat(parkedCopies).as("parked copies").isEqualTo(1),
                () -> assertThat(instrumented.channel(0).acknowledgedTags()).as("acknowledged originals").hasSize(1),
                () -> assertThat(originalsLeft).as("originals left on the source queue").isZero());
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidProperties")
    void a_parking_copy_that_cannot_encode_returns_failed_and_sends_nothing(String name, BasicProperties properties) throws Exception {
        assertParkFailsWithoutSending(properties);
    }

    @Test
    void a_parking_copy_with_headers_larger_than_the_negotiated_frame_limit_returns_failed_and_sends_nothing() throws Exception {
        var properties = new BasicProperties.Builder()
                .headers(Map.of("large", new byte[connection().getFrameMax()]))
                .build();
        assertParkFailsWithoutSending(properties);
    }

    private void assertParkFailsWithoutSending(BasicProperties properties) throws Exception {
        String parkingQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.queueBind(parkingQueue, exchange, "parked");
        byte[] body = "original".getBytes(StandardCharsets.UTF_8);
        String sourceQueue = adminChannel.queueDeclare().getQueue();
        adminChannel.basicPublish("", sourceQueue, new BasicProperties(), body);
        Channel consumeChannel = connection().createChannel();
        GetResponse original = await().atMost(TIMEOUT).until(() -> consumeChannel.basicGet(sourceQueue, false), response -> response != null);
        long tag = original.getEnvelope().getDeliveryTag();

        try (RabbitMqDeliveryFailureAction action = RabbitMqDeliveryFailureAction.create(connection(), consumeChannel,
                DeliveryFailurePolicy.PARK, RabbitMqDestination.of(exchange, "parked"), LoggerFactory.getLogger(getClass()))) {
            assertThat(action.apply(tag, properties, body, () -> true)).isEqualTo(RabbitMqHeldWindow.Outcome.FAILED);
        }
        consumeChannel.close();

        assertThat(adminChannel.basicGet(parkingQueue, true)).isNull();
        assertThat(adminChannel.basicGet(sourceQueue, true).getEnvelope().isRedeliver()).isTrue();
    }

    private static Stream<Arguments> invalidProperties() {
        Map<String, Object> nullHeaderName = new HashMap<>();
        nullHeaderName.put(null, "value");
        String longShortString = "é".repeat(128);
        return Stream.of(
                arguments("unsupported header value", new BasicProperties.Builder().headers(Map.of("id", UUID.randomUUID())).build()),
                arguments("null header name", new BasicProperties.Builder().headers(nullHeaderName).build()),
                arguments("non-string nested header name", new BasicProperties.Builder().headers(Map.of("nested", Map.of(1, "value"))).build()),
                arguments("long header name", new BasicProperties.Builder().headers(Map.of(longShortString, "value")).build()),
                arguments("long content type", new BasicProperties.Builder().contentType(longShortString).build()),
                arguments("long content encoding", new BasicProperties.Builder().contentEncoding(longShortString).build()),
                arguments("long correlation ID", new BasicProperties.Builder().correlationId(longShortString).build()),
                arguments("long reply-to", new BasicProperties.Builder().replyTo(longShortString).build()),
                arguments("long expiration", new BasicProperties.Builder().expiration(longShortString).build()),
                arguments("long message ID", new BasicProperties.Builder().messageId(longShortString).build()),
                arguments("long type", new BasicProperties.Builder().type(longShortString).build()),
                arguments("long user ID", new BasicProperties.Builder().userId(longShortString).build()),
                arguments("long app ID", new BasicProperties.Builder().appId(longShortString).build()),
                arguments("long cluster ID", new BasicProperties.Builder().clusterId(longShortString).build()));
    }

    private static final class ParkingMetrics extends NoOpMetricsCollector {
        private final AtomicInteger parks = new AtomicInteger();
        private final AtomicInteger acks = new AtomicInteger();

        @Override
        public void basicPublish(Channel channel) {
            parks.incrementAndGet();
            throw new IllegalStateException("metrics failed after sending the parking copy");
        }

        @Override
        public void basicAck(Channel channel, long deliveryTag, boolean multiple) {
            acks.incrementAndGet();
        }
    }
}
