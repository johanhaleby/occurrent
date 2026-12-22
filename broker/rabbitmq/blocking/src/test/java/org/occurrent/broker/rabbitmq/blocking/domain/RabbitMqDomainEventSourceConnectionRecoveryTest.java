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

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;
import org.occurrent.broker.rabbitmq.blocking.RecordingRabbitMqSourceListener;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.broker.rabbitmq.blocking.ThreadSafeListAppender;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A {@link RabbitMqDomainEventSource} keeps consuming after its connection has recovered automatically. The
 * RabbitMQ client re-issues {@code basic.consume} while it recovers topology, before it notifies any recovery
 * listener, so a source that decided a delivery's fate from what a recovery listener had told it would leave the
 * first delivery after a recovery unacknowledged and, at the default prefetch of one, never receive anything
 * again. This is the domain-feed twin of
 * {@code RabbitMqCloudEventSourceConnectionRecoveryTest}, which the cloud-event source has for the same reason. It
 * runs against a real broker, because what makes the fix correct is the client's own handling of a delivery tag
 * from the channel that died, which no stub can stand in for. See <a
 * href="https://github.com/johanhaleby/occurrent/issues/922">occurrent#922</a>.
 * <p>
 * Its own container and its own connection, rather than the one {@code RabbitMqTestSupport} shares, because
 * {@code rabbitmqctl close_all_connections} closes every connection on the broker and would take other tests'
 * connections down with it. Fails outright, rather than skipping quietly, when that command reports a non-zero
 * exit code.
 */
@Testcontainers
class RabbitMqDomainEventSourceConnectionRecoveryTest {

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private Connection connection;
    private Channel adminChannel;
    private String exchange;

    @BeforeEach
    void openConnectionAndScratchExchange() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(500);
        connection = connectionFactory.newConnection();
        adminChannel = connection.createChannel();
        exchange = "test-exchange-" + UUID.randomUUID();
        adminChannel.exchangeDeclare(exchange, "topic", false, true, null);
    }

    @AfterEach
    void closeConnection() throws Exception {
        connection.close();
    }

    @Test
    void a_delivery_arriving_before_the_connections_recovery_listeners_run_is_still_consumed() throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, null);
        adminChannel.queueBind(queue, exchange, TestOrderPlaced.class.getName());

        // The two halves of a handshake between the recovered consumer and the connection's recovery listeners,
        // so neither side depends on how fast the other one got there. The order-2 delivery announces itself, the
        // listeners run only then, and the delivery finishes only once they have. A source that invalidated a
        // delivery tag from a recovery listener would therefore always decide order-2's fate after the
        // invalidation, and drop it.
        CountDownLatch order2Started = new CountDownLatch(1);
        CountDownLatch recoveryComplete = new CountDownLatch(1);
        List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            handled.add(event);
            if (event.orderId().equals("order-2")) {
                order2Started.countDown();
                awaitLatch(recoveryComplete);
            }
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        // Registered before the source is built, and recovery listeners run in registration order, so this one
        // holds every later listener back until order-2 is being handled.
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                awaitLatch(order2Started);
                recoveryComplete.countDown();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });

        try (RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection, feed, queue)
                .declareTopology(false)
                .pollInterval(Duration.ofSeconds(2))
                .build()) {
            publish("order-1");
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(handled).contains(new TestOrderPlaced("order-1")));

            forceCloseAllConnectionsOrFail();
            await().atMost(Duration.ofSeconds(20)).until(() -> connection.isOpen());

            // Published after the connection is back, so both land on the recovered consumer. The handshake above
            // is what orders them against the recovery listeners, not this call's own timing.
            publish("order-2");
            publish("order-3");

            // order-3 is what this test is really after. At the default prefetch of one, an order-2 left
            // unacknowledged means order-3 is never delivered at all.
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(handled).contains(new TestOrderPlaced("order-3")));
        }
    }

    /**
     * A projection that finishes after the connection has dropped but before its recovery has started is acknowledged
     * on a closed channel, which throws. The connection gets a recovery interval of five seconds so the projection can
     * finish inside that gap. The test then waits for the source to log what it did with the failed acknowledgement,
     * and checks that the recovery had not started by then, so the acknowledgement really did go to the closed
     * channel.
     */
    @Test
    void a_projection_finishing_before_recovery_starts_does_not_stop_the_source_from_consuming_after_recovery() throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, null);
        adminChannel.queueBind(queue, exchange, TestOrderPlaced.class.getName());

        ConnectionFactory slowRecoveryFactory = new ConnectionFactory();
        slowRecoveryFactory.setUri(rabbitMQContainer.getAmqpUrl());
        slowRecoveryFactory.setAutomaticRecoveryEnabled(true);
        slowRecoveryFactory.setNetworkRecoveryInterval(5000);
        try (Connection slowRecoveryConnection = slowRecoveryFactory.newConnection()) {
            CountDownLatch recoveryStarted = new CountDownLatch(1);
            CountDownLatch recoveryComplete = new CountDownLatch(1);
            ((Recoverable) slowRecoveryConnection).addRecoveryListener(new RecoveryListener() {
                @Override
                public void handleRecoveryStarted(Recoverable recoverable) {
                    recoveryStarted.countDown();
                }

                @Override
                public void handleRecovery(Recoverable recoverable) {
                    recoveryComplete.countDown();
                }
            });

            CountDownLatch order1Started = new CountDownLatch(1);
            CountDownLatch releaseOrder1 = new CountDownLatch(1);
            List<TestOrderPlaced> handled = new CopyOnWriteArrayList<>();
            DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
            feed.register("proj", event -> {
                handled.add(event);
                if (handled.size() == 1) {
                    order1Started.countDown();
                    awaitLatch(releaseOrder1);
                }
            }, Filter.type(TestOrderPlaced.class.getName()));
            feed.goLive("proj");

            ch.qos.logback.classic.Logger sourceLogger = (ch.qos.logback.classic.Logger) LoggerFactory.getLogger(RabbitMqDomainEventSource.class);
            ListAppender<ILoggingEvent> sourceLog = new ThreadSafeListAppender();
            sourceLog.start();
            sourceLogger.addAppender(sourceLog);

            try (RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(slowRecoveryConnection, feed, queue)
                    .declareTopology(false)
                    .pollInterval(Duration.ofMillis(200))
                    .build()) {
                publish("order-1");
                assertThat(order1Started.await(15, TimeUnit.SECONDS)).isTrue();

                forceCloseAllConnectionsOrFail();
                await().atMost(Duration.ofSeconds(5)).until(() -> !slowRecoveryConnection.isOpen());
                releaseOrder1.countDown();
                // Waits for the source's own decision about the failed acknowledgement, rather than for a fixed
                // moment, so this test is in the window it exists for whichever decision the source makes. The
                // acknowledgement it logs is the one that went to the closed channel, since the assertion below
                // shows the recovery had not started, and therefore no replacement channel existed yet.
                await().atMost(Duration.ofSeconds(4)).until(() -> sourceLog.list.stream().anyMatch(event ->
                        event.getFormattedMessage().contains("dropped before delivery tag")
                                || event.getFormattedMessage().contains("failed outside this source's delivery failure policy")));
                assertThat(recoveryStarted.getCount())
                        .as("the projection must have finished and its acknowledgement been tried before the recovery started")
                        .isOne();

                assertThat(recoveryComplete.await(30, TimeUnit.SECONDS)).isTrue();
                publish("order-2");

                await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(handled).contains(new TestOrderPlaced("order-2")));
            } finally {
                releaseOrder1.countDown();
                sourceLogger.detachAppender(sourceLog);
            }
        }
    }

    /**
     * The client drops the acknowledgement of a delivery tag issued before a recovery, so the blocked projection's
     * acknowledgement never reaches the broker and the message comes back. Only the redelivery's acknowledgement is
     * sent, so the listener is told {@code delivered} once.
     */
    @Test
    void a_projection_that_succeeds_after_a_recovery_tells_the_listener_delivered_once_for_the_redelivery_since_the_client_dropped_the_first_acknowledgement() throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, null);
        adminChannel.queueBind(queue, exchange, TestOrderPlaced.class.getName());
        CountDownLatch recovered = new CountDownLatch(1);
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                recovered.countDown();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });

        RecordingRabbitMqSourceListener listener = new RecordingRabbitMqSourceListener();
        CountDownLatch firstAttemptEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstAttempt = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean recoveredWhenFirstAttemptReturned = new AtomicBoolean();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            if (attempts.incrementAndGet() == 1) {
                firstAttemptEntered.countDown();
                blockUntilReleased(releaseFirstAttempt);
                recoveredWhenFirstAttemptReturned.set(recovered.getCount() == 0);
            }
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        try (RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection, feed, queue)
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(200))
                .listener(listener)
                .build()) {
            publish("order-1");
            assertThat(firstAttemptEntered.await(15, TimeUnit.SECONDS)).isTrue();

            forceCloseAllConnectionsOrFail();
            assertThat(recovered.await(30, TimeUnit.SECONDS)).as("the connection must have recovered").isTrue();
            // The recovered consumer has taken the requeued copy once the queue has nothing ready on it.
            await().atMost(Duration.ofSeconds(10)).ignoreExceptions()
                    .untilAsserted(() -> assertThat(adminChannel.queueDeclarePassive(queue).getMessageCount()).isZero());
            releaseFirstAttempt.countDown();

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.callbacks()).contains("delivered"));
            // The feed does not hand the redelivery of an event it has already applied to the projection again, so
            // the redelivery is acknowledged without a second attempt. Its acknowledgement is the one sent.
            Thread.sleep(2000);

            assertThat(recoveredWhenFirstAttemptReturned).as("the blocked call returned only after the recovery").isTrue();
            assertThat(listener.callbacks().stream().filter("delivered"::equals).count())
                    .as("delivered callbacks, one acknowledgement having been dropped by the client")
                    .isEqualTo(1L);
        } finally {
            releaseFirstAttempt.countDown();
        }
        // Closing the source puts an unacknowledged delivery back on the queue, so an empty queue shows the
        // redelivery's acknowledgement was sent, rather than the count above having been the dropped first one's.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(adminChannel.queueDeclarePassive(queue).getMessageCount()).isZero());
        assertThat(listener.callbacks().stream().filter("delivered"::equals).count()).isEqualTo(1L);
    }

    /**
     * Same as above for a projection that fails: the park is confirmed but the acknowledgement of the original is
     * dropped by the client, so the broker redelivers it and only that second park is acknowledged.
     */
    @Test
    void a_projection_that_fails_after_a_recovery_tells_the_listener_parked_once_for_the_redelivery_since_the_client_dropped_the_first_acknowledgement() throws Exception {
        String queue = "test-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, false, false, false, null);
        adminChannel.queueBind(queue, exchange, TestOrderPlaced.class.getName());
        String parkingQueue = "test-parking-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(parkingQueue, false, false, false, null);
        adminChannel.queueBind(parkingQueue, exchange, "parked");
        CountDownLatch recovered = new CountDownLatch(1);
        ((Recoverable) connection).addRecoveryListener(new RecoveryListener() {
            @Override
            public void handleRecovery(Recoverable recoverable) {
                recovered.countDown();
            }

            @Override
            public void handleRecoveryStarted(Recoverable recoverable) {
            }
        });

        RecordingRabbitMqSourceListener listener = new RecordingRabbitMqSourceListener();
        CountDownLatch firstAttemptEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstAttempt = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        AtomicBoolean recoveredWhenFirstAttemptReturned = new AtomicBoolean();
        DomainEventFeed<TestOrderPlaced> feed = new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
        feed.register("proj", event -> {
            if (attempts.incrementAndGet() == 1) {
                firstAttemptEntered.countDown();
                blockUntilReleased(releaseFirstAttempt);
                recoveredWhenFirstAttemptReturned.set(recovered.getCount() == 0);
            }
            throw new IllegalStateException("projection failed");
        }, Filter.type(TestOrderPlaced.class.getName()));
        feed.goLive("proj");

        try (RabbitMqDomainEventSource<TestOrderPlaced> source = RabbitMqDomainEventSource.builder(connection, feed, queue)
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(200))
                .onDeliveryFailure(DeliveryFailurePolicy.PARK)
                .parkingDestination(RabbitMqDestination.of(exchange, "parked"))
                .listener(listener)
                .build()) {
            publish("order-1");
            assertThat(firstAttemptEntered.await(15, TimeUnit.SECONDS)).isTrue();

            forceCloseAllConnectionsOrFail();
            assertThat(recovered.await(30, TimeUnit.SECONDS)).as("the connection must have recovered").isTrue();
            // The recovered consumer has taken the requeued copy once the queue has nothing ready on it.
            await().atMost(Duration.ofSeconds(10)).ignoreExceptions()
                    .untilAsserted(() -> assertThat(adminChannel.queueDeclarePassive(queue).getMessageCount()).isZero());
            releaseFirstAttempt.countDown();

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(attempts).hasValue(2));
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.callbacks()).contains("parked"));
            Thread.sleep(1000);

            assertThat(recoveredWhenFirstAttemptReturned).as("the blocked call returned only after the recovery").isTrue();
            assertThat(listener.callbacks().stream().filter("parked"::equals).count())
                    .as("parked callbacks, one acknowledgement having been dropped by the client")
                    .isEqualTo(1L);
        } finally {
            releaseFirstAttempt.countDown();
        }
        // Closing the source puts an unacknowledged delivery back on the queue, so an empty queue shows the
        // redelivery's acknowledgement was sent. One parked copy shows the first attempt, already stale when its handler
        // failed, parked nothing, and only the redelivery was parked.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(adminChannel.queueDeclarePassive(queue).getMessageCount()).isZero());
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(adminChannel.queueDeclarePassive(parkingQueue).getMessageCount()).isEqualTo(1));
        assertThat(listener.callbacks().stream().filter("parked"::equals).count()).isEqualTo(1L);
    }

    private static void blockUntilReleased(CountDownLatch latch) {
        try {
            latch.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-connection-recovery-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections must succeed for this test to force the recovery it exists "
                        + "to exercise; stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private void publish(String orderId) throws Exception {
        CloudEvent cloudEvent = new TestOrderPlacedConverter().toCloudEvent(new TestOrderPlaced(orderId));
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        adminChannel.basicPublish(exchange, TestOrderPlaced.class.getName(), properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(30, TimeUnit.SECONDS)).as("latch reached within the timeout").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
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
