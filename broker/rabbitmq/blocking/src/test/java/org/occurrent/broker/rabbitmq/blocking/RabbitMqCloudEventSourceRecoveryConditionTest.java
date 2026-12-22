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
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/**
 * How the source responds to the client's recovery decision, on a quorum queue and with {@code rabbitmqctl close_all_connections} forcing the close.
 * <p>
 * Its own container and its own connections, rather than the one {@code RabbitMqTestSupport} shares, because
 * {@code close_all_connections} closes every connection on the broker. Fails outright, rather than skipping quietly,
 * when that command reports a non-zero exit code.
 */
@Testcontainers
class RabbitMqCloudEventSourceRecoveryConditionTest {

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private static final Predicate<ShutdownSignalException> REJECTS_EVERY_CLOSE = close -> false;
    private static final Predicate<ShutdownSignalException> ACCEPTS_EVERY_CLOSE = close -> true;

    private Connection adminConnection;
    private Channel adminChannel;
    private Connection sourceConnection;
    private String queue;

    @BeforeEach
    void declareQuorumQueue() throws Exception {
        // Opened apart from the source's connection, which a test closes from the broker side
        adminConnection = newConnectionFactory().newConnection();
        adminChannel = adminConnection.createChannel();
        queue = "test-quorum-queue-" + UUID.randomUUID();
        adminChannel.queueDeclare(queue, true, false, false, Map.of("x-queue-type", "quorum"));
    }

    @AfterEach
    void closeConnections() throws Exception {
        if (sourceConnection != null && sourceConnection.isOpen()) {
            sourceConnection.close();
        }
        if (adminConnection != null && adminConnection.isOpen()) {
            adminConnection.close();
        }
    }

    @Test
    void a_source_given_a_recovery_condition_that_rejects_the_close_stops_for_good_when_the_broker_closes_its_connection() throws Exception {
        ConnectionFactory connectionFactory = newConnectionFactory();
        connectionFactory.setConnectionRecoveryTriggeringCondition(REJECTS_EVERY_CLOSE);
        sourceConnection = connectionFactory.newConnection();
        List<String> handled = new CopyOnWriteArrayList<>();

        try (RabbitMqCloudEventSource source = sourceOn(sourceConnection, handled).build()) {
            publish("id-1");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly("id-1"));

            forceCloseAllConnectionsOrFail();
            await().atMost(Duration.ofSeconds(10)).until(() -> !sourceConnection.isOpen());

            awaitStatus(source, RabbitMqSourceStatus.STOPPED);
            assertThat(source.status())
                    .as("a source whose condition rejects the close stops, since the client never recovers that connection")
                    .isEqualTo(RabbitMqSourceStatus.STOPPED);
            assertThat(sourceConnection.isOpen()).as("the client did not recover the connection").isFalse();
        }
    }

    @Test
    void a_source_given_a_recovery_condition_that_accepts_every_close_stops_for_good_when_the_application_closes_its_connection() throws Exception {
        sourceConnection = acceptingEveryCloseConnection();

        try (RabbitMqCloudEventSource source = sourceOn(sourceConnection, new CopyOnWriteArrayList<>()).build()) {
            sourceConnection.close();

            awaitStatus(source, RabbitMqSourceStatus.STOPPED);
            assertThat(source.status())
                    .as("a close the application started is never recovered, whatever the condition says")
                    .isEqualTo(RabbitMqSourceStatus.STOPPED);
        }
    }

    @Test
    void a_source_given_a_recovery_condition_that_accepts_every_close_stops_for_good_when_the_application_aborts_its_connection() throws Exception {
        sourceConnection = acceptingEveryCloseConnection();

        try (RabbitMqCloudEventSource source = sourceOn(sourceConnection, new CopyOnWriteArrayList<>()).build()) {
            sourceConnection.abort();

            awaitStatus(source, RabbitMqSourceStatus.STOPPED);
            assertThat(source.status())
                    .as("an abort the application started is never recovered, whatever the condition says")
                    .isEqualTo(RabbitMqSourceStatus.STOPPED);
        }
    }

    @Test
    void a_source_given_no_recovery_condition_stays_up_and_consumes_again_after_the_connection_recovers() throws Exception {
        sourceConnection = newConnectionFactory().newConnection();
        List<String> handled = new CopyOnWriteArrayList<>();

        try (RabbitMqCloudEventSource source = sourceOn(sourceConnection, handled).build()) {
            publish("id-1");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly("id-1"));

            forceCloseAllConnectionsOrFail();
            // The client's own recovery has reopened the connection once it reports it open again after the close
            await().atMost(Duration.ofSeconds(30)).until(() -> sourceConnection.isOpen());
            publishOnceTheAdminConnectionHasRecovered("id-2");

            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(handled).containsExactly("id-1", "id-2"));
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    /**
     * An exception handler of the client is handed the connection underneath the {@code AutorecoveringConnection} and
     * closes that one. The close carries the initiated-by-application mark, yet the client recovers from it when its
     * condition accepts, so the source has to stay up and wait for the recovery.
     */
    @Test
    void a_source_given_a_recovery_condition_that_accepts_every_close_keeps_consuming_after_the_connection_underneath_is_closed_and_the_client_recovers() throws Exception {
        sourceConnection = acceptingEveryCloseConnection();
        List<String> handled = new CopyOnWriteArrayList<>();

        try (RabbitMqCloudEventSource source = sourceOn(sourceConnection, handled).build()) {
            publish("id-1");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly("id-1"));

            closeTheConnectionUnderneath(sourceConnection);
            // The client's own recovery has reopened the connection once it reports it open again after the close
            await().atMost(Duration.ofSeconds(30)).until(() -> sourceConnection.isOpen());
            publishOnceTheAdminConnectionHasRecovered("id-2");

            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(handled)
                    .as("a source whose condition accepts a close the client recovers from consumes again after the recovery")
                    .containsExactly("id-1", "id-2"));
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        }
    }

    @Test
    void a_wrapped_connection_resumes_delivery_when_its_condition_grants_one_recovery_and_stops_after_outer_close() throws Exception {
        AtomicInteger decisions = new AtomicInteger();
        ConnectionFactory factory = newConnectionFactory();
        factory.setConnectionRecoveryTriggeringCondition(close -> decisions.incrementAndGet() == 1);
        sourceConnection = factory.newConnection();
        // Both decorators hide Recoverable and forward the client's shutdown notifications.
        Connection wrapped = mock(Connection.class, delegatesTo(sourceConnection));
        doAnswer(call -> sourceConnection.openChannel().map(channel -> mock(Channel.class, delegatesTo(channel))))
                .when(wrapped).openChannel();
        List<String> handled = new CopyOnWriteArrayList<>();

        try (RabbitMqCloudEventSource source = sourceOn(wrapped, handled).build()) {
            publish("id-1");
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(handled).containsExactly("id-1"));

            closeTheConnectionUnderneath(sourceConnection);
            publish("id-2");

            try {
                await().atMost(Duration.ofSeconds(30)).until(() -> handled.size() >= 2);
            } catch (ConditionTimeoutException ignored) {
                // Assert both deliveries below if the source did not resume.
            }
            assertThat(handled)
                    .as("events handled after RabbitMQ accepted the delegate close")
                    .containsExactly("id-1", "id-2");
            assertThat(decisions).hasValue(1);
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN);

            wrapped.close();

            awaitStatus(source, RabbitMqSourceStatus.STOPPED);
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED);
            assertThat(sourceConnection.isOpen()).isFalse();
        }
    }

    private static void closeTheConnectionUnderneath(Connection autorecoveringConnection) throws Exception {
        ((AutorecoveringConnection) autorecoveringConnection).getDelegate().close();
    }

    private static Connection acceptingEveryCloseConnection() throws Exception {
        ConnectionFactory connectionFactory = newConnectionFactory();
        connectionFactory.setConnectionRecoveryTriggeringCondition(ACCEPTS_EVERY_CLOSE);
        return connectionFactory.newConnection();
    }

    private RabbitMqCloudEventSource.Builder sourceOn(Connection connection, List<String> handled) {
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("proj", cloudEvent -> handled.add(cloudEvent.getId()));
        return RabbitMqCloudEventSource.builder(connection, model, queue)
                .declareTopology(false)
                .pollInterval(Duration.ofMillis(100));
    }

    /**
     * Waits for the status without failing on the wait itself, so that a source that never stops fails on the caller's
     * assertion of what the status is, rather than on a timeout.
     */
    private static void awaitStatus(RabbitMqCloudEventSource source, RabbitMqSourceStatus expected) {
        try {
            await().atMost(Duration.ofSeconds(10)).until(() -> source.status() == expected);
        } catch (ConditionTimeoutException ignored) {
            // The caller asserts the status
        }
    }

    private static ConnectionFactory newConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = new ConnectionFactory();
        connectionFactory.setUri(rabbitMQContainer.getAmqpUrl());
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(500);
        return connectionFactory;
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-recovery-condition-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections must succeed for this test to force the close it exists "
                        + "to exercise; stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private void publishOnceTheAdminConnectionHasRecovered(String id) {
        await().atMost(Duration.ofSeconds(30)).until(() -> adminConnection.isOpen());
        await().atMost(Duration.ofSeconds(30)).ignoreExceptions().untilAsserted(() -> publish(id));
    }

    private void publish(String id) throws Exception {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("org.occurrent.test.OrderPlaced")
                .withExtension("streamid", "stream-1")
                .build();
        BasicProperties properties = RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of());
        // A channel of its own, since the admin channel is gone after the broker closed the admin connection
        try (Channel channel = adminConnection.createChannel()) {
            channel.basicPublish("", queue, properties, RabbitMqCloudEventMapper.toBody(cloudEvent));
        }
    }

    private static String rabbitMqVersion() {
        String version = System.getProperty("test.rabbitmq.version");
        return version == null || version.isBlank() ? "4.1" : version.trim();
    }
}
