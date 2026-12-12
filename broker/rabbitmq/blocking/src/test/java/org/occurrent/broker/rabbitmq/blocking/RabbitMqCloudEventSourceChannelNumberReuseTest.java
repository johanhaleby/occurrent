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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Recoverable;
import com.rabbitmq.client.RecoveryListener;
import com.rabbitmq.client.impl.recovery.AutorecoveringConnection;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumeChannel;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.testcontainers.containers.Container;
import org.testcontainers.containers.RabbitMQContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.withSettings;

/**
 * The client unregisters a channel by its number when it is closed, also when it was closed before. A source that
 * closed its retired channel a second time would unregister whichever channel took that number since, and a
 * connection recovery would then leave that channel closed. The connection here allows few channels, so every number
 * but the one the source frees is taken and the next channel the application opens gets that one.
 * <p>
 * Its own container, because {@code rabbitmqctl close_all_connections} closes every connection on the broker.
 */
@Testcontainers
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqCloudEventSourceChannelNumberReuseTest {

    private static final Duration POLL_INTERVAL = Duration.ofMillis(100);
    private static final int CHANNEL_MAX = 4;

    @org.testcontainers.junit.jupiter.Container
    private static final RabbitMQContainer rabbitMQContainer = new RabbitMQContainer("rabbitmq:" + rabbitMqVersion());

    private String queue;

    @BeforeEach
    void declareQueue() throws Exception {
        queue = "test-queue-" + UUID.randomUUID();
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDeclare(queue, false, false, false, null);
        }
    }

    @Test
    void the_channel_that_took_the_number_of_the_channel_the_source_closed_is_recovered_with_the_connection() throws Exception {
        // Given
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        model.subscribe("proj", cloudEvent -> {
        });
        try (Connection connection = recoveringConnectionFactory().newConnection()) {
            AutorecoveringConnection recovering = (AutorecoveringConnection) connection;
            RecoveryEnd recoveryEnd = new RecoveryEnd();
            recovering.addRecoveryListener(recoveryEnd);
            AtomicInteger openChannelCalls = new AtomicInteger();
            AtomicReference<Channel> sibling = new AtomicReference<>();
            AutorecoveringConnection sourceConnection = mock(AutorecoveringConnection.class, withSettings().defaultAnswer(delegatesTo(recovering)));
            // The reopen, right after the source closed its retired channel, finds the application took the freed number
            doAnswer(invocation -> {
                if (openChannelCalls.incrementAndGet() == 2) {
                    sibling.set(recovering.createChannel());
                    return Optional.empty();
                }
                return recovering.openChannel();
            }).when(sourceConnection).openChannel();

            try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(sourceConnection, model, queue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> assertThat(consumerCount()).as("consumers on the queue").isOne());
                int retiredNumber = consumeChannel(source).getChannelNumber();
                List<Channel> fillers = new ArrayList<>();
                for (Channel filler = recovering.createChannel(); filler != null; filler = recovering.createChannel()) {
                    fillers.add(filler);
                }
                assertThat(fillers).as("channels the application opened beside the source's").hasSize(CHANNEL_MAX - 1);
                // The broker cancels the source's consumer, which retires its channel
                deleteQueue();
                await().atMost(Duration.ofSeconds(15)).until(() -> openChannelCalls.get() >= 3);
                assertThat(sibling.get()).as("channel the application opened in the freed number").isNotNull()
                        .extracting(Channel::getChannelNumber).isEqualTo(retiredNumber);

                // When
                forceCloseAllConnectionsOrFail();
                assertThat(recoveryEnd.recovered.await(30, TimeUnit.SECONDS)).as("connection recovered").isTrue();

                // Then
                assertThat(sibling.get().isOpen()).as("the channel that took the number of the source's closed channel is open after the recovery").isTrue();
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

    private static Channel consumeChannel(RabbitMqCloudEventSource source) throws ReflectiveOperationException {
        Field channels = RabbitMqCloudEventSource.class.getDeclaredField("channels");
        channels.setAccessible(true);
        return ((RabbitMqConsumeChannel) channels.get(source)).channel();
    }

    private int consumerCount() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            return channel.queueDeclarePassive(queue).getConsumerCount();
        }
    }

    private void deleteQueue() throws Exception {
        try (Connection admin = plainConnectionFactory().newConnection(); Channel channel = admin.createChannel()) {
            channel.queueDelete(queue);
        }
    }

    private void forceCloseAllConnectionsOrFail() throws Exception {
        Container.ExecResult closeResult = rabbitMQContainer.execInContainer(
                "rabbitmqctl", "close_all_connections", "forced-by-channel-number-reuse-test");
        assertThat(closeResult.getExitCode())
                .as("rabbitmqctl close_all_connections, stdout: %s, stderr: %s", closeResult.getStdout(), closeResult.getStderr())
                .isZero();
    }

    private static ConnectionFactory recoveringConnectionFactory() throws Exception {
        ConnectionFactory connectionFactory = plainConnectionFactory();
        connectionFactory.setAutomaticRecoveryEnabled(true);
        connectionFactory.setNetworkRecoveryInterval(500);
        connectionFactory.setRequestedChannelMax(CHANNEL_MAX);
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
