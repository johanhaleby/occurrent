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

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownSignalException;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTargetQueueTraffic;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A delivery to the consumer of a {@code basicConsume} that timed out before its {@code basic.consume-ok} arrived, on a
 * queue that already held a message, leaves the connection up for a sibling source on it. The source closes the
 * channel, which puts the message back, and registers its consumer on a new channel, which gets the message.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceLateConsumeOkWithQueuedDeliveryTest extends RabbitMqHeldHeadTestSupport {

    private RabbitMqTargetQueueTraffic traffic;

    @AfterEach
    void releaseReader() {
        if (traffic != null) {
            traffic.release();
        }
    }

    @Test
    void a_delivery_to_the_consumer_of_a_timed_out_consume_leaves_the_connection_up_for_a_sibling_and_reaches_the_source_on_a_new_channel() throws Exception {
        // Given
        String siblingQueue = declareQueue(QueueType.QUORUM);
        String targetQueue = declareUnboundQuorumQueue();
        publishTo(targetQueue, "queued");
        traffic = new RabbitMqTargetQueueTraffic(targetQueue);
        traffic.holdNextConsumeOk();
        BlockingQueue<String> siblingReceived = new LinkedBlockingQueue<>();
        BlockingQueue<String> targetReceived = new LinkedBlockingQueue<>();
        List<ShutdownSignalException> connectionShutdowns = new CopyOnWriteArrayList<>();

        try (Connection connection = traffic.connectionFactory(amqpUrl()).newConnection();
             Channel probe = connection.createChannel();
             AutoCloseable ignoredWatcher = traffic.releaseWhenTimeoutLogged(RabbitMqDomainEventSource.class, probe, siblingQueue);
             RabbitMqCloudEventSource ignoredSibling = RabbitMqCloudEventSource.builder(connection, recordingModel(siblingReceived), siblingQueue)
                     .declareTopology(false)
                     .pollInterval(POLL_INTERVAL)
                     .build()) {
            connection.addShutdownListener(connectionShutdowns::add);
            await().atMost(TIMEOUT).until(() -> consumers(siblingQueue) == 1);

            // When
            try (RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, readyFeed(targetReceived), targetQueue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .build()) {

                // Then
                String receivedBySource = targetReceived.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                publish("after");
                String receivedBySibling = siblingReceived.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                awaitQuietly(() -> ready(targetQueue) == 0 && consumers(targetQueue) == 1);
                assertAll(
                        () -> assertThat(traffic.heldConsumeOk()).as("consume-ok held past the RPC timeout").isTrue(),
                        () -> assertThat(connectionShutdowns).as("connection shutdowns").isEmpty(),
                        () -> assertThat(receivedBySibling).as("received by the sibling").isEqualTo("after"),
                        () -> assertThat(receivedBySource).as("received by the source").isEqualTo("queued"),
                        () -> assertThat(targetReceived).as("received by the source after the queued message").isEmpty(),
                        () -> assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.OPEN),
                        () -> assertThat(ready(targetQueue)).as("messages ready on the source's queue").isZero(),
                        () -> assertThat(consumers(targetQueue)).as("consumers on the source's queue").isOne()
                );
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> readyFeed(BlockingQueue<String> received) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            received.add(invocation.<CloudEvent>getArgument(0).getId());
            return RoutingOutcome.DELIVERED;
        });
        return feed;
    }
}
