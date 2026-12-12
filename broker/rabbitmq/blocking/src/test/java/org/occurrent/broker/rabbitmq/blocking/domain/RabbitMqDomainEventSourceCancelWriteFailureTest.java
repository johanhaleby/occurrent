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

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTargetQueueTraffic;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;

import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A {@code basic.cancel} whose write throws, from a {@code TrafficListener} on the connection, stops the source within
 * a few polls, {@code close()} still returns within its close timeout, and a sibling source on the same connection
 * keeps consuming.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceCancelWriteFailureTest extends RabbitMqHeldHeadTestSupport {

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);
    // The close timeout plus a channel close that may wait out the RPC timeout
    private static final Duration CLOSE_BOUND = Duration.ofSeconds(4);

    @Test
    void a_cancel_whose_write_throws_stops_the_source_without_wedging_its_poll_and_leaves_a_sibling_consuming() throws Exception {
        // Given
        String siblingQueue = declareQueue(QueueType.QUORUM);
        String targetQueue = declareUnboundQuorumQueue();
        RabbitMqTargetQueueTraffic traffic = new RabbitMqTargetQueueTraffic(targetQueue);
        traffic.failNextTargetCancel();
        BlockingQueue<String> siblingReceived = new LinkedBlockingQueue<>();
        AtomicBoolean ready = new AtomicBoolean(true);

        try (Connection connection = traffic.connectionFactory(amqpUrl()).newConnection();
             RabbitMqCloudEventSource ignoredSibling = RabbitMqCloudEventSource.builder(connection, recordingModel(siblingReceived), siblingQueue)
                     .declareTopology(false)
                     .pollInterval(POLL_INTERVAL)
                     .build()) {
            await().atMost(TIMEOUT).until(() -> consumers(siblingQueue) == 1);
            RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, feedReadyWhile(ready), targetQueue)
                    .declareTopology(false)
                    .pollInterval(POLL_INTERVAL)
                    .closeTimeout(CLOSE_TIMEOUT)
                    .build();
            try {
                await().atMost(TIMEOUT).until(() -> consumers(targetQueue) == 1 && traffic.targetConsumerTag() != null);

                // When
                ready.set(false);

                // Then
                awaitQuietly(() -> source.status() == RabbitMqSourceStatus.STOPPED);
                RabbitMqSourceStatus statusBeforeClose = source.status();
                publish("after");
                String receivedBySibling = siblingReceived.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                CompletableFuture<Void> closing = CompletableFuture.runAsync(source::close);
                assertAll(
                        () -> assertThat(traffic.failedTargetCancels()).as("cancel writes that threw").isEqualTo(1),
                        () -> assertThat(statusBeforeClose).isEqualTo(RabbitMqSourceStatus.STOPPED),
                        () -> assertThat(receivedBySibling).as("received by the sibling").isEqualTo("after"),
                        () -> assertThat(closing).as("close()").succeedsWithin(CLOSE_BOUND),
                        () -> assertThat(consumers(targetQueue)).as("consumers on the source's queue").isZero()
                );
            } finally {
                source.close();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> feedReadyWhile(AtomicBoolean ready) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenAnswer(invocation -> ready.get());
        return feed;
    }
}
