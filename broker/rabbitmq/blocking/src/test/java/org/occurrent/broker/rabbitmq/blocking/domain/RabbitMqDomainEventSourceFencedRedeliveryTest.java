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
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.Test;
import io.cloudevents.CloudEvent;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHeldHeadTestSupport;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A delivery the source handles after the broker cancelled its consumer is not acknowledged on that channel. The
 * source closes the channel once the delivery is handled, RabbitMQ puts the delivery back, and the consumer on the new
 * channel handles it once more, while the delivery acknowledged before the cancel is not handled again.
 * <p>
 * The test calls the cancel on the client's consumer itself, while the broker keeps the consumer. RabbitMQ 4.1
 * itself sends a cancel only when the queue is deleted, which deletes the delivery it would put back.
 */
class RabbitMqDomainEventSourceFencedRedeliveryTest extends RabbitMqHeldHeadTestSupport {

    @Test
    void a_delivery_handled_after_a_broker_cancel_is_delivered_again_on_the_new_channel_and_handled_once_more() throws Exception {
        // Given
        String queue = declareQueue(QueueType.QUORUM);
        publish("m1");
        publish("m2");
        publish("m3");
        CountDownLatch m2Entered = new CountDownLatch(1);
        CountDownLatch m2MayFinish = new CountDownLatch(1);
        AtomicBoolean firstM2 = new AtomicBoolean(true);
        List<String> handled = new CopyOnWriteArrayList<>();
        @SuppressWarnings("unchecked")
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            String id = invocation.<CloudEvent>getArgument(0).getId();
            if (id.equals("m2") && firstM2.compareAndSet(true, false)) {
                m2Entered.countDown();
                awaitQuietly(m2MayFinish);
            }
            handled.add(id);
            return RoutingOutcome.DELIVERED;
        });
        AtomicReference<TagCapturing> firstConsumer = new AtomicReference<>();
        RabbitMqInstrumentedConnection instrumented = RabbitMqInstrumentedConnection.around(connection())
                .onChannelOpened(channel -> channel.wrappingConsumers(consumer -> {
                    TagCapturing capturing = new TagCapturing(consumer);
                    firstConsumer.compareAndSet(null, capturing);
                    return capturing;
                }));

        try (RabbitMqDomainEventSource<String> ignored = RabbitMqDomainEventSource.builder(instrumented.connection(), feed, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(1)
                .build()) {
            assertThat(m2Entered.await(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).as("m2 handling entered").isTrue();

            // When
            firstConsumer.get().handleCancel(firstConsumer.get().tag.get());
            m2MayFinish.countDown();

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(handled).as("messages handled").containsExactly("m1", "m2", "m2", "m3"));
            await().atMost(TIMEOUT).until(() -> instrumented.channel(1).acknowledgedTags().size() == 2);
            sleepPolls(10);
            assertAll(
                    () -> assertThat(handled).as("messages handled").containsExactly("m1", "m2", "m2", "m3"),
                    () -> assertThat(instrumented.channel(0).acknowledgedTags()).as("tags acknowledged on the cancelled consumer's channel").containsExactly(1L),
                    () -> assertThat(instrumented.channel(0).delegate().isOpen()).as("cancelled consumer's channel open").isFalse(),
                    () -> assertThat(instrumented.channel(1).acknowledgedTags()).as("tags acknowledged on the new channel").containsExactly(1L, 2L),
                    () -> assertThat(ready(queue)).as("messages ready").isZero(),
                    () -> assertThat(consumers(queue)).as("consumers at the broker").isOne()
            );
        } finally {
            m2MayFinish.countDown();
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static final class TagCapturing implements Consumer {

        private final Consumer delegate;
        private final AtomicReference<String> tag = new AtomicReference<>();

        private TagCapturing(Consumer delegate) {
            this.delegate = delegate;
        }

        @Override
        public void handleConsumeOk(String consumerTag) {
            tag.set(consumerTag);
            delegate.handleConsumeOk(consumerTag);
        }

        @Override
        public void handleCancelOk(String consumerTag) {
            delegate.handleCancelOk(consumerTag);
        }

        @Override
        public void handleCancel(String consumerTag) throws IOException {
            delegate.handleCancel(consumerTag);
        }

        @Override
        public void handleShutdownSignal(String consumerTag, ShutdownSignalException sig) {
            delegate.handleShutdownSignal(consumerTag, sig);
        }

        @Override
        public void handleRecoverOk(String consumerTag) {
            delegate.handleRecoverOk(consumerTag);
        }

        @Override
        public void handleDelivery(String consumerTag, Envelope envelope, BasicProperties properties, byte[] body) throws IOException {
            delegate.handleDelivery(consumerTag, envelope, properties, body);
        }
    }
}
