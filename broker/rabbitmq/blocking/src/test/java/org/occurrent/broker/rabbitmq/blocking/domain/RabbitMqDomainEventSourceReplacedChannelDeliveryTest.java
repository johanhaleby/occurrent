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

import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import com.rabbitmq.client.impl.recovery.RecoveryAwareChannelN;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.ParkingFailureActionWithMockedPublisher;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInboundMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceListener;
import org.occurrent.broker.rabbitmq.blocking.RecordingRabbitMqSourceListener;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryFailureAction;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqDeliveryWorker;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqHeldWindow;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqSourceListenerCalls;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * What {@link RabbitMqDomainEventSource} tells its {@link RabbitMqSourceListener} for a delivery whose channel has
 * already been replaced by a connection recovery. The client's {@code AutorecoveringChannel} then delegates to the
 * open replacement, so the source cannot tell the delivery's channel from the replacement by generation, and the
 * client drops the acknowledgement of every tag at or below the replacement's active delivery tag offset. Driven
 * through the consumer callback against a mocked channel, since a real broker cannot be made to run the callback of
 * an old delivery after the replacement opened.
 */
class RabbitMqDomainEventSourceReplacedChannelDeliveryTest {

    private static final Logger log = LoggerFactory.getLogger(RabbitMqDomainEventSourceReplacedChannelDeliveryTest.class);
    private static final Duration FIVE_SECONDS = Duration.ofSeconds(5);
    private static final String QUEUE = "queue";
    private static final long REPLACEMENT_TAG_OFFSET = 5L;

    @SuppressWarnings("unchecked")
    private final DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
    private final RecordingRabbitMqSourceListener listener = new RecordingRabbitMqSourceListener();
    private final AtomicInteger parkingPublishes = new AtomicInteger();
    private final AutorecoveringChannel channel = mock(AutorecoveringChannel.class);
    private RabbitMqDomainEventSource<Object> source;

    @AfterEach
    void closeSource() {
        if (source != null) {
            source.close();
        }
    }

    @Test
    void a_succeeding_delivery_at_or_below_the_replacement_channels_tag_offset_is_not_reported_delivered_since_the_client_dropped_its_acknowledgement() throws Exception {
        source = sourceOnReplacedChannel(DeliveryFailurePolicy.REDELIVER, false);

        deliver(REPLACEMENT_TAG_OFFSET - 2);

        verify(channel, timeout(FIVE_SECONDS.toMillis())).basicAck(REPLACEMENT_TAG_OFFSET - 2, false);
        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());
        assertThat(listener.calls()).isEmpty();
    }

    @Test
    void a_succeeding_delivery_above_the_replacement_channels_tag_offset_is_reported_delivered() throws Exception {
        source = sourceOnReplacedChannel(DeliveryFailurePolicy.REDELIVER, false);

        deliver(REPLACEMENT_TAG_OFFSET + 1);

        await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(listener.callbacks()).containsExactly("delivered"));
    }

    @Test
    void a_failing_delivery_at_or_below_the_replacement_channels_tag_offset_is_neither_published_to_parking_nor_acknowledged_nor_reported_parked() throws Exception {
        source = sourceOnReplacedChannel(DeliveryFailurePolicy.PARK, true);

        deliver(REPLACEMENT_TAG_OFFSET - 2);

        await().atMost(FIVE_SECONDS).until(() -> worker().isIdle());
        assertThat(parkingPublishes).as("parking copies published").hasValue(0);
        verify(channel, never()).basicAck(eq(REPLACEMENT_TAG_OFFSET - 2), anyBoolean());
        assertThat(listener.callbacks()).doesNotContain("parked");
    }

    @Test
    void a_parked_delivery_above_the_replacement_channels_tag_offset_is_reported_parked() throws Exception {
        source = sourceOnReplacedChannel(DeliveryFailurePolicy.PARK, true);

        deliver(REPLACEMENT_TAG_OFFSET + 1);

        await().atMost(FIVE_SECONDS).untilAsserted(() -> assertThat(listener.callbacks()).contains("parked"));
    }

    private RabbitMqDomainEventSource<Object> sourceOnReplacedChannel(DeliveryFailurePolicy policy, boolean projectionThrows) {
        RecoveryAwareChannelN replacement = mock(RecoveryAwareChannelN.class);
        when(replacement.isOpen()).thenReturn(true);
        when(replacement.getActiveDeliveryTagOffset()).thenReturn(REPLACEMENT_TAG_OFFSET);
        when(channel.isOpen()).thenReturn(true);
        when(channel.getDelegate()).thenReturn(replacement);

        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            if (projectionThrows) {
                throw new IllegalStateException("projection failed");
            }
            return RoutingOutcome.DELIVERED;
        });
        RabbitMqSourceListenerCalls calls = new RabbitMqSourceListenerCalls(listener, QUEUE, log);
        RabbitMqDeliveryFailureAction failureAction = policy == DeliveryFailurePolicy.PARK
                ? ParkingFailureActionWithMockedPublisher.over(channel, calls, parkingPublishes)
                : new RabbitMqDeliveryFailureAction(channel, policy, null, null, log, calls);
        return new RabbitMqDomainEventSource<>(feed, channel, QUEUE, 5, Duration.ofMinutes(1), failureAction, Duration.ofSeconds(1),
                RabbitMqInboundMapper.cloudEventHeaders(), calls);
    }

    // What the client's consumer callback hands the source
    private void deliver(long deliveryTag) throws Exception {
        Field heldWindow = RabbitMqDomainEventSource.class.getDeclaredField("heldWindow");
        heldWindow.setAccessible(true);
        Consumer consumer = ((RabbitMqHeldWindow) heldWindow.get(source)).consumer(tag -> {
        });
        Delivery delivery = delivery(deliveryTag);
        consumer.handleDelivery("consumer-tag-1", delivery.getEnvelope(), delivery.getProperties(), delivery.getBody());
    }

    private RabbitMqDeliveryWorker worker() throws ReflectiveOperationException {
        Field worker = RabbitMqDomainEventSource.class.getDeclaredField("worker");
        worker.setAccessible(true);
        return (RabbitMqDeliveryWorker) worker.get(source);
    }

    private static Delivery delivery(long deliveryTag) {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("id-" + deliveryTag)
                .withSource(URI.create("urn:test"))
                .withType("t")
                .build();
        return new Delivery(new Envelope(deliveryTag, false, "exchange", "routingKey"),
                RabbitMqCloudEventMapper.toBasicProperties(cloudEvent, Map.of()), RabbitMqCloudEventMapper.toBody(cloudEvent));
    }
}
