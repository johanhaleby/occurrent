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
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqHandPolledConnection;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqConsumerRecovery;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqRecoveryLockHolder;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Each channel the source consumes on is a generation of its own. A broker cancel, a late delivery to a default
 * consumer and a {@code close()} each act on the generation they concern, never on the one after it. The source is
 * built on the mocked connection of {@link RabbitMqHandPolledConnection}, and its poll runs only when the test calls
 * it. {@link RabbitMqRecoveryLockHolder} puts a callback or a close at the one point of a poll a race needs.
 */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RabbitMqDomainEventSourceChannelGenerationTest {

    private static final int PREFETCH_COUNT = 3;

    private final RabbitMqHandPolledConnection broker = new RabbitMqHandPolledConnection();
    private RabbitMqDomainEventSource<Object> source;

    RabbitMqDomainEventSourceChannelGenerationTest() throws IOException {
    }

    @SuppressWarnings("unchecked")
    @BeforeEach
    void startConsuming() {
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenReturn(RoutingOutcome.DELIVERED);
        source = RabbitMqDomainEventSource.builder(broker.connection(), feed, "queue")
                .declareTopology(false)
                .prefetchCount(PREFETCH_COUNT)
                // A close() racing a poll gives up waiting for the poll's lock quickly
                .closeTimeout(Duration.ofMillis(50))
                .pollScheduler(broker.pollScheduler())
                .build();
        broker.poll();
    }

    @AfterEach
    void closeSource() {
        source.close();
    }

    @Test
    void a_broker_cancel_after_the_poll_found_the_channel_trusted_registers_no_second_consumer_on_it() throws Exception {
        // Given
        RabbitMqRecoveryLockHolder brokerCancel = new RabbitMqRecoveryLockHolder(consumerRecovery(), () -> broker.brokerCancels(0));
        // The poll asks isOpen() right before it reads whether the channel is retired
        broker.beforeIsOpenAnswers(0, brokerCancel::takeLock);

        // When
        broker.poll();

        // Then
        brokerCancel.join();
        assertAll(
                () -> verify(broker.channel(0)).basicConsume(anyString(), anyBoolean(), any(Consumer.class)),
                () -> assertThat(broker.consumerTagsOn(0)).as("consumers on the channel the broker cancel retired").isEmpty()
        );
    }

    @Test
    void a_late_delivery_to_the_default_consumer_of_a_closed_channel_leaves_the_new_channel_open() throws Exception {
        // Given
        ArgumentCaptor<Consumer> firstDefaultConsumer = ArgumentCaptor.forClass(Consumer.class);
        verify(broker.channel(0)).setDefaultConsumer(firstDefaultConsumer.capture());
        broker.brokerCancels(0);
        broker.poll();
        broker.poll();
        assertThat(broker.consumerTagsOn(1)).as("consumers on the new channel").hasSize(1);

        // When
        firstDefaultConsumer.getValue().handleDelivery("consumer-tag-unknown", new Envelope(7, false, "exchange", "routingKey"),
                RabbitMqCloudEventMapper.toBasicProperties(event("id-1"), Map.of()), RabbitMqCloudEventMapper.toBody(event("id-1")));
        broker.poll();

        // Then
        assertAll(
                () -> verify(broker.channel(1), never()).close(),
                () -> assertThat(broker.channelsOpened()).as("channels opened").isEqualTo(2),
                () -> assertThat(broker.consumerTagsOn(1)).as("consumers on the new channel").hasSize(1)
        );
    }

    @Test
    void a_close_while_the_poll_sets_up_the_new_channel_has_that_channel_closed() throws Exception {
        // Given
        RabbitMqRecoveryLockHolder close = new RabbitMqRecoveryLockHolder(consumerRecovery(), source::close);
        AutorecoveringChannel newChannel = broker.channel(1);
        doAnswer(invocation -> {
            close.takeLock();
            return null;
        }).when(newChannel).basicQos(PREFETCH_COUNT);
        broker.brokerCancels(0);

        // When
        broker.poll();

        // Then
        close.join();
        assertAll(
                () -> assertThat(broker.channelsOpened()).as("channels opened").isEqualTo(2),
                () -> verify(broker.channel(1)).close()
        );
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:test"))
                .withType("com.acme.OrderPlaced")
                .build();
    }

    private RabbitMqConsumerRecovery consumerRecovery() throws ReflectiveOperationException {
        Field consumerRecovery = RabbitMqDomainEventSource.class.getDeclaredField("consumerRecovery");
        consumerRecovery.setAccessible(true);
        return (RabbitMqConsumerRecovery) consumerRecovery.get(source);
    }
}
