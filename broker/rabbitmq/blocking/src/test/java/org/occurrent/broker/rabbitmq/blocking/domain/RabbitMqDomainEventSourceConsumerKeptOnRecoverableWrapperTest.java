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
import com.rabbitmq.client.Recoverable;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.broker.rabbitmq.blocking.RecordingRecoveringChannel;
import org.occurrent.broker.rabbitmq.blocking.RecordingRecoveringChannel.Registration;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.occurrent.broker.rabbitmq.blocking.RecordingRecoveringChannel.waitUntil;

/**
 * On a {@code Recoverable} wrapper of the client's connection the source keeps its consumer across a channel shutdown
 * and lets the client recover it. The client then registers that consumer again on the recovered channel, which is not
 * a reason for the source to stop, and the source registers no other consumer.
 */
class RabbitMqDomainEventSourceConsumerKeptOnRecoverableWrapperTest {

    @Test
    void a_consumer_the_client_registers_again_on_a_recoverable_wrapper_keeps_the_source_consuming_and_registers_no_other_consumer() throws Exception {
        // Given
        RecordingRecoveringChannel channel = RecordingRecoveringChannel.wrappedPassingEverythingOn();
        Connection connection = mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
        when(connection.openChannel()).thenReturn(Optional.of(channel.wrapper()));
        List<String> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<String> feed = feed(cloudEvent -> handled.add(cloudEvent.getId()));

        try (RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .prefetchCount(1)
                .pollInterval(Duration.ofMillis(100))
                .build()) {
            assertThat(waitUntil(() -> channel.registrations().size() == 1)).as("the source registered its consumer").isTrue();
            Registration registration = channel.registrations().get(0);

            // When
            channel.shutDown();
            channel.recover();
            channel.signalConsumersOfTheClosedChannel();
            long deliveryTag = channel.deliver(registration, "after-the-recovery");

            // Then
            assertThat(waitUntil(() -> channel.acknowledged().contains(deliveryTag))).as("the delivery after the recovery was acknowledged").isTrue();
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                assertThat(source.status()).as("status of the source").isNotEqualTo(RabbitMqSourceStatus.STOPPED);
                assertThat(channel.registrations()).as("consumers registered by the source").hasSize(1);
            });
            assertThat(handled).contains("after-the-recovery");
            assertThat(channel.events()).as("calls on the channel").doesNotContain("close").noneMatch(event -> event.startsWith("cancel:"));
        }
    }

    @SuppressWarnings("unchecked")
    private static DomainEventFeed<String> feed(Consumer<CloudEvent> projection) {
        DomainEventFeed<String> feed = mock(DomainEventFeed.class);
        when(feed.hasProjection()).thenReturn(true);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            projection.accept(invocation.getArgument(0));
            return RoutingOutcome.DELIVERED;
        });
        return feed;
    }
}
