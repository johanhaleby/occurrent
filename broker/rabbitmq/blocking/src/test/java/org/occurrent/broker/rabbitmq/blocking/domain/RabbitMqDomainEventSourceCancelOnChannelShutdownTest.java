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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.occurrent.broker.rabbitmq.blocking.RecordingRecoveringChannel.waitUntil;

/**
 * Every consumer the source registers hears from one channel instance only. Its channel shutdown listener cancels the
 * consumer before a recovery starts, so a recovery that registers the consumers the channel still records leaves it
 * out, and the source registers a new consumer once the channel is open again.
 */
class RabbitMqDomainEventSourceCancelOnChannelShutdownTest {

    @Test
    void the_shutdown_cancels_the_consumer_before_the_recovery_and_a_delivery_on_the_new_consumer_is_handled_and_acknowledged() throws Exception {
        // Given
        RecordingRecoveringChannel channel = RecordingRecoveringChannel.wrappedPassingEverythingOn();
        Connection connection = mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
        when(connection.openChannel()).thenReturn(Optional.of(channel.wrapper()));
        List<String> handled = new CopyOnWriteArrayList<>();
        DomainEventFeed<String> feed = feed(cloudEvent -> handled.add(cloudEvent.getId()));

        try (RabbitMqDomainEventSource<String> ignored = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .prefetchCount(1)
                .pollInterval(Duration.ofMillis(100))
                .build()) {
            assertThat(waitUntil(() -> channel.registrations().size() == 1)).as("the source registered its consumer").isTrue();
            String tag = channel.registrations().get(0).tag();

            // When
            channel.shutDown();
            channel.recover();
            channel.signalConsumersOfTheClosedChannel();
            boolean registeredANewConsumer = waitUntil(() -> channel.registrations().size() == 2);

            // Then
            assertThat(channel.events()).as("calls on the channel").containsSubsequence("shutdown", "cancel:" + tag, "recovery");
            assertThat(registeredANewConsumer).as("a new consumer registered once the channel was open again").isTrue();
            Registration fresh = channel.registrations().get(1);
            long deliveryTag = channel.deliver(fresh, "to-the-new-consumer");
            waitUntil(() -> channel.acknowledged().contains(deliveryTag));
            assertThat(handled).containsExactly("to-the-new-consumer");
            assertThat(channel.acknowledged()).containsExactly(deliveryTag);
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
