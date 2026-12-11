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
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.time.Duration;
import java.util.Optional;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;
import static org.occurrent.broker.rabbitmq.blocking.RecordingRecoveringChannel.waitUntil;

/**
 * A channel wrapper that drops {@code basicCancel} lets a recovery register the source's consumer a second time, and
 * the client may then call it back from the closed channel and the recovered one. The source can't tell those
 * deliveries apart, so it stops and closes its channel.
 */
class RabbitMqDomainEventSourceRegisteredAgainTest {

    @Test
    void a_consumer_registered_a_second_time_by_a_recovery_stops_the_source_and_closes_its_channel() throws Exception {
        // Given
        RecordingRecoveringChannel channel = RecordingRecoveringChannel.wrappedDroppingBasicCancel();
        Connection connection = mock(Connection.class, withSettings().extraInterfaces(Recoverable.class));
        when(connection.openChannel()).thenReturn(Optional.of(channel.wrapper()));
        DomainEventFeed<String> feed = feed(cloudEvent -> {
        });

        try (RabbitMqDomainEventSource<String> source = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .declareTopology(false)
                .prefetchCount(1)
                .pollInterval(Duration.ofMillis(100))
                .build()) {
            assertThat(waitUntil(() -> channel.registrations().size() == 1)).as("the source registered its consumer").isTrue();

            // When
            channel.shutDown();
            channel.recover();
            channel.signalConsumersOfTheClosedChannel();
            waitUntil(() -> source.status() == RabbitMqSourceStatus.STOPPED);

            // Then
            assertThat(source.status()).isEqualTo(RabbitMqSourceStatus.STOPPED);
            assertThat(channel.events()).as("calls on the channel").containsSubsequence("recovery", "close");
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
