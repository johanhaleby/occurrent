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
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTopicExchangeDestinationResolver;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.retry.RetryStrategy;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The domain source's twin of {@code RabbitMqCloudEventSourceLiveFeedReadyTest}: it tells its feed the live feed is
 * ready only once its queue is declared and bound, so a build that fails before that leaves the feed not ready.
 */
class RabbitMqDomainEventSourceLiveFeedReadyTest {

    private static final String EXCHANGE = "test-exchange";

    @Test
    void a_successful_build_leaves_the_feed_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        DomainEventFeed<TestOrderPlaced> feed = newFeed();
        assertThat(feed.isLiveFeedReady()).isFalse();

        try (RabbitMqDomainEventSource<TestOrderPlaced> ignored = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none())
                .build()) {
            assertThat(feed.isLiveFeedReady()).isTrue();
        }
    }

    @Test
    void a_build_with_declareTopology_false_still_leaves_the_feed_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        DomainEventFeed<TestOrderPlaced> feed = newFeed();

        try (RabbitMqDomainEventSource<TestOrderPlaced> ignored = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .resolver(resolver())
                .declareTopology(false)
                .retryStrategy(RetryStrategy.none())
                .build()) {
            assertThat(feed.isLiveFeedReady()).isTrue();
        }
    }

    @Test
    void a_queue_declare_that_throws_leaves_the_feed_not_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.queueDeclare(anyString(), anyBoolean(), anyBoolean(), anyBoolean(), any()))
                .thenThrow(new IOException("queue declare failed"));
        DomainEventFeed<TestOrderPlaced> feed = newFeed();

        RabbitMqDomainEventSource.Builder<TestOrderPlaced> builder = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none());

        assertThatThrownBy(builder::build).isInstanceOf(RabbitMqSourceException.class);

        assertThat(feed.isLiveFeedReady()).isFalse();
        verify(channel, never()).queueBind(anyString(), anyString(), anyString());
    }

    @Test
    void a_queue_bind_that_throws_leaves_the_feed_not_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.queueBind(anyString(), anyString(), anyString()))
                .thenThrow(new IOException("queue bind failed"));
        DomainEventFeed<TestOrderPlaced> feed = newFeed();

        RabbitMqDomainEventSource.Builder<TestOrderPlaced> builder = RabbitMqDomainEventSource.builder(connection, feed, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none());

        assertThatThrownBy(builder::build).isInstanceOf(RabbitMqSourceException.class);

        assertThat(feed.isLiveFeedReady()).isFalse();
        verify(channel).queueBind(anyString(), anyString(), anyString());
    }

    private static DomainEventFeed<TestOrderPlaced> newFeed() {
        return new DomainEventFeed<>(new InMemoryEventStore(), new TestOrderPlacedConverter(), TestOrderPlaced::orderId);
    }

    private static RabbitMqTopicExchangeDestinationResolver resolver() {
        return new RabbitMqTopicExchangeDestinationResolver(EXCHANGE, ReflectionCloudEventTypeMapper.qualified());
    }

    private record TestOrderPlaced(String orderId) {
    }

    private static final class TestOrderPlacedConverter implements CloudEventConverter<TestOrderPlaced> {

        @Override
        public CloudEvent toCloudEvent(TestOrderPlaced domainEvent) {
            return CloudEventBuilder.v1()
                    .withId("id")
                    .withSource(URI.create("urn:test"))
                    .withType(TestOrderPlaced.class.getName())
                    .withData(domainEvent.orderId().getBytes(StandardCharsets.UTF_8))
                    .build();
        }

        @Override
        public TestOrderPlaced toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new TestOrderPlaced(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends TestOrderPlaced> type) {
            return TestOrderPlaced.class.getName();
        }
    }
}
