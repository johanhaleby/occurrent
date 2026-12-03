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
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.io.IOException;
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
 * The source tells its model the live feed is ready only once its queue is declared and bound, so a build that fails
 * before that leaves the model not ready. Run against a mocked {@link Connection} and {@link Channel}, which can fail
 * a single step on demand.
 */
class RabbitMqCloudEventSourceLiveFeedReadyTest {

    private static final String EXCHANGE = "test-exchange";

    @Test
    void a_successful_build_leaves_the_model_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());
        assertThat(model.isLiveFeedReady()).isFalse();

        try (RabbitMqCloudEventSource ignored = RabbitMqCloudEventSource.builder(connection, model, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none())
                .build()) {
            assertThat(model.isLiveFeedReady()).isTrue();
        }
    }

    @Test
    void a_build_with_declareTopology_false_still_leaves_the_model_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());

        try (RabbitMqCloudEventSource ignored = RabbitMqCloudEventSource.builder(connection, model, "queue")
                .resolver(resolver())
                .declareTopology(false)
                .retryStrategy(RetryStrategy.none())
                .build()) {
            assertThat(model.isLiveFeedReady()).isTrue();
        }
    }

    @Test
    void a_queue_declare_that_throws_leaves_the_model_not_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.queueDeclare(anyString(), anyBoolean(), anyBoolean(), anyBoolean(), any()))
                .thenThrow(new IOException("queue declare failed"));
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());

        RabbitMqCloudEventSource.Builder builder = RabbitMqCloudEventSource.builder(connection, model, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none());

        assertThatThrownBy(builder::build).isInstanceOf(RabbitMqSourceException.class);

        assertThat(model.isLiveFeedReady()).isFalse();
        verify(channel, never()).queueBind(anyString(), anyString(), anyString());
    }

    @Test
    void a_queue_bind_that_throws_leaves_the_model_not_live_feed_ready() throws Exception {
        Connection connection = mock(Connection.class);
        Channel channel = mock(Channel.class);
        when(connection.openChannel()).thenReturn(Optional.of(channel));
        when(channel.queueBind(anyString(), anyString(), anyString()))
                .thenThrow(new IOException("queue bind failed"));
        PushSubscriptionModel model = new PushSubscriptionModel(DataFieldReader.refusing());

        RabbitMqCloudEventSource.Builder builder = RabbitMqCloudEventSource.builder(connection, model, "queue")
                .resolver(resolver())
                .retryStrategy(RetryStrategy.none());

        assertThatThrownBy(builder::build).isInstanceOf(RabbitMqSourceException.class);

        assertThat(model.isLiveFeedReady()).isFalse();
        verify(channel).queueBind(anyString(), anyString(), anyString());
    }

    private static RabbitMqTopicExchangeDestinationResolver resolver() {
        return new RabbitMqTopicExchangeDestinationResolver(EXCHANGE, ReflectionCloudEventTypeMapper.qualified());
    }
}
