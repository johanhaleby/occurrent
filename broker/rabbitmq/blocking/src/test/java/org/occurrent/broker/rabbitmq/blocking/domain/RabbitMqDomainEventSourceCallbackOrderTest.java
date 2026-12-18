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
import io.cloudevents.CloudEvent;
import org.occurrent.broker.rabbitmq.blocking.AbstractRabbitMqSourceCallbackOrderContract;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInboundMapper;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.RoutingOutcome;

import java.util.concurrent.atomic.AtomicBoolean;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class RabbitMqDomainEventSourceCallbackOrderTest extends AbstractRabbitMqSourceCallbackOrderContract {
    private final AtomicBoolean projectionRemoved = new AtomicBoolean();

    @Override
    protected AutoCloseable startSource(Connection connection, int prefetchCount, RabbitMqInboundMapper inboundMapper) {
        @SuppressWarnings("unchecked")
        DomainEventFeed<Object> feed = mock(DomainEventFeed.class);
        when(feed.isReadyForLiveDelivery()).thenReturn(true);
        when(feed.hasProjection()).thenAnswer(invocation -> !projectionRemoved.get());
        when(feed.acceptOrDeferCloudEvent(any())).thenAnswer(invocation -> {
            CloudEvent cloudEvent = invocation.getArgument(0);
            if (projectionRemoved.get()) {
                return RoutingOutcome.UNAVAILABLE;
            }
            if (probe.defers(cloudEvent.getId())) {
                return RoutingOutcome.DEFERRED;
            }
            probe.handle(cloudEvent.getId());
            return RoutingOutcome.DELIVERED;
        });
        return RabbitMqDomainEventSource.builder(connection, feed, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(prefetchCount)
                .inboundMapper(inboundMapper)
                .build();
    }

    @Override
    protected void pause() {
        projectionRemoved.set(true);
    }

    @Override
    protected void resume() {
        projectionRemoved.set(false);
    }
}
