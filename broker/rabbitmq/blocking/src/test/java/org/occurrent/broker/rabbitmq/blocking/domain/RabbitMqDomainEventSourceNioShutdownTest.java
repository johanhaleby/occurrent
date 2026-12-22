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
import org.occurrent.broker.rabbitmq.blocking.AbstractRabbitMqSourceNioShutdownTest;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;

import java.util.concurrent.ScheduledExecutorService;

import static org.mockito.Mockito.mock;

class RabbitMqDomainEventSourceNioShutdownTest extends AbstractRabbitMqSourceNioShutdownTest {
    @Override
    protected Source buildSource(Connection connection, ScheduledExecutorService scheduler) {
        DomainEventFeed<?> feed = mock(DomainEventFeed.class);
        var source = RabbitMqDomainEventSource.builder(connection, feed, "test-queue")
                .declareTopology(false)
                .pollScheduler(() -> scheduler)
                .build();
        return new Source(source::status, source);
    }
}
