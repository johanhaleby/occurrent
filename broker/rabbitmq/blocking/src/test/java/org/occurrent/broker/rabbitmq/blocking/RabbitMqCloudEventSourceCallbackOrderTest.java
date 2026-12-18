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

import com.rabbitmq.client.Connection;
import io.cloudevents.CloudEvent;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

class RabbitMqCloudEventSourceCallbackOrderTest extends AbstractRabbitMqSourceCallbackOrderContract {
    private PushSubscriptionModel model;

    @Override
    protected AutoCloseable startSource(Connection connection, int prefetchCount, RabbitMqInboundMapper inboundMapper) {
        model = new PushSubscriptionModel(DataFieldReader.refusing()) {
            @Override
            public RoutingOutcome acceptOrDefer(CloudEvent cloudEvent) {
                return probe.defers(cloudEvent.getId()) ? RoutingOutcome.DEFERRED : super.acceptOrDefer(cloudEvent);
            }
        };
        model.subscribe("sub", cloudEvent -> probe.handle(cloudEvent.getId()));
        return RabbitMqCloudEventSource.builder(connection, model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(prefetchCount)
                .inboundMapper(inboundMapper)
                .build();
    }

    @Override
    protected void pause() {
        model.pauseSubscription("sub");
    }

    @Override
    protected void resume() {
        model.resumeSubscription("sub");
    }
}
