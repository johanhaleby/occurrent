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
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

class RabbitMqCloudEventSourceCallbackOrderTest extends AbstractRabbitMqSourceCallbackOrderContract {
    private PushSubscriptionModel model;

    @Override
    protected StartedSource startSource(Connection connection, SourceOptions options) {
        model = new PushSubscriptionModel(DataFieldReader.refusing()) {
            @Override
            public RoutingOutcome acceptOrDefer(CloudEvent cloudEvent) {
                return probe.defers(cloudEvent.getId()) ? RoutingOutcome.DEFERRED : super.acceptOrDefer(cloudEvent);
            }
        };
        model.subscribe("sub", cloudEvent -> probe.handle(cloudEvent.getId()));
        RabbitMqCloudEventSource.Builder builder = RabbitMqCloudEventSource.builder(connection, model, queue)
                .declareTopology(false)
                .pollInterval(POLL_INTERVAL)
                .prefetchCount(options.prefetchCount())
                .inboundMapper(options.inboundMapper());
        if (options.localRetryWindow() != null) {
            builder.localRetryWindow(options.localRetryWindow());
        }
        if (options.stopAtDeliveryCount() != null) {
            builder.stopAtDeliveryCount(options.stopAtDeliveryCount());
        }
        if (options.parkingDestination() != null) {
            builder.onDeliveryFailure(DeliveryFailurePolicy.PARK).parkingDestination(options.parkingDestination());
        }
        RabbitMqCloudEventSource source = builder.build();
        return new StartedSource(source, source::status);
    }

    @Override
    protected Class<?> sourceClass() {
        return RabbitMqCloudEventSource.class;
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
