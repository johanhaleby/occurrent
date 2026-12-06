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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The build contract of {@link RabbitMqCloudEventSource} on a {@link CatchupThenPushSubscriptionModel} that catches up
 * from an in-memory event store.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqCloudEventSourceBuildContractTest extends AbstractRabbitMqSourceBuildContract {

    @Override
    protected Owner newOwner() {
        return new ModelOwner();
    }

    @Override
    protected boolean stoppingTheSubscriptionStopsTheLiveConsumer() {
        return true;
    }

    @Test
    public void T52_a_source_whose_subscription_the_success_listener_paused_is_handed_out_again_and_handles_an_event_once_the_subscription_is_resumed() {
        // Given
        Owner owner = owner();
        String queue = newQueue();
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        AtomicInteger runs = new AtomicInteger();
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt() && runs.incrementAndGet() == 1) {
                owner.catchUpAndWait();
                awaitConsumerCount(queue, 1);
                owner.stopTheSubscription();
                awaitConsumerCount(queue, 0);
                throw new IllegalStateException("expected, the success listener pauses the subscription and fails once");
            }
        });

        // When
        Built built = owner.build(spec(queue).connection(wrapped.connection()).retryStrategy(retry));
        ((ModelOwner) owner).resumeTheSubscription();
        publishQuietly(TYPE, "after-resume");

        // Then
        assertThat(built.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(wrapped.openChannelCalls()).as("calls of openChannel()").isEqualTo(2);
        awaitHandled(owner, "after-resume");
    }

    private final class ModelOwner implements Owner {

        private final PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing());
        private final InMemoryEventStore store = new InMemoryEventStore();
        private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
        private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, liveFeed, null);
        private final List<String> handled = new CopyOnWriteArrayList<>();
        private volatile Consumer<String> onHandle = id -> {
        };
        private Subscription subscription;

        @Override
        public synchronized void startCatchUp() {
            if (subscription == null) {
                subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), cloudEvent -> {
                    onHandle.accept(cloudEvent.getId());
                    handled.add(cloudEvent.getId());
                });
            }
        }

        @Override
        public void catchUpAndWait() {
            startCatchUp();
            assertThat(subscription.waitUntilStarted(TIMEOUT)).as("the catch-up reached the live feed").isTrue();
        }

        @Override
        public void stopTheSubscription() {
            model.pauseSubscription("proj");
        }

        void resumeTheSubscription() {
            model.resumeSubscription("proj");
        }

        @Override
        public FirstReadLatchReader reader() {
            return reader;
        }

        @Override
        public void storeEvent(String id) {
            store.write("stream-" + id, List.of(event(id)));
        }

        @Override
        public List<String> handled() {
            return handled;
        }

        @Override
        public void onHandle(Consumer<String> hook) {
            this.onHandle = hook;
        }

        @Override
        public boolean isLiveFeedReady() {
            return liveFeed.isLiveFeedReady();
        }

        @Override
        public Built build(Spec spec) {
            RabbitMqCloudEventSource.Builder builder = RabbitMqCloudEventSource.builder(spec.connection, liveFeed, spec.queue)
                    .pollInterval(spec.pollInterval)
                    .declareTopology(spec.declareTopology);
            if (spec.declareTopology) {
                builder.bindings(spec.bindings);
            }
            if (spec.retryStrategy != null) {
                builder.retryStrategy(spec.retryStrategy);
            }
            if (spec.pollScheduler != null) {
                builder.pollScheduler(spec.pollScheduler);
            }
            if (spec.deliveryFailurePolicy == DeliveryFailurePolicy.PARK) {
                builder.onDeliveryFailure(DeliveryFailurePolicy.PARK).parkingDestination(spec.parkingDestination);
            }
            RabbitMqCloudEventSource source = builder.build();
            return track(new Built() {
                @Override
                public void close() {
                    source.close();
                }

                @Override
                public RabbitMqSourceStatus status() {
                    return source.status();
                }
            });
        }

        @Override
        public void shutdown() {
            model.shutdown();
        }
    }
}
