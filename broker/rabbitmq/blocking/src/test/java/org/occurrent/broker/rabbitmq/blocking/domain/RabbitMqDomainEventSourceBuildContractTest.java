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

import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.rabbitmq.blocking.AbstractRabbitMqSourceBuildContract;
import org.occurrent.broker.rabbitmq.blocking.FirstReadLatchReader;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInstrumentedConnection;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceStatus;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.api.blocking.CheckpointStorage;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The build contract of {@link RabbitMqDomainEventSource} on a {@link DomainEventFeed} that catches up from an
 * in-memory event store.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqDomainEventSourceBuildContractTest extends AbstractRabbitMqSourceBuildContract {

    private CheckpointStorage catchUpMarker;

    @Override
    protected Owner newOwner() {
        return new FeedOwner(catchUpMarker);
    }

    @Test
    public void T25_a_success_listener_that_runs_the_catch_up_of_a_feed_whose_marker_is_written_reads_nothing_and_the_build_returns() {
        // Given
        catchUpMarker = mock(CheckpointStorage.class);
        when(catchUpMarker.exists("proj")).thenReturn(true);
        Owner owner = owner();
        owner.build(spec());
        RabbitMqInstrumentedConnection wrapped = RabbitMqInstrumentedConnection.around(connection()).failNextOpenChannelCalls(1);
        RetryStrategy retry = retryEverything().onAfterRetry((info, error) -> {
            if (info.wasSuccessfulRetryAttempt()) {
                owner.catchUpAndWait();
            }
        });

        // When
        Built second = owner.build(spec().connection(wrapped.connection()).retryStrategy(retry));

        // Then
        assertThat(second.status()).isEqualTo(RabbitMqSourceStatus.OPEN);
        assertThat(owner.reader().hasRead()).as("the catch-up read the event store although the marker is written").isFalse();
    }

    @Override
    protected boolean stoppingTheSubscriptionStopsTheLiveConsumer() {
        return false;
    }

    @Override
    protected boolean liveReadinessFollowsTheReady() {
        return true;
    }

    private record Placed(String id) {
    }

    private static final class PlacedConverter implements CloudEventConverter<Placed> {

        @Override
        public CloudEvent toCloudEvent(Placed domainEvent) {
            return event(domainEvent.id());
        }

        @Override
        public Placed toDomainEvent(CloudEvent cloudEvent) {
            byte[] data = cloudEvent.getData() == null ? new byte[0] : cloudEvent.getData().toBytes();
            return new Placed(new String(data, StandardCharsets.UTF_8));
        }

        @Override
        public String getCloudEventType(Class<? extends Placed> type) {
            return TYPE;
        }
    }

    private final class FeedOwner implements Owner {

        private final InMemoryEventStore store = new InMemoryEventStore();
        private final FirstReadLatchReader reader = new FirstReadLatchReader(store);
        private final DomainEventFeed<Placed> feed;
        private final List<String> handled = new CopyOnWriteArrayList<>();
        private final AtomicReference<Throwable> catchUpFailure = new AtomicReference<>();
        private volatile Consumer<String> onHandle = id -> {
        };
        private Thread catchUp;

        private FeedOwner(CheckpointStorage catchUpMarker) {
            this.feed = new DomainEventFeed<>(reader, new PlacedConverter(), Placed::id, catchUpMarker);
        }

        @Override
        public synchronized void startCatchUp() {
            if (catchUp != null) {
                return;
            }
            feed.register("proj", placed -> {
                onHandle.accept(placed.id());
                handled.add(placed.id());
            }, Filter.type(TYPE));
            catchUp = new Thread(() -> {
                try {
                    feed.catchUpAll();
                } catch (Throwable t) {
                    catchUpFailure.set(t);
                }
            }, "domain-catch-up");
            catchUp.setDaemon(true);
            catchUp.start();
        }

        @Override
        public void catchUpAndWait() {
            startCatchUp();
            try {
                catchUp.join(Duration.ofSeconds(20));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            assertThat(catchUp.isAlive()).as("the catch-up is still running").isFalse();
            assertThat(catchUpFailure.get()).as("what the catch-up threw").isNull();
        }

        @Override
        public void stopTheSubscription() {
            feed.stopCatchUp();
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
            return feed.isLiveFeedReady();
        }

        @Override
        public Built build(Spec spec) {
            RabbitMqDomainEventSource.Builder<Placed> builder = RabbitMqDomainEventSource.builder(spec.connection, feed, spec.queue)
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
            RabbitMqDomainEventSource<Placed> source = builder.build();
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
            feed.stopCatchUp();
        }
    }
}
