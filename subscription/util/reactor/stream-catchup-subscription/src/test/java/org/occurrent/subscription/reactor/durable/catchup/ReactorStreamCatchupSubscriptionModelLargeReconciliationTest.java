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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.URI;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A named catch-up suppresses the live copy of every event its reconciliation delivered for as long as the handover
 * cache holds it, see ADR 192. The size a checkpoint stores of those events does not limit it.
 */
@Timeout(30)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorStreamCatchupSubscriptionModelLargeReconciliationTest {

    // With ids of this length a reconciliation of a few hundred events is more than a checkpoint stores
    private static final String PADDING = "x".repeat(200);
    private static final int WINDOW_SIZE = 50;

    @Test
    void the_live_feed_delivers_nothing_again_after_a_reconciliation_of_more_events_than_a_checkpoint_stores() {
        // Given
        List<CloudEvent> reconciled = IntStream.rangeClosed(1, 400).mapToObj(ReactorStreamCatchupSubscriptionModelLargeReconciliationTest::event).toList();
        int encodedLengthOfEveryIdentity = reconciled.stream().mapToInt(event -> (4 + event.getId().length() + 4 + event.getSource().toString().length()) * 2).sum();
        assertThat(encodedLengthOfEveryIdentity).as("the reconciled events are more than the evidence of a checkpoint holds").isGreaterThan(AcknowledgedEvidence.MAX_ENCODED_LENGTH);
        ReconcilingReader reader = new ReconcilingReader(reconciled);
        LiveDeliveringNamedSubscriptionModel wrapped = new LiveDeliveringNamedSubscriptionModel(reconciled);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader, WINDOW_SIZE, 1000);
        List<String> received = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = catchup.subscribe("sub", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> received.add(label(cloudEvent))));
        StepVerifier.create(subscription.waitUntilStarted()).verifyComplete();

        // Then
        assertThat(received).as("the events the action got").containsExactlyElementsOf(reconciled.stream().map(ReactorStreamCatchupSubscriptionModelLargeReconciliationTest::label).toList());
    }

    // The part of the id that tells the events apart, so a failure doesn't print every padding character
    private static String label(CloudEvent cloudEvent) {
        return cloudEvent.getId().substring(0, 4);
    }

    private static CloudEvent event(int position) {
        CloudEvent event = CloudEventBuilder.v1().withId(String.format("%04d", position) + PADDING).withSource(URI.create("urn:test")).withType("type").build();
        return OccurrentCloudEventExtension.withPosition(event, position);
    }

    // Holds its events in memory. The first read of the head says there is nothing yet, so the bulk phase reads nothing,
    // and every read after that says all of them are there, which the reconciliation delivers.
    private static final class ReconcilingReader implements UnscopedPositionOrderedReader {
        private final List<CloudEvent> events;
        private final AtomicInteger headReads = new AtomicInteger();

        private ReconcilingReader(List<CloudEvent> events) {
            this.events = events;
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            return Flux.fromIterable(events).filter(event -> {
                long position = OccurrentCloudEventExtension.getPosition(event);
                return (range.afterPosition().isEmpty() || position > range.afterPosition().getAsLong())
                        && (range.upToPosition().isEmpty() || position <= range.upToPosition().getAsLong());
            });
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.fromSupplier(() -> headReads.incrementAndGet() == 1 ? 0L : (long) events.size());
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    // A named subscription model with a resolvable checkpoint whose named subscribe(..) delivers a fixed list to the
    // action the catch-up hands it, synchronously, so the live delivery after the handover is complete when the
    // subscription has started.
    private static final class LiveDeliveringNamedSubscriptionModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        private final List<CloudEvent> live;

        private LiveDeliveringNamedSubscriptionModel(List<CloudEvent> live) {
            this.live = live;
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(new StringBasedCheckpoint("token"));
        }

        @Override
        // The position never moves, so it is the one at the call
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            Flux.fromIterable(live).concatMap(action).subscribe();
            return new Subscription() {
                @Override
                public String id() {
                    return subscriptionId;
                }

                @Override
                public Mono<Void> waitUntilStarted() {
                    return Mono.empty();
                }
            };
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            return Mono.empty();
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public boolean isRunning() {
            return false;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return false;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return false;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            throw new AssertionError("resumeSubscription must not be called in this test");
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
        }
    }
}
