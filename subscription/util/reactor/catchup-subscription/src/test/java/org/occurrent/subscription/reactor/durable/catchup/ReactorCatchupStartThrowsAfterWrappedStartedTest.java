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
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupStartThrowsAfterWrappedStartedTest {

    private static final String START_FAILED = "start failed";

    @Test
    void a_start_true_whose_wrapped_model_throws_after_it_started_runs_the_replay_that_stop_cut_short_again() {
        // Given a replay that stop cut short while the action handled its first event, which then returned
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new OneEventReader());
        HoldsTheFirstEvent action = new HoldsTheFirstEvent();
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
        await().atMost(Duration.ofSeconds(5)).until(() -> action.calls.get() == 1);
        catchup.stop();
        action.release();
        // And a wrapped start that throws after it set the wrapped model running
        wrapped.failingStart = 1;

        // When the model is started, resuming every subscription
        Throwable start = catchThrowable(() -> catchup.start(true));

        // Then the start throws what the wrapped start threw and the replay runs again
        assertThat(start).as("what the start throws").hasMessage(START_FAILED);
        assertThat(wrapped.isRunning()).as("the wrapped model, which started before it threw").isTrue();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(action.delivered).as("history events the action received, the second one being the replay run again").containsExactly("e1", "e1"));
        assertThat(action.calls).as("calls of the action, the first one being the call stop cut short").hasValue(2);
    }

    @Test
    void a_start_true_that_succeeds_after_stop_cut_the_replay_short_runs_it_again() {
        // Given a replay that stop cut short while the action handled its first event, which then returned
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new OneEventReader());
        HoldsTheFirstEvent action = new HoldsTheFirstEvent();
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
        await().atMost(Duration.ofSeconds(5)).until(() -> action.calls.get() == 1);
        catchup.stop();
        action.release();

        // When the model is started, resuming every subscription
        catchup.start(true);

        // Then the replay runs again
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(action.delivered).as("history events the action received, the second one being the replay run again").containsExactly("e1", "e1"));
        assertThat(action.calls).as("calls of the action, the first one being the call stop cut short").hasValue(2);
    }

    // The first call holds until released or cancelled, every later call completes at once
    private static final class HoldsTheFirstEvent implements Function<CloudEvent, Mono<Void>> {
        final AtomicInteger calls = new AtomicInteger();
        final List<String> delivered = new CopyOnWriteArrayList<>();
        private final Sinks.Empty<Void> held = Sinks.empty();

        @Override
        public Mono<Void> apply(CloudEvent cloudEvent) {
            int call = calls.incrementAndGet();
            if (call == 1) {
                return held.asMono().doOnSuccess(ignored -> delivered.add(cloudEvent.getId()));
            }
            return Mono.fromRunnable(() -> delivered.add(cloudEvent.getId()));
        }

        void release() {
            held.tryEmitEmpty();
        }
    }

    private static final class OneEventReader implements PositionOrderedReader, CatchupReads {
        @Override
        public Mono<CatchupReadScope> openCatchupReadScope(@Nullable String notBefore) {
            return CatchupReads.unscoped(this).openCatchupReadScope(notBefore);
        }

        @Override
        public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            long from = range.afterPosition().orElse(0L) + 1;
            long to = Math.min(range.upToPosition().orElse(1L), 1L);
            return from > to ? Flux.empty() : Flux.just(CloudEventBuilder.v1().withId("e1").withSource(URI.create("urn:test")).withType("type").build());
        }

        @Override
        public Mono<Long> currentPosition() {
            return Mono.just(1L);
        }

        @Override
        public boolean writesPosition() {
            return true;
        }
    }

    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        final Set<String> subscribed = ConcurrentHashMap.newKeySet();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final AtomicInteger starts = new AtomicInteger();
        // Which start call throws after setting this model running, counting from 1, or none when 0
        volatile int failingStart = 0;
        volatile boolean running = true;

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(new StringBasedCheckpoint("token"));
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The cold primitive must not be used by the named catch-up path"));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            subscribed.add(subscriptionId);
            if (!running) {
                paused.add(subscriptionId);
            }
            return handle(subscriptionId);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            subscribed.remove(subscriptionId);
            paused.remove(subscriptionId);
            return Mono.empty();
        }

        @Override
        public void stop() {
            running = false;
            paused.addAll(subscribed);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            running = true;
            if (starts.incrementAndGet() == failingStart) {
                throw new IllegalStateException(START_FAILED);
            }
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
        }

        @Override
        public void shutdown() {
            running = false;
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscribed.contains(subscriptionId) && !paused.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            if (!subscribed.contains(subscriptionId)) {
                throw new UnknownSubscriptionException(subscriptionId);
            }
            paused.remove(subscriptionId);
            return handle(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            paused.add(subscriptionId);
        }

        private static Subscription handle(String subscriptionId) {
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
    }
}
