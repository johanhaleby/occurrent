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
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbConsistencyToken;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReads;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DcbSubscriptionFilter;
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
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupStartThrowsAfterWrappedStartedTest {

    private static final String START_FAILED = "start failed";
    private static final String STOP_FAILED = "stop failed";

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

    @Test
    void a_composite_start_true_whose_stream_route_throws_after_the_wrapped_model_started_still_runs_the_dcb_replay_that_stop_cut_short_again() {
        // Given a stream replay and a DCB replay that stop cut short while their actions handled the first event, which then returned
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), new OneEventDcbStore(), DcbCriteria.all(), Filter.all(), 100, 100);
        HoldsTheFirstEvent streamAction = new HoldsTheFirstEvent();
        HoldsTheFirstEvent dcbAction = new HoldsTheFirstEvent();
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), streamAction);
        catchup.subscribe("d", DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), dcbAction);
        await().atMost(Duration.ofSeconds(5)).until(() -> streamAction.calls.get() == 1 && dcbAction.calls.get() == 1);
        catchup.stop();
        streamAction.release();
        dcbAction.release();
        // And a first wrapped start, which the stream route makes, that throws after it set the wrapped model running
        wrapped.failingStart = 1;

        // When the model is started, resuming every subscription, and no other life-cycle call follows
        Throwable start = catchThrowable(() -> catchup.start(true));

        // Then the start throws what the wrapped start threw, the model runs, and both replays run again
        assertThat(start).as("what the start throws").isExactlyInstanceOf(IllegalStateException.class).hasMessage(START_FAILED);
        assertAll(
                () -> assertThat(catchup.isRunning()).as("isRunning() of the model, after a start that threw from its stream route").isTrue(),
                () -> assertThat(catchup.isPaused("s")).as("isPaused(s), the stream replay").isFalse(),
                () -> assertThat(catchup.isPaused("d")).as("isPaused(d), the DCB replay, which the stream route's throw must not leave parked").isFalse());
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(streamAction.delivered).as("history events the stream action received, the second one being the replay run again").containsExactly("e1", "e1");
            assertThat(dcbAction.delivered).as("history events the DCB action received, the second one being the replay run again").containsExactly("e1", "e1");
        });
        assertThat(streamAction.calls).as("calls of the stream action, the first one being the call stop cut short").hasValue(2);
        assertThat(dcbAction.calls).as("calls of the DCB action, the first one being the call stop cut short").hasValue(2);
    }

    @Test
    void a_composite_stop_whose_stream_route_throws_still_parks_the_dcb_replay() {
        // Given a stream replay and a DCB replay, each in the call of its action on the first event
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), new OneEventDcbStore(), DcbCriteria.all(), Filter.all(), 100, 100);
        HoldsTheFirstEvent streamAction = new HoldsTheFirstEvent();
        HoldsTheFirstEvent dcbAction = new HoldsTheFirstEvent();
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), streamAction);
        catchup.subscribe("d", DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), dcbAction);
        await().atMost(Duration.ofSeconds(5)).until(() -> streamAction.calls.get() == 1 && dcbAction.calls.get() == 1);
        // And a first wrapped stop, which the stream route makes, that throws
        wrapped.failingStop = 1;

        // When the model is stopped
        Throwable stop = catchThrowable(catchup::stop);

        // Then the stop throws what the wrapped stop threw, and both replays are parked
        assertThat(stop).as("what the stop throws").isExactlyInstanceOf(IllegalStateException.class).hasMessage(STOP_FAILED);
        assertAll(
                () -> assertThat(catchup.isPaused("s")).as("isPaused(s), the stream replay").isTrue(),
                () -> assertThat(catchup.isRunning("s")).as("isRunning(s), the stream replay").isFalse(),
                () -> assertThat(catchup.isPaused("d")).as("isPaused(d), the DCB replay, which the stream route's throw must not leave running").isTrue(),
                () -> assertThat(catchup.isRunning("d")).as("isRunning(d), the DCB replay").isFalse());
        streamAction.release();
        dcbAction.release();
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

    private static final class OneEventDcbStore implements DcbEventStore, DcbCatchupReads {
        @Override
        public Mono<DcbCatchupReadScope> openDcbCatchupReadScope(@Nullable String notBefore) {
            return DcbCatchupReads.unscoped(this).openDcbCatchupReadScope(notBefore);
        }

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            long from = options.positionRange().afterPosition().orElse(0L) + 1;
            long to = Math.min(options.positionRange().upToPosition().orElse(1L), 1L);
            List<CloudEvent> events = from > to ? List.of() : List.of(OccurrentCloudEventExtension.withPosition(
                    CloudEventBuilder.v1().withId("e1").withSource(URI.create("urn:test")).withType("type").build(), 1L));
            return Mono.just(new DcbEventStream(events, 1, DcbConsistencyToken.of(criteria, 1)));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events) {
            return Mono.error(new AssertionError("nothing is appended"));
        }

        @Override
        public Mono<DcbAppendResult> append(List<CloudEvent> events, DcbAppendCondition condition) {
            return Mono.error(new AssertionError("nothing is appended"));
        }
    }

    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        final Set<String> subscribed = ConcurrentHashMap.newKeySet();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        final AtomicInteger starts = new AtomicInteger();
        final AtomicInteger stops = new AtomicInteger();
        // Which start call throws after setting this model running, counting from 1, or none when 0
        volatile int failingStart = 0;
        // Which stop call throws after pausing every subscription, counting from 1, or none when 0
        volatile int failingStop = 0;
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
            if (stops.incrementAndGet() == failingStop) {
                throw new IllegalStateException(STOP_FAILED);
            }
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
