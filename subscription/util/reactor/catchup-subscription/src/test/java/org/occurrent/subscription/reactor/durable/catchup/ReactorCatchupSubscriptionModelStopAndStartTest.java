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

import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReadScope;
import org.occurrent.eventstore.api.dcb.reactor.internal.DcbCatchupReads;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbAppendResult;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.DcbEventStream;
import org.occurrent.eventstore.api.dcb.DcbReadOptions;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorCatchupSubscriptionModelStopAndStartTest {

    @Test
    void resuming_a_stream_subscription_while_the_model_is_stopped_starts_the_dcb_catch_up_too() {
        WrappedModel wrapped = new WrappedModel();
        DcbStoreThatNeverAnswers dcbStore = new DcbStoreThatNeverAnswers();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), dcbStore, DcbCriteria.all(), Filter.all(), 100, 100);
        List<String> delivered = new CopyOnWriteArrayList<>();
        catchup.stop();
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> delivered.add("s:" + cloudEvent.getId())));

        catchup.resumeSubscription("s");
        catchup.subscribe("d", DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());

        assertThat(dcbStore.reads.get()).as("DCB reads by the replay of d, subscribed after resumeSubscription(s)").isEqualTo(1);
        assertThat(catchup.isPaused("d")).isFalse();
        assertThat(catchup.isRunning("d")).isTrue();
        assertThat(delivered).containsExactly("s:e1");
        assertThat(wrapped.startCalls).containsExactly(false, false, false);
    }

    @Test
    void a_start_whose_dcb_catch_up_start_throws_once_the_wrapped_model_runs_still_starts_every_route_and_a_dcb_subscription_runs() {
        WrappedModel wrapped = new WrappedModel();
        DcbStoreThatNeverAnswers dcbStore = new DcbStoreThatNeverAnswers();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), dcbStore, DcbCriteria.all(), Filter.all(), 100, 100);
        catchup.stop();
        // The stream catch-up starts the wrapped model first, the DCB catch-up's start then throws once the wrapped model
        // runs, so the DCB route counts as started, and the agnostic route still starts after the throw
        wrapped.failingStart = 2;

        assertThatThrownBy(() -> catchup.start(false)).hasMessage(WrappedModel.START_FAILED);

        assertThat(catchup.isRunning()).as("isRunning() after a start(false) that the DCB catch-up's start threw from").isTrue();
        catchup.subscribe("d", DcbSubscriptionFilter.filter(DcbCriteria.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
        assertThat(catchup.isPaused("d")).as("isPaused(d) in the DCB route that counts as started").isFalse();
    }

    @Test
    void a_pause_or_a_resume_after_the_model_was_stopped_and_shut_down_throws_SubscriptionModelShutdownException_and_starts_nothing() {
        // The wrapped model still holds s paused after its shutdown, so nothing but the shutdown keeps a resume from starting it
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), new DcbStoreThatNeverAnswers(), DcbCriteria.all(), Filter.all(), 100, 100);
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
        catchup.stop();
        catchup.shutdown();

        assertThatThrownBy(() -> catchup.pauseSubscription("s")).as("what a pause throws").isExactlyInstanceOf(SubscriptionModelShutdownException.class);
        assertThatThrownBy(() -> catchup.resumeSubscription("s")).as("what a resume throws").isExactlyInstanceOf(SubscriptionModelShutdownException.class);
        assertThat(wrapped.startCalls).as("starts of the wrapped model").isEmpty();
    }

    @Test
    void a_resume_that_a_shutdown_overtakes_after_it_read_the_subscription_paused_throws_SubscriptionModelShutdownException_and_starts_nothing() throws Exception {
        WrappedModel wrapped = new WrappedModel();
        ReactorCatchupSubscriptionModel catchup = new ReactorCatchupSubscriptionModel(wrapped, new OneEventReader(), new DcbStoreThatNeverAnswers(), DcbCriteria.all(), Filter.all(), 100, 100);
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
        catchup.stop();

        assertThat(resumeOvertakenByShutdown(wrapped, catchup, () -> catchup.resumeSubscription("s"))).as("what the resume throws")
                .isExactlyInstanceOf(SubscriptionModelShutdownException.class);
        assertThat(wrapped.startCallsAfterShutdown).as("starts of the wrapped model after its shutdown").isEmpty();
    }

    @Test
    void a_resume_of_a_stream_catch_up_that_a_shutdown_overtakes_after_it_read_the_subscription_paused_throws_SubscriptionModelShutdownException_and_starts_nothing() throws Exception {
        WrappedModel wrapped = new WrappedModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, new OneEventReader());
        catchup.subscribe("s", StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
        catchup.stop();

        assertThat(resumeOvertakenByShutdown(wrapped, catchup, () -> catchup.resumeSubscription("s"))).as("what the resume throws")
                .isExactlyInstanceOf(SubscriptionModelShutdownException.class)
                .hasMessage("Cannot resume subscription s because the subscription model is shutdown.");
        assertThat(wrapped.startCallsAfterShutdown).as("starts of the wrapped model after its shutdown").isEmpty();
    }

    // Runs the resume on another thread, holds it once it has read from the wrapped model that the subscription is
    // paused, shuts the model down meanwhile, and returns what the resume threw
    private static @Nullable Throwable resumeOvertakenByShutdown(WrappedModel wrapped, SubscriptionModel catchup, Callable<Subscription> resume) throws Exception {
        CountDownLatch readPaused = new CountDownLatch(1);
        CountDownLatch shutDown = new CountDownLatch(1);
        wrapped.afterIsPausedRead.set(() -> {
            readPaused.countDown();
            try {
                shutDown.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        });
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<Subscription> resuming = executor.submit(resume);
            assertThat(readPaused.await(5, TimeUnit.SECONDS)).as("the resume read the subscription paused").isTrue();
            catchup.shutdown();
            shutDown.countDown();
            Throwable thrown = catchThrowable(() -> resuming.get(5, TimeUnit.SECONDS));
            return thrown instanceof ExecutionException ? thrown.getCause() : thrown;
        } finally {
            executor.shutdownNow();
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

    // Counts the reads and answers none, so a replay that started stays in its first read
    private static final class DcbStoreThatNeverAnswers implements DcbEventStore, DcbCatchupReads {
        @Override
        public Mono<DcbCatchupReadScope> openDcbCatchupReadScope(@Nullable String notBefore) {
            return DcbCatchupReads.unscoped(this).openDcbCatchupReadScope(notBefore);
        }

        final AtomicInteger reads = new AtomicInteger();

        @Override
        public Mono<DcbEventStream> read(DcbCriteria criteria, DcbReadOptions options) {
            reads.incrementAndGet();
            return Mono.never();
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

    // stop() pauses everything it holds and start(true) resumes it, as the life-cycle contract says
    private static final class WrappedModel implements CheckpointAwareSubscriptionModel, SubscriptionModel {
        final Set<String> subscribed = ConcurrentHashMap.newKeySet();
        final Set<String> paused = ConcurrentHashMap.newKeySet();
        static final String START_FAILED = "start failed";
        final List<Boolean> startCalls = new CopyOnWriteArrayList<>();
        final AtomicInteger starts = new AtomicInteger();
        // Which start call throws after setting this model running, counting from 1, or none when 0
        volatile int failingStart = 0;
        volatile boolean running = true;
        volatile boolean shutdown = false;
        final List<Boolean> startCallsAfterShutdown = new CopyOnWriteArrayList<>();
        // Runs once, on the thread of the next isPaused(..) call, after that call read its answer
        final AtomicReference<@Nullable Runnable> afterIsPausedRead = new AtomicReference<>();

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
            if (shutdown) {
                startCallsAfterShutdown.add(resumeSubscriptionsAutomatically);
            }
            running = true;
            if (starts.incrementAndGet() == failingStart) {
                throw new IllegalStateException(START_FAILED);
            }
            startCalls.add(resumeSubscriptionsAutomatically);
            if (resumeSubscriptionsAutomatically) {
                paused.clear();
            }
        }

        @Override
        public void shutdown() {
            shutdown = true;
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
            boolean answer = paused.contains(subscriptionId);
            Runnable hook = afterIsPausedRead.getAndSet(null);
            if (hook != null) {
                hook.run();
            }
            return answer;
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
