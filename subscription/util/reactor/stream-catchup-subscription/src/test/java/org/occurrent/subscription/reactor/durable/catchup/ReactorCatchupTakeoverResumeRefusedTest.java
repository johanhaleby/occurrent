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
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.LosingLiveStartModel;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Operators;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.scheduler.VirtualTimeScheduler;
import reactor.util.context.Context;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A takeover resumes the subscription the wrapped model holds paused at the new live start. The wrapped model can
 * refuse that resume as already running, since a start(true) of it resumed the subscription meanwhile, and the
 * subscription can be paused again before the takeover tries once more. While the wrapped model holds the subscription
 * paused, the takeover resumes it again at the new live start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(30)
class ReactorCatchupTakeoverResumeRefusedTest {

    private static final String ID = "sub";
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final int REFUSALS = 5000;

    private final ScriptedReader reader = new ScriptedReader();
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

    @Test
    void a_takeover_whose_resume_the_wrapped_model_refuses_while_it_holds_the_subscription_paused_resumes_it_again_at_the_new_live_start() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription handed over to the wrapped model, and an event written after the live start it went live from
            Subscription subscribed = catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId())));
            subscribed.waitUntilStarted().block(WAIT);
            assertThat(received).as("history replayed").containsExactly("e1", "e2", "e3");
            reader.head = 4;
            AtomicInteger refusedResumes = new AtomicInteger();
            wrapped.beforeTheNextResumeAtAPosition = () -> {
                refusedResumes.incrementAndGet();
                throw new SubscriptionAlreadyRunningException(ID);
            };

            // When the wrapped model loses the live start as it opens at it, and refuses the first resume of the takeover while it holds the subscription paused
            Throwable thrownByTheLoss = catchThrowable(wrapped::opensAndLosesTheLiveStart);

            // Then the takeover resumes the subscription again at the new live start
            await().atMost(WAIT).until(() -> !wrapped.resumedAt.isEmpty());
            Throwable thrownWaitingForTheSubscription = catchThrowable(() -> subscribed.waitUntilStarted().block(WAIT));
            assertAll(
                    () -> assertThat(thrownByTheLoss).as("thrown by the loss of the live start").isNull(),
                    () -> assertThat(refusedResumes).as("resumes the wrapped model refused").hasValue(1),
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the new live start").containsExactly(wrapped.issued.get(1)),
                    () -> assertThat(wrapped.isRunning(ID)).as("running on the wrapped model").isTrue(),
                    () -> assertThat(wrapped.isPaused(ID)).as("paused on the wrapped model").isFalse(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("the history again, now with the event written in the gap").containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4"),
                    () -> assertThat(thrownWaitingForTheSubscription).as("thrown waiting for the subscription to start").isNull()
            );
            wrapped.deliver(liveEvent("e5", 5));
            assertThat(received).as("the resumed subscription delivers what is written after it").endsWith("e4", "e5");
        } finally {
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_whose_resume_the_wrapped_model_keeps_refusing_while_it_holds_the_subscription_paused_keeps_it_paused_and_resumes_it_once_the_wrapped_model_takes_the_resume() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription handed over to the wrapped model, and an event written after the live start it went live from
            subscribeAndHandOver(catchup);
            reader.head = 4;
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);

            // When the wrapped model loses the live start as it opens at it, and refuses every resume of the takeover while it holds the subscription paused
            CompletableFuture<Void> takeover = losesTheLiveStartOnAThreadOfItsOwn(wrapped);

            // Then the thread that reported the loss returns, and the takeover keeps the subscription paused and tries again, instead of ending with the refusal
            await().atMost(WAIT).until(() -> wrapped.refusedResumesAtAPosition.get() > 2);
            assertAll(
                    () -> assertThat(wrapped.refusedResumesAtAPosition).as("resumes the wrapped model refused").hasValueGreaterThan(2),
                    () -> assertThat(takeover).as("the thread that reported the loss").succeedsWithin(WAIT),
                    () -> assertThat(wrapped.isPaused(ID)).as("paused on the wrapped model").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at").isEmpty()
            );

            // And once the wrapped model takes the resume, the takeover resumes the subscription at the new live start
            wrapped.everyResumeAtAPositionThrows = null;
            await().atMost(WAIT).until(() -> !wrapped.resumedAt.isEmpty());
            assertAll(
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the new live start").containsExactly(wrapped.issued.get(1)),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("the history again, now with the event written in the gap").containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")
            );
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_whose_resume_the_wrapped_model_refuses_until_work_queued_on_the_worker_that_reported_the_loss_has_run_resumes_it_at_the_new_live_start() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        Scheduler worker = Schedulers.newSingle("reports-the-loss");
        try {
            // Given a subscription handed over to the wrapped model, and an event written after the live start it went live from
            subscribeAndHandOver(catchup);
            reader.head = 4;
            // And a wrapped model that refuses every resume until work its first refusal queues on the worker that reports the loss has run
            AtomicBoolean queuedWorkRan = new AtomicBoolean();
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);
            wrapped.beforeTheNextResumeAtAPosition = () -> worker.schedule(() -> {
                wrapped.everyResumeAtAPositionThrows = null;
                queuedWorkRan.set(true);
            });

            // When the wrapped model loses the live start as it opens at it, on that worker
            AtomicReference<Throwable> thrownByTheLoss = new AtomicReference<>();
            worker.schedule(() -> {
                try {
                    wrapped.opensAndLosesTheLiveStart();
                } catch (Throwable t) {
                    thrownByTheLoss.set(t);
                }
            });

            // Then the queued work runs, and the takeover resumes the subscription at the new live start
            await().atMost(WAIT).untilAsserted(() ->
                    assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the new live start").containsExactly(wrapped.issued.get(1)));
            assertAll(
                    () -> assertThat(queuedWorkRan).as("work queued on the worker that reported the loss ran").isTrue(),
                    () -> assertThat(wrapped.refusedResumesAtAPosition).as("resumes the wrapped model refused").hasPositiveValue(),
                    () -> assertThat(thrownByTheLoss).as("thrown by the loss of the live start").hasNullValue(),
                    () -> assertThat(wrapped.isRunning(ID)).as("running on the wrapped model").isTrue(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("the history again, now with the event written in the gap").containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")
            );
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            catchup.shutdown();
            worker.dispose();
        }
    }

    @Test
    void a_stop_while_the_wrapped_model_keeps_refusing_the_resume_of_a_takeover_returns_and_a_start_that_resumes_subscriptions_runs_the_takeover_again() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a takeover whose every resume the wrapped model refuses while it holds the subscription paused
            subscribeAndHandOver(catchup);
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);
            CompletableFuture<Void> takeover = losesTheLiveStartOnAThreadOfItsOwn(wrapped);
            await().atMost(WAIT).until(() -> wrapped.refusedResumesAtAPosition.get() > 2);

            // When the model is stopped
            CompletableFuture<Void> stop = CompletableFuture.runAsync(catchup::stop);

            // Then the stop returns, and the takeover gives way to it and leaves the subscription paused
            assertThat(stop).as("stop").succeedsWithin(WAIT);
            assertThat(takeover).as("the takeover").succeedsWithin(WAIT);
            assertAll(
                    () -> assertThat(wrapped.isPaused(ID)).as("paused on the wrapped model").isTrue(),
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at").isEmpty()
            );

            // And once the wrapped model takes the resume, a start that resumes subscriptions runs the takeover again, which delivers an event written in the gap
            wrapped.everyResumeAtAPositionThrows = null;
            reader.head = 4;
            catchup.start(true);
            assertAll(
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the live start of the replay the start ran").containsExactly(wrapped.issued.getLast()),
                    () -> assertThat(wrapped.isRunning(ID)).as("running on the wrapped model").isTrue(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("events received").endsWith("e4")
            );
            wrapped.deliver(liveEvent("e5", 5));
            assertThat(received).as("the resumed subscription delivers what is written after it").endsWith("e4", "e5");
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            catchup.shutdown();
        }
    }

    @Test
    void a_shutdown_while_the_wrapped_model_keeps_refusing_the_resume_of_a_takeover_returns() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a takeover whose every resume the wrapped model refuses while it holds the subscription paused
            subscribeAndHandOver(catchup);
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);
            CompletableFuture<Void> takeover = losesTheLiveStartOnAThreadOfItsOwn(wrapped);
            await().atMost(WAIT).until(() -> wrapped.refusedResumesAtAPosition.get() > 2);

            // When the model is shut down
            CompletableFuture<Void> shutdown = CompletableFuture.runAsync(catchup::shutdown);

            // Then the shutdown returns, and the takeover gives way to it without resuming the subscription
            assertThat(shutdown).as("shutdown").succeedsWithin(WAIT);
            assertThat(takeover).as("the takeover").succeedsWithin(WAIT);
            assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at").isEmpty();
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            catchup.shutdown();
        }
    }

    @Test
    void a_takeover_whose_resume_the_wrapped_model_refuses_thousands_of_times_holds_no_more_subscriptions_open_at_the_last_refusal_than_at_the_first_retry_and_resumes_at_the_new_live_start_once_the_wrapped_model_takes_it() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        LiveSubscriptions live = new LiveSubscriptions();
        @Nullable Throwable failure = null;
        try {
            // Given a subscription handed over to the wrapped model, and an event written after the live start it went live from
            subscribeAndHandOver(catchup);
            reader.head = 4;
            // And virtual time, with the subscriptions made on this thread that are still open counted
            VirtualTimeScheduler time = VirtualTimeScheduler.getOrSet();
            live.countOn(Thread.currentThread());
            // And a wrapped model that refuses every resume of the takeover while it holds the subscription paused
            List<Integer> openAtEachResume = new CopyOnWriteArrayList<>();
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);
            beforeEveryResumeAtAPosition(wrapped, () -> openAtEachResume.add(live.open()));

            // When the wrapped model loses the live start as it opens at it, and refuses thousands of resumes of the takeover
            wrapped.opensAndLosesTheLiveStart();
            advanceUntilRefused(wrapped, time, REFUSALS);

            // Then the takeover holds no more subscriptions open at its last refused resume than at its first retry
            assertThat(openAtEachResume.getLast()).as("subscriptions open at the last of %d refused resumes, against %d at the first retry", openAtEachResume.size(), openAtEachResume.get(1))
                    .isLessThanOrEqualTo(openAtEachResume.get(1));

            // And once the wrapped model takes the resume, the takeover resumes the subscription at the new live start
            wrapped.everyResumeAtAPositionThrows = null;
            time.advanceTimeBy(Duration.ofSeconds(1));
            assertAll(
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the new live start").containsExactly(wrapped.issued.get(1)),
                    () -> assertThat(wrapped.isRunning(ID)).as("running on the wrapped model").isTrue(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("the history again, now with the event written in the gap").containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4")
            );
            wrapped.deliver(liveEvent("e5", 5));
            assertThat(received).as("the resumed subscription delivers what is written after it").endsWith("e4", "e5");
        } catch (Throwable t) {
            failure = t;
            throw t;
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            try {
                catchup.shutdown();
            } catch (Throwable shutdownFailure) {
                // Keeps the test's own failure when the shutdown fails too, as cancelling a retry chain nested once per refusal can
                if (failure == null) {
                    throw shutdownFailure;
                }
                failure.addSuppressed(shutdownFailure);
            } finally {
                live.close();
                VirtualTimeScheduler.reset();
            }
        }
    }

    @Test
    void a_cancel_while_the_wrapped_model_keeps_refusing_the_resume_of_a_takeover_ends_the_retries_and_leaves_no_subscription_open() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        LiveSubscriptions live = new LiveSubscriptions();
        try {
            // Given a takeover whose every resume the wrapped model refuses while it holds the subscription paused, under
            // virtual time, with the subscriptions made on this thread that are still open counted
            subscribeAndHandOver(catchup);
            VirtualTimeScheduler time = VirtualTimeScheduler.getOrSet();
            live.countOn(Thread.currentThread());
            wrapped.everyResumeAtAPositionThrows = new SubscriptionAlreadyRunningException(ID);
            wrapped.opensAndLosesTheLiveStart();
            advanceUntilRefused(wrapped, time, 10);
            int refusedBeforeTheCancel = wrapped.refusedResumesAtAPosition.get();

            // When the subscription is cancelled
            CompletableFuture<Void> cancel = catchup.cancelSubscription(ID).toFuture();
            time.advanceTimeBy(Duration.ofMinutes(1));

            // Then the takeover tries no resume after the cancel, and leaves no subscription open
            assertAll(
                    () -> assertThat(cancel).as("cancel").isCompleted(),
                    () -> assertThat(wrapped.refusedResumesAtAPosition).as("resumes the wrapped model refused").hasValue(refusedBeforeTheCancel),
                    () -> assertThat(live.open()).as("subscriptions left open").isZero(),
                    () -> assertThat(wrapped.cancelled).as("cancelled on the wrapped model").containsExactly(ID),
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at").isEmpty(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isFalse()
            );
        } finally {
            wrapped.everyResumeAtAPositionThrows = null;
            try {
                catchup.shutdown();
            } finally {
                live.close();
                VirtualTimeScheduler.reset();
            }
        }
    }

    private static void advanceUntilRefused(LosingLiveStartModel wrapped, VirtualTimeScheduler time, int refusals) {
        for (int step = 0; step < refusals * 10 && wrapped.refusedResumesAtAPosition.get() < refusals; step++) {
            time.advanceTimeBy(Duration.ofMillis(100));
        }
        assertThat(wrapped.refusedResumesAtAPosition).as("resumes the wrapped model refused").hasValueGreaterThanOrEqualTo(refusals);
    }

    private static void beforeEveryResumeAtAPosition(LosingLiveStartModel wrapped, Runnable action) {
        wrapped.beforeTheNextResumeAtAPosition = () -> {
            action.run();
            beforeEveryResumeAtAPosition(wrapped, action);
        };
    }

    // Counts the subscriptions to non-fusing operators made on one thread that have not completed, failed or been cancelled yet. Under
    // virtual time the catch-up subscribes on the thread that advances the time, so no other thread is counted.
    private static final class LiveSubscriptions implements AutoCloseable {
        private static final String HOOK = "live-subscriptions";
        private final AtomicInteger open = new AtomicInteger();

        void countOn(Thread thread) {
            Hooks.onEachOperator(HOOK, Operators.<Object>lift(operator -> !(operator instanceof Fuseable),
                    (operator, subscriber) -> Thread.currentThread() == thread ? new Counted<>(subscriber, open) : subscriber));
        }

        int open() {
            return open.get();
        }

        @Override
        public void close() {
            Hooks.resetOnEachOperator(HOOK);
        }

        private static final class Counted<T> implements CoreSubscriber<T>, org.reactivestreams.Subscription {
            private final CoreSubscriber<? super T> actual;
            private final AtomicInteger open;
            private final AtomicBoolean ended = new AtomicBoolean();
            private volatile org.reactivestreams.@Nullable Subscription upstream;

            Counted(CoreSubscriber<? super T> actual, AtomicInteger open) {
                this.actual = actual;
                this.open = open;
                open.incrementAndGet();
            }

            @Override
            public Context currentContext() {
                return actual.currentContext();
            }

            @Override
            public void onSubscribe(org.reactivestreams.Subscription subscription) {
                upstream = subscription;
                actual.onSubscribe(this);
            }

            @Override
            public void onNext(T value) {
                actual.onNext(value);
            }

            @Override
            public void onError(Throwable error) {
                end();
                actual.onError(error);
            }

            @Override
            public void onComplete() {
                end();
                actual.onComplete();
            }

            @Override
            public void request(long n) {
                requireNonNull(upstream).request(n);
            }

            @Override
            public void cancel() {
                end();
                requireNonNull(upstream).cancel();
            }

            private void end() {
                if (ended.compareAndSet(false, true)) {
                    open.decrementAndGet();
                }
            }
        }
    }

    private void subscribeAndHandOver(ReactorStreamCatchupSubscriptionModel catchup) {
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
        assertThat(received).as("history replayed").containsExactly("e1", "e2", "e3");
    }

    // The first resume of the takeover runs on the thread that reports the loss, and a refused one is retried elsewhere
    private static CompletableFuture<Void> losesTheLiveStartOnAThreadOfItsOwn(LosingLiveStartModel wrapped) {
        return CompletableFuture.runAsync(wrapped::opensAndLosesTheLiveStart, runnable -> Thread.ofPlatform().daemon().start(runnable));
    }

    private static CloudEvent liveEvent(String id, long position) {
        return OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build(), position);
    }
}
