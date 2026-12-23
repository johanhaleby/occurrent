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
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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
