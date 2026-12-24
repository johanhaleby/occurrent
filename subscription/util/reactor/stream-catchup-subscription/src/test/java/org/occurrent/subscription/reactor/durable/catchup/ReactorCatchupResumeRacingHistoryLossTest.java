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
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.LosingLiveStartModel;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A resume of a catch-up subscription resumes the wrapped model without holding anything that keeps the wrapped model
 * from reporting a loss of history meanwhile. A loss that no replay can take over, recorded after the resume found none
 * and before the wrapped model resumed, refuses that resume and leaves the subscription paused.
 * <p>
 * A resume on a stopped model starts the wrapped model first. A resume overtaken meanwhile by a cancel and a subscribe
 * of the id is refused and the replacement stays paused.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(30)
class ReactorCatchupResumeRacingHistoryLossTest {

    private static final String ID = "sub";
    private static final Duration WAIT = Duration.ofSeconds(5);

    private final ScriptedReader reader = new ScriptedReader();
    private final List<String> received = new CopyOnWriteArrayList<>();

    @Test
    void a_resume_during_which_the_wrapped_model_loses_the_history_for_good_is_refused_and_leaves_the_subscription_paused() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription handed over to the wrapped model and then paused
            catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
            assertThat(received).as("history replayed").containsExactly("e1", "e2", "e3");
            catchup.pauseSubscription(ID);
            // And a wrapped model that, once asked to resume and before it does, reports a loss that no replay can take over
            wrapped.beforeTheNextResume = () -> wrapped.losesTheHistoryFrom(ID, new StringBasedCheckpoint("a later lost position"));

            // When the subscription is resumed
            Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));
            boolean pausedAfterTheResume = wrapped.isPaused(ID);
            wrapped.deliver(liveEvent("e4", 4));
            Throwable thrownByAFurtherResume = catchThrowable(() -> catchup.resumeSubscription(ID));
            wrapped.deliver(liveEvent("e5", 5));

            // Then the resume is refused, and nothing written after the loss reaches the action
            assertAll(
                    () -> assertThat(wrapped.takeOversRun).as("losses the catch-up recorded").hasValue(1),
                    () -> assertThat(thrown).as("what the resume throws").isInstanceOf(CatchupCannotResumeException.class),
                    () -> assertThat(pausedAfterTheResume).as("paused on the wrapped model after the resume").isTrue(),
                    () -> assertThat(thrownByAFurtherResume).as("what a further resume throws").isInstanceOf(CatchupCannotResumeException.class),
                    () -> assertThat(wrapped.resumedWhereItWasHeld).as("resumes that reached the wrapped model").hasValue(1),
                    () -> assertThat(received).as("events the action got").containsExactly("e1", "e2", "e3")
            );
        } finally {
            catchup.shutdown();
        }
    }

    @Test
    void a_subscribe_of_the_id_is_refused_until_the_pause_of_a_refused_resume_has_returned_so_the_pause_never_reaches_a_replacement() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> receivedByTheReplacement = new CopyOnWriteArrayList<>();
        Runnable subscribeTheReplacement = () -> catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> receivedByTheReplacement.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
        AtomicBoolean cancelledBeforeThePause = new AtomicBoolean();
        AtomicReference<Throwable> thrownBySubscribeBeforeThePause = new AtomicReference<>();
        try {
            // Given a subscription handed over to the wrapped model and then paused
            catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
            catchup.pauseSubscription(ID);
            // And a wrapped model that, once asked to resume and before it does, reports a loss that no replay can take over
            wrapped.beforeTheNextResume = () -> {
                wrapped.losesTheHistoryFrom(ID, new StringBasedCheckpoint("a later lost position"));
                // And, once asked to pause after that and before it does, the id is cancelled and subscribed again
                wrapped.beforeTheNextPause = () -> {
                    catchup.cancelSubscription(ID).block(WAIT);
                    cancelledBeforeThePause.set(true);
                    thrownBySubscribeBeforeThePause.set(catchThrowable(subscribeTheReplacement::run));
                };
            };

            // When the subscription is resumed, and the id is subscribed once the resume returned if it was refused before
            Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));
            if (thrownBySubscribeBeforeThePause.get() != null) {
                subscribeTheReplacement.run();
            }
            wrapped.deliver(liveEvent("e4", 4));

            // Then the replacement receives what is written after it subscribed
            assertAll(
                    () -> assertThat(cancelledBeforeThePause).as("cancelled before the pause ran").isTrue(),
                    () -> assertThat(thrown).as("what the resume throws").isInstanceOf(CatchupCannotResumeException.class),
                    () -> assertThat(receivedByTheReplacement).as("events the replacement got").containsExactly("e1", "e2", "e3", "e4"),
                    () -> assertThat(thrownBySubscribeBeforeThePause.get()).as("what a subscribe before the pause returned throws")
                            .isInstanceOf(DuplicateSubscriptionIdException.class)
            );
        } finally {
            catchup.shutdown();
        }
    }

    @Test
    void a_subscribe_of_the_id_is_refused_until_a_resume_inside_the_wrapped_model_has_returned_so_the_resume_never_reaches_a_paused_replacement() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        List<String> receivedByTheReplacement = new CopyOnWriteArrayList<>();
        Runnable subscribeTheReplacement = () -> catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> receivedByTheReplacement.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicReference<Throwable> thrownBySubscribe = new AtomicReference<>();
        try {
            // Given a subscription handed over to the wrapped model and then paused
            catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
            catchup.pauseSubscription(ID);
            // And a wrapped model that, once asked to resume and before it does, has the id cancelled, subscribed again and paused
            wrapped.beforeTheNextResume = () -> {
                catchup.cancelSubscription(ID).block(WAIT);
                cancelled.set(true);
                thrownBySubscribe.set(catchThrowable(subscribeTheReplacement::run));
                if (thrownBySubscribe.get() == null) {
                    catchup.pauseSubscription(ID);
                }
            };

            // When the subscription is resumed, and the id is subscribed and paused once the resume returned if it was refused before
            Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));
            if (thrownBySubscribe.get() != null) {
                subscribeTheReplacement.run();
                catchup.pauseSubscription(ID);
            }
            wrapped.deliver(liveEvent("e4", 4));

            // Then the replacement stays paused and gets nothing written after its pause
            assertAll(
                    () -> assertThat(cancelled).as("cancelled before the resume ran").isTrue(),
                    () -> assertThat(receivedByTheReplacement).as("events the replacement got").containsExactly("e1", "e2", "e3"),
                    () -> assertThat(wrapped.isPaused(ID)).as("replacement paused on the wrapped model").isTrue(),
                    () -> assertThat(thrownBySubscribe.get()).as("what a subscribe before the resume returned throws")
                            .isInstanceOf(DuplicateSubscriptionIdException.class),
                    () -> assertThat(thrown).as("what the resume throws").isInstanceOf(UnknownSubscriptionException.class)
            );
        } finally {
            catchup.shutdown();
        }
    }

    @Test
    void a_resume_that_the_wrapped_model_fails_with_an_undeclared_checked_exception_leaves_the_id_free_to_subscribe_after_a_cancel() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        Runnable subscribe = () -> catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
        try {
            // Given a subscription handed over to the wrapped model and then paused
            subscribe.run();
            catchup.pauseSubscription(ID);
            // And a wrapped model whose next resume throws a checked exception it does not declare
            IOException failure = new IOException("resume failed");
            wrapped.beforeTheNextResume = () -> throwSneakily(failure);

            // When the subscription is resumed, then cancelled and subscribed again
            Throwable thrown = catchThrowable(() -> catchup.resumeSubscription(ID));
            catchup.cancelSubscription(ID).block(WAIT);
            Throwable thrownBySubscribe = catchThrowable(subscribe::run);

            // Then no resume is left counted against the id
            assertAll(
                    () -> assertThat(thrown).as("what the resume throws").isSameAs(failure),
                    () -> assertThat(thrownBySubscribe).as("what the subscribe after the cancel throws").isNull()
            );
        } finally {
            catchup.shutdown();
        }
    }

    @Test
    void a_resume_overtaken_by_a_cancel_and_a_subscribe_of_the_id_while_it_starts_a_stopped_model_is_refused_and_leaves_the_replacement_paused() throws Exception {
        StallingStartModel wrapped = new StallingStartModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription handed over to the wrapped model, then paused, on a stopped model
            catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId()))).waitUntilStarted().block(WAIT);
            catchup.pauseSubscription(ID);
            catchup.stop();

            // When a resume stalls in the wrapped start, and the id is cancelled and subscribed again meanwhile
            assertResumeOvertakenByAReplacementIsRefused(catchup, wrapped);
        } finally {
            wrapped.releaseStart.countDown();
            catchup.shutdown();
        }
    }

    @Test
    void a_resume_of_an_id_only_the_wrapped_model_holds_is_refused_when_the_id_is_cancelled_and_subscribed_while_it_starts_a_stopped_model() throws Exception {
        StallingStartModel wrapped = new StallingStartModel();
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription that the wrapped model holds paused and the catch-up has no record of, on a stopped model
            wrapped.subscribe(ID, null, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> Mono.empty());
            wrapped.pauseSubscription(ID);
            catchup.stop();

            // When a resume stalls in the wrapped start, and the id is cancelled and subscribed again meanwhile
            assertResumeOvertakenByAReplacementIsRefused(catchup, wrapped);
        } finally {
            wrapped.releaseStart.countDown();
            catchup.shutdown();
        }
    }

    private void assertResumeOvertakenByAReplacementIsRefused(ReactorStreamCatchupSubscriptionModel catchup, StallingStartModel wrapped) throws Exception {
        List<String> receivedByTheReplacement = new CopyOnWriteArrayList<>();
        wrapped.stallsStart = true;
        CompletableFuture<Throwable> resume = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.resumeSubscription(ID)));
        assertThat(wrapped.startAsked.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).as("the resume started the wrapped model").isTrue();
        catchup.cancelSubscription(ID).block(WAIT);
        catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> Mono.fromRunnable(() -> receivedByTheReplacement.add(cloudEvent.getId())));
        wrapped.releaseStart.countDown();
        Throwable thrown = resume.get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        boolean pausedAfterTheResume = catchup.isPaused(ID);
        wrapped.deliver(liveEvent("e4", 4));
        List<String> receivedBeforeItsOwnResume = List.copyOf(receivedByTheReplacement);
        Throwable thrownByItsOwnResume = catchThrowable(() -> catchup.resumeSubscription(ID).waitUntilStarted().block(WAIT));
        wrapped.deliver(liveEvent("e5", 5));

        // Then the overtaken resume is refused, and the replacement runs only once resumed by a resume of its own
        assertAll(
                () -> assertThat(thrown).as("what the overtaken resume throws").isInstanceOf(UnknownSubscriptionException.class),
                () -> assertThat(pausedAfterTheResume).as("replacement paused after the overtaken resume").isTrue(),
                () -> assertThat(receivedBeforeItsOwnResume).as("events the replacement got before its own resume").isEmpty(),
                () -> assertThat(thrownByItsOwnResume).as("what the replacement's own resume throws").isNull(),
                () -> assertThat(receivedByTheReplacement).as("events the replacement got").containsExactly("e1", "e2", "e3", "e5")
        );
    }

    // Holds a start(..) inside the wrapped model until the test releases it
    private static final class StallingStartModel extends LosingLiveStartModel {
        private final CountDownLatch startAsked = new CountDownLatch(1);
        private final CountDownLatch releaseStart = new CountDownLatch(1);
        private volatile boolean stallsStart;

        private StallingStartModel() {
            super(true);
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            super.start(resumeSubscriptionsAutomatically);
            if (!stallsStart) {
                return;
            }
            startAsked.countDown();
            try {
                if (!releaseStart.await(WAIT.toMillis() * 2, TimeUnit.MILLISECONDS)) {
                    throw new AssertionError("The start was never released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("Interrupted while the start was stalled", e);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void throwSneakily(Throwable failure) throws T {
        throw (T) failure;
    }

    private static CloudEvent liveEvent(String id, long position) {
        return OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build(), position);
    }
}
