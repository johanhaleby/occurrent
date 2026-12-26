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

package org.occurrent.subscription.blocking.competingconsumers;

import io.cloudevents.CloudEvent;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerStatus.State;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.HistoryLossMessages;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

/**
 * What {@link CompetingConsumerSubscriptionModel#competingConsumerStatus(String)} reports for a subscription on this
 * node. A subscription is failing exactly when something keeps it from where it belongs here: the wrapped model refused
 * to start it and this node gave it up, the wrapped model refused to resume it from its position and this node holds it
 * paused, or a call that was tried again failed with no success since. Standing by for a lease another node holds, a
 * pause by the user and a stopped model are where it belongs, so they are not failing.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CompetingConsumerReportsItsStatusTest {

    private static final String NODE = "node";
    private static final String ID = "subscription";
    private static final Duration EVENTUALLY = Duration.ofSeconds(10);

    private final Wrapped wrapped = new Wrapped();
    private final Strategy strategy = new Strategy();
    private final CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(new ReportingRefusals(wrapped), strategy);

    @AfterEach
    void shutdown() {
        wrapped.pausesFail = false;
        wrapped.resumesFail = false;
        strategy.releasesFail = false;
        wrapped.reportsPausedAsRunning = false;
        wrapped.pauseFailureMessage = "The wrapped model's pause fails";
        strategy.hasLockFails = false;
        strategy.hasLockError = null;
        wrapped.pauseGate = null;
        wrapped.isRunningGate.set(null);
        strategy.unregisterGate = null;
        strategy.registerGate = null;
        strategy.hasLockWaitsForTheUnregister = false;
        model.shutdown();
    }

    @Test
    void reports_a_subscription_that_runs_under_the_lease_this_node_holds_as_lease_held_and_not_failing() {
        strategy.grantOnRegister = true;

        subscribe();

        CompetingConsumerStatus status = status();
        assertThat(status.state()).isEqualTo(State.LEASE_HELD);
        assertThat(status.subscriptionId()).isEqualTo(ID);
        assertThat(status.subscriberId()).isEqualTo(NODE);
        assertThat(status.isFailing()).as("failing").isFalse();
    }

    @Test
    void reports_a_subscription_that_waits_for_a_lease_another_node_holds_as_standby_and_not_failing() {
        strategy.grantOnRegister = false;

        subscribe();

        assertThat(status().state()).isEqualTo(State.STANDBY);
        assertThat(status().isFailing()).as("failing").isFalse();
    }

    @Test
    void reports_a_subscription_whose_lease_this_node_lost_as_standby_and_not_failing() {
        strategy.grantOnRegister = true;
        subscribe();

        strategy.holders.remove(ID);
        model.onConsumeProhibited(ID, NODE);

        assertThat(model.isPaused(ID)).as("paused, which is how the model reports a lost lease").isTrue();
        assertThat(status().state()).isEqualTo(State.STANDBY);
        assertThat(status().isFailing()).as("failing").isFalse();
    }

    @Test
    void reports_a_subscription_the_user_paused_as_paused_and_not_failing_until_the_user_resumes_it() {
        strategy.grantOnRegister = true;
        subscribe();

        model.pauseSubscription(ID);

        assertThat(status().state()).isEqualTo(State.PAUSED);
        assertThat(status().isFailing()).as("failing").isFalse();

        model.resumeSubscription(ID);

        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing").isFalse();
    }

    @Test
    void reports_every_subscription_as_stopped_and_not_failing_while_the_model_is_stopped_until_it_is_started() {
        strategy.grantOnRegister = true;
        subscribe();

        model.stop();

        assertThat(status().state()).isEqualTo(State.STOPPED);
        assertThat(status().isFailing()).as("failing").isFalse();

        model.start();

        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
    }

    @Test
    void reports_nothing_for_an_id_it_does_not_know_and_lists_the_statuses_of_the_ones_it_knows_ordered_by_id() {
        strategy.grantOnRegister = true;
        model.subscribe(NODE, "b", null, StartAt.subscriptionModelDefault(), __ -> {
        });
        model.subscribe(NODE, "a", null, StartAt.subscriptionModelDefault(), __ -> {
        });

        assertThat(model.competingConsumerStatus("unknown")).isEmpty();
        assertThat(model.competingConsumerStatuses()).extracting(CompetingConsumerStatus::subscriptionId).containsExactly("a", "b");
    }

    @Test
    void reports_a_pause_in_the_wrapped_model_that_keeps_failing_as_failing_since_its_first_failure_and_not_failing_once_it_works() {
        // Given a subscription that lost its lease, whose pause in the wrapped model fails every time it is tried
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.pausesFail = true;
        strategy.holders.remove(ID);

        // When
        model.onConsumeProhibited(ID, NODE);

        // Then it stays on standby, which is where it belongs, but it is failing, and the failing is not forgotten between tries
        CompetingConsumerStatus first = awaitFailing();
        assertThat(first.state()).isEqualTo(State.STANDBY);
        assertThat(first.failure().cause()).hasMessageContaining("pause fails");
        int pausesSoFar = wrapped.pauseCalls.get();
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(wrapped.pauseCalls.get()).as("pauses tried").isGreaterThanOrEqualTo(pausesSoFar + 2));
        CompetingConsumerStatus later = status();
        assertThat(later.isFailing()).as("failing while the pause still fails").isTrue();
        assertThat(later.failure().since()).as("since").isEqualTo(first.failure().since());

        // When the wrapped model pauses it
        wrapped.pausesFail = false;

        // Then
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(status().isFailing()).as("failing").isFalse());
        assertThat(status().state()).isEqualTo(State.STANDBY);
        assertThat(wrapped.isPaused(ID)).as("paused in the wrapped model").isTrue();
    }

    @Test
    void reports_a_lease_strategy_that_cannot_answer_for_a_granted_lease_as_failing_on_standby_and_as_lease_held_once_it_answers() {
        // Given a waiting subscription whose strategy fails when asked whether the granted lease is still held
        strategy.grantOnRegister = false;
        subscribe();
        strategy.hasLockFails = true;
        strategy.holders.add(ID);

        // When
        model.onConsumeGranted(ID, NODE);

        // Then
        CompetingConsumerStatus failing = awaitFailing();
        assertThat(failing.state()).isEqualTo(State.STANDBY);
        assertThat(failing.failure().cause()).hasMessageContaining("hasLock fails");

        // When the strategy answers again
        strategy.hasLockFails = false;

        // Then the try runs the subscription, and it is no longer failing
        // The try clears the failure after it has run the subscription, so LEASE_HELD can show for a moment with it
        await().atMost(EVENTUALLY).untilAsserted(() -> {
            assertThat(status().state()).isEqualTo(State.LEASE_HELD);
            assertThat(status().isFailing()).as("failing").isFalse();
        });
    }

    @Test
    void reports_a_subscription_whose_lease_strategy_throws_an_error_when_asked_for_the_lease_as_standby_and_lists_it() {
        // Given a subscription that runs under the lease this node holds
        strategy.grantOnRegister = true;
        subscribe();
        assertThat(status().state()).as("state before the strategy throws").isEqualTo(State.LEASE_HELD);

        // When the strategy throws an Error instead of answering whether the lease is held
        strategy.hasLockError = new AssertionError("The lease strategy's hasLock throws an Error");

        // Then the lease counts as not held, and neither read throws
        assertThatCode(() -> model.competingConsumerStatus(ID)).as("reading the status").doesNotThrowAnyException();
        assertThat(status().state()).isEqualTo(State.STANDBY);
        assertThatCode(model::competingConsumerStatuses).as("listing the statuses").doesNotThrowAnyException();
        assertThat(model.competingConsumerStatuses()).extracting(CompetingConsumerStatus::subscriptionId, CompetingConsumerStatus::state).containsExactly(tuple(ID, State.STANDBY));
    }

    @Test
    void forgets_the_failure_of_a_subscription_when_it_is_cancelled() {
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.pausesFail = true;
        strategy.holders.remove(ID);
        model.onConsumeProhibited(ID, NODE);
        awaitFailing();

        model.cancelSubscription(ID);

        assertThat(model.competingConsumerStatus(ID)).isEmpty();
        assertThat(model.competingConsumerStatuses()).isEmpty();
    }

    @Test
    void reports_a_subscription_the_wrapped_model_refused_to_start_as_given_up_and_failing_with_the_refusal() {
        // Given
        strategy.grantOnRegister = true;
        subscribe();

        // When the wrapped model refuses the start after subscribe returned
        wrapped.refuse(ID);

        // Then
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).as("status").isPresent());
        CompetingConsumerStatus status = status();
        assertThat(status.state()).isEqualTo(State.GIVEN_UP);
        assertThat(status.isFailing()).as("failing").isTrue();
        assertThat(status.failure().cause()).isInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("Refused the start of " + ID);
        assertThat(model.subscriptionIds()).as("subscription ids, the id is free").doesNotContain(ID);
        assertThat(model.competingConsumerStatuses()).as("statuses").containsExactly(status);
    }

    @Test
    void reports_a_refused_start_as_failing_with_the_refusal_and_not_given_up_while_the_call_that_holds_the_subscription_has_not_returned() throws Exception {
        // Given a pause by the user that waits inside the wrapped model, holding the subscription
        strategy.grantOnRegister = true;
        subscribe();
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        wrapped.pauseGate = new Gate(inside, release);
        Thread pause = new Thread(() -> {
            try {
                model.pauseSubscription(ID);
            } catch (RuntimeException ignored) {
                // The subscription is refused while the pause waits, so nothing is left for it to pause
            }
        });
        pause.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the pause is inside the wrapped model").isTrue();

            // When the wrapped model refuses the start meanwhile
            wrapped.refuse(ID);

            // Then it is reported at once as the failure of the subscription, which the pause that holds the subscription cannot hold up, and it is not given up while the id is still in use
            assertThat(pause.isAlive()).as("the pause still waits").isTrue();
            await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::isFailing).contains(true));
            CompetingConsumerStatus failing = status();
            assertThat(failing.state()).as("state while the id is in use").isNotEqualTo(State.GIVEN_UP);
            assertThat(failing.failure().cause()).isInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("Refused the start of " + ID);
            assertThat(model.subscriptionIds()).as("subscription ids, the id is in use").contains(ID);
        } finally {
            release.countDown();
            pause.join(10_000);
        }
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.subscriptionIds()).as("subscription ids, once the pause returned").doesNotContain(ID));
        assertThat(status().state()).isEqualTo(State.GIVEN_UP);
        assertThat(status().isFailing()).as("failing").isTrue();
    }

    @Test
    void stops_reporting_a_given_up_subscription_when_the_id_is_subscribed_again_and_reports_the_new_one() {
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.refuse(ID);
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::state).contains(State.GIVEN_UP));

        subscribe();

        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing").isFalse();
        assertThat(model.competingConsumerStatuses()).as("statuses").hasSize(1);
    }

    @Test
    void stops_reporting_a_given_up_subscription_when_the_id_is_subscribed_again_and_that_subscribe_fails() {
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.refuse(ID);
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::state).contains(State.GIVEN_UP));
        wrapped.subscribesFail = true;

        assertThatThrownBy(this::subscribe).isInstanceOf(IllegalStateException.class);

        assertThat(model.competingConsumerStatus(ID)).as("the id of a subscribe that failed is unknown, not given up").isEmpty();
    }

    @Test
    void stops_reporting_a_given_up_subscription_when_it_is_cancelled_although_nothing_else_knows_the_id() {
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.refuse(ID);
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::state).contains(State.GIVEN_UP));
        assertThat(model.subscriptionIds()).as("subscription ids").doesNotContain(ID);

        model.cancelSubscription(ID);

        assertThat(model.competingConsumerStatus(ID)).isEmpty();
        assertThat(model.competingConsumerStatuses()).isEmpty();
    }

    @Test
    void reports_nothing_once_the_model_is_shut_down_not_even_for_a_given_up_subscription() {
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.refuse(ID);
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::state).contains(State.GIVEN_UP));

        model.shutdown();

        assertThat(model.competingConsumerStatus(ID)).isEmpty();
        assertThat(model.competingConsumerStatuses()).isEmpty();
    }

    @Test
    void reports_a_subscription_held_paused_because_the_wrapped_model_refused_to_start_it_from_its_position_as_paused_and_failing_with_the_refusal() {
        // Given a waiting subscription whose lease is granted while the wrapped model refuses to start it from its position
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;

        // When
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);

        // Then it is held paused, and it is failing, which a pause by the user is not
        CompetingConsumerStatus status = status();
        assertThat(status.state()).isEqualTo(State.PAUSED);
        assertThat(status.isFailing()).as("failing").isTrue();
        assertThat(status.failure().cause()).isInstanceOf(CatchupCannotResumeException.class);
        assertThat(model.isPaused(ID)).as("paused").isTrue();
    }

    @Test
    void stops_reporting_the_refusal_of_a_held_subscription_once_the_user_resumes_it() {
        // Given
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        assertThat(status().isFailing()).as("failing while held").isTrue();
        wrapped.refusing = false;
        strategy.grantOnRegister = true;

        // When
        model.resumeSubscription(ID);

        // Then
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing").isFalse();
    }

    @Test
    void keeps_a_held_subscription_failing_when_the_user_resumes_it_and_the_wrapped_model_refuses_again() {
        // Given
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        strategy.grantOnRegister = true;

        // When
        assertThatThrownBy(() -> model.resumeSubscription(ID)).isInstanceOf(CatchupCannotResumeException.class);

        // Then
        assertThat(status().state()).isEqualTo(State.PAUSED);
        assertThat(status().isFailing()).as("failing").isTrue();
    }

    @Test
    void keeps_the_refusal_of_a_held_subscription_when_a_resume_throws_before_it_takes_effect_and_ends_it_once_a_later_resume_succeeds() {
        // Given a held subscription that the wrapped model also runs, and reports paused there
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        wrapped.refusing = false;
        wrapped.subscribePaused(ID, null, StartAt.subscriptionModelDefault(), __ -> {
        });
        wrapped.reportsPausedAsRunning = true;
        assertThat(status().isFailing()).as("failing while held").isTrue();

        // When a resume is refused since the wrapped model runs it
        assertThatThrownBy(() -> model.resumeSubscription(ID)).isInstanceOf(SubscriptionAlreadyRunningException.class);

        // Then the refusal is still its failure
        CompetingConsumerStatus status = status();
        assertThat(status.state()).isEqualTo(State.PAUSED);
        assertThat(status.isFailing()).as("failing after the refused resume").isTrue();
        assertThat(status.failure().cause()).isInstanceOf(CatchupCannotResumeException.class);

        // And a later resume that takes effect ends it
        wrapped.reportsPausedAsRunning = false;
        wrapped.cancelSubscription(ID);
        strategy.grantOnRegister = true;
        model.resumeSubscription(ID);
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing after the resume that took effect").isFalse();
    }

    @Test
    void keeps_the_refusal_of_a_held_subscription_while_a_resume_waits_before_it_takes_effect_and_ends_it_once_the_resume_completes() throws Exception {
        // Given a held subscription, and a resume that waits in its first call to the wrapped model
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        wrapped.refusing = false;
        strategy.grantOnRegister = true;
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        wrapped.isRunningGate.set(new Gate(inside, release));
        AtomicReference<@Nullable Throwable> resumeFailure = new AtomicReference<>();
        Thread resume = new Thread(() -> {
            try {
                model.resumeSubscription(ID);
            } catch (Throwable e) {
                resumeFailure.set(e);
            }
        });
        resume.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the resume is waiting in the wrapped model").isTrue();

            // When the status is read while the resume waits
            CompetingConsumerStatus whileWaiting = status();

            // Then the refusal is still its failure
            assertThat(whileWaiting.state()).isEqualTo(State.PAUSED);
            assertThat(whileWaiting.isFailing()).as("failing while the resume waits").isTrue();
            assertThat(whileWaiting.failure().cause()).isInstanceOf(CatchupCannotResumeException.class);
        } finally {
            release.countDown();
            resume.join(10_000);
        }

        // And it ends once the resume has completed
        assertThat(resumeFailure.get()).as("failure of the resume").isNull();
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing after the resume").isFalse();
    }

    @Test
    void forgets_the_refusal_of_a_held_subscription_when_it_is_cancelled_and_does_not_report_it_for_a_new_subscription_with_the_same_id() {
        // Given
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        assertThat(status().isFailing()).as("failing while held").isTrue();
        model.cancelSubscription(ID);
        wrapped.refusing = false;

        // When
        subscribe();
        model.pauseSubscription(ID);

        // Then
        assertThat(status().state()).isEqualTo(State.PAUSED);
        assertThat(status().isFailing()).as("failing, a pause by the user").isFalse();
    }

    @Test
    void reports_the_failure_of_the_latest_try_when_the_pause_that_keeps_failing_fails_differently_each_time() throws Exception {
        // Given a lost lease whose pause fails, and a try that fails differently from the call that failed first
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.pausesFail = true;
        strategy.holders.remove(ID);
        CountDownLatch secondTryIsAboutToWait = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        AtomicInteger tries = new AtomicInteger();
        model.runBeforeATryWaitsForItsBackoff(() -> {
            int waits = tries.incrementAndGet();
            if (waits == 1) {
                wrapped.pauseFailureMessage = "The wrapped model's pause fails again, differently";
            } else if (waits == 2) {
                secondTryIsAboutToWait.countDown();
                try {
                    goOn.await(30, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        try {
            // When the first try has failed, which the second try waiting for its backoff comes after
            model.onConsumeProhibited(ID, NODE);
            assertThat(secondTryIsAboutToWait.await(10, SECONDS)).as("the first try has failed").isTrue();

            // Then it is the failure of that try that is reported
            CompetingConsumerStatus status = status();
            assertThat(status.isFailing()).as("failing").isTrue();
            assertThat(status.failure().cause()).hasMessageContaining("differently");
        } finally {
            wrapped.pausesFail = false;
            goOn.countDown();
        }
    }

    @Test
    void does_not_report_a_try_that_waits_for_a_pause_in_the_wrapped_model_to_take_effect_as_failing() throws Exception {
        // Given a subscription that lost its lease and got it back while the wrapped model reports it running and paused, as a catch-up does until its replay has ended
        strategy.grantOnRegister = true;
        subscribe();
        strategy.holders.remove(ID);
        model.onConsumeProhibited(ID, NODE);
        assertThat(wrapped.isPaused(ID)).as("paused in the wrapped model").isTrue();
        wrapped.reportsPausedAsRunning = true;
        CountDownLatch thirdTryIsAboutToWait = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        AtomicInteger waits = new AtomicInteger();
        model.runBeforeATryWaitsForItsBackoff(() -> {
            if (waits.incrementAndGet() == 3) {
                thirdTryIsAboutToWait.countDown();
                try {
                    goOn.await(30, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        try {
            // When the lease is granted again, and the try is asked twice whether the pause has taken effect
            strategy.holders.add(ID);
            model.onConsumeGranted(ID, NODE);
            assertThat(thirdTryIsAboutToWait.await(10, SECONDS)).as("two tries have waited for the pause").isTrue();

            // Then
            assertThat(status().isFailing()).as("failing while the pause has not taken effect").isFalse();
        } finally {
            wrapped.reportsPausedAsRunning = false;
            goOn.countDown();
        }

        // And when the pause has taken effect, the subscription runs again
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(status().state()).isEqualTo(State.LEASE_HELD));
        assertThat(status().isFailing()).as("failing").isFalse();
    }

    @Test
    void reports_a_call_that_failed_while_the_subscription_was_made_as_failing_once_the_subscribe_returns() throws Exception {
        // Given a try that waits before it first runs, so the failure can be seen before any try has failed, and a lease strategy that cannot give back the lease while the subscribe makes the subscription
        CountDownLatch tryMayRun = new CountDownLatch(1);
        model.runBeforeATryWaitsForItsBackoff(() -> {
            try {
                tryMayRun.await(30, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        strategy.grantOnRegister = true;
        wrapped.resumesFail = true;
        strategy.releasesFail = true;

        try {
            // When
            subscribe();

            // Then
            CompetingConsumerStatus failing = status();
            assertThat(failing.isFailing()).as("failing before any try").isTrue();
            assertThat(failing.failure().cause()).hasMessageContaining("release fails");
        } finally {
            wrapped.resumesFail = false;
            strategy.releasesFail = false;
            tryMayRun.countDown();
        }
    }

    @Test
    void reports_a_call_that_failed_as_failing_from_the_moment_it_failed_until_the_try_that_follows_succeeds() throws Exception {
        // Given a try that waits before it first runs, so the failure can be seen before any try has failed
        CountDownLatch tryMayRun = new CountDownLatch(1);
        model.runBeforeATryWaitsForItsBackoff(() -> {
            try {
                tryMayRun.await(30, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.pausesFail = true;
        strategy.holders.remove(ID);

        try {
            // When the pause that follows the loss of the lease fails
            model.onConsumeProhibited(ID, NODE);

            // Then
            CompetingConsumerStatus failing = status();
            assertThat(failing.isFailing()).as("failing before any try").isTrue();
            assertThat(failing.failure().cause()).hasMessageContaining("pause fails");
        } finally {
            wrapped.pausesFail = false;
            tryMayRun.countDown();
        }

        // And when the try that follows succeeds
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(status().isFailing()).as("failing once the try succeeded").isFalse());
        assertThat(wrapped.isPaused(ID)).as("paused in the wrapped model").isTrue();
    }

    @Test
    void does_not_report_the_failure_of_a_try_for_a_subscription_that_was_cancelled_and_subscribed_again_with_the_same_ids_while_the_try_had_let_go_of_the_lock() throws Exception {
        // Given a try that waits before it first runs and then waits again once it has failed, so a status can be read in between
        CountDownLatch firstTryMayRun = new CountDownLatch(1);
        CountDownLatch waitsAgain = new CountDownLatch(1);
        CountDownLatch mayGoOn = new CountDownLatch(1);
        AtomicInteger waits = new AtomicInteger();
        model.runBeforeATryWaitsForItsBackoff(() -> {
            try {
                if (waits.incrementAndGet() == 1) {
                    firstTryMayRun.await(30, SECONDS);
                } else {
                    waitsAgain.countDown();
                    mayGoOn.await(30, SECONDS);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        // And a try whose pause fails, which cancels the subscription and subscribes it again once it has let go of the lock
        // of the subscription, where a cancel and a subscribe that follow it are free to run
        AtomicBoolean subscribedAgain = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> subscribingAgainFailed = new AtomicReference<>();
        model.runOnceAFailedTryHasLetGoOfTheLock(() -> {
            if (subscribedAgain.compareAndSet(false, true)) {
                try {
                    wrapped.pausesFail = false;
                    model.cancelSubscription(ID);
                    subscribe();
                } catch (Throwable e) {
                    subscribingAgainFailed.set(e);
                }
            }
        });
        strategy.grantOnRegister = true;
        subscribe();
        wrapped.pausesFail = true;
        strategy.holders.remove(ID);
        model.onConsumeProhibited(ID, NODE);

        try {
            // When the try runs and its pause fails
            firstTryMayRun.countDown();

            // Then the try has gone on, with the subscription cancelled and subscribed again, which does not fail
            assertThat(waitsAgain.await(30, SECONDS)).as("the try went on after it failed").isTrue();
            assertThat(subscribingAgainFailed.get()).as("the cancel and the subscribe that followed it").isNull();
            assertThat(subscribedAgain).as("subscribed again").isTrue();
            CompetingConsumerStatus status = status();
            assertThat(status.isFailing()).as("the new subscription is failing").isFalse();
            assertThat(status.failure()).as("failure of the new subscription").isNull();
        } finally {
            mayGoOn.countDown();
        }
    }

    @Test
    void does_not_report_the_refusal_of_a_subscription_that_was_held_and_resumed_when_the_user_pauses_it_later() {
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        wrapped.refusing = false;
        strategy.grantOnRegister = true;
        model.resumeSubscription(ID);

        model.pauseSubscription(ID);

        assertThat(status().state()).isEqualTo(State.PAUSED);
        assertThat(status().isFailing()).as("failing, a pause by the user").isFalse();
    }

    @Test
    void does_not_report_the_refusal_of_a_subscription_that_was_held_and_resumed_by_a_start_when_the_user_pauses_it_later() {
        strategy.grantOnRegister = false;
        subscribe();
        wrapped.refusing = true;
        strategy.holders.add(ID);
        model.onConsumeGranted(ID, NODE);
        wrapped.refusing = false;
        strategy.grantOnRegister = true;
        model.stop();
        model.start(true);

        model.pauseSubscription(ID);

        assertThat(status().state()).isEqualTo(State.PAUSED);
        assertThat(status().isFailing()).as("failing, a pause by the user").isFalse();
    }

    @Test
    void reports_a_refused_start_as_failing_with_the_refusal_and_not_given_up_until_its_lease_is_given_back() throws Exception {
        // Given a refused start whose forget waits for the lease strategy to take its registration back
        strategy.grantOnRegister = true;
        subscribe();
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        strategy.unregisterGate = new Gate(inside, release);
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        forget.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the forget is waiting for the lease strategy").isTrue();

            // Then it is reported as standby since the lease is being given back, with the refusal as the failure, and not as given up since the id is not free
            CompetingConsumerStatus givingBack = status();
            assertThat(givingBack.state()).as("state while the lease is given back").isEqualTo(State.STANDBY);
            assertThat(givingBack.failure().cause()).isInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("Refused the start of " + ID);
            assertThat(model.competingConsumerStatuses()).as("statuses").containsExactly(givingBack);
        } finally {
            release.countDown();
            forget.join(10_000);
        }
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
        assertThat(status().state()).isEqualTo(State.GIVEN_UP);
    }

    @Test
    void reads_the_statuses_without_waiting_for_a_lease_strategy_whose_hasLock_waits_behind_the_unregister_of_a_refused_start() throws Exception {
        // Given a subscription that runs, refused by the wrapped model, and a lease strategy that answers hasLock only after its unregister
        strategy.grantOnRegister = true;
        subscribe();
        assertThat(status().state()).as("state before the refusal").isEqualTo(State.LEASE_HELD);
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        strategy.unregisterGate = new Gate(inside, release);
        AtomicReference<@Nullable List<CompetingConsumerStatus>> statuses = new AtomicReference<>();
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        Thread reader = new Thread(() -> statuses.set(model.competingConsumerStatuses()));
        forget.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the forget is waiting for the lease strategy").isTrue();
            strategy.hasLockWaitsForTheUnregister = true;

            // When the statuses are read while the unregister has not answered
            reader.start();
            reader.join(5_000);

            // Then the read has returned, with the refusal as the failure
            assertThat(reader.isAlive()).as("the status read is waiting for the unregister").isFalse();
            assertThat(statuses.get()).as("statuses").singleElement().satisfies(status -> {
                assertThat(status.state()).as("state while the lease is given back").isEqualTo(State.STANDBY);
                assertThat(status.failure().cause()).isInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("Refused the start of " + ID);
            });
        } finally {
            release.countDown();
            forget.join(10_000);
            reader.join(10_000);
        }
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
    }

    @Test
    void throws_DuplicateSubscriptionIdException_for_a_subscribe_of_a_refused_id_while_its_lease_is_still_being_given_back() throws Exception {
        // Given a refused start whose forget waits for a lease strategy that stalls on the unregister
        strategy.grantOnRegister = true;
        subscribe();
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        strategy.unregisterGate = new Gate(inside, release);
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        Thread resubscribe = new Thread(() -> {
            try {
                subscribe();
            } catch (Throwable t) {
                subscribeFailure.set(t);
            }
        });
        forget.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the forget is waiting for the lease strategy").isTrue();

            // When the id is subscribed again meanwhile
            resubscribe.start();
            resubscribe.join(5_000);

            // Then the subscribe has thrown without waiting for the lease strategy, and the id is not reported as given up
            assertThat(resubscribe.isAlive()).as("the subscribe still waits for the lease strategy").isFalse();
            assertThat(subscribeFailure.get()).as("what the subscribe threw").isInstanceOf(DuplicateSubscriptionIdException.class);
            CompetingConsumerStatus givingBack = status();
            assertThat(givingBack.state()).as("state while the lease is given back").isNotEqualTo(State.GIVEN_UP);
            assertThat(givingBack.failure().cause()).isInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("Refused the start of " + ID);
        } finally {
            release.countDown();
            forget.join(10_000);
            resubscribe.join(10_000);
        }

        // And once the lease is given back the id is given up, and free to subscribe
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
        assertThat(status().state()).isEqualTo(State.GIVEN_UP);
        subscribe();
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing").isFalse();
        assertThat(model.subscriptionIds()).as("subscription ids").contains(ID);
    }

    @Test
    void keeps_the_lease_of_a_new_subscribe_when_the_unregister_that_failed_for_the_refused_one_is_tried_again() throws Exception {
        // Given a lease strategy whose unregister throws once, and a try to unregister again that waits until it is let go
        strategy.grantOnRegister = true;
        subscribe();
        CountDownLatch letTheTryGo = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> retry = new AtomicReference<>();
        model.runBeforeATryWaitsForItsBackoff(() -> {
            retry.set(Thread.currentThread());
            try {
                letTheTryGo.await(30, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        strategy.unregisterFailsOnce.set(true);

        try {
            // When the start is refused, and the id is subscribed again before the try has run
            wrapped.refuse(ID);
            await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).map(CompetingConsumerStatus::state).contains(State.GIVEN_UP));
            await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(retry.get()).as("the try to unregister again").isNotNull());
            subscribe();
            int unregisterCallsBeforeTheTry = strategy.unregisterCalls.get();

            // And the try runs
            letTheTryGo.countDown();
            Thread tryThread = retry.get();
            assertThat(tryThread).isNotNull();
            tryThread.join(10_000);

            // Then the new subscription keeps its lease and registration
            assertThat(tryThread.isAlive()).as("the try is alive").isFalse();
            assertThat(strategy.unregisterCalls.get()).as("unregister calls made by the try").isEqualTo(unregisterCallsBeforeTheTry);
            assertThat(strategy.holders).as("lease holders").contains(ID);
            assertThat(status().state()).isEqualTo(State.LEASE_HELD);
            assertThat(status().isFailing()).as("failing").isFalse();
        } finally {
            letTheTryGo.countDown();
        }
    }

    @Test
    void does_not_report_a_refused_start_as_given_up_when_it_is_cancelled_while_the_forget_has_not_returned() throws Exception {
        // Given a refused start whose forget waits for the lease strategy, holding the subscription's lock
        strategy.grantOnRegister = true;
        subscribe();
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch cancelWaits = new CountDownLatch(1);
        model.runBeforeACallWaitsForTheLock(cancelWaits::countDown);
        strategy.unregisterGate = new Gate(inside, release);
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        Thread cancel = new Thread(() -> model.cancelSubscription(ID));
        forget.start();
        try {
            assertThat(inside.await(10, SECONDS)).as("the forget is waiting for the lease strategy").isTrue();

            // When the id is cancelled meanwhile
            cancel.start();
            assertThat(cancelWaits.await(10, SECONDS)).as("the cancel waits for the subscription's lock").isTrue();
        } finally {
            // And the forget finishes
            release.countDown();
            forget.join(10_000);
            cancel.join(10_000);
        }

        // Then nothing is reported for the id
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
        assertThat(cancel.isAlive()).as("the cancel is alive").isFalse();
        assertThat(model.competingConsumerStatus(ID)).as("status").isEmpty();
        assertThat(model.competingConsumerStatuses()).as("statuses").isEmpty();
    }

    @Test
    void reports_the_new_subscription_and_not_given_up_when_the_id_is_subscribed_again_between_freeing_it_and_the_forget_finishing() throws Exception {
        // Given a subscription whose refused start is forgotten, and a subscribe of the same id that reserves it as soon as it is free
        strategy.grantOnRegister = true;
        subscribe();
        AtomicBoolean reservedInTheGap = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread subscribeAgain = new Thread(() -> {
            try {
                subscribe();
            } catch (Throwable t) {
                subscribeFailure.set(t);
            }
        });
        model.runOnceARefusedStartHasFreedTheId(() -> {
            subscribeAgain.start();
            // Parked on the subscription's lock, which the forget holds, so it has reserved the id: the reservation
            // comes before the first lock the subscribe takes
            try {
                await().atMost(EVENTUALLY).until(() -> subscribeAgain.getState() == Thread.State.WAITING);
                reservedInTheGap.set(true);
            } catch (ConditionTimeoutException ignored) {
                // Left false, which the assertion below reports
            }
        });

        // When the forget has freed the id, the subscribe has reserved it, and only then the forget goes on
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        forget.start();
        forget.join(30_000);
        if (subscribeAgain.getState() != Thread.State.NEW) {
            subscribeAgain.join(30_000);
        }

        // Then the status is the new subscription's
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
        assertThat(subscribeAgain.isAlive()).as("the subscribe is alive").isFalse();
        assertThat(reservedInTheGap).as("the subscribe reserved the id while the forget had given the lease back and freed the id, and had not finished").isTrue();
        assertThat(subscribeFailure.get()).as("the subscribe failed").isNull();
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(status().isFailing()).as("failing").isFalse();
        assertThat(model.competingConsumerStatuses()).as("statuses").hasSize(1);
    }

    @Test
    void reports_given_up_only_when_the_id_is_free_for_a_new_subscribe_from_the_moment_the_given_up_status_is_recorded() throws Exception {
        // Given a refused start, and an observer that starts reading the status as soon as the given-up status is recorded, while the id is not yet freed
        strategy.grantOnRegister = true;
        subscribe();
        AtomicReference<@Nullable State> observed = new AtomicReference<>();
        AtomicBoolean listedWhenGivenUp = new AtomicBoolean();
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread observer = new Thread(() -> {
            try {
                State state = model.competingConsumerStatus(ID).map(CompetingConsumerStatus::state).orElse(null);
                observed.set(state);
                if (state == State.GIVEN_UP) {
                    listedWhenGivenUp.set(model.subscriptionIds().contains(ID));
                    subscribe();
                }
            } catch (Throwable t) {
                subscribeFailure.set(t);
            }
        });
        model.runOnceAGivenUpStatusIsRecorded(() -> {
            observer.start();
            // Either the observer is held back by the monitor the hook runs under, or it has run to its end. Only then does the hook return.
            try {
                await().atMost(EVENTUALLY).until(() -> observer.getState() == Thread.State.BLOCKED || observer.getState() == Thread.State.TERMINATED);
            } catch (ConditionTimeoutException ignored) {
                // Left to the assertions below
            }
        });

        // When the refused start is forgotten
        Thread forget = new Thread(() -> wrapped.refuse(ID));
        forget.start();
        forget.join(30_000);
        if (observer.getState() != Thread.State.NEW) {
            observer.join(30_000);
        }

        // Then the observer saw the status as given up only with the id free, and could subscribe it
        assertThat(forget.isAlive()).as("the forget is alive").isFalse();
        assertThat(observer.isAlive()).as("the observer is alive").isFalse();
        assertThat(observed.get()).as("status the observer read").isEqualTo(State.GIVEN_UP);
        assertThat(listedWhenGivenUp).as("the id is listed in subscription ids while the status is given up").isFalse();
        assertThat(subscribeFailure.get()).as("the subscribe of the id the status reports as given up failed").isNull();
        assertThat(status().state()).isEqualTo(State.LEASE_HELD);
        assertThat(model.competingConsumerStatuses()).as("statuses").hasSize(1);
    }

    @Test
    void lists_a_subscription_with_its_failure_while_a_subscribe_is_still_making_it() throws Exception {
        // Given a subscribe held while it registers the subscription, so it is being made
        strategy.grantOnRegister = true;
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        strategy.registerGate = new Gate(inside, release);
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread subscribing = new Thread(() -> {
            try {
                subscribe();
            } catch (Throwable t) {
                subscribeFailure.set(t);
            }
        });
        subscribing.start();

        try {
            assertThat(inside.await(10, SECONDS)).as("the subscribe is registering the subscription").isTrue();

            // When the wrapped model reports a refusal of the start while the subscribe is making the subscription
            wrapped.reportRefusal(ID);

            // Then the status of the id is listed, with the failure
            List<CompetingConsumerStatus> statuses = model.competingConsumerStatuses();
            assertThat(statuses).as("statuses").extracting(CompetingConsumerStatus::subscriptionId).containsExactly(ID);
            assertThat(statuses.getFirst().isFailing()).as("failing").isTrue();
            assertThat(statuses.getFirst().failure().cause()).as("failure").isInstanceOf(UnsupportedStartAtException.class);
        } finally {
            release.countDown();
            subscribing.join(30_000);
        }
        assertThat(subscribing.isAlive()).as("the subscribe is alive").isFalse();
        assertThat(subscribeFailure.get()).as("the subscribe failed").isNull();
    }

    // Probabilistic. The test cannot force the interleaving, because the fixed code moves the id between the maps in one
    // step under the monitor, with no point between the two moves for a hook. It went red in 5 of 5 runs against the old
    // gather, which took the ids from the given-up and known subscriptions outside the monitor. A slower machine could
    // let the old gather through.
    @Test
    void lists_every_subscription_in_a_read_that_races_the_give_up_of_their_refused_starts() throws Exception {
        // Given many subscriptions that are given up, so that collecting them takes long, and many that run
        strategy.grantOnRegister = true;
        for (int i = 0; i < 1_500; i++) {
            String givenUp = "given-up-" + i;
            subscribe(givenUp);
            wrapped.refuse(givenUp);
        }
        List<String> running = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            String id = "running-" + i;
            subscribe(id);
            running.add(id);
        }
        AtomicInteger reads = new AtomicInteger();
        AtomicBoolean done = new AtomicBoolean();
        Set<String> missing = ConcurrentHashMap.newKeySet();
        AtomicReference<@Nullable Throwable> readFailure = new AtomicReference<>();
        Thread reader = new Thread(() -> {
            try {
                while (!done.get()) {
                    Set<String> listed = model.competingConsumerStatuses().stream().map(CompetingConsumerStatus::subscriptionId).collect(Collectors.toSet());
                    running.stream().filter(id -> !listed.contains(id)).forEach(missing::add);
                    reads.incrementAndGet();
                }
            } catch (Throwable t) {
                readFailure.set(t);
            }
        });
        reader.start();

        try {
            // When each of them is given up while the statuses are being read
            running.forEach(wrapped::refuse);
            int readsNow = reads.get();
            await().atMost(EVENTUALLY).until(() -> reads.get() >= readsNow + 2 || readFailure.get() != null);
        } finally {
            done.set(true);
            reader.join(30_000);
        }

        // Then every read listed every one of them, as running or as given up
        assertThat(reader.isAlive()).as("the reader is alive").isFalse();
        assertThat(readFailure.get()).as("the read failed").isNull();
        assertThat(missing).as("subscriptions a read left out while they were given up").isEmpty();
    }

    private void subscribe() {
        subscribe(ID);
    }

    private void subscribe(String subscriptionId) {
        model.subscribe(NODE, subscriptionId, null, StartAt.subscriptionModelDefault(), __ -> {
        });
    }

    private CompetingConsumerStatus status() {
        return model.competingConsumerStatus(ID).orElseThrow(() -> new AssertionError("expected a status for " + ID));
    }

    private CompetingConsumerStatus awaitFailing() {
        await().atMost(EVENTUALLY).untilAsserted(() -> assertThat(model.competingConsumerStatus(ID)).as("status").map(CompetingConsumerStatus::isFailing).contains(true));
        return status();
    }

    private record Gate(CountDownLatch inside, CountDownLatch release) {
        void pass() {
            inside.countDown();
            try {
                release.await(30, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // An in-memory model whose pause can fail or wait, whose start and resume can be refused from the position, and which
    // can refuse a start after subscribe returned, telling its listeners as a MongoDB model does
    private static final class Wrapped extends InMemorySubscriptionModel implements StartRefusalReportingSubscriptions {
        private final List<StartRefusalListener> listeners = new CopyOnWriteArrayList<>();
        private final AtomicInteger pauseCalls = new AtomicInteger();
        private volatile boolean pausesFail;
        private volatile boolean resumesFail;
        private volatile String pauseFailureMessage = "The wrapped model's pause fails";
        private volatile boolean reportsPausedAsRunning;
        private volatile boolean refusing;
        private volatile boolean subscribesFail;
        private volatile @Nullable Gate pauseGate;
        private final AtomicReference<@Nullable Gate> isRunningGate = new AtomicReference<>();

        private Wrapped() {
            super(RetryStrategy.none());
        }

        void refuse(String subscriptionId) {
            super.cancelSubscription(subscriptionId);
            reportRefusal(subscriptionId);
        }

        void reportRefusal(String subscriptionId) {
            listeners.forEach(listener -> listener.handleStartRefusal(subscriptionId, new UnsupportedStartAtException(StartAt.now(), "Refused the start of " + subscriptionId)));
        }

        @Override
        public synchronized Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            refuseFromThePosition();
            failIfSubscribesFail();
            return super.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public synchronized Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            refuseFromThePosition();
            failIfSubscribesFail();
            return super.subscribePaused(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            if (resumesFail) {
                throw new IllegalStateException("The wrapped model's resume fails");
            }
            refuseFromThePosition();
            return super.resumeSubscription(subscriptionId);
        }

        private void failIfSubscribesFail() {
            if (subscribesFail) {
                throw new IllegalStateException("The wrapped model cannot subscribe");
            }
        }

        private void refuseFromThePosition() {
            if (refusing) {
                throw HistoryLossMessages.cannotStartFrom(ID, (Checkpoint) () -> "stored position");
            }
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            pauseCalls.incrementAndGet();
            @Nullable Gate gate = pauseGate;
            if (gate != null) {
                gate.pass();
            }
            if (pausesFail) {
                throw new IllegalStateException(pauseFailureMessage);
            }
            super.pauseSubscription(subscriptionId);
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            @Nullable Gate gate = isRunningGate.getAndSet(null);
            if (gate != null) {
                gate.pass();
            }
            return super.isRunning(subscriptionId) || (reportsPausedAsRunning && isPaused(subscriptionId));
        }

        @Override
        public void addStartRefusalListener(StartRefusalListener listener) {
            listeners.add(listener);
        }

        @Override
        public void removeStartRefusalListener(StartRefusalListener listener) {
            listeners.remove(listener);
        }
    }

    private static final class ReportingRefusals extends CompetingOverInMemoryDelivery implements StartRefusalReportingSubscriptions {
        private final Wrapped reporting;

        private ReportingRefusals(Wrapped reporting) {
            super(reporting);
            this.reporting = reporting;
        }

        @Override
        public void addStartRefusalListener(StartRefusalListener listener) {
            reporting.addStartRefusalListener(listener);
        }

        @Override
        public void removeStartRefusalListener(StartRefusalListener listener) {
            reporting.removeStartRefusalListener(listener);
        }
    }

    private static final class Strategy implements CompetingConsumerStrategy {
        private final Set<String> holders = ConcurrentHashMap.newKeySet();
        private volatile boolean grantOnRegister;
        private volatile boolean hasLockFails;
        private volatile @Nullable Error hasLockError;
        private volatile boolean releasesFail;
        private volatile @Nullable Gate unregisterGate;
        private volatile @Nullable Gate registerGate;
        private volatile boolean hasLockWaitsForTheUnregister;
        private final AtomicBoolean unregisterFailsOnce = new AtomicBoolean();
        private final AtomicInteger unregisterCalls = new AtomicInteger();

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            @Nullable Gate gate = registerGate;
            if (gate != null) {
                gate.pass();
            }
            if (grantOnRegister) {
                holders.add(subscriptionId);
                return true;
            }
            return false;
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            unregisterCalls.incrementAndGet();
            if (unregisterFailsOnce.compareAndSet(true, false)) {
                throw new IllegalStateException("The lease strategy's unregister fails");
            }
            @Nullable Gate gate = unregisterGate;
            if (gate != null) {
                gate.pass();
            }
            holders.remove(subscriptionId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            if (releasesFail) {
                throw new IllegalStateException("The lease strategy's release fails");
            }
            holders.remove(subscriptionId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            @Nullable Gate gate = unregisterGate;
            if (hasLockWaitsForTheUnregister && gate != null) {
                gate.pass();
            }
            @Nullable Error error = hasLockError;
            if (error != null) {
                throw error;
            }
            if (hasLockFails) {
                throw new IllegalStateException("The lease strategy's hasLock fails");
            }
            return holders.contains(subscriptionId);
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
        }
    }
}
