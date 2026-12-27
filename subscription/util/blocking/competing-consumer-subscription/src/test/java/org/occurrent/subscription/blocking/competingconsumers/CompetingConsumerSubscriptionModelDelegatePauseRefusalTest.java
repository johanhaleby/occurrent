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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.SubscriptionRefusedException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;
import org.occurrent.subscription.api.blocking.internal.StoppableSubscriptionLeaseAcquisition;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * Covers issue #737, finding 1: a delegate that refuses {@code pauseSubscription} (for example a catch-up
 * subscription whose replay already failed before the delegate ever learned the id, so it throws
 * {@link UnknownSubscriptionException} rather than acting) used to abort the lease release that follows, in
 * {@link CompetingConsumerSubscriptionModel#pauseSubscription(String)}. The node's local state stayed
 * {@code Running} while the lease was never released for another node to take over. Deterministic and without
 * MongoDB, the same style as {@link CompetingConsumerSubscriptionModelPausedWhileWaitingTest}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CompetingConsumerSubscriptionModelDelegatePauseRefusalTest {

    private static final String SUBSCRIBER_ID = "subscriber";
    private static final String SUBSCRIPTION_ID = "subscriptionId";

    private final DelegateThatRefusesPause delegate = new DelegateThatRefusesPause();
    private final RecordingCompetingConsumerStrategy strategy = new RecordingCompetingConsumerStrategy();
    private final CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(delegate, strategy);
    private final ListAppender<ILoggingEvent> logEvents = new ListAppender<>();
    private final Logger modelLogger = (Logger) LoggerFactory.getLogger(CompetingConsumerSubscriptionModel.class);

    @BeforeEach
    void capture_what_the_model_logs() {
        // Read while a timer thread may still be logging
        logEvents.list = new CopyOnWriteArrayList<>();
        logEvents.start();
        modelLogger.addAppender(logEvents);
    }

    @AfterEach
    void stop_capturing_what_the_model_logs() {
        modelLogger.detachAppender(logEvents);
        logEvents.stop();
    }

    @Test
    void a_delegate_refusal_still_releases_the_lease_and_reports_the_consumer_paused() {
        String subscriptionId = "subscriptionId";
        model.subscribe(SUBSCRIBER_ID, subscriptionId, null, StartAt.subscriptionModelDefault(), event -> {
        });
        delegate.refusePauseOf(subscriptionId);

        assertThatCode(() -> model.pauseSubscription(subscriptionId))
                .as("the delegate's refusal must not propagate and abort the state update and lease release below it")
                .doesNotThrowAnyException();

        assertThat(model.isPaused(subscriptionId))
                .as("the local state still has to flip to paused, even though the delegate never learned the id")
                .isTrue();
        assertThat(strategy.calls)
                .as("a user-triggered pause unregisters the competing consumer; this must still run despite the "
                        + "delegate throwing")
                .contains("unregister:" + subscriptionId + ":" + SUBSCRIBER_ID);
    }

    // The wrapped model refusing the pause means it doesn't know the subscription or doesn't run it, so there is
    // nothing to pause there. Returning normally and giving up the lease is correct, since keeping it would leave this node
    // holding a lease that no subscription on it serves and no other node could take over.

    @ParameterizedTest(name = "{0}")
    @MethodSource("refusals")
    @DisplayName("a user pause refused by the wrapped model returns normally, pauses the consumer and unregisters it")
    void a_user_pause_refused_by_the_wrapped_model_returns_normally_pauses_the_consumer_and_unregisters_it(SubscriptionRefusedException refusal) {
        // Given
        subscribeAndRefusePause(refusal);

        // When
        Throwable thrown = catchThrowable(() -> model.pauseSubscription(SUBSCRIPTION_ID));

        // Then
        assertAll(
                () -> assertThat(thrown).isNull(),
                () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue(),
                () -> assertThat(strategy.calls).contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("refusals")
    @DisplayName("a user pause refused by the wrapped model logs one warning naming the subscription, the subscriber and the refusal")
    void a_user_pause_refused_by_the_wrapped_model_logs_one_warning_naming_the_subscription_the_subscriber_and_the_refusal(SubscriptionRefusedException refusal) {
        // Given
        subscribeAndRefusePause(refusal);

        // When
        model.pauseSubscription(SUBSCRIPTION_ID);

        // Then
        assertThat(warnings()).singleElement().satisfies(warning -> assertAll(
                // By position, since the refusal's message holds the subscription id too
                () -> assertThat(warning.getArgumentArray()).startsWith(SUBSCRIPTION_ID, refusal.getClass().getName(), refusal.getMessage(), SUBSCRIBER_ID, true),
                () -> assertThat(warning.getThrowableProxy().getClassName()).isEqualTo(refusal.getClass().getName()),
                () -> assertThat(warning.getThrowableProxy().getMessage()).isEqualTo(refusal.getMessage())
        ));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("refusals")
    @DisplayName("a pause after a lost lease refused by the wrapped model pauses the consumer and releases the lease")
    void a_pause_after_a_lost_lease_refused_by_the_wrapped_model_pauses_the_consumer_and_releases_the_lease(SubscriptionRefusedException refusal) {
        // Given
        subscribeAndRefusePause(refusal);

        // When
        Throwable thrown = catchThrowable(() -> model.onConsumeProhibited(SUBSCRIPTION_ID, SUBSCRIBER_ID));

        // Then
        assertAll(
                () -> assertThat(thrown).isNull(),
                () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue(),
                () -> assertThat(strategy.calls).contains("release:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID),
                () -> assertThat(strategy.calls).doesNotContain("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("refusals")
    @DisplayName("a pause after a lost lease refused by the wrapped model logs one warning naming the subscription, the subscriber and the refusal")
    void a_pause_after_a_lost_lease_refused_by_the_wrapped_model_logs_one_warning_naming_the_subscription_the_subscriber_and_the_refusal(SubscriptionRefusedException refusal) {
        // Given
        subscribeAndRefusePause(refusal);

        // When
        model.onConsumeProhibited(SUBSCRIPTION_ID, SUBSCRIBER_ID);

        // Then
        assertThat(warnings()).singleElement().satisfies(warning -> assertAll(
                // By position, since the refusal's message holds the subscription id too
                () -> assertThat(warning.getArgumentArray()).startsWith(SUBSCRIPTION_ID, refusal.getClass().getName(), refusal.getMessage(), SUBSCRIBER_ID, false),
                () -> assertThat(warning.getThrowableProxy().getClassName()).isEqualTo(refusal.getClass().getName()),
                () -> assertThat(warning.getThrowableProxy().getMessage()).isEqualTo(refusal.getMessage())
        ));
    }

    // A pause or stop keeps the lease until the wrapped model's deliveries have ended
    @Nested
    class while_the_wrapped_model_still_delivers {

        private static final String OTHER_SUBSCRIPTION_ID = "otherSubscriptionId";

        private final DrainingDelegate draining = new DrainingDelegate();
        private final RecordingCompetingConsumerStrategy recording = new RecordingCompetingConsumerStrategy();
        private final List<CompetingConsumerSubscriptionModel> models = new ArrayList<>();

        @AfterEach
        void end_every_delivery_and_shut_down() {
            draining.releaseEverything();
            models.forEach(m -> returnsInTime(m::shutdown));
        }

        @Test
        void a_resume_before_the_deliveries_end_keeps_the_lease() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            assertThat(givenUp(SUBSCRIPTION_ID)).isEmpty();
            returnsInTime(() -> model.resumeSubscription(SUBSCRIPTION_ID));

            // When
            drain.complete(null);

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
            assertThat(draining.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        @Test
        void deliveries_ending_while_a_resume_is_inside_the_wrapped_model_keep_the_lease() throws InterruptedException {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            CountDownLatch resumeMayReturn = draining.blockResume();
            CompletableFuture<Void> resume = onItsOwnThread(() -> model.resumeSubscription(SUBSCRIPTION_ID));
            assertThat(draining.resumeEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            drain.complete(null);

            // Then
            staysHeld(SUBSCRIPTION_ID);
            resumeMayReturn.countDown();
            assertThat(resume).succeedsWithin(Duration.ofSeconds(5));
            staysHeld(SUBSCRIPTION_ID);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
            assertThat(draining.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        @Test
        void only_the_deliveries_of_the_latest_pause_give_up_the_lease() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> first = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            returnsInTime(() -> model.resumeSubscription(SUBSCRIPTION_ID));
            CompletableFuture<Void> second = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // When
            first.complete(null);

            // Then
            staysHeld(SUBSCRIPTION_ID);
            second.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .containsExactly("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
            assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue();
        }

        @Test
        void a_pending_give_up_does_not_hold_back_another_subscription() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID, OTHER_SUBSCRIPTION_ID);
            draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // When
            returnsInTime(() -> model.pauseSubscription(OTHER_SUBSCRIPTION_ID));

            // Then
            assertThat(givenUp(OTHER_SUBSCRIPTION_ID)).containsExactly("unregister:" + OTHER_SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
            returnsInTime(() -> model.resumeSubscription(OTHER_SUBSCRIPTION_ID));
            assertThat(draining.isRunning(OTHER_SUBSCRIPTION_ID)).isTrue();

            returnsInTime(() -> recording.listeners.forEach(l -> l.onConsumeProhibited(OTHER_SUBSCRIPTION_ID, SUBSCRIBER_ID)));
            await().atMost(Duration.ofSeconds(1)).untilAsserted(() -> {
                assertThat(draining.isPaused(OTHER_SUBSCRIPTION_ID)).isTrue();
                assertThat(givenUp(OTHER_SUBSCRIPTION_ID)).contains("release:" + OTHER_SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
            });
            returnsInTime(() -> recording.listeners.forEach(l -> l.onConsumeGranted(OTHER_SUBSCRIPTION_ID, SUBSCRIBER_ID)));
            await().atMost(Duration.ofSeconds(1)).untilAsserted(() -> assertThat(draining.isRunning(OTHER_SUBSCRIPTION_ID)).isTrue());
            assertThat(givenUp(SUBSCRIPTION_ID)).isEmpty();
        }

        @Test
        void a_wrapped_model_that_cannot_tell_about_deliveries_has_its_lease_given_up_at_once() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(new DelegateThatRefusesPause(), SUBSCRIPTION_ID);

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // Then
            assertThat(givenUp(SUBSCRIPTION_ID)).containsExactly("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
        }

        @Test
        void a_wrapped_model_with_no_delivery_to_wait_for_has_its_lease_given_up_at_once() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // Then
            assertThat(givenUp(SUBSCRIPTION_ID)).containsExactly("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
        }

        @Test
        void an_overdue_give_up_is_warned_about_repeatedly_until_the_consumer_competes_again() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            model.warnAboutAPendingGiveUpAfter(Duration.ofMillis(100));
            draining.startDelivery(SUBSCRIPTION_ID);

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(overdueWarnings()).hasSizeGreaterThanOrEqualTo(2));
            assertThat(givenUp(SUBSCRIPTION_ID)).isEmpty();

            // When
            returnsInTime(() -> model.resumeSubscription(SUBSCRIPTION_ID));

            // Then
            // Lets a warning already being logged during the resume arrive
            await().pollDelay(Duration.ofMillis(200)).until(() -> true);
            int warningsAtResume = overdueWarnings().size();
            await().during(Duration.ofMillis(600)).atMost(Duration.ofSeconds(2))
                    .untilAsserted(() -> assertThat(overdueWarnings()).hasSize(warningsAtResume));
        }

        @Test
        void a_start_after_a_stop_keeps_the_lease_of_a_subscription_still_delivering() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(model::stop);
            assertThat(givenUp(SUBSCRIPTION_ID)).isEmpty();
            returnsInTime(model::start);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(draining.isRunning(SUBSCRIPTION_ID)).isTrue());

            // When
            drain.complete(null);

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
            assertThat(draining.isRunning(SUBSCRIPTION_ID)).isTrue();
        }

        @Test
        void a_paused_consumer_that_loses_its_lease_while_delivering_is_unregistered_at_once_and_does_not_take_it_back() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            assertThat(givenUp(SUBSCRIPTION_ID)).isEmpty();

            // When
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            List<String> givenUpOnTheLoss = givenUp(SUBSCRIPTION_ID);
            returnsInTime(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // Then
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(givenUpOnTheLoss).containsExactly("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID),
                    () -> assertThat(recording.hasLock(SUBSCRIPTION_ID, SUBSCRIBER_ID)).isFalse(),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
        }

        @Test
        void a_lease_lost_and_granted_again_while_the_subscription_is_busy_is_kept_until_its_deliveries_end() throws InterruptedException {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CountDownLatch giveUpIsPending = new CountDownLatch(1);
            CountDownLatch pauseMayReturn = new CountDownLatch(1);
            CompletableFuture<Void> drain = draining.startDeliveryThatHoldsUpThePause(SUBSCRIPTION_ID, giveUpIsPending, pauseMayReturn);
            CompletableFuture<Void> pause = onItsOwnThread(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            assertThat(giveUpIsPending.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            returnsInTime(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            pauseMayReturn.countDown();

            // Then
            assertThat(pause).succeedsWithin(Duration.ofSeconds(5));
            staysHeld(SUBSCRIPTION_ID);
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(recording.hasLock(SUBSCRIPTION_ID, SUBSCRIBER_ID)).isTrue(),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_lease_lost_and_granted_again_during_the_pause_is_kept_until_its_deliveries_end() throws InterruptedException {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            CountDownLatch pauseIsUnderWay = new CountDownLatch(1);
            CountDownLatch pauseMayReturn = draining.blockPause(pauseIsUnderWay);
            CompletableFuture<Void> pause = onItsOwnThread(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            assertThat(pauseIsUnderWay.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            returnsInTime(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            pauseMayReturn.countDown();

            // Then
            assertThat(pause).succeedsWithin(Duration.ofSeconds(5));
            staysHeld(SUBSCRIPTION_ID);
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(recording.hasLock(SUBSCRIPTION_ID, SUBSCRIBER_ID)).isTrue(),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_lease_loss_reported_once_the_lease_is_held_again_keeps_it_until_its_deliveries_end() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // When
            returnsInTime(() -> recording.reportALossAfterTheLeaseIsHeldAgain(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_grant_reported_while_the_paused_subscription_still_delivers_keeps_the_lease_until_its_deliveries_end() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // When
            returnsInTime(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_lease_lost_and_won_back_before_the_pause_does_not_make_the_pause_give_it_up_while_delivering() {
            // Given
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            returnsInTime(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            assertThat(draining.isRunning(SUBSCRIPTION_ID)).isTrue();
            List<String> givenUpBeforeThePause = givenUp(SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            List<String> givenUpWhileDelivering = givenUp(SUBSCRIPTION_ID);
            drain.complete(null);

            // Then
            assertThat(givenUpWhileDelivering).isEqualTo(givenUpBeforeThePause);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_consumer_paused_while_it_waits_for_its_lease_is_unregistered_at_once() {
            // Given
            recording.holdTheLeaseElsewhere(SUBSCRIPTION_ID);
            CompetingConsumerSubscriptionModel model = subscribedModel(draining, SUBSCRIPTION_ID);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // Then
            assertAll(
                    () -> assertThat(drain).isNotDone(),
                    () -> assertThat(givenUp(SUBSCRIPTION_ID)).containsExactly("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID),
                    () -> assertThat(model.isPaused(SUBSCRIPTION_ID)).isTrue()
            );
        }

        private CompetingConsumerSubscriptionModel subscribedModel(SubscriptionModel wrapped, String... subscriptionIds) {
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(wrapped, recording);
            models.add(model);
            for (String subscriptionId : subscriptionIds) {
                model.subscribe(SUBSCRIBER_ID, subscriptionId, null, StartAt.subscriptionModelDefault(), event -> {
                });
            }
            return model;
        }

        private List<String> givenUp(String subscriptionId) {
            return recording.calls.stream()
                    .filter(call -> call.startsWith("unregister:" + subscriptionId + ":") || call.startsWith("release:" + subscriptionId + ":"))
                    .toList();
        }

        @Test
        void a_pause_keeps_a_lease_the_strategy_holds_but_answers_false_about_until_the_deliveries_end() {
            // Given
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompetingConsumerSubscriptionModel model = subscribedModelWith(stoppable);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            stoppable.answerThatTheLeaseIsNotHeld();

            // When
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertThat(recording.calls).contains("stop:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_prohibition_during_a_pending_give_up_keeps_a_newer_lease_until_the_deliveries_end() {
            // Given
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompetingConsumerSubscriptionModel model = subscribedModelWith(stoppable);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            stoppable.answerThatTheLeaseIsNotHeld();

            // When
            returnsInTime(() -> recording.reportALossAfterTheLeaseIsHeldAgain(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertThat(drain).isNotDone();
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_prohibition_while_the_subscription_is_busy_keeps_a_newer_lease_until_the_deliveries_end() throws InterruptedException {
            // Given
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompetingConsumerSubscriptionModel model = subscribedModelWith(stoppable);
            CompletableFuture<Void> drain = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            stoppable.answerThatTheLeaseIsNotHeld();
            // A grant callback asks the strategy under the subscription's lock, which keeps it busy
            CountDownLatch grantMayReturn = stoppable.blockTheNextHasLock();
            CompletableFuture<Void> grant = onItsOwnThread(() -> recording.theLeaseFreesUp(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            assertThat(stoppable.hasLockEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // When
            returnsInTime(() -> recording.reportALossAfterTheLeaseIsHeldAgain(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            grantMayReturn.countDown();
            assertThat(grant).succeedsWithin(Duration.ofSeconds(5));

            // Then
            staysHeld(SUBSCRIPTION_ID);
            assertThat(drain).isNotDone();
            drain.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_start_that_leaves_the_resume_from_a_stop_to_its_try_lets_the_strategy_acquire_a_lost_lease_again() {
            // Given a model built stopped, so that a start(false) resumes what stop() paused
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            draining.stop();
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(draining, stoppable);
            models.add(model);
            List<CloudEvent> delivered = new CopyOnWriteArrayList<>();
            model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), delivered::add);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue();
            draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(model::stop);
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // When
            returnsInTime(() -> model.start(false));

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                stoppable.theLeaseFreesUpUnlessStopped(SUBSCRIPTION_ID, SUBSCRIBER_ID);
                assertThat(model.isRunning(SUBSCRIPTION_ID)).as("running after the lease freed up").isTrue();
            });
            CloudEvent event = CloudEventBuilder.v1().withId("1").withSource(URI.create("urn:test")).withType("test").build();
            draining.deliver(SUBSCRIPTION_ID, event);
            assertThat(delivered).containsExactly(event);
        }

        @Test
        void a_resume_during_a_pending_give_up_lets_the_strategy_acquire_the_lease_again() {
            // Given
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompetingConsumerSubscriptionModel model = subscribedModelWith(stoppable);
            draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(() -> model.pauseSubscription(SUBSCRIPTION_ID));

            // When
            returnsInTime(() -> model.resumeSubscription(SUBSCRIPTION_ID));

            // Then
            assertThat(recording.calls).containsSubsequence(
                    "stop:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID,
                    "resume:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID);
        }

        @Test
        void a_resume_that_throws_while_its_delivery_still_runs_leaves_the_strategy_acquiring_the_lease_once_the_delivery_ends() {
            // Given
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompletableFuture<Void> replay = draining.startAReplayAndThrowOnTheNextResume(SUBSCRIPTION_ID);
            CompetingConsumerSubscriptionModel model = subscribedModelWith(stoppable);

            // When the failed resume is handled, which stops the acquiring or releases the lease
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(recording.calls).containsAnyOf(
                    "stop:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID,
                    "release:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));

            // Then the lease is kept for as long as the replay runs
            assertThat(replay).isNotDone();
            staysHeld(SUBSCRIPTION_ID);
            assertThat(replay).isNotDone();
            assertThat(stoppable.stopped).as("stopped acquiring during the replay").containsExactly(SUBSCRIPTION_ID);

            // When the replay ends
            replay.complete(null);

            // Then acquiring resumes and the consumer runs again
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(stoppable.stopped).as("stopped acquiring after %s", recording.calls).isEmpty());
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue());
            assertThat(givenUp(SUBSCRIPTION_ID)).as("given up before the lease was lost, after %s", recording.calls).isEmpty();

            // When the lease is lost and frees up again
            returnsInTime(() -> recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID));
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(draining.isRunning(SUBSCRIPTION_ID)).isFalse());
            returnsInTime(() -> stoppable.theLeaseFreesUpUnlessStopped(SUBSCRIPTION_ID, SUBSCRIBER_ID));

            // Then
            assertAll(
                    () -> await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue()),
                    () -> assertThat(stoppable.stopped).as("stopped acquiring after %s", recording.calls).isEmpty()
            );
        }

        @Test
        void a_stop_after_a_resume_threw_while_its_delivery_still_runs_keeps_the_lease_until_the_delivery_ends() throws InterruptedException {
            // Given a resume that threw, with the subscribe held in the pause that comes before it decides what to give up
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CompletableFuture<Void> replay = draining.startAReplayAndThrowOnTheNextResume(SUBSCRIPTION_ID);
            CountDownLatch pauseEntered = new CountDownLatch(1);
            CountDownLatch pauseMayReturn = draining.blockPause(pauseEntered);
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(draining, stoppable);
            models.add(model);
            CompletableFuture<Void> subscribing = onItsOwnThread(() -> model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> {
            }));
            assertThat(pauseEntered.await(5, TimeUnit.SECONDS)).as("the pause after the failed resume").isTrue();

            // When
            returnsInTime(model::stop);
            pauseMayReturn.countDown();
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));

            // Then the lease is kept for as long as the replay runs
            assertThat(replay).isNotDone();
            staysHeld(SUBSCRIPTION_ID);
            assertThat(replay).isNotDone();

            // When the replay ends
            replay.complete(null);

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .as("given up after the replay ended, after %s", recording.calls)
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_stop_while_the_wrapped_model_subscribes_and_delivers_keeps_the_lease_until_the_delivery_ends() throws InterruptedException {
            // Given a subscribe still inside the wrapped model, which already delivers
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CountDownLatch subscribeEntered = new CountDownLatch(1);
            CountDownLatch subscribeMayReturn = draining.blockSubscribe(subscribeEntered);
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(draining, stoppable);
            models.add(model);
            CompletableFuture<Void> subscribing = onItsOwnThread(() -> model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> {
            }));
            assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the subscribe in the wrapped model").isTrue();
            CompletableFuture<Void> delivery = draining.startDelivery(SUBSCRIPTION_ID);

            // When
            returnsInTime(model::stop);

            // Then the lease is kept while the subscribe is under way, and after it has returned
            staysHeld(SUBSCRIPTION_ID);
            subscribeMayReturn.countDown();
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            staysHeld(SUBSCRIPTION_ID);
            assertThat(delivery).isNotDone();

            // When the delivery ends
            delivery.complete(null);

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(givenUp(SUBSCRIPTION_ID))
                    .as("given up after the delivery ended, after %s", recording.calls)
                    .contains("unregister:" + SUBSCRIPTION_ID + ":" + SUBSCRIBER_ID));
        }

        @Test
        void a_start_before_the_delivery_ends_leaves_the_consumer_able_to_take_a_lost_lease_again() throws InterruptedException {
            // Given a subscribe that a stop() reached while it delivered, so it keeps its lease until the delivery ends
            StoppableRecordingStrategy stoppable = new StoppableRecordingStrategy(recording);
            CountDownLatch subscribeEntered = new CountDownLatch(1);
            CountDownLatch subscribeMayReturn = draining.blockSubscribe(subscribeEntered);
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(draining, stoppable);
            models.add(model);
            CompletableFuture<Void> subscribing = onItsOwnThread(() -> model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> {
            }));
            assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the subscribe in the wrapped model").isTrue();
            CompletableFuture<Void> delivery = draining.startDelivery(SUBSCRIPTION_ID);
            returnsInTime(model::stop);
            subscribeMayReturn.countDown();
            assertThat(subscribing).succeedsWithin(Duration.ofSeconds(5));
            assertThat(stoppable.stopped).as("stopped acquiring after %s", recording.calls).containsExactly(SUBSCRIPTION_ID);

            // When start() runs before the delivery ends, and the lease is lost after it has ended
            returnsInTime(model::start);
            Set<String> stoppedOnceStartReturned = Set.copyOf(stoppable.stopped);
            assertThat(delivery).isNotDone();
            delivery.complete(null);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).isTrue());
            recording.loseTheLease(SUBSCRIPTION_ID, SUBSCRIBER_ID);
            assertThat(model.isRunning(SUBSCRIPTION_ID)).isFalse();
            stoppable.theLeaseFreesUpUnlessStopped(SUBSCRIPTION_ID, SUBSCRIBER_ID);

            // Then
            assertAll(
                    () -> assertThat(stoppedOnceStartReturned).as("stopped acquiring once start() returned").isEmpty(),
                    () -> await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID))
                            .as("running after the lease was taken again, after %s", recording.calls)
                            .isTrue()),
                    () -> assertThat(stoppable.stopped).as("stopped acquiring after %s", recording.calls).isEmpty()
            );
        }

        private CompetingConsumerSubscriptionModel subscribedModelWith(CompetingConsumerStrategy strategy) {
            CompetingConsumerSubscriptionModel model = new CompetingConsumerSubscriptionModel(draining, strategy);
            models.add(model);
            model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> {
            });
            return model;
        }

        private void staysHeld(String subscriptionId) {
            await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(3))
                    .untilAsserted(() -> assertThat(givenUp(subscriptionId)).isEmpty());
        }

        private List<ILoggingEvent> overdueWarnings() {
            return warnings().stream().filter(warning -> warning.getMessage().contains("still holds its lease")).toList();
        }

        private CompletableFuture<Void> onItsOwnThread(Runnable call) {
            return CompletableFuture.runAsync(call, task -> {
                Thread thread = new Thread(task);
                thread.setDaemon(true);
                thread.start();
            });
        }

        private void returnsInTime(Runnable call) {
            assertThat(onItsOwnThread(call)).succeedsWithin(Duration.ofSeconds(1));
        }
    }

    private static Stream<SubscriptionRefusedException> refusals() {
        return Stream.of(
                new UnknownSubscriptionException(SUBSCRIPTION_ID),
                new SubscriptionNotRunningException(SUBSCRIPTION_ID)
        );
    }

    private void subscribeAndRefusePause(SubscriptionRefusedException refusal) {
        model.subscribe(SUBSCRIBER_ID, SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> {
        });
        delegate.refusePauseOf(SUBSCRIPTION_ID, refusal);
    }

    private List<ILoggingEvent> warnings() {
        return logEvents.list.stream().filter(event -> event.getLevel() == Level.WARN).toList();
    }

    private static final class DelegateThatRefusesPause implements SubscriptionModel {
        private final Map<String, SubscriptionRefusedException> refusals = new HashMap<>();

        void refusePauseOf(String subscriptionId) {
            refusePauseOf(subscriptionId, new UnknownSubscriptionException(subscriptionId));
        }

        void refusePauseOf(String subscriptionId, SubscriptionRefusedException refusal) {
            refusals.put(subscriptionId, refusal);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return new FakeSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return true;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return false;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return new FakeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            SubscriptionRefusedException refusal = refusals.get(subscriptionId);
            if (refusal != null) {
                throw refusal;
            }
        }
    }

    // Keeps the state of each subscription, and lets the test decide when the deliveries of one have ended
    private static final class DrainingDelegate implements SubscriptionModel, DrainingSubscriptions {
        private final Set<String> running = ConcurrentHashMap.newKeySet();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();
        private final Map<String, CompletableFuture<Void>> deliveries = new ConcurrentHashMap<>();
        private final List<CompletableFuture<Void>> everyDelivery = new CopyOnWriteArrayList<>();
        private final Map<String, CompletableFuture<Void>> replaysThatThrow = new ConcurrentHashMap<>();
        private final CountDownLatch resumeEntered = new CountDownLatch(1);
        private volatile @Nullable CountDownLatch resumeGate;
        private volatile @Nullable CountDownLatch pauseGate;
        private volatile @Nullable CountDownLatch pauseEntered;
        private volatile @Nullable CountDownLatch subscribeGate;
        private volatile @Nullable CountDownLatch subscribeEntered;
        private volatile boolean started = true;

        private final Map<String, Consumer<CloudEvent>> actions = new ConcurrentHashMap<>();

        void deliver(String subscriptionId, CloudEvent event) {
            if (running.contains(subscriptionId)) {
                actions.get(subscriptionId).accept(event);
            }
        }

        CompletableFuture<Void> startDelivery(String subscriptionId) {
            CompletableFuture<Void> delivery = new CompletableFuture<>();
            deliveries.put(subscriptionId, delivery);
            everyDelivery.add(delivery);
            return delivery;
        }

        // The model subscribes to the drain once its give-up is pending, so blocking there keeps the pause, and with it
        // the subscription's lock, inside the model
        CompletableFuture<Void> startDeliveryThatHoldsUpThePause(String subscriptionId, CountDownLatch entered, CountDownLatch mayReturn) {
            CompletableFuture<Void> delivery = new CompletableFuture<>() {
                @Override
                public CompletableFuture<Void> whenComplete(BiConsumer<? super Void, ? super Throwable> action) {
                    entered.countDown();
                    try {
                        mayReturn.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return super.whenComplete(action);
                }
            };
            deliveries.put(subscriptionId, delivery);
            everyDelivery.add(delivery);
            return delivery;
        }

        // Makes the subscription paused, as a catch-up model does, and its next resume starts a replay and then throws
        // while the replay still runs
        CompletableFuture<Void> startAReplayAndThrowOnTheNextResume(String subscriptionId) {
            CompletableFuture<Void> replay = new CompletableFuture<>();
            everyDelivery.add(replay);
            replaysThatThrow.put(subscriptionId, replay);
            return replay;
        }

        CountDownLatch blockResume() {
            CountDownLatch gate = new CountDownLatch(1);
            resumeGate = gate;
            return gate;
        }

        // Holds the pause inside the wrapped model, so the model has not yet recorded the give-up it will wait with
        CountDownLatch blockPause(CountDownLatch entered) {
            CountDownLatch mayReturn = new CountDownLatch(1);
            pauseEntered = entered;
            pauseGate = mayReturn;
            return mayReturn;
        }

        // Holds the subscribe inside the wrapped model, which already has the subscription running
        CountDownLatch blockSubscribe(CountDownLatch entered) {
            CountDownLatch mayReturn = new CountDownLatch(1);
            subscribeEntered = entered;
            subscribeGate = mayReturn;
            return mayReturn;
        }

        void releaseEverything() {
            CountDownLatch gate = resumeGate;
            if (gate != null) {
                gate.countDown();
            }
            CountDownLatch heldSubscribe = subscribeGate;
            if (heldSubscribe != null) {
                heldSubscribe.countDown();
            }
            CountDownLatch heldPause = pauseGate;
            if (heldPause != null) {
                heldPause.countDown();
            }
            everyDelivery.forEach(delivery -> delivery.complete(null));
        }

        @Override
        public Optional<CompletableFuture<Void>> drained(String subscriptionId) {
            return Optional.ofNullable(deliveries.get(subscriptionId));
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            running.add(subscriptionId);
            actions.put(subscriptionId, action);
            CountDownLatch gate = subscribeGate;
            if (gate != null) {
                subscribeEntered.countDown();
                try {
                    if (!gate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("The test never let the subscribe return");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            return new FakeSubscription(subscriptionId);
        }

        // Only a subscription given a replay with startAReplayAndThrowOnTheNextResume is made paused, and every other one
        // competes for the lease straight away
        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            if (!replaysThatThrow.containsKey(subscriptionId)) {
                throw new UnsupportedOperationException("subscribePaused");
            }
            paused.add(subscriptionId);
            actions.put(subscriptionId, action);
            return new FakeSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            running.remove(subscriptionId);
            paused.remove(subscriptionId);
        }

        @Override
        public void stop() {
            started = false;
            paused.addAll(running);
            running.clear();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            started = true;
            if (resumeSubscriptionsAutomatically) {
                running.addAll(paused);
                paused.clear();
            }
        }

        @Override
        public boolean isRunning() {
            return started;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return running.contains(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return paused.contains(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            CountDownLatch gate = resumeGate;
            if (gate != null) {
                resumeEntered.countDown();
                try {
                    if (!gate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("The test never let the resume return");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            @Nullable CompletableFuture<Void> replay = replaysThatThrow.remove(subscriptionId);
            if (replay != null) {
                paused.remove(subscriptionId);
                running.add(subscriptionId);
                deliveries.put(subscriptionId, replay);
                throw new IllegalStateException("The resume failed after its replay started");
            }
            paused.remove(subscriptionId);
            running.add(subscriptionId);
            return new FakeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            CountDownLatch gate = pauseGate;
            if (gate != null) {
                pauseEntered.countDown();
                try {
                    if (!gate.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("The test never let the pause return");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                }
            }
            running.remove(subscriptionId);
            paused.add(subscriptionId);
        }
    }

    private record FakeSubscription(String id) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return true;
        }
    }

    /**
     * Grants the lock to every registration immediately, so {@code model.subscribe(..)} always leaves the consumer
     * Running rather than Waiting, reaching the branch under test.
     */
    private static final class RecordingCompetingConsumerStrategy implements CompetingConsumerStrategy {
        // Written by the threads that give up a lease
        private final List<String> calls = new CopyOnWriteArrayList<>();
        private final List<CompetingConsumerListener> listeners = new CopyOnWriteArrayList<>();
        private final Set<String> registered = ConcurrentHashMap.newKeySet();
        // Subscriptions whose lease this node does not hold
        private final Set<String> notHeld = ConcurrentHashMap.newKeySet();

        void holdTheLeaseElsewhere(String subscriptionId) {
            notHeld.add(subscriptionId);
        }

        void loseTheLease(String subscriptionId, String subscriberId) {
            notHeld.add(subscriptionId);
            listeners.forEach(listener -> listener.onConsumeProhibited(subscriptionId, subscriberId));
        }

        // A report that reaches the listener late, after this node has acquired the lease again
        void reportALossAfterTheLeaseIsHeldAgain(String subscriptionId, String subscriberId) {
            listeners.forEach(listener -> listener.onConsumeProhibited(subscriptionId, subscriberId));
        }

        // Like the real strategies, acquires only for a consumer that is registered
        void theLeaseFreesUp(String subscriptionId, String subscriberId) {
            if (registered.contains(subscriptionId)) {
                notHeld.remove(subscriptionId);
                listeners.forEach(listener -> listener.onConsumeGranted(subscriptionId, subscriberId));
            }
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            calls.add("register:" + subscriptionId + ":" + subscriberId);
            registered.add(subscriptionId);
            return !notHeld.contains(subscriptionId);
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            calls.add("unregister:" + subscriptionId + ":" + subscriberId);
            registered.remove(subscriptionId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            calls.add("release:" + subscriptionId + ":" + subscriberId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            return !notHeld.contains(subscriptionId);
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
            listeners.add(listenerConsumer);
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
            listeners.remove(listenerConsumer);
        }
    }

    // Records into the wrapped strategy's calls, and can answer that it doesn't hold a lease it holds
    private static final class StoppableRecordingStrategy implements CompetingConsumerStrategy, StoppableSubscriptionLeaseAcquisition {
        private final RecordingCompetingConsumerStrategy recording;
        private final AtomicReference<@Nullable CountDownLatch> hasLockBlock = new AtomicReference<>();
        private final CountDownLatch hasLockEntered = new CountDownLatch(1);
        private volatile boolean answersNotHeld;

        StoppableRecordingStrategy(RecordingCompetingConsumerStrategy recording) {
            this.recording = recording;
        }

        void answerThatTheLeaseIsNotHeld() {
            answersNotHeld = true;
        }

        CountDownLatch blockTheNextHasLock() {
            CountDownLatch mayReturn = new CountDownLatch(1);
            hasLockBlock.set(mayReturn);
            return mayReturn;
        }

        private final Set<String> stopped = ConcurrentHashMap.newKeySet();

        void theLeaseFreesUpUnlessStopped(String subscriptionId, String subscriberId) {
            if (!stopped.contains(subscriptionId)) {
                recording.theLeaseFreesUp(subscriptionId, subscriberId);
            }
        }

        @Override
        public void stopAcquiringLease(String subscriptionId, String subscriberId) {
            stopped.add(subscriptionId);
            recording.calls.add("stop:" + subscriptionId + ":" + subscriberId);
        }

        @Override
        public void resumeAcquiringLease(String subscriptionId, String subscriberId) {
            stopped.remove(subscriptionId);
            recording.calls.add("resume:" + subscriptionId + ":" + subscriberId);
        }

        @Override
        public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
            return recording.registerCompetingConsumer(subscriptionId, subscriberId);
        }

        @Override
        public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
            recording.unregisterCompetingConsumer(subscriptionId, subscriberId);
        }

        @Override
        public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
            recording.releaseCompetingConsumer(subscriptionId, subscriberId);
        }

        @Override
        public boolean hasLock(String subscriptionId, String subscriberId) {
            @Nullable CountDownLatch mayReturn = hasLockBlock.getAndSet(null);
            if (mayReturn != null) {
                hasLockEntered.countDown();
                try {
                    mayReturn.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return !answersNotHeld && recording.hasLock(subscriptionId, subscriberId);
        }

        @Override
        public void addListener(CompetingConsumerListener listenerConsumer) {
            recording.addListener(listenerConsumer);
        }

        @Override
        public void removeListener(CompetingConsumerListener listenerConsumer) {
            recording.removeListener(listenerConsumer);
        }
    }
}
