package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.DcbSubscriptionFilter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.FailNextStart;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.InjectedStartFailure;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.daemonExecutor;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.OwedResumeDispatcherFixture.onAnOwedResumeThread;

/**
 * A start(true) whose live model throws after it started leaves the model running and throws what the live model threw.
 * Either catch-up model also resumes the paused subscriptions it holds, which a model with checkpoint storage does
 * one at a time (1701). When the live start throws before it took effect, either model stops again and resumes
 * nothing. A checkpoint read that throws for one paused subscription fails that subscription's resume only, so a
 * start(true) of the composite model resumes the others and throws what the read threw.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleStartThatThrowsTest {

    private static final String A = "a";
    private static final String W = "w";
    private static final String X = "x";
    private static final String Y = "y";
    private static final Duration BOUND = Duration.ofSeconds(25);

    private final StorageThatCanHoldARead storage = new StorageThatCanHoldARead();
    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private SubscriptionModel model;

    private SubscriptionModel modelOf(boolean composite) {
        return modelOf(composite, new DurableSubscriptionModel(live, storage));
    }

    private SubscriptionModel modelOf(boolean composite, DurableSubscriptionModel durable) {
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        model = composite ? new CatchupSubscriptionModel(durable, history, config) : new StreamCatchupSubscriptionModel(durable, history, config);
        return model;
    }

    @AfterEach
    void shut_down() {
        storage.release();
        model.shutdown();
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_that_throws_after_the_live_model_started_resumes_a_subscription_made_through_the_model_that_a_stop_left_paused_and_throws_what_the_live_model_threw(boolean composite) {
        // Given a subscription whose replay has handed over and whose position is stored, and a model that was stopped
        SubscriptionModel model = modelOf(composite);
        givenHandedOverAndStored(model);
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused after the stop").isTrue();

        // When the live model starts and then throws
        Throwable thrown = startTrueThatThrowsAfterTheLiveModelStarted(model);

        // Then start(true) still reports the live model's failure, and the model and the subscription run
        assertThat(thrown).isInstanceOf(InjectedStartFailure.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning()).as("whether the model runs").isTrue();
            assertThat(model.isRunning(A)).as("whether a runs").isTrue();
        });
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_that_throws_after_the_live_model_started_resumes_a_subscription_made_through_the_model_that_a_pause_left_paused_in_a_model_that_was_stopped(boolean composite) {
        // Given a subscription that was paused while the model ran, and a model that was stopped after it
        SubscriptionModel model = modelOf(composite);
        givenHandedOverAndStored(model);
        model.pauseSubscription(A);
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused").isTrue();

        // When the live model starts and then throws
        Throwable thrown = startTrueThatThrowsAfterTheLiveModelStarted(model);

        // Then start(true) still reports the live model's failure, and the model and the subscription run
        assertThat(thrown).isInstanceOf(InjectedStartFailure.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning()).as("whether the model runs").isTrue();
            assertThat(model.isRunning(A)).as("whether a runs").isTrue();
        });
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_whose_live_start_throws_once_before_it_took_effect_leaves_the_model_stopped_and_resumes_nothing_with_it(boolean composite) {
        // Given a subscription whose replay has handed over and whose position is stored, and a model that was stopped
        SubscriptionModel model = modelOf(composite);
        givenHandedOverAndStored(model);
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused after the stop").isTrue();
        int startsBefore = live.starts.get();

        // When start(true) is made, and the live model's start throws before it took effect, that once only
        InjectedStartFailure failure = new InjectedStartFailure("the live start failed before it took effect");
        live.failNextStart.set(new FailNextStart(StartFailure.BEFORE_EFFECT, failure));
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws that failure, and nothing started the live model again, which a resume would, every
        // resume this start runs having run before it threw
        assertThat(thrown).as("what start(true) threw").isSameAs(failure);
        assertThat(live.starts.get() - startsBefore).as("the starts of the live model since the given").isEqualTo(1);
        assertThat(model.isRunning()).as("whether the model runs").isFalse();
        assertThat(model.isRunning(A)).as("whether a runs").isFalse();
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_whose_live_start_throws_before_it_took_effect_in_a_model_whose_live_model_already_runs_leaves_the_model_and_the_subscription_running_and_throws_what_the_live_model_threw(boolean composite) {
        // Given a subscription whose replay has handed over and whose position is stored, a model that was stopped, and
        // a start(false), which started the live model again
        SubscriptionModel model = modelOf(composite);
        givenHandedOverAndStored(model);
        model.stop();
        model.start(false);
        assertThat(live.isRunning()).as("whether the live model runs before the start(true)").isTrue();

        // When start(true) is made, and the live model's start throws before it took effect
        live.failStartOnThisThread.set(StartFailure.BEFORE_EFFECT);
        Throwable thrown;
        try {
            thrown = catchThrowable(() -> model.start(true));
        } finally {
            live.failStartOnThisThread.set(StartFailure.NONE);
        }

        // Then start(true) throws that failure, and the model and the subscription run, as after a start(true) that returned
        assertThat(thrown).as("what start(true) threw").isInstanceOf(InjectedStartFailure.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning()).as("whether the model runs").isTrue();
            assertThat(model.isRunning(A)).as("whether a runs").isTrue();
        });
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_whose_live_start_and_the_resume_it_left_until_after_its_turn_throw_the_same_failure_throws_that_failure(boolean composite) throws Exception {
        // Given a subscription that starts live, which a stop left paused, a storage that holds back its read before the
        // turn of the start, and a live model whose start, after it took effect, and every resume of a throw the same
        // failure. Nothing stored for a, so its resume resumes it in the live model on the resuming thread
        SubscriptionModel model = modelOf(composite);
        model.subscribe(A, null, StartAt.now(), event -> {
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(A));
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused after the stop").isTrue();
        storage.hold(A);
        InjectedStartFailure failure = new InjectedStartFailure("the live start and the resume of a failed");
        live.failNextStart.set(new FailNextStart(StartFailure.AFTER_EFFECT, failure));
        live.beforeResume = () -> {
            throw failure;
        };

        // When start(true) is made, and its wait for the read expires, which is when the live model runs again
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), runnable -> {
            Thread thread = new Thread(runnable, "start-of-the-model");
            thread.setDaemon(true);
            thread.start();
        });
        assertThat(storage.awaitEntered()).as("whether the start read the storage for a").isTrue();
        await().atMost(BOUND).untilAsserted(() -> assertThat(live.isRunning()).as("whether the live model runs, which it does once the turn of the start has begun").isTrue());

        // And the read answers, so the resume of a left until after the turn goes on
        storage.release();

        // Then start(true) throws that failure itself
        Throwable thrown = catchThrowable(() -> start.get(BOUND.toSeconds(), TimeUnit.SECONDS));
        assertThat(thrown).as("what the start threw").isInstanceOf(ExecutionException.class);
        assertThat(thrown.getCause()).as("what start(true) threw").isSameAs(failure);
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_resume_of_an_unknown_id_throws_unknown_subscription_while_a_failed_start_finishes(boolean composite) throws Exception {
        String paused = "paused";
        CountDownLatch cancelEntered = new CountDownLatch(1);
        CountDownLatch cancelMayFinish = new CountDownLatch(1);
        CountDownLatch startResumeEntered = new CountDownLatch(1);
        CountDownLatch startResumeMayFinish = new CountDownLatch(1);
        SubscriptionModel model = modelOf(composite, new DurableSubscriptionModel(live, storage) {
            @Override
            public void cancelSubscription(String subscriptionId) {
                cancelEntered.countDown();
                awaitLatch(cancelMayFinish);
                super.cancelSubscription(subscriptionId);
            }

            @Override
            public PreparedResume prepareResume(String subscriptionId) {
                if (A.equals(subscriptionId) && onAnOwedResumeThread()) {
                    startResumeEntered.countDown();
                    awaitLatch(startResumeMayFinish);
                }
                return super.prepareResume(subscriptionId);
            }
        });
        model.subscribe(paused, StartAt.now(), event -> {
        });
        model.pauseSubscription(paused);
        storage.hold(paused);
        InjectedStartFailure failure = new InjectedStartFailure("start failed after taking effect");
        live.failNextStart.set(new FailNextStart(StartFailure.AFTER_EFFECT, failure));

        try {
            CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> model.cancelSubscription(A), daemonExecutor("cancel-of-a"));
            awaitLatch(cancelEntered);
            CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
            awaitLatch(startResumeEntered);

            cancelMayFinish.countDown();
            assertThat(cancel).succeedsWithin(BOUND);
            assertThat(start).isNotDone();
            assertThatThrownBy(() -> model.resumeSubscription(A)).isInstanceOf(UnknownSubscriptionException.class);

            storage.release();
            assertThat(start).as("the start reports its failure while the cancelled subscription's read is blocked")
                    .failsWithin(BOUND).withThrowableOfType(ExecutionException.class).havingCause().isSameAs(failure);
            assertThat(model.isRunning()).isTrue();
            assertThat(model.isRunning(paused)).as("the start resumes the subscription that stayed paused during the cancel").isTrue();
        } finally {
            cancelMayFinish.countDown();
            startResumeMayFinish.countDown();
        }
    }

    @Test
    void a_start_true_of_a_composite_whose_checkpoint_read_of_one_paused_subscription_throws_resumes_the_others_and_throws_what_the_read_threw() {
        // Given w, x and y paused and the composite model stopped, w and y on either side of x in the order the model
        // holds them, and the checkpoint read of x failing
        SubscriptionModel model = modelOf(true);
        List<String> idsDeliveredToW = new CopyOnWriteArrayList<>();
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        givenPaused(model, W, idsDeliveredToW);
        givenPaused(model, X, new CopyOnWriteArrayList<>());
        givenPaused(model, Y, idsDeliveredToY);
        model.stop();
        IllegalStateException readOfXFailed = new IllegalStateException("checkpoint storage failed for x");
        storage.failReadsOf(X, readOfXFailed);

        // When start(true) is made
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws what the read of x threw, and w and y resume and deliver what is published after the start
        assertThat(thrown).as("what start(true) threw").isSameAs(readOfXFailed);
        assertThat(model.isRunning()).as("whether the model runs after start(true)").isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning(W)).as("whether w runs").isTrue();
            assertThat(model.isRunning(Y)).as("whether y runs").isTrue();
        });
        live.publish(new CheckpointAwareCloudEvent(cloudEvent("3"), new StringBasedCheckpoint("checkpoint-3")));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(idsDeliveredToW).as("the events w delivered after start(true)").containsExactly("3");
            assertThat(idsDeliveredToY).as("the events y delivered after start(true)").containsExactly("3");
        });
    }

    @Test
    void a_start_true_of_a_composite_holding_one_paused_subscription_whose_checkpoint_cannot_be_resumed_resumes_the_others_and_throws_the_refusal() {
        // Given w, x and y paused and the composite model stopped, x a DCB subscription whose stored checkpoint was
        // stored by a catch-up that replays by time, which a DCB catch-up can't resume from
        DcbCriteria criteria = DcbCriteria.tags(Tag.parse("name:1"));
        model = new CatchupSubscriptionModel(new DurableSubscriptionModel(live, storage), history, new InMemoryEventStore(), criteria,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        List<String> idsDeliveredToW = new CopyOnWriteArrayList<>();
        List<String> idsDeliveredToY = new CopyOnWriteArrayList<>();
        givenPaused(model, W, idsDeliveredToW);
        model.subscribe(X, DcbSubscriptionFilter.filter(criteria), StartAt.now(), event -> {
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(X));
        model.pauseSubscription(X);
        givenPaused(model, Y, idsDeliveredToY);
        model.stop();
        storage.save(X, new StringBasedCheckpoint("position:time;v:2;at:2020-01-01T00:00:00Z"));

        // When start(true) is made
        Throwable thrown = catchThrowable(() -> model.start(true));

        // Then start(true) throws the refusal of x, and w and y resume and deliver what is published after the start
        assertThat(thrown).as("what start(true) threw").isInstanceOf(CatchupCannotResumeException.class).hasMessageContaining(X);
        assertThat(model.isRunning()).as("whether the model runs after start(true)").isTrue();
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning(W)).as("whether w runs").isTrue();
            assertThat(model.isRunning(Y)).as("whether y runs").isTrue();
        });
        live.publish(new CheckpointAwareCloudEvent(cloudEvent("3"), new StringBasedCheckpoint("checkpoint-3")));
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(idsDeliveredToW).as("the events w delivered after start(true)").containsExactly("3");
            assertThat(idsDeliveredToY).as("the events y delivered after start(true)").containsExactly("3");
        });
    }

    private static void givenPaused(SubscriptionModel model, String subscriptionId, List<String> idsDelivered) {
        model.subscribe(subscriptionId, StartAt.now(), event -> idsDelivered.add(event.getId()));
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(subscriptionId));
        model.pauseSubscription(subscriptionId);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(BOUND.toSeconds(), TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private void givenHandedOverAndStored(SubscriptionModel model) {
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(A) && storage.exists(A));
    }

    private Throwable startTrueThatThrowsAfterTheLiveModelStarted(SubscriptionModel model) {
        live.failStartOnThisThread.set(StartFailure.AFTER_EFFECT);
        try {
            return catchThrowable(() -> model.start(true));
        } finally {
            live.failStartOnThisThread.set(StartFailure.NONE);
        }
    }

    /**
     * Holds back every read of a subscription, once held, until it is released, and fails every read of a subscription
     * once told to
     */
    private static final class StorageThatCanHoldARead extends InMemoryCheckpointStorage {
        private volatile @Nullable String held;
        private volatile @Nullable String failing;
        private volatile @Nullable RuntimeException failure;
        private final CountDownLatch entered = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        void hold(String subscriptionId) {
            held = subscriptionId;
        }

        boolean awaitEntered() throws InterruptedException {
            return entered.await(20, TimeUnit.SECONDS);
        }

        void release() {
            released.countDown();
        }

        void failReadsOf(String subscriptionId, RuntimeException failure) {
            this.failure = failure;
            failing = subscriptionId;
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            RuntimeException failure = this.failure;
            if (failure != null && subscriptionId.equals(failing)) {
                throw failure;
            }
            if (subscriptionId.equals(held)) {
                entered.countDown();
                try {
                    released.await(40, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.read(subscriptionId);
        }
    }
}
