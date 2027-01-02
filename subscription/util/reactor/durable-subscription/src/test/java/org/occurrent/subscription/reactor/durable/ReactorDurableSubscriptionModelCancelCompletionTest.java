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

package org.occurrent.subscription.reactor.durable;

import ch.qos.logback.classic.Level;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.DcbStartAt;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionModelShutdownException;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.ResumeStartPositions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.SharedStorageMessages;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelCancelCompletionTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String PAUSE_HOOK = "pause-for-" + ReactorDurableSubscriptionModelCancelCompletionTest.class.getSimpleName();
    private static final String HELD_DYNAMIC_START_POSITIONS = "held-dynamic-start-positions-for-" + ReactorDurableSubscriptionModelCancelCompletionTest.class.getSimpleName();
    private static final String DYNAMIC_START_POSITION_THREAD_PREFIX = "occurrent-reactor-durable-dynamic-start-position-";
    private static final String SUBSCRIPTION_ID = "sub";
    private static final StringBasedCheckpoint REACHED_BEFORE_THE_CANCEL = new StringBasedCheckpoint("reached-before-the-cancel");
    private static final StringBasedCheckpoint ANOTHER_STARTS_AT = new StringBasedCheckpoint("another-starts-at");
    private static final String WHERE_THE_FEED_IS_NOW = "where-the-feed-is-now";
    private static final String WHERE_THE_FEED_IS_AT_THE_START = "where-the-feed-is-at-the-start";
    private static final String WHERE_THE_FEED_IS_LATER = "where-the-feed-is-later";
    private static final StringBasedCheckpoint REACHED_BY_THE_CANCELLED_SUBSCRIPTION = new StringBasedCheckpoint("reached-by-the-cancelled-subscription");
    private static final StringBasedCheckpoint HANDLED_BY_THE_NEW_SUBSCRIPTION = new StringBasedCheckpoint("handled-by-the-new-subscription");
    private static final StringBasedCheckpoint REBUILT_UP_TO_3 = new StringBasedCheckpoint("rebuilt-up-to-3");
    private static final StringBasedCheckpoint BEGINNING = new StringBasedCheckpoint("beginning");
    private static final StringBasedCheckpoint LATER_THAN_THE_CHECKPOINT = new StringBasedCheckpoint("later-than-the-checkpoint");
    private static final StringBasedCheckpoint SLOW_TO_CANCEL = new StringBasedCheckpoint("slow-to-cancel");
    // How long the storage holds a save or a delete before the test lets it through
    private static final StringBasedCheckpoint DELIVERED_AFTER_THE_SHUTDOWN = new StringBasedCheckpoint("delivered-after-the-shutdown");
    private static final String WHERE_THE_FEED_WAS_AT_REGISTRATION = "where-the-feed-was-at-registration";
    private static final StringBasedCheckpoint WHERE_THE_FEED_IS_ONCE_THE_ID_IS_TAKEN = new StringBasedCheckpoint("where-the-feed-is-once-the-id-is-taken");
    private static final Duration HELD_BY_THE_STORAGE = Duration.ofMillis(500);
    private static final String DELETE_FAILED = "The storage cannot delete right now";
    private static final String SAVE_FAILED = "The storage cannot save right now";
    private static final String START_POSITION_THREW = "The start position cannot answer right now";

    @Test
    void completes_only_once_the_stored_position_is_deleted() throws Exception {
        // Given
        CountDownLatch deleteEntered = new CountDownLatch(1);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        PositionStorage storage = new PositionStorage();
        storage.beforeDelete = Mono.<Void>fromRunnable(() -> {
            deleteEntered.countDown();
            awaitLatch(releaseDelete);
        }).subscribeOn(Schedulers.boundedElastic());
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), storage);
        runningFromAStoredPosition(model, storage);

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            assertThat(deleteEntered.await(5, TimeUnit.SECONDS)).as("the delete has reached the storage").isTrue();

            // Then
            assertThat(cancelled.isDone()).as("cancel reported as complete while the storage is still deleting the position").isFalse();

            releaseDelete.countDown();
            cancelled.get(5, TimeUnit.SECONDS);
            assertThat(hasPosition(storage)).as("position in storage at the moment the cancel reported completion").isFalse();
        } finally {
            releaseDelete.countDown();
        }
    }

    @Test
    void a_subscribe_after_the_cancel_completed_starts_from_its_own_start_at() {
        // Given
        PositionStorage storage = new PositionStorage();
        storage.beforeDelete = Mono.delay(Duration.ofMillis(300)).then();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);

        // When
        model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
        subscribe(model);

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(feed.startedAt).hasSize(2));
        assertThat(feed.startedAt.get(1)).as("start position of the subscription made after the cancel completed").hasToString(WHERE_THE_FEED_IS_NOW);
    }

    /**
     * The caller ignores what the cancel returns and subscribes the same id straight away, while the delete is still
     * on its way to the storage. The subscription starts from the subscription-model default, which reads the
     * checkpoint of the cancelled subscription, so it resumes from where that subscription was, as it would without
     * the cancel. Where the storage evaluates a condition on a delete, the checkpoint is written back at a higher
     * version and the subscription starts at once. Otherwise it starts once the delete has ended, and the checkpoint
     * the delete removed is written back first. Waiting for what the cancel returns is what gives a clean start, as
     * the test above shows.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_subscribe_that_did_not_wait_for_the_cancel_resumes_from_the_checkpoint_the_storage_still_holds(boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            subscribe(model);
            releaseDelete.countDown();

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(feed.startedAt).hasSize(2));
            assertThat(feed.startedAt.get(1)).as("start position of the subscription made without waiting for the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    @Test
    void completes_only_once_the_cancel_of_the_wrapped_model_has_completed() {
        // Given
        Sinks.Empty<Void> wrappedCancel = Sinks.empty();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        wrapped.cancelled = wrappedCancel.asMono();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, new InMemoryCheckpointStorage());
        subscribe(model);

        // When
        CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();

        // Then
        assertThat(cancelled.isDone()).as("cancel reported as complete while the wrapped model is still cancelling").isFalse();
        wrappedCancel.tryEmitEmpty();
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(cancelled).isCompleted());
    }

    @Test
    void completes_for_a_caller_that_blocks_on_the_only_bounded_elastic_worker() {
        Schedulers.setFactory(new Schedulers.Factory() {
            @Override
            public Scheduler newBoundedElastic(int threadCap, int queuedTaskCap, ThreadFactory threadFactory, int ttlSeconds) {
                return Schedulers.Factory.super.newBoundedElastic(1, queuedTaskCap, threadFactory, ttlSeconds);
            }
        });
        try {
            // Given
            InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
            ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), storage);
            runningFromAStoredPosition(model, storage);
            CompletableFuture<Void> cancelled = new CompletableFuture<>();

            // When
            Schedulers.boundedElastic().schedule(() -> {
                try {
                    model.cancelSubscription(SUBSCRIPTION_ID).block();
                    cancelled.complete(null);
                } catch (Throwable t) {
                    cancelled.completeExceptionally(t);
                }
            });

            // Then
            assertThat(cancelled)
                    .as("cancel awaited with block() on the only boundedElastic worker")
                    .succeedsWithin(TIMEOUT);
            assertThat(hasPosition(storage)).as("position in storage once the cancel has completed").isFalse();
        } finally {
            // Shuts down the one-worker pool, which interrupts a worker still blocked in the cancel
            Schedulers.resetFactory();
        }
    }

    /**
     * The wrapped model answers its cancel with a Mono that does nothing until it is subscribed to, as a Mono built
     * with {@code Mono.fromRunnable(..)} does. The caller ignores what the cancel returns, so the model subscribes to
     * that Mono itself, once, however often the caller then subscribes to what it got back.
     */
    @Test
    void cancels_in_the_wrapped_model_whose_cancel_takes_effect_only_once_subscribed_whether_or_not_the_caller_subscribes() {
        // Given
        AtomicInteger cancelsTakenEffect = new AtomicInteger();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        wrapped.cancelled = Mono.fromRunnable(cancelsTakenEffect::incrementAndGet);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, new InMemoryCheckpointStorage());
        subscribe(model);

        // When
        Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);

        // Then
        assertThat(cancelsTakenEffect).as("cancels that took effect in the wrapped model before anything subscribed to the returned Mono").hasValue(1);
        cancelled.block(TIMEOUT);
        cancelled.block(TIMEOUT);
        assertThat(cancelsTakenEffect).as("cancels that took effect in the wrapped model once the caller subscribed twice").hasValue(1);
    }

    /**
     * The process ends after the call and before the delete reached the storage, so the position survives the crash.
     * A restarted process knows nothing of the subscription, and cancelling the same id there is how the caller
     * finishes the cancel.
     */
    @Test
    void a_cancel_the_process_did_not_live_to_complete_is_finished_by_cancelling_again_after_a_restart() throws Exception {
        // Given
        InMemoryCheckpointStorage durable = new InMemoryCheckpointStorage();
        CountDownLatch deleteEntered = new CountDownLatch(1);
        PositionStorage dyingProcessStorage = new PositionStorage(durable);
        dyingProcessStorage.beforeDelete = Mono.<Void>fromRunnable(deleteEntered::countDown).then(Mono.never());
        ReactorDurableSubscriptionModel dyingProcess = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), dyingProcessStorage);
        runningFromAStoredPosition(dyingProcess, durable);

        // When
        CompletableFuture<Void> cancelledBeforeTheCrash = dyingProcess.cancelSubscription(SUBSCRIPTION_ID).toFuture();
        assertThat(deleteEntered.await(5, TimeUnit.SECONDS)).as("the delete was started before the process ended").isTrue();

        // Then
        assertThat(cancelledBeforeTheCrash.isDone()).as("cancel reported as complete by a process that ended before its delete reached the storage").isFalse();
        assertThat(hasPosition(durable)).as("position in the durable storage left by the crash").isTrue();

        // When
        RecordingSubscriptionModel restartedFeed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel restartedProcess = new ReactorDurableSubscriptionModel(restartedFeed, durable);
        restartedProcess.cancelSubscription(SUBSCRIPTION_ID).toFuture().get(5, TimeUnit.SECONDS);
        subscribe(restartedProcess);

        // Then
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(restartedFeed.startedAt).hasSize(1));
        assertThat(restartedFeed.startedAt.get(0)).as("start position of the subscription made after the restarted process completed the cancel").hasToString(WHERE_THE_FEED_IS_NOW);
    }

    /**
     * The storage has the save of the position the subscription reached, and applies it only after the cancel was
     * called, the way a save sent just before the cancel can reach a store after a delete sent just after it.
     */
    @Test
    void completes_only_once_a_position_save_the_cancelled_subscription_had_started_has_ended() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        CountDownLatch saveEntered = new CountDownLatch(1);
        CountDownLatch releaseSave = new CountDownLatch(1);
        storage.heldSave = REACHED_BY_THE_CANCELLED_SUBSCRIPTION;
        storage.heldSaveEntered = saveEntered;
        storage.releaseHeldSave = releaseSave;
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        feed.events = Flux.just(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION)).concatWith(Flux.never());
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        subscribe(model);
        assertThat(saveEntered.await(5, TimeUnit.SECONDS)).as("the save of the position the subscription reached has reached the storage").isTrue();

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();

            // Then
            assertThat(cancelled.isDone()).as("cancel reported as complete while a position save of the cancelled subscription was still in flight").isFalse();
            releaseSave.countDown();
            cancelled.get(5, TimeUnit.SECONDS);
            assertThat(hasPosition(storage)).as("position in storage once the cancel reported completion").isFalse();
        } finally {
            releaseSave.countDown();
        }
    }

    /**
     * A wrapped model can still be running an event through the action when the cancel reaches it, and the position
     * save behind that action then starts after the cancel has completed.
     */
    @Test
    void a_position_save_the_cancelled_subscription_starts_after_the_cancel_never_reaches_the_storage() {
        // Given
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        subscribedAndStarted(model);
        Function<CloudEvent, Mono<Void>> actionOfTheCancelledSubscription = wrapped.actions.get(0);

        // When
        model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
        actionOfTheCancelledSubscription.apply(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION)).block(TIMEOUT);

        // Then
        assertThat(hasPosition(storage)).as("position in storage after the cancelled subscription handled an event following the completed cancel").isFalse();
    }

    /**
     * The subscribe is still reading where to start when a cancel of the same id runs, with no subscription under that
     * id yet. The cancel began after the subscribe did, so it ends that subscribe as it ends one that has started.
     */
    @Test
    void a_subscribe_still_reading_its_start_position_when_a_cancel_of_the_id_runs_is_ended_by_that_cancel() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        storage.holdNextRead = true;
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()));
        assertThat(storage.heldReadEntered.await(5, TimeUnit.SECONDS)).as("the subscribe is reading its start position").isTrue();

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
            storage.releaseHeldRead.countDown();
            Subscription subscription = subscribed.get(5, TimeUnit.SECONDS);

            // Then
            assertThat(catchThrowable(() -> subscription.waitUntilStarted().block(TIMEOUT))).as("outcome of the subscribe the cancel overtook").isInstanceOf(CancellationException.class);
            assertThat(wrapped.subscribedIds).as("subscriptions handed to the wrapped model").isEmpty();
            assertThat(hasPosition(storage)).as("position stored after the cancel completed").isFalse();
        } finally {
            storage.releaseHeldRead.countDown();
        }
    }

    /**
     * The subscribe reads the position of the subscription being cancelled before the delete reaches the storage, and
     * the read answers after the cancel completed. The subscribe is ended, so that position is never where a
     * subscription of the id starts.
     */
    @Test
    void a_subscribe_whose_start_position_read_overlaps_a_cancel_is_ended_by_it_and_stores_nothing() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        storage.save(SUBSCRIPTION_ID, REACHED_BEFORE_THE_CANCEL).block(TIMEOUT);
        storage.holdNextRead = true;
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()));
        assertThat(storage.heldReadEntered.await(5, TimeUnit.SECONDS)).as("the subscribe is reading its start position").isTrue();

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
            storage.releaseHeldRead.countDown();
            Subscription subscription = subscribed.get(5, TimeUnit.SECONDS);

            // Then
            assertThat(catchThrowable(() -> subscription.waitUntilStarted().block(TIMEOUT))).as("outcome of the subscribe whose read overlapped the cancel").isInstanceOf(CancellationException.class);
            assertThat(wrapped.startedAt).as("start positions the wrapped model was handed").isEmpty();
            assertThat(hasPosition(storage)).as("position stored after the cancel completed").isFalse();
        } finally {
            storage.releaseHeldRead.countDown();
        }
    }

    /**
     * This model drives the feed itself here. The action of the cancelled subscription has ended, and the save behind
     * it is about to start, when the cancel is called. The save goes on after the cancel completed.
     */
    @Test
    void a_position_save_the_cancelled_subscription_would_start_after_the_cancel_never_reaches_the_storage_when_this_model_drives_the_feed() throws Exception {
        // Given
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        feed.events = Flux.just(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION)).concatWith(Flux.never());
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        AtomicReference<@Nullable Thread> actionThread = new AtomicReference<>();
        CountDownLatch saveAboutToStart = new CountDownLatch(1);
        CountDownLatch releaseSave = new CountDownLatch(1);
        // The first operator the save assembles is where it goes on to check whether it may still write
        Hooks.onEachOperator(PAUSE_HOOK, publisher -> {
            if (Thread.currentThread() == actionThread.get() && saveAboutToStart.getCount() > 0 && publisher.getClass().getSimpleName().equals("MonoDefer")) {
                saveAboutToStart.countDown();
                awaitUninterruptibly(releaseSave);
            }
            return publisher;
        });

        try {
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.<Void>fromRunnable(() -> actionThread.set(Thread.currentThread()))
                    .subscribeOn(Schedulers.boundedElastic()));
            assertThat(saveAboutToStart.await(5, TimeUnit.SECONDS)).as("the action has ended and the save behind it is about to start").isTrue();

            // When
            model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
            releaseSave.countDown();
            await().atMost(TIMEOUT).until(() -> isIdle(requireThread(actionThread)));

            // Then
            assertThat(hasPosition(storage)).as("position in storage after the save behind the action of the cancelled subscription went on").isFalse();
        } finally {
            releaseSave.countDown();
            Hooks.resetOnEachOperator(PAUSE_HOOK);
        }
    }

    /**
     * The cancel has taken the subscription out of this model and out of the wrapped model, and the storage holds the
     * delete of the checkpoint, when the subscribe of the same id arrives. The subscribe reads that checkpoint and the
     * subscription resumes from it, as it would without the cancel.
     */
    @Test
    void a_subscribe_arriving_while_the_cancel_is_still_under_way_resumes_from_the_checkpoint_the_storage_still_holds() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        runningFromAStoredPosition(model, storage);

        // When
        @Nullable Throwable subscribeFailure = subscribeWhileTheDeleteIsHeld(model, storage);

        // Then
        assertThat(subscribeFailure).as("failure of the subscribe that arrived during the cancel").isNull();
        assertThat(wrapped.startedAt.get(1)).as("start position of the subscribe that arrived during the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
    }

    /**
     * The cancel has taken the subscription out of this model and has not reached the wrapped model yet when the
     * subscribe of the same id arrives. The wrapped model cancels by id, so that cancel would end the subscription the
     * subscribe hands it, and the subscribe is refused as a duplicate.
     */
    @Test
    void a_subscribe_arriving_before_the_cancel_has_reached_the_wrapped_model_is_refused_as_a_duplicate() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        runningFromAStoredPosition(model, storage);

        // When
        // Outside the lock the cancel takes, which the subscribe takes too
        Object positionLock = field(model, "positionLock");
        @Nullable Throwable subscribeFailure = subscribeWhileTheCancelIsHeld(model, publisher -> publisher.getClass().getSimpleName().equals("MonoWhen") && !Thread.holdsLock(positionLock));

        // Then
        assertThat(subscribeFailure).as("failure of the subscribe that arrived before the cancel reached the wrapped model").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(wrapped.startedAt).as("start positions the wrapped model was handed").hasSize(1);
    }

    /**
     * The subscribe finds the delete of the cancel while the storage holds it. Nothing is stored for the id, so the
     * subscription starts from where the feed is, and records that start position once the delete has ended.
     */
    @Test
    void a_subscribe_that_finds_a_delete_the_storage_has_not_applied_yet_records_its_own_start_position_once_it_has_ended() throws Exception {
        // Given
        // Evaluates no condition on a delete, so a try deletes even when nothing is stored, and the storage holds it
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);

        // When
        @Nullable Throwable subscribeFailure = subscribeWhileTheDeleteIsHeld(model, storage);

        // Then
        assertThat(subscribeFailure).as("failure of the subscribe that found the delete").isNull();
        assertThat(wrapped.startedAt.get(0)).as("start position of the subscribe that found the delete").hasToString(WHERE_THE_FEED_IS_NOW);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storage.read(SUBSCRIPTION_ID).map(Checkpoint::asString).block(TIMEOUT)).as("position stored for the subscribe that found the delete").isEqualTo(WHERE_THE_FEED_IS_NOW));
    }

    /**
     * The storage applies the save of the position the cancelled subscription reached only well after the cancel was
     * called, and applies it whether or not anything still waits for it, the way a save already sent to a store does.
     * The rebuild of the same id is subscribed without waiting for the cancel.
     */
    @Test
    void a_position_save_of_the_cancelled_subscription_that_the_storage_is_slow_to_answer_never_overwrites_the_rebuilds_position() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        CountDownLatch saveEntered = new CountDownLatch(1);
        CountDownLatch releaseSave = new CountDownLatch(1);
        storage.heldSave = REACHED_BY_THE_CANCELLED_SUBSCRIPTION;
        storage.heldSaveEntered = saveEntered;
        storage.releaseHeldSave = releaseSave;
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        feed.events = Flux.just(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION)).concatWith(Flux.never());
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        assertThat(saveEntered.await(5, TimeUnit.SECONDS)).as("the save of the position the subscription reached has reached the storage").isTrue();

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            feed.events = Flux.just(eventAt(REBUILT_UP_TO_3)).concatWith(Flux.never());
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());
            waitFor(HELD_BY_THE_STORAGE);
            boolean cancelCompletedWhileTheSaveWasHeld = cancelled.isDone();
            releaseSave.countDown();
            assertThat(storage.heldSaveApplied.await(5, TimeUnit.SECONDS)).as("the storage applied the held save of the cancelled subscription").isTrue();

            // Then
            // The rebuild handled the latest event of the id, and nothing the cancelled subscription reached may outlive
            // the cancel, so a restart has to resume from the rebuild's position
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedPosition(storage)).as("position stored once the storage applied the save of the cancelled subscription and the rebuild handled an event").isEqualTo(REBUILT_UP_TO_3.asString()));
            assertThat(cancelCompletedWhileTheSaveWasHeld).as("cancel reported as complete while a position save of the cancelled subscription was held").isFalse();
            cancelled.get(5, TimeUnit.SECONDS);
        } finally {
            releaseSave.countDown();
        }
    }

    /**
     * The storage evaluates a condition on a delete, and applies the delete only well after the cancel was called,
     * whether or not anything still waits for it. The next subscription of the id is made without waiting for the
     * cancel, and starts and handles an event while the storage still holds the delete. It resumes from the checkpoint
     * of the cancelled subscription, and once the storage applies the delete, the position it stored is still there.
     */
    @Test
    void a_delete_the_storage_is_slow_to_answer_never_removes_the_position_of_the_next_subscription_of_the_id() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(true);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            feed.events = Flux.just(eventAt(HANDLED_BY_THE_NEW_SUBSCRIPTION)).concatWith(Flux.never());
            // On another thread that may block, so a subscribe that waits for the delete fails the test instead of
            // hanging it
            CompletableFuture<Void> subscribed = CompletableFuture.runAsync(() -> subscribe(model));
            Throwable subscribeEnded = catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedPosition(storage)).as("position stored while the storage held the delete").isEqualTo(HANDLED_BY_THE_NEW_SUBSCRIPTION.asString()));
            boolean deleteAppliedBeforeTheEventWasStored = storage.heldDeleteApplied.isDone();
            boolean cancelCompletedWhileTheDeleteWasHeld = cancelled.isDone();
            releaseDelete.countDown();
            storage.heldDeleteApplied.get(5, TimeUnit.SECONDS);

            // Then
            assertThat(subscribeEnded).as("how the subscribe ended while the storage held the delete").isNull();
            assertThat(deleteAppliedBeforeTheEventWasStored).as("whether the storage had applied the delete when the event was stored").isFalse();
            // The storage still held the checkpoint of the cancelled subscription at the subscribe, so the default
            // start resumes from it
            assertThat(feed.startedAt.get(1)).as("start position of the subscription made without waiting for the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            // The new subscription handled an event after the cancel, so a restart has to resume from there
            assertThat(storedPosition(storage)).as("position stored once the storage applied the delete of the cancel").isEqualTo(HANDLED_BY_THE_NEW_SUBSCRIPTION.asString());
            assertThat(cancelCompletedWhileTheDeleteWasHeld).as("cancel reported as complete while its delete was held").isFalse();
            cancelled.get(5, TimeUnit.SECONDS);
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * The storage evaluates a condition on a delete and holds the delete of a cancel, and the subscribe of the same id
     * made without waiting for the cancel writes the checkpoint of the cancelled subscription back. The storage holds
     * that write too, and applies the delete before the subscription reads storage, which removes the checkpoint. The
     * subscription does not wait for the write. It writes that checkpoint itself before it starts, at a version neither
     * the delete nor the write back removes or replaces, and starts from it, as it would without the cancel. The next
     * subscription of the id resumes from it once the write back has reached the store.
     */
    @Test
    void a_subscription_whose_write_back_is_held_starts_from_the_checkpoint_of_the_cancelled_subscription_and_the_next_one_resumes_from_it() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(true);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch writeBackEntered = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        storage.heldSave = REACHED_BEFORE_THE_CANCEL;
        storage.heldSaveEntered = writeBackEntered;
        storage.releaseHeldSave = releaseWriteBack;
        RecordingSubscriptionModel nextFeed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel next = new ReactorDurableSubscriptionModel(nextFeed, storage);

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() >= 1);
            storage.releaseNextRead = releaseRead;
            CompletableFuture<Void> subscribed = CompletableFuture.runAsync(() -> subscribe(model));
            assertThat(writeBackEntered.await(5, TimeUnit.SECONDS)).as("the checkpoint of the cancelled subscription is being written back").isTrue();
            assertThat(storage.nextReadEntered.await(5, TimeUnit.SECONDS)).as("the subscription reads storage").isTrue();
            releaseDelete.countDown();
            storage.heldDeleteApplied.get(5, TimeUnit.SECONDS);
            boolean storedOnceTheDeleteApplied = hasPosition(storage);
            releaseRead.countDown();
            subscribed.get(5, TimeUnit.SECONDS);
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 2);
            @Nullable String storedWhileTheWriteBackWasHeld = storedPosition(storage);
            releaseWriteBack.countDown();
            cancelled.get(5, TimeUnit.SECONDS);
            model.shutdown();
            next.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(storedOnceTheDeleteApplied).as("whether a checkpoint was stored once the storage applied the delete").isFalse();
            assertThat(feed.startedAt.get(1)).as("start position of the subscription made without waiting for the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            assertThat(storedWhileTheWriteBackWasHeld).as("position stored while the storage held the write back").isEqualTo(REACHED_BEFORE_THE_CANCEL.asString());
            assertThat(nextFeed.startedAt).as("start positions of the next subscription of the id").singleElement().hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            releaseWriteBack.countDown();
            releaseRead.countDown();
            model.shutdown();
            next.shutdown();
        }
    }

    /**
     * As above, except that the storage fails the write of the checkpoint back. The subscription writes that
     * checkpoint itself before it starts, so it starts from it rather than from where the feed is, and the next
     * subscription of the id resumes from it.
     */
    @Test
    void a_subscription_whose_write_back_failed_starts_from_the_checkpoint_of_the_cancelled_subscription_and_the_next_one_resumes_from_it() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(true);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        storage.failedSave = REACHED_BEFORE_THE_CANCEL;
        RecordingSubscriptionModel nextFeed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel next = new ReactorDurableSubscriptionModel(nextFeed, storage);

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() >= 1);
            storage.releaseNextRead = releaseRead;
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()));
            assertThat(storage.nextReadEntered.await(5, TimeUnit.SECONDS)).as("the subscription reads storage").isTrue();
            releaseDelete.countDown();
            storage.heldDeleteApplied.get(5, TimeUnit.SECONDS);
            boolean storedOnceTheDeleteApplied = hasPosition(storage);
            releaseRead.countDown();
            Subscription subscription = subscribed.get(5, TimeUnit.SECONDS);
            Throwable startEnded = catchThrowable(() -> subscription.waitUntilStarted().block(TIMEOUT));
            cancelled.get(5, TimeUnit.SECONDS);
            model.shutdown();
            next.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);

            // Then
            assertThat(storedOnceTheDeleteApplied).as("whether a checkpoint was stored once the storage applied the delete").isFalse();
            assertThat(startEnded).as("how waiting for the start of the subscription ended").isNull();
            assertThat(feed.startedAt).as("start positions").hasSize(2);
            assertThat(feed.startedAt.get(1)).as("start position of the subscription made without waiting for the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            assertThat(nextFeed.startedAt).as("start positions of the next subscription of the id").singleElement().hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            releaseRead.countDown();
            model.shutdown();
            next.shutdown();
        }
    }

    /**
     * The storage refuses every condition on a delete, and applies the delete of a cancel only well after the cancel was
     * called. The next subscription of the id is made without waiting for the cancel. Nothing stops the delete the
     * storage holds from removing a checkpoint once it is applied, so the subscription waits for it before it starts,
     * and then writes back the checkpoint of the cancelled subscription that the delete removed. The subscription
     * resumes from it, as it would without the cancel, and the position it stores once it handled an event is still
     * there.
     */
    @Test
    void a_subscription_made_while_a_storage_that_evaluates_no_condition_on_a_delete_holds_one_starts_after_it_and_resumes_from_the_checkpoint_it_removed() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(false);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            feed.events = Flux.just(eventAt(HANDLED_BY_THE_NEW_SUBSCRIPTION)).concatWith(Flux.never());
            CompletableFuture<Void> subscribed = CompletableFuture.runAsync(() -> subscribe(model));
            waitFor(HELD_BY_THE_STORAGE);
            int startedWhileTheDeleteWasHeld = feed.startedAt.size() - 1;
            releaseDelete.countDown();
            subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // Then
            assertThat(startedWhileTheDeleteWasHeld).as("subscriptions started while the storage held the delete").isZero();
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 2);
            assertThat(feed.startedAt.get(1)).as("start position of the subscription made without waiting for the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(storedPosition(storage)).as("position stored once the subscription handled an event").isEqualTo(HANDLED_BY_THE_NEW_SUBSCRIPTION.asString()));
            cancelled.get(5, TimeUnit.SECONDS);
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * The rebuild is subscribed without waiting for the cancel, with a start position that reads the stored position
     * itself and replays from the beginning when none is stored, the way the Spring Boot starter's BEGINNING start with
     * the default resume behaviour does. Its function runs once the storage holds the checkpoint of the cancelled
     * subscription again, and answers the subscription-model default. Where the storage evaluates a condition on a
     * delete, this model writes that checkpoint back at once, before the storage has deleted anything. Where it
     * evaluates none, the delete can remove the checkpoint, so the function runs once the delete has ended and this
     * model has written the checkpoint back. Either way the rebuild resumes from that checkpoint instead of replaying,
     * as it would without the cancel.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_rebuild_that_did_not_wait_for_the_cancel_and_reads_the_stored_position_itself_resumes_from_the_checkpoint_the_storage_still_holds(boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        StartAt rebuild = ResumeStartPositions.replayThenResume(SUBSCRIPTION_ID, storage, StartAt.checkpoint(BEGINNING));

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            subscribedReleasingTheDelete(model, rebuild, releaseDelete);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(feed.startedAt).hasSize(2));
            // The storage held the checkpoint of the cancelled subscription when the start position read it
            assertThat(feed.startedAt.get(1)).as("start position of the rebuild subscribed right after the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, for a DCB subscription.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_dcb_rebuild_that_did_not_wait_for_the_cancel_and_reads_the_stored_position_itself_resumes_from_the_checkpoint_the_storage_still_holds(boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        StartAt rebuild = ResumeStartPositions.replayThenResumeDcb(SUBSCRIPTION_ID, storage, DcbStartAt.beginning()).toStartAt();

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            subscribedReleasingTheDelete(model, rebuild, releaseDelete);

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(feed.startedAt).hasSize(2));
            // The storage held the checkpoint of the cancelled subscription when the start position read it
            assertThat(feed.startedAt.get(1)).as("start position of the DCB rebuild subscribed right after the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, on a wrapped model that manages named subscriptions of its own.
     */
    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void a_rebuild_on_a_named_model_that_did_not_wait_for_the_cancel_and_reads_the_stored_position_itself_resumes_from_the_checkpoint_the_storage_still_holds(boolean conditionalDeletes) throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        StartAt rebuild = ResumeStartPositions.replayThenResume(SUBSCRIPTION_ID, storage, StartAt.checkpoint(BEGINNING));

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            subscribedReleasingTheDelete(model, rebuild, releaseDelete).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)
                    .waitUntilStarted().block(TIMEOUT);

            // Then
            // The storage held the checkpoint of the cancelled subscription when the start position read it
            assertThat(wrapped.startedAt.get(1)).as("start position of the rebuild subscribed right after the cancel").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * The storage fails the delete of the cancel a few times before it would succeed, as during a short outage. After
     * a failed delete the checkpoint of the cancelled subscription is still stored, and a subscribe of the id made
     * while the model waits to try again takes the delete over, so the model makes no further try and the cancel
     * completes. The start position reads the checkpoint the storage still holds, so the subscription resumes from
     * there, a rebuild whose start position reads the stored position itself included, as it would without the
     * cancel.
     */
    @ParameterizedTest
    @CsvSource({"false, rebuild", "false, default", "true, rebuild", "true, default"})
    void a_subscribe_made_while_the_delete_of_a_cancel_is_tried_again_resumes_from_the_checkpoint_the_storage_still_holds(boolean handsOver, String startPosition) {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        storage.deleteFailures.set(3);

        try {
            // When
            Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
            model.subscribe(SUBSCRIPTION_ID, null, startPosition.equals("rebuild") ? replayThenResume(storage) : StartAt.subscriptionModelDefault(), __ -> Mono.empty());
            Throwable cancelEnded = catchThrowable(() -> cancelled.block(TIMEOUT));

            // Then
            await().atMost(TIMEOUT).until(() -> startedAt.size() == 2);
            assertThat(resolved(startedAt.get(1))).as("start position of the subscription made right after the cancel")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            assertThat(cancelEnded).as("how the cancel ended").isNull();
            assertThat(storage.deleteAttempts).as("deletes the storage was asked for").hasValue(1);
        } finally {
            model.shutdown();
        }
    }

    /**
     * The storage fails every delete, as during an outage that outlasts the process. The model keeps trying until it
     * is shut down, so the cancel ends neither way before then, and once the shutdown stopped the tries it fails with
     * what the storage answered last.
     */
    @Test
    void a_shutdown_stops_the_tries_of_a_delete_that_keeps_failing_and_the_cancel_then_fails_with_the_last_error() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        storage.deleteFailures.set(Integer.MAX_VALUE);
        CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
        await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() >= 3 || cancelled.isDone());
        boolean cancelEndedBeforeTheShutdown = cancelled.isDone();

        // When
        model.shutdown();

        // Then
        assertThat(cancelEndedBeforeTheShutdown).as("whether the cancel ended while the delete was being tried again").isFalse();
        assertThat(catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))).as("how the cancel ended once the model shut down")
                .hasRootCauseMessage(DELETE_FAILED);
    }

    /**
     * The storage fails every delete, and the model is shut down while it waits to try again. The shutdown ends that
     * wait at once, so the storage is asked for no further delete and the cancel fails with what the storage answered
     * last. A second cancel of the id, whose delete is queued behind the first, makes no try either and fails with the
     * same error.
     */
    @Test
    void a_shutdown_while_a_failed_delete_waits_to_be_tried_again_asks_the_storage_for_no_further_delete() {
        // Given
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        storage.deleteFailures.set(Integer.MAX_VALUE);
        CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
        // After four failed tries the next one is due 400 milliseconds or more after the last
        await().atMost(TIMEOUT).pollInterval(Duration.ofMillis(5)).until(() -> storage.deleteAttempts.get() >= 4);
        CompletableFuture<Void> cancelledAgain = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
        int deletesAskedForBeforeTheShutdown = storage.deleteAttempts.get();

        // When
        model.shutdown();

        // Then
        assertThat(catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))).as("how the cancel ended once the model shut down")
                .hasRootCauseMessage(DELETE_FAILED);
        assertThat(catchThrowable(() -> cancelledAgain.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS))).as("how the cancel queued behind it ended once the model shut down")
                .hasRootCauseMessage(DELETE_FAILED);
        assertThat(storage.deleteAttempts).as("deletes the storage was asked for, once both cancels had ended").hasValue(deletesAskedForBeforeTheShutdown);
    }

    /**
     * The storage fails every delete and the model is shut down before one succeeds. Nobody waits for the cancel, so the
     * warning is where the person running the application learns that the checkpoint is still stored, and it says what
     * to do when several instances run the subscription.
     */
    @Test
    void a_delete_that_fails_until_the_model_is_shut_down_is_logged_with_how_to_cancel_it_when_several_instances_run_the_subscription() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        storage.deleteFailures.set(Integer.MAX_VALUE);
        try (LoggedByTheModel logged = new LoggedByTheModel()) {
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() >= 2);

            // When
            model.shutdown();
            catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(logged.at(Level.WARN)).as("warnings about the delete")
                    .containsOnlyOnce("Failed to delete the stored checkpoint of cancelled subscription " + SUBSCRIPTION_ID + " before the model was shut down. "
                                      + "Cancel it again once it runs, or a later subscribe with the subscription-model default start position resumes from that checkpoint. "
                                      + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT));
        }
    }

    /**
     * A rebuild with a start position that reads the stored position itself is subscribed while a storage that
     * evaluates a condition on a delete still holds the delete of a cancel of the id. Its function runs where it would
     * without the delete, which is at the subscribe when it is handed to a wrapped model that is stopped, and at the
     * start of this model when the subscribe came while this model was stopped. Neither waits for the delete, and the
     * function reads the checkpoint of the cancelled subscription, which the storage still holds, so the rebuild
     * resumes from it.
     */
    @ParameterizedTest
    @CsvSource({"true, stopped", "false, started-once-subscribed"})
    void a_rebuild_subscribed_while_the_delete_of_a_cancel_runs_resumes_from_the_checkpoint_the_storage_still_holds_without_waiting_for_the_delete(boolean handsOver, String where) {
        // Given
        PositionStorage storage = new PositionStorage(true);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            if (where.equals("stopped")) {
                wrapped.running = false;
            } else {
                model.stop();
            }
            model.subscribe(SUBSCRIPTION_ID, null, replayThenResume(storage), __ -> Mono.empty());
            if (where.equals("started-once-subscribed")) {
                model.start(true);
            }

            // Then
            await().atMost(TIMEOUT).until(() -> startedAt.size() == 2);
            assertThat(storage.heldDeleteApplied).as("whether the storage had applied the delete when the rebuild started").isNotDone();
            assertThat(resolved(startedAt.get(1))).as("start position of the rebuild subscribed while the delete ran")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, subscribed on a thread where Reactor does not allow blocking, a WebFlux request thread for example.
     * The subscribe returns without asking the function, which reads the stored position with a blocking call. It is
     * asked on another thread once the delete has ended and the checkpoint it removed is written back, so the rebuild
     * resumes from that checkpoint.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_rebuild_subscribed_on_a_thread_that_may_not_block_while_the_delete_of_a_cancel_runs_resumes_from_the_checkpoint_once_the_delete_ended(boolean handsOver) {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            // When
            model.cancelSubscription(SUBSCRIPTION_ID);
            Throwable thrown = catchThrowable(() -> Mono.fromCallable(() -> model.subscribe(SUBSCRIPTION_ID, null, replayThenResume(storage), __ -> Mono.empty()))
                    .subscribeOn(Schedulers.parallel())
                    .block(TIMEOUT));
            int startedWhileTheDeleteRan = startedAt.size();
            releaseDelete.countDown();

            // Then
            assertThat(thrown).as("how the subscribe on a thread that may not block ended").isNull();
            assertThat(startedWhileTheDeleteRan).as("subscriptions started while the delete ran").isEqualTo(1);
            await().atMost(TIMEOUT).until(() -> startedAt.size() == 2);
            assertThat(resolved(startedAt.get(1))).as("start position of the rebuild once the delete ended")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * A rebuild with a start position that reads the stored position itself, and replays from a position of its own
     * when none is stored, is subscribed once the storage has applied the delete of a cancel of the id and before the
     * checkpoint the delete removed is written back. Its function is asked only once storage holds that checkpoint
     * again, so the rebuild resumes from it, as it would without the cancel. Asked before, it finds nothing stored and
     * replays from its own position, which skips every event after the checkpoint when that position is later, and
     * delivers every event before the checkpoint again when it is the beginning.
     */
    @ParameterizedTest
    @CsvSource({
            "false, true, false, false", "false, true, true, false", "false, false, false, false", "false, false, true, false",
            "true, true, false, false", "true, true, true, false", "true, false, false, false", "true, false, true, false",
            "false, true, false, true", "false, true, true, true", "false, false, false, true", "false, false, true, true",
            "true, true, false, true", "true, true, true, true", "true, false, false, true", "true, false, true, true"})
    void a_rebuild_subscribed_once_the_delete_of_a_cancel_removed_the_checkpoint_and_before_it_is_written_back_resumes_from_it(
            boolean dcb, boolean conditionalDeletes, boolean replaysFromLater, boolean handsOver) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        storage.releaseAppliedDelete = releaseDelete;
        storage.heldSave = REACHED_BEFORE_THE_CANCEL;
        storage.releaseHeldSave = releaseWriteBack;
        StartAt rebuild = dcb
                ? ResumeStartPositions.replayThenResumeDcb(SUBSCRIPTION_ID, storage, replaysFromLater ? DcbStartAt.afterPosition(1000) : DcbStartAt.beginning()).toStartAt()
                : ResumeStartPositions.replayThenResume(SUBSCRIPTION_ID, storage, StartAt.checkpoint(replaysFromLater ? LATER_THAN_THE_CHECKPOINT : BEGINNING));

        try {
            model.cancelSubscription(SUBSCRIPTION_ID);
            awaitLatch(storage.appliedDeleteApplied);
            boolean storedOnceTheDeleteApplied = hasPosition(storage);

            // When
            Subscriber subscriber = Subscriber.subscribing(model, rebuild);
            await().atMost(TIMEOUT).until(subscriber::askedEndedOrWaiting);
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            await().atMost(TIMEOUT).until(() -> startedAt.size() == 2);
            assertThat(storedOnceTheDeleteApplied).as("whether the storage held a checkpoint once it applied the delete").isFalse();
            assertThat(resolved(startedAt.get(1))).as("start position of the rebuild subscribed before the checkpoint was written back")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, and while the subscription waits for the checkpoint the delete removed to be written back, the caller
     * cancels the id, or shuts the model down. Waiting for the start of the subscription ends with the cancel or the
     * shutdown, and the function of the start position is never asked.
     */
    @ParameterizedTest
    @CsvSource({"false, cancel", "true, cancel", "false, shutdown", "true, shutdown"})
    void a_rebuild_waiting_for_the_checkpoint_the_delete_of_a_cancel_removed_ends_with_a_cancel_or_a_shutdown(boolean handsOver, String endedBy) {
        // Given
        PositionStorage storage = new PositionStorage(true);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        storage.releaseAppliedDelete = releaseDelete;
        storage.heldSave = REACHED_BEFORE_THE_CANCEL;
        storage.releaseHeldSave = releaseWriteBack;

        try {
            model.cancelSubscription(SUBSCRIPTION_ID);
            awaitLatch(storage.appliedDeleteApplied);
            Subscriber subscriber = Subscriber.subscribing(model, replayThenResume(storage));
            await().atMost(TIMEOUT).until(subscriber::askedEndedOrWaiting);

            // When
            if (endedBy.equals("cancel")) {
                model.cancelSubscription(SUBSCRIPTION_ID);
            } else {
                model.shutdown();
            }
            Throwable outcome = subscriber.outcome();

            // Then
            if (endedBy.equals("cancel")) {
                assertThat(outcome).as("how the subscribe cancelled while it waited ended").isInstanceOf(CancellationException.class);
            } else {
                assertThat(outcome).as("how the subscribe that waited when the model shut down ended").satisfiesAnyOf(
                        thrown -> assertThat(thrown).isInstanceOf(SubscriptionModelShutdownException.class),
                        thrown -> assertThat(thrown).hasCauseInstanceOf(SubscriptionModelShutdownException.class));
            }
            assertThat(subscriber.asked()).as("whether the start position was asked").isFalse();
            assertThat(startedAt).as("subscriptions started").hasSize(1);
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, and the first write back of the checkpoint the delete removed fails. The model logs a warning and
     * writes it again, and the function of the start position is asked once that write has succeeded, so the rebuild
     * resumes from the checkpoint.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_rebuild_waiting_for_the_checkpoint_the_delete_of_a_cancel_removed_resumes_from_it_when_the_first_write_back_fails(boolean handsOver) {
        // Given
        PositionStorage storage = new PositionStorage(false);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseAppliedDelete = releaseDelete;
        storage.failedSave = REACHED_BEFORE_THE_CANCEL;

        try (LoggedByTheModel logged = new LoggedByTheModel()) {
            model.cancelSubscription(SUBSCRIPTION_ID);
            awaitLatch(storage.appliedDeleteApplied);
            Subscriber subscriber = Subscriber.subscribing(model, replayThenResume(storage));
            await().atMost(TIMEOUT).until(subscriber::askedEndedOrWaiting);

            // When
            releaseDelete.countDown();
            Throwable outcome = subscriber.outcome();

            // Then
            assertThat(outcome).as("how waiting for the start of the subscription ended").isNull();
            assertThat(subscriber.asked()).as("whether the start position was asked").isTrue();
            assertThat(startedAt).as("subscriptions started").hasSize(2);
            assertThat(resolved(startedAt.get(1))).as("start position of the rebuild once the checkpoint was written back")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            assertThat(logged.at(Level.WARN)).as("warnings about the write back")
                    .filteredOn(message -> message.startsWith("Could not write back the stored checkpoint of subscription " + SUBSCRIPTION_ID))
                    .hasSize(1);
        } finally {
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * A dynamic start position that reads no storage is subscribed on a thread where Reactor does not allow blocking,
     * a WebFlux request thread for example. With no delete of the id, or one under way that read nothing stored, there
     * is nothing to write back. It is then asked on that thread before the subscribe returns when the subscription is
     * handed to a wrapped model, and on a thread of this model's own when this model drives it. With a checkpoint a delete
     * removed or is about to remove still to be written back, on either storage, the subscribe returns without asking
     * it. It is asked on another thread once the checkpoint is written back, and the subscription starts from its
     * answer.
     */
    @ParameterizedTest
    @CsvSource({"false, no-delete", "true, no-delete", "false, delete-of-nothing", "true, delete-of-nothing",
            "false, write-back-after-the-delete", "true, write-back-after-the-delete", "false, write-back-at-once", "true, write-back-at-once"})
    void a_dynamic_start_position_subscribed_on_a_thread_that_may_not_block_is_asked_there_unless_a_checkpoint_awaits_its_write_back(boolean handsOver, String delete) {
        // Given
        PositionStorage storage = new PositionStorage(delete.equals("write-back-at-once"));
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        List<StartAt> startedAt = handsOver ? wrapped.startedAt : feed.startedAt;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        if (delete.equals("delete-of-nothing")) {
            runningFromAStoredPosition(model, storage);
            storage.backing.delete(SUBSCRIPTION_ID).block(TIMEOUT);
            storage.releaseHeldDelete = releaseDelete;
            model.cancelSubscription(SUBSCRIPTION_ID);
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() == 1);
        } else if (!delete.equals("no-delete")) {
            runningFromAStoredPosition(model, storage);
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);
        }
        int startedBefore = startedAt.size();
        AtomicReference<@Nullable Thread> subscriber = new AtomicReference<>();
        AtomicReference<@Nullable Thread> askedOn = new AtomicReference<>();
        AtomicBoolean returned = new AtomicBoolean();
        AtomicBoolean askedBeforeItReturned = new AtomicBoolean();

        try {
            // When
            Throwable thrown = catchThrowable(() -> Mono.fromRunnable(() -> {
                        subscriber.set(Thread.currentThread());
                        model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(() -> {
                            askedOn.set(Thread.currentThread());
                            askedBeforeItReturned.set(!returned.get());
                            return StartAt.checkpoint(REACHED_BEFORE_THE_CANCEL);
                        }), __ -> Mono.empty());
                        returned.set(true);
                    })
                    .subscribeOn(Schedulers.parallel())
                    .block(TIMEOUT));
            @Nullable Thread askedWhileTheDeleteRan = askedOn.get();
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            assertThat(thrown).as("how the subscribe on a thread that may not block ended").isNull();
            await().atMost(TIMEOUT).until(() -> startedAt.size() == startedBefore + 1);
            assertThat(resolved(startedAt.getLast())).as("start position of the subscription").hasToString(REACHED_BEFORE_THE_CANCEL.asString());
            if ((delete.equals("no-delete") || delete.equals("delete-of-nothing")) && handsOver) {
                assertThat(askedOn).as("the thread the start position was asked on").hasValue(subscriber.get());
                assertThat(askedBeforeItReturned).as("whether the start position was asked before the subscribe returned").isTrue();
            } else if (delete.equals("no-delete") || delete.equals("delete-of-nothing")) {
                assertThat(askedOn.get()).as("the thread the start position was asked on").isNotNull().isNotSameAs(subscriber.get());
            } else {
                assertThat(askedWhileTheDeleteRan).as("the thread the start position was asked on while the delete ran").isNull();
                assertThat(askedOn.get()).as("the thread the start position was asked on").isNotNull().isNotSameAs(subscriber.get());
                assertThat(askedBeforeItReturned).as("whether the start position was asked before the subscribe returned").isFalse();
            }
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * A dynamic start position that answers {@link StartAt#now()} is subscribed on a thread where Reactor does not
     * allow blocking while a checkpoint a delete of the id removed or is about to remove waits to be written back. The
     * subscribe returns at once, and the feed opens once the checkpoint is written back, from where the feed was at the
     * subscribe. So every event written after the subscribe returned is delivered, the ones written before the write
     * back ended included.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_start_position_answering_now_subscribed_on_a_thread_that_may_not_block_starts_where_the_feed_was_at_the_subscribe_once_the_checkpoint_is_written_back(boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);

        try {
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);

            // When
            Mono.fromRunnable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(StartAt::now), __ -> Mono.empty()))
                    .subscribeOn(Schedulers.parallel())
                    .block(TIMEOUT);
            feed.globalCheckpoint = new StringBasedCheckpoint(WHERE_THE_FEED_IS_LATER);
            int startedWhileTheCheckpointAwaitedItsWriteBack = feed.startedAt.size();
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 2);
            assertThat(startedWhileTheCheckpointAwaitedItsWriteBack).as("subscriptions started while the checkpoint awaited its write back").isEqualTo(1);
            assertThat(feed.startedAt.get(1)).as("start position of the subscription that answered now").hasToString(WHERE_THE_FEED_IS_NOW);
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, for a registration made on a stopped model and started by {@link ReactorDurableSubscriptionModel#start(boolean)}
     * on a thread where Reactor does not allow blocking. The start position is asked once the checkpoint is written
     * back, and its answer starts the subscription from where the feed was at the start.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_start_position_answering_now_started_on_a_thread_that_may_not_block_starts_where_the_feed_was_at_the_start_once_the_checkpoint_is_written_back(boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);

        try {
            model.stop();
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(StartAt::now), __ -> Mono.empty());
            feed.globalCheckpoint = new StringBasedCheckpoint(WHERE_THE_FEED_IS_AT_THE_START);

            // When
            Mono.fromRunnable(() -> model.start(true))
                    .subscribeOn(Schedulers.parallel())
                    .block(TIMEOUT);
            feed.globalCheckpoint = new StringBasedCheckpoint(WHERE_THE_FEED_IS_LATER);
            int startedWhileTheCheckpointAwaitedItsWriteBack = feed.startedAt.size();
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 2);
            assertThat(startedWhileTheCheckpointAwaitedItsWriteBack).as("subscriptions started while the checkpoint awaited its write back").isEqualTo(1);
            assertThat(feed.startedAt.get(1)).as("start position of the subscription that answered now").hasToString(WHERE_THE_FEED_IS_AT_THE_START);
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * A registration made on a stopped model, with a start position that reads the stored position itself and replays
     * from the beginning when none is stored, is started by {@link ReactorDurableSubscriptionModel#start(boolean)}
     * while a checkpoint a delete of the id removed or is about to remove waits to be written back. Another
     * subscription registered on the stopped model has nothing to wait for. The start returns without waiting for the
     * write back, the other subscription opens its feed at once, and the rebuild counts as running meanwhile. The
     * function is asked on another thread once the checkpoint is written back, so the rebuild resumes from it, as it
     * would without the cancel.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_rebuild_started_while_the_checkpoint_awaits_its_write_back_resumes_from_it_without_the_start_or_another_subscription_waiting(boolean conditionalDeletes) throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        AtomicReference<@Nullable Thread> askedOn = new AtomicReference<>();
        StartAt rebuild = replayThenResume(storage);

        try {
            model.stop();
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(context -> {
                askedOn.set(Thread.currentThread());
                return rebuild.get(context);
            }), __ -> Mono.empty());
            model.subscribe("another", null, StartAt.checkpoint(ANOTHER_STARTS_AT), __ -> Mono.empty());

            // When
            Call start = Call.onAThreadOfItsOwn(() -> model.start(true));
            Throwable thrown = start.outcome();
            boolean runningWhileTheCheckpointAwaitedItsWriteBack = model.isRunning(SUBSCRIPTION_ID);
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 2);
            List<String> openedWhileTheCheckpointAwaitedItsWriteBack = feed.startedAt.stream().skip(1).map(startAt -> String.valueOf(resolved(startAt))).toList();
            @Nullable Thread askedWhileTheCheckpointAwaitedItsWriteBack = askedOn.get();
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            assertThat(thrown).as("how the start ended").isNull();
            assertThat(runningWhileTheCheckpointAwaitedItsWriteBack).as("whether the rebuild ran while the checkpoint awaited its write back").isTrue();
            assertThat(openedWhileTheCheckpointAwaitedItsWriteBack).as("start positions of the feeds opened while the checkpoint awaited its write back")
                    .containsExactly(ANOTHER_STARTS_AT.asString());
            assertThat(askedWhileTheCheckpointAwaitedItsWriteBack).as("the thread the start position was asked on while the checkpoint awaited its write back").isNull();
            await().atMost(TIMEOUT).until(() -> feed.startedAt.size() == 3);
            assertThat(askedOn.get()).as("the thread the start position was asked on").isNotNull().isNotSameAs(start.thread());
            assertThat(resolved(feed.startedAt.get(2))).as("start position of the rebuild started once the checkpoint was written back")
                    .hasToString(REACHED_BEFORE_THE_CANCEL.asString());
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * As above, with a start position that throws the first time it is asked and answers {@link StartAt#now()} after
     * that. The start returns, and once the checkpoint is written back the function is asked and throws. The model
     * logs that at ERROR and the subscription stays paused, as when a start position throws at a start with no delete.
     * A later start starts it.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_start_position_that_throws_once_the_checkpoint_awaiting_its_write_back_is_written_leaves_the_subscription_paused(boolean conditionalDeletes) throws Exception {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        Sinks.Many<CloudEvent> written = Sinks.many().multicast().directBestEffort();
        List<String> delivered = new CopyOnWriteArrayList<>();
        AtomicInteger asked = new AtomicInteger();

        try (LoggedByTheModel logged = new LoggedByTheModel()) {
            model.stop();
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);
            feed.events = deliveredOnceOpened(written);
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(() -> {
                if (asked.incrementAndGet() == 1) {
                    throw new IllegalStateException(START_POSITION_THREW);
                }
                return StartAt.now();
            }), recordingDelivered(delivered));

            // When
            Call start = Call.onAThreadOfItsOwn(() -> model.start(true));
            Throwable thrown = start.outcome();
            releaseWriteBack.countDown();
            releaseDelete.countDown();

            // Then
            assertThat(thrown).as("how the start ended").isNull();
            await().atMost(TIMEOUT).until(() -> model.isPaused(SUBSCRIPTION_ID));
            assertThat(asked).as("times the start position was asked").hasValue(1);
            assertThat(logged.at(Level.ERROR)).as("errors logged").anySatisfy(message ->
                    assertThat(message).contains("The start position of subscription " + SUBSCRIPTION_ID + " threw").contains("stays paused"));
            model.start(true);
            await().atMost(TIMEOUT).until(() -> written.currentSubscriberCount() == 1);
            written.tryEmitNext(eventAt(new StringBasedCheckpoint("1")));
            await().atMost(TIMEOUT).until(() -> delivered.contains("1"));
            assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the subscription runs after a later start").isTrue();
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * A dynamic start position is subscribed on a thread where Reactor does not allow blocking while a checkpoint a
     * delete of the id removed or is about to remove waits to be written back, so it is asked on another thread once
     * the checkpoint is written back. It throws there, after the subscribe returned. The model logs that at ERROR, and
     * waiting for the start on the handle the subscribe returned fails with what the start position threw, so a caller
     * that waits on it learns the subscription never started.
     */
    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void a_start_position_that_throws_once_the_checkpoint_awaiting_its_write_back_is_written_fails_the_wait_on_the_handle_the_subscribe_returned(
            boolean handsOver, boolean conditionalDeletes) {
        // Given
        PositionStorage storage = new PositionStorage(conditionalDeletes);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        RecordingSubscriptionModel feed = handsOver ? wrapped.feed : new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(handsOver ? wrapped : feed, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        AtomicInteger asked = new AtomicInteger();

        try (LoggedByTheModel logged = new LoggedByTheModel()) {
            cancelledWhileTheDeleteIsHeld(model, storage, releaseDelete, releaseWriteBack);

            // When
            Subscription subscription = Mono.fromCallable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(() -> {
                        asked.incrementAndGet();
                        throw new IllegalStateException(START_POSITION_THREW);
                    }), __ -> Mono.empty()))
                    .subscribeOn(Schedulers.parallel())
                    .block(TIMEOUT);
            int askedWhileTheCheckpointAwaitedItsWriteBack = asked.get();
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            Throwable thrown = catchThrowable(() -> requireNonNull(subscription).waitUntilStarted().block(TIMEOUT));

            // Then
            assertThat(askedWhileTheCheckpointAwaitedItsWriteBack).as("times the start position was asked while the checkpoint awaited its write back").isZero();
            assertThat(thrown).as("how waiting for the start ended").isInstanceOf(IllegalStateException.class).hasMessage(START_POSITION_THREW);
            assertThat(logged.at(Level.ERROR)).as("errors logged").anySatisfy(message -> assertThat(message).contains("Subscription " + SUBSCRIPTION_ID));
            if (handsOver) {
                // The cancelled subscription only, which this wrapped model keeps counting once it is cancelled
                assertThat(wrapped.subscribedIds).as("subscriptions handed to the wrapped model").hasSize(1);
            } else {
                // The id is dropped on another thread, after the handle has failed
                await().atMost(TIMEOUT).untilAsserted(() -> assertThat(model.isRunning(SUBSCRIPTION_ID)).as("whether the subscription runs").isFalse());
            }
        } finally {
            releaseWriteBack.countDown();
            releaseDelete.countDown();
            model.shutdown();
        }
    }

    /**
     * The wrapped model is slow to take the subscribe of one id when the caller cancels another.
     */
    @Test
    void a_cancel_of_one_id_does_not_wait_for_the_wrapped_model_to_take_the_subscribe_of_another() throws Exception {
        // Given
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, new InMemoryCheckpointStorage());
        CountDownLatch subscribeEntered = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        wrapped.beforeSubscribe = __ -> {
            subscribeEntered.countDown();
            awaitLatch(releaseSubscribe);
        };
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe("a", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty()));
        assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model is taking the subscribe of a").isTrue();

        try {
            // When
            CompletableFuture<Void> cancelled = CompletableFuture.runAsync(() -> model.cancelSubscription("b"));

            // Then
            assertThat(catchThrowable(() -> cancelled.get(5, TimeUnit.SECONDS))).as("failure of the cancel of b while the wrapped model takes the subscribe of a").isNull();
        } finally {
            releaseSubscribe.countDown();
            subscribed.get(5, TimeUnit.SECONDS);
        }
    }

    /**
     * The wrapped model is taking the subscribe of an id when a cancel of the same id runs, so the cancel can reach the
     * wrapped model before the subscription the subscribe makes there. The cancel began after the subscribe did, so it
     * ends that subscribe, and the subscription that model made is cancelled there. Starting it again after the delete
     * would read the feed position later than the subscribe returned and skip what was written in between.
     */
    @Test
    void a_subscribe_the_wrapped_model_takes_while_a_cancel_of_the_same_id_runs_is_ended_by_that_cancel() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        storage.save(SUBSCRIPTION_ID, REACHED_BEFORE_THE_CANCEL).block(TIMEOUT);
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        CountDownLatch subscribeEntered = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        wrapped.beforeSubscribe = __ -> {
            if (subscribeEntered.getCount() > 0) {
                subscribeEntered.countDown();
                awaitLatch(releaseSubscribe);
            }
        };
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), event -> Mono.fromRunnable(() -> handled.add(event))));
        assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model is taking the subscribe").isTrue();

        try {
            // When
            CompletableFuture<Mono<Void>> cancelling = CompletableFuture.supplyAsync(() -> model.cancelSubscription(SUBSCRIPTION_ID));

            // Then
            assertThat(catchThrowable(() -> cancelling.get(5, TimeUnit.SECONDS))).as("failure of the cancel call while the wrapped model takes the subscribe").isNull();
            CompletableFuture<Void> cancelCompleted = cancelling.get().toFuture();
            await().atMost(TIMEOUT).until(() -> !hasPosition(storage));
            assertThat(cancelCompleted).as("cancel completed while the wrapped model still takes the subscribe").isNotDone();
            releaseSubscribe.countDown();
            cancelCompleted.get(5, TimeUnit.SECONDS);
            Subscription subscription = subscribed.get(5, TimeUnit.SECONDS);
            assertThat(catchThrowable(() -> subscription.waitUntilStarted().block(TIMEOUT))).as("outcome of the subscribe the cancel overtook").isInstanceOf(CancellationException.class);
            assertThat(wrapped.calls).as("calls the wrapped model received, the cancel the subscribe made itself included")
                    .containsExactly("subscribe sub began", "cancel sub", "subscribe sub returned", "cancel sub");
            wrapped.actions.get(0).apply(eventAt(HANDLED_BY_THE_NEW_SUBSCRIPTION)).block(TIMEOUT);
            assertThat(handled).as("events the caller's action handled after the cancel completed").isEmpty();
            assertThat(hasPosition(storage)).as("position stored after the cancel completed").isFalse();
        } finally {
            releaseSubscribe.countDown();
        }
    }

    /**
     * The cancel reaches the wrapped model before the subscription the subscribe makes there, so that cancel finds
     * nothing, and the cancel the subscribe sends once that model has taken it fails. The subscription can then still be
     * in that model, so the cancel cannot report it gone and the shutdown logs it. The caller's action does not run for
     * what that model delivers to it after that.
     */
    @ParameterizedTest
    @EnumSource(value = EndedBy.class, names = {"CANCEL", "SHUTDOWN"})
    void a_cancel_or_a_shutdown_whose_cancel_in_the_wrapped_model_fails_after_that_model_took_the_subscribe_reports_it_and_runs_no_action(EndedBy endedBy) throws Exception {
        // Given
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, new InMemoryCheckpointStorage());
        CountDownLatch subscribeEntered = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        wrapped.beforeSubscribe = __ -> {
            subscribeEntered.countDown();
            awaitLatch(releaseSubscribe);
        };
        List<CloudEvent> handled = new CopyOnWriteArrayList<>();
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(BEGINNING), event -> Mono.fromRunnable(() -> handled.add(event))));
        assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model is taking the subscribe").isTrue();
        IllegalStateException cancelFailure = new IllegalStateException("the wrapped model could not cancel the subscription");

        try {
            // When
            final Mono<Void> cancelled;
            if (endedBy == EndedBy.CANCEL) {
                cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
                wrapped.cancelled = Mono.error(cancelFailure);
            } else {
                wrapped.cancelled = Mono.error(cancelFailure);
                model.shutdown();
                cancelled = Mono.empty();
            }
            releaseSubscribe.countDown();
            subscribed.handle((subscription, throwable) -> null).get(5, TimeUnit.SECONDS);

            // Then
            await().atMost(TIMEOUT).until(() -> wrapped.calls.contains("subscribe sub returned") && wrapped.cancelledIds.size() == (endedBy == EndedBy.CANCEL ? 2 : 1));
            if (endedBy == EndedBy.CANCEL) {
                assertThat(catchThrowable(() -> cancelled.block(TIMEOUT))).as("outcome of the cancel whose cancel in the wrapped model failed").isSameAs(cancelFailure);
            }
            wrapped.actions.get(0).apply(eventAt(HANDLED_BY_THE_NEW_SUBSCRIPTION)).block(TIMEOUT);
            assertThat(handled).as("events the caller's action handled for the subscription that model kept").isEmpty();
        } finally {
            releaseSubscribe.countDown();
        }
    }

    /**
     * The storage is slow to answer the read of where one subscription starts, and answers it on the thread that
     * subscribes, while the caller subscribes, pauses, resumes and cancels another id.
     */
    @Test
    void a_slow_start_position_read_of_one_id_does_not_hold_up_the_calls_for_another_when_this_model_drives_the_feed() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), storage);
        CountDownLatch releaseRead = new CountDownLatch(1);
        storage.releaseReadOfA = releaseRead;
        CompletableFuture<Subscription> subscribedA = CompletableFuture.supplyAsync(() -> model.subscribe("a", null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()));
        assertThat(storage.readOfAEntered.await(5, TimeUnit.SECONDS)).as("the storage is reading where a starts").isTrue();

        try {
            // When
            CompletableFuture<Void> callsForB = CompletableFuture.runAsync(() -> subscribePauseResumeAndCancel(model, "b"));

            // Then
            assertThat(catchThrowable(() -> callsForB.get(5, TimeUnit.SECONDS))).as("failure of the calls for b while the storage reads where a starts").isNull();
        } finally {
            releaseRead.countDown();
            subscribedA.get(5, TimeUnit.SECONDS);
        }
    }

    /**
     * The dynamic start position of one subscription is slow to answer while the caller subscribes, pauses, resumes
     * and cancels another id, and subscribes the first id again.
     */
    @Test
    void a_dynamic_start_position_of_one_id_slow_to_answer_does_not_hold_up_the_calls_for_another_when_this_model_drives_the_feed() throws Exception {
        // Given
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), new InMemoryCheckpointStorage());
        CountDownLatch functionEntered = new CountDownLatch(1);
        CountDownLatch releaseFunction = new CountDownLatch(1);
        CompletableFuture<Subscription> subscribedA = CompletableFuture.supplyAsync(() -> model.subscribe("a", null, StartAt.dynamic(() -> {
            functionEntered.countDown();
            awaitLatch(releaseFunction);
            return StartAt.checkpoint(BEGINNING);
        }), __ -> Mono.empty()));
        assertThat(functionEntered.await(5, TimeUnit.SECONDS)).as("the start position of a is being resolved").isTrue();
        AtomicBoolean duplicateResolved = new AtomicBoolean();

        try {
            // When
            CompletableFuture<Void> callsForB = CompletableFuture.runAsync(() -> subscribePauseResumeAndCancel(model, "b"));
            CompletableFuture<Subscription> duplicate = CompletableFuture.supplyAsync(() -> model.subscribe("a", null, StartAt.dynamic(() -> {
                duplicateResolved.set(true);
                return StartAt.checkpoint(BEGINNING);
            }), __ -> Mono.empty()));

            // Then
            assertThat(catchThrowable(() -> callsForB.get(5, TimeUnit.SECONDS))).as("failure of the calls for b while the start position of a is resolved").isNull();
            assertThat(catchThrowable(() -> duplicate.get(5, TimeUnit.SECONDS))).as("failure of the second subscribe of a").hasCauseInstanceOf(DuplicateSubscriptionIdException.class);
            assertThat(duplicateResolved).as("start position of the second subscribe of a resolved").isFalse();
        } finally {
            releaseFunction.countDown();
            subscribedA.get(5, TimeUnit.SECONDS).waitUntilStarted().block(TIMEOUT);
        }
    }

    /**
     * The wrapped model is slow to cancel the feed of one subscription that the caller pauses, while the caller
     * subscribes, pauses, resumes and cancels another id.
     */
    @Test
    void a_pause_of_one_id_the_wrapped_model_is_slow_to_cancel_does_not_hold_up_the_calls_for_another_when_this_model_drives_the_feed() throws Exception {
        // Given
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, new InMemoryCheckpointStorage());
        CountDownLatch cancelEntered = new CountDownLatch(1);
        CountDownLatch releaseCancel = new CountDownLatch(1);
        AtomicBoolean firstCancel = new AtomicBoolean(true);
        feed.events = Flux.<CloudEvent>never().doOnCancel(() -> {
            if (firstCancel.getAndSet(false)) {
                cancelEntered.countDown();
                awaitLatch(releaseCancel);
            }
        });
        model.subscribe("a", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
        CompletableFuture<Void> pausedA = CompletableFuture.runAsync(() -> model.pauseSubscription("a"));
        assertThat(cancelEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model is cancelling the feed of a").isTrue();

        try {
            // When
            CompletableFuture<Void> callsForB = CompletableFuture.runAsync(() -> subscribePauseResumeAndCancel(model, "b"));

            // Then
            assertThat(catchThrowable(() -> callsForB.get(5, TimeUnit.SECONDS))).as("failure of the calls for b while the wrapped model cancels the feed of a").isNull();
        } finally {
            releaseCancel.countDown();
            pausedA.get(5, TimeUnit.SECONDS);
        }
    }

    /**
     * A subscription registered while this model is stopped has not started when the model shuts down, and one
     * registered while it ran had.
     */
    @Test
    void a_shutdown_ends_the_wait_for_a_subscription_that_has_not_started_when_this_model_drives_the_feed() {
        // Given
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW), new InMemoryCheckpointStorage());
        Subscription started = model.subscribe("started", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());
        started.waitUntilStarted().block(TIMEOUT);
        model.stop();
        Subscription notStarted = model.subscribe("not-started", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());

        // When
        model.shutdown();

        // Then
        assertThat(catchThrowable(() -> notStarted.waitUntilStarted().block(TIMEOUT))).as("how waiting for the start of the subscription the model shut down before it started ended")
                .isInstanceOf(SubscriptionModelShutdownException.class);
        assertThat(catchThrowable(() -> started.waitUntilStarted().block(TIMEOUT))).as("failure of waiting for the start of the subscription that started before the shutdown").isNull();
    }

    /**
     * The caller cancels the id without waiting, subscribes it again, and then cancels the id once more before the
     * first delete has ended and waits for that cancel. The second subscription starts at the subscribe, and the second
     * cancel ends it in the wrapped model, so an event that model still delivers to it afterwards stores no position.
     */
    @Test
    void a_cancel_ends_a_subscription_made_while_the_delete_of_an_earlier_cancel_runs_and_leaves_no_position_of_it_stored() {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        runningFromAStoredPosition(model, storage);
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;

        try {
            model.cancelSubscription(SUBSCRIPTION_ID);
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());

            // When
            Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
            releaseDelete.countDown();
            cancelled.block(TIMEOUT);

            // Then
            assertThat(wrapped.calls).as("calls the wrapped model received")
                    .containsExactly("subscribe sub began", "subscribe sub returned", "cancel sub", "subscribe sub began", "subscribe sub returned", "cancel sub");
            // What the wrapped model was handed last, run the way it would deliver an event
            wrapped.actions.get(wrapped.actions.size() - 1).apply(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION)).block(TIMEOUT);
            assertThat(storedPosition(storage)).as("position stored once the cancel completed").isNull();
        } finally {
            releaseDelete.countDown();
        }
    }

    /**
     * start(true) has started two subscriptions, and the thread of this model's own that asks each dynamic start
     * position has begun and is held before it asks, while the caller cancels or pauses one of them, or shuts the
     * model down.
     */
    @ParameterizedTest
    @EnumSource
    void a_subscription_that_start_has_reserved_and_not_started_yet_never_resolves_its_start_position_once_ended(EndedBy endedBy) throws Exception {
        // Given
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, new InMemoryCheckpointStorage());
        CountDownLatch asksBegun = new CountDownLatch(2);
        CountDownLatch releaseAsks = new CountDownLatch(1);
        CountDownLatch asksEnded = new CountDownLatch(2);
        AtomicBoolean startPositionOfAResolved = new AtomicBoolean();
        model.stop();
        model.subscribe("0", null, StartAt.dynamic(() -> StartAt.checkpoint(BEGINNING)), __ -> Mono.empty());
        model.subscribe("a", null, StartAt.dynamic(() -> {
            startPositionOfAResolved.set(true);
            return StartAt.checkpoint(REACHED_BEFORE_THE_CANCEL);
        }), __ -> Mono.empty());
        // Holds each task on the threads that ask a dynamic start position once Reactor has checked that it was not
        // disposed and runs it, so neither function is asked before the end below
        Schedulers.onScheduleHook(HELD_DYNAMIC_START_POSITIONS, task -> () -> {
            boolean asksStartPosition = Thread.currentThread().getName().startsWith(DYNAMIC_START_POSITION_THREAD_PREFIX);
            if (asksStartPosition) {
                asksBegun.countDown();
                awaitLatch(releaseAsks);
            }
            try {
                task.run();
            } finally {
                if (asksStartPosition) {
                    asksEnded.countDown();
                }
            }
        });

        try {
            model.start(true);
            assertThat(asksBegun.await(5, TimeUnit.SECONDS)).as("start(true) began asking both start positions").isTrue();

            // When
            endedBy.end(model, "a");
            releaseAsks.countDown();
            assertThat(asksEnded.await(5, TimeUnit.SECONDS)).as("both threads that ask a start position ended").isTrue();

            // Then
            assertThat(startPositionOfAResolved).as("start position of a resolved after it was ended").isFalse();
            assertThat(feed.startedAt).as("start positions the feed was subscribed from").noneMatch(startAt -> startAt.toString().equals(REACHED_BEFORE_THE_CANCEL.asString()));
        } finally {
            releaseAsks.countDown();
            Schedulers.resetOnScheduleHook(HELD_DYNAMIC_START_POSITIONS);
        }
    }

    /**
     * stop() is held cancelling the feed of one subscription, a feed slow to cancel, before it disposes a second one
     * whose generation it has retired. start(true) is held in the dynamic start position of a third before it
     * disposes the second one's old generation. The caller cancels the second one in between and an event reaches its
     * old generation afterwards.
     */
    @Test
    void a_generation_that_stop_retired_and_start_replaced_writes_no_position_after_a_cancel_completed() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        Sinks.Many<CloudEvent> feedOfA = Sinks.many().multicast().directBestEffort();
        CountDownLatch slowCancelEntered = new CountDownLatch(1);
        CountDownLatch releaseSlowCancel = new CountDownLatch(1);
        AtomicBoolean cancelSlowly = new AtomicBoolean();
        CheckpointAwareSubscriptionModel feed = new CheckpointAwareSubscriptionModel() {
            @Override
            public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
                if (startAt.toString().equals(SLOW_TO_CANCEL.asString())) {
                    return Flux.<CloudEvent>never().doOnCancel(() -> {
                        if (cancelSlowly.get()) {
                            slowCancelEntered.countDown();
                            awaitLatch(releaseSlowCancel);
                        }
                    });
                }
                return startAt.toString().equals(BEGINNING.asString()) ? feedOfA.asFlux() : Flux.never();
            }

            @Override
            public Mono<Checkpoint> globalCheckpoint() {
                return Mono.just(new StringBasedCheckpoint(WHERE_THE_FEED_IS_NOW));
            }

            @Override
            // The position never moves, so it is the one at the call
            public Mono<Checkpoint> globalCheckpointAsOfNow() {
                return globalCheckpoint();
            }
        };
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        AtomicBoolean holdTheFunction = new AtomicBoolean();
        CountDownLatch functionEntered = new CountDownLatch(1);
        CountDownLatch releaseFunction = new CountDownLatch(1);
        model.stop();
        // Started first by start(true), and before "@" and "a" in the order stop() goes through, since the map holds
        // "0" and "@" ahead of "a"
        model.subscribe("0", null, StartAt.dynamic(() -> {
            if (holdTheFunction.get()) {
                functionEntered.countDown();
                awaitLatch(releaseFunction);
            }
            return StartAt.checkpoint(REACHED_BEFORE_THE_CANCEL);
        }), __ -> Mono.empty());
        model.start(false);
        model.subscribe("@", null, StartAt.checkpoint(SLOW_TO_CANCEL), __ -> Mono.empty());
        model.subscribe("a", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
        cancelSlowly.set(true);
        holdTheFunction.set(true);
        CompletableFuture<Void> stopped = CompletableFuture.runAsync(model::stop);
        assertThat(slowCancelEntered.await(5, TimeUnit.SECONDS)).as("stop() cancels the feed of @").isTrue();
        CompletableFuture<Void> started = CompletableFuture.runAsync(() -> model.start(true));
        assertThat(functionEntered.await(5, TimeUnit.SECONDS)).as("start(true) resolves the start position of 0").isTrue();

        try {
            // When
            model.cancelSubscription("a").block(TIMEOUT);
            feedOfA.tryEmitNext(eventAt(REACHED_BY_THE_CANCELLED_SUBSCRIPTION));

            // Then
            assertThat(storage.read("a").map(Checkpoint::asString).block(TIMEOUT)).as("position of a stored after its cancel completed").isNull();
        } finally {
            releaseSlowCancel.countDown();
            releaseFunction.countDown();
            stopped.get(5, TimeUnit.SECONDS);
            started.get(5, TimeUnit.SECONDS);
        }
    }

    /**
     * Two of three subscriptions registered while the model was stopped have a dynamic start position that throws.
     */
    @Test
    void start_keeps_each_subscription_whose_start_position_throws_paused_and_starts_the_rest() {
        // Given
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, new InMemoryCheckpointStorage());
        model.stop();
        IllegalStateException firstFailure = new IllegalStateException("x cannot answer");
        IllegalStateException secondFailure = new IllegalStateException("z cannot answer");
        Subscription x = model.subscribe("x", null, StartAt.dynamic(() -> {
            throw firstFailure;
        }), __ -> Mono.empty());
        Subscription y = model.subscribe("y", null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());
        Subscription z = model.subscribe("z", null, StartAt.dynamic(() -> {
            throw secondFailure;
        }), __ -> Mono.empty());

        // When
        model.start(true);

        // Then
        assertThat(catchThrowable(() -> x.waitUntilStarted().block(TIMEOUT))).as("what the wait of x failed with").isSameAs(firstFailure);
        assertThat(catchThrowable(() -> z.waitUntilStarted().block(TIMEOUT))).as("what the wait of z failed with").isSameAs(secondFailure);
        assertThat(model.isRunning("y")).as("y running").isTrue();
        assertThat(model.isPaused("x")).as("x paused").isTrue();
        assertThat(model.isPaused("z")).as("z paused").isTrue();
        assertThat(feed.startedAt).as("start positions the feed was subscribed from").map(StartAt::toString).containsExactly(BEGINNING.asString());
    }

    /**
     * The wrapped model is running an event through the action it was handed when the model shuts down, and the
     * action ends only after that.
     */
    @Test
    void a_position_save_that_a_subscription_handed_to_the_wrapped_model_would_start_after_a_shutdown_never_reaches_the_storage() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        CountDownLatch actionEntered = new CountDownLatch(1);
        CountDownLatch releaseAction = new CountDownLatch(1);
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(BEGINNING), __ -> Mono.fromRunnable(() -> {
            actionEntered.countDown();
            awaitLatch(releaseAction);
        }));
        CompletableFuture<Void> delivered = CompletableFuture.runAsync(() -> wrapped.actions.get(0).apply(eventAt(DELIVERED_AFTER_THE_SHUTDOWN)).block(TIMEOUT));
        assertThat(actionEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model runs an event through the action").isTrue();

        try {
            // When
            model.shutdown();
            releaseAction.countDown();
            delivered.get(5, TimeUnit.SECONDS);

            // Then
            assertThat(storedPosition(storage)).as("position stored once the action that the shutdown overtook ended").isNull();
        } finally {
            releaseAction.countDown();
        }
    }

    /**
     * A subscribe on a stopped model has taken the id and is held before it returns. The feed moves on, and start(true)
     * takes the subscription over and starts it while the subscribe is still held.
     */
    @Test
    void a_subscription_that_start_takes_over_before_its_subscribe_returned_starts_from_where_the_feed_was_at_registration_when_this_model_drives_the_feed() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_WAS_AT_REGISTRATION);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        model.stop();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        Thread subscriber = new Thread(() -> subscribe(model));
        holdOnceItHasTakenTheId(model, subscriber, held, releaseSubscribe);

        try {
            subscriber.start();
            assertThat(held.await(5, TimeUnit.SECONDS)).as("the subscribe is held once it has taken the id").isTrue();

            // When
            feed.globalCheckpoint = WHERE_THE_FEED_IS_ONCE_THE_ID_IS_TAKEN;
            model.start(true);
            releaseSubscribe.countDown();
            subscriber.join(TIMEOUT.toMillis());

            // Then
            await().atMost(TIMEOUT).until(() -> !feed.startedAt.isEmpty());
            assertThat(feed.startedAt).as("start positions the feed was subscribed from").map(StartAt::toString)
                    .containsExactly(WHERE_THE_FEED_WAS_AT_REGISTRATION);
        } finally {
            releaseSubscribe.countDown();
            Hooks.resetOnEachOperator(PAUSE_HOOK);
        }
    }

    /**
     * A subscribe on a running model has taken the id and is held before it starts the subscription when the model is
     * stopped, or the subscription paused. The feed moves on before the model is started again, or the subscription
     * resumed.
     */
    @ParameterizedTest
    @EnumSource
    void a_subscription_set_aside_before_its_subscribe_started_it_starts_from_where_the_feed_was_at_registration_when_this_model_drives_the_feed(SetAsideBy setAsideBy) throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_WAS_AT_REGISTRATION);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        Thread subscriber = new Thread(() -> subscribe(model));
        holdOnceItHasTakenTheId(model, subscriber, held, releaseSubscribe);

        try {
            subscriber.start();
            assertThat(held.await(5, TimeUnit.SECONDS)).as("the subscribe is held once it has taken the id").isTrue();

            // When
            setAsideBy.setAside(model);
            releaseSubscribe.countDown();
            subscriber.join(TIMEOUT.toMillis());
            assertThat(feed.startedAt).as("start positions the feed was subscribed from before the subscription was taken up again").isEmpty();
            feed.globalCheckpoint = WHERE_THE_FEED_IS_ONCE_THE_ID_IS_TAKEN;
            setAsideBy.takeUpAgain(model);

            // Then
            await().atMost(TIMEOUT).until(() -> !feed.startedAt.isEmpty());
            assertThat(feed.startedAt).as("start positions the feed was subscribed from").map(StartAt::toString)
                    .containsExactly(WHERE_THE_FEED_WAS_AT_REGISTRATION);
        } finally {
            releaseSubscribe.countDown();
            Hooks.resetOnEachOperator(PAUSE_HOOK);
        }
    }

    /**
     * The wrapped model takes the subscribe of an id and does not return from it when the model is shut down.
     */
    @Test
    void a_shutdown_returns_and_shuts_the_wrapped_model_down_while_that_model_takes_a_subscribe_that_does_not_return() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        CountDownLatch subscribeEntered = new CountDownLatch(1);
        CountDownLatch releaseSubscribe = new CountDownLatch(1);
        wrapped.beforeSubscribe = __ -> {
            subscribeEntered.countDown();
            awaitLatch(releaseSubscribe);
        };
        CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty()));
        assertThat(subscribeEntered.await(5, TimeUnit.SECONDS)).as("the wrapped model is taking the subscribe").isTrue();
        Thread shuttingDown = new Thread(model::shutdown);
        shuttingDown.setDaemon(true);

        try {
            // When
            shuttingDown.start();
            shuttingDown.join(TIMEOUT.toMillis());

            // Then
            assertThat(shuttingDown.isAlive()).as("still shutting down while the wrapped model takes the subscribe").isFalse();
            assertThat(wrapped.calls).as("calls the wrapped model received while it took the subscribe").containsExactly("subscribe sub began", "shutdown");
            releaseSubscribe.countDown();
            assertThat(catchThrowable(() -> subscribed.get(5, TimeUnit.SECONDS))).as("how the subscribe the shutdown overtook ended")
                    .hasCauseInstanceOf(SubscriptionModelShutdownException.class);
            assertThat(wrapped.calls).as("calls the wrapped model received once it had taken the subscribe")
                    .containsExactly("subscribe sub began", "shutdown", "subscribe sub returned", "cancel sub");
            // What the wrapped model was handed, run the way it would deliver an event
            wrapped.actions.get(0).apply(eventAt(DELIVERED_AFTER_THE_SHUTDOWN)).block(TIMEOUT);
            assertThat(storedPosition(storage)).as("position stored once the subscription the shutdown overtook handled an event").isNull();
        } finally {
            releaseSubscribe.countDown();
        }
    }

    /**
     * Two subscribes hand their ids to a wrapped model that calls the dynamic start position it is handed while it
     * takes the subscribe, as the catch-up models do when this model passes one through, and the start position of
     * each cancels the other id there.
     */
    @Test
    void subscribes_whose_start_positions_cancel_each_others_id_while_the_wrapped_model_takes_them_both_return() throws Exception {
        // Given
        PositionStorage storage = new PositionStorage();
        NamedRecordingSubscriptionModel wrapped = new NamedRecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        wrapped.resolvesDynamicStartPositions = true;
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(wrapped, storage);
        CountDownLatch bothBeingTaken = new CountDownLatch(2);
        Thread a = new Thread(() -> model.subscribe("a", null, cancelsWhileTaken(model, "b", bothBeingTaken), __ -> Mono.empty()));
        Thread b = new Thread(() -> model.subscribe("b", null, cancelsWhileTaken(model, "a", bothBeingTaken), __ -> Mono.empty()));
        a.setDaemon(true);
        b.setDaemon(true);

        // When
        a.start();
        b.start();
        a.join(TIMEOUT.toMillis());
        b.join(TIMEOUT.toMillis());

        // Then
        assertThat(List.of(a.isAlive(), b.isAlive())).as("subscribes of a and b still running").containsExactly(false, false);
        assertThat(wrapped.cancelledIds).as("ids the wrapped model was asked to cancel").contains("a", "b");
    }

    /**
     * A subscribe made while the delete of an earlier cancel runs is resolving its dynamic start position, asked once
     * that delete ended, when the caller cancels the id again, and the function answers, or throws, only once that
     * cancel has returned. This model does not wait for a function it did not write, so the function runs to its end,
     * and what it answers or throws starts nothing.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_dynamic_start_position_resolving_when_a_cancel_returns_starts_nothing_and_drops_no_error_when_this_model_drives_the_feed(boolean functionThrows) throws Exception {
        // Given
        List<Throwable> dropped = new CopyOnWriteArrayList<>();
        Hooks.onErrorDropped(dropped::add);
        PositionStorage storage = new PositionStorage();
        RecordingSubscriptionModel feed = new RecordingSubscriptionModel(WHERE_THE_FEED_IS_NOW);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        runningFromAStoredPosition(model, storage);
        storage.beforeDelete = Mono.delay(HELD_BY_THE_STORAGE).then();
        CountDownLatch functionEntered = new CountDownLatch(1);
        CountDownLatch releaseFunction = new CountDownLatch(1);
        CountDownLatch functionEnded = new CountDownLatch(1);

        try {
            model.cancelSubscription(SUBSCRIPTION_ID);
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(() -> {
                functionEntered.countDown();
                awaitUninterruptibly(releaseFunction);
                functionEnded.countDown();
                if (functionThrows) {
                    throw new IllegalStateException("Answered once the cancel had returned");
                }
                return StartAt.checkpoint(BEGINNING);
            }), __ -> Mono.empty()));
            assertThat(functionEntered.await(5, TimeUnit.SECONDS)).as("the subscribe resolves its start position").isTrue();

            // When
            Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
            releaseFunction.countDown();
            cancelled.block(TIMEOUT);

            // Then
            assertThat(functionEnded.await(5, TimeUnit.SECONDS)).as("the function ran to its end after the cancel returned").isTrue();
            Throwable outcome = catchThrowable(() -> subscribed.get(5, TimeUnit.SECONDS).waitUntilStarted().block(TIMEOUT));
            // The function is asked once the delete the subscribe took over has ended, after the subscribe returned, so
            // the cancel ends waiting for the start whatever the function does afterwards
            assertThat(outcome).as("how waiting for the start of the cancelled subscribe ended").isInstanceOf(CancellationException.class);
            // Nothing signals what the subscribe does once its function answered, so this looks once the storage has
            // had as long again
            waitFor(HELD_BY_THE_STORAGE);
            assertThat(feed.startedAt).as("subscriptions the feed started").hasSize(1);
            assertThat(storedPosition(storage)).as("position stored once the cancel completed").isNull();
            assertThat(dropped).as("errors Reactor dropped because nothing was left to receive them").isEmpty();
        } finally {
            releaseFunction.countDown();
            Hooks.resetOnErrorDropped();
        }
    }

    private enum SetAsideBy {
        STOP {
            @Override
            void setAside(ReactorDurableSubscriptionModel model) {
                model.stop();
            }

            @Override
            void takeUpAgain(ReactorDurableSubscriptionModel model) {
                model.start(true);
            }
        },
        PAUSE {
            @Override
            void setAside(ReactorDurableSubscriptionModel model) {
                model.pauseSubscription(SUBSCRIPTION_ID);
            }

            @Override
            void takeUpAgain(ReactorDurableSubscriptionModel model) {
                model.resumeSubscription(SUBSCRIPTION_ID);
            }
        };

        abstract void setAside(ReactorDurableSubscriptionModel model);

        abstract void takeUpAgain(ReactorDurableSubscriptionModel model);
    }

    private enum EndedBy {
        CANCEL {
            @Override
            void end(ReactorDurableSubscriptionModel model, String subscriptionId) {
                model.cancelSubscription(subscriptionId);
            }
        },
        PAUSE {
            @Override
            void end(ReactorDurableSubscriptionModel model, String subscriptionId) {
                model.pauseSubscription(subscriptionId);
            }
        },
        SHUTDOWN {
            @Override
            void end(ReactorDurableSubscriptionModel model, String subscriptionId) {
                model.shutdown();
            }
        };

        abstract void end(ReactorDurableSubscriptionModel model, String subscriptionId);
    }

    private static void subscribePauseResumeAndCancel(ReactorDurableSubscriptionModel model, String subscriptionId) {
        model.subscribe(subscriptionId, null, StartAt.checkpoint(BEGINNING), __ -> Mono.empty());
        model.pauseSubscription(subscriptionId);
        model.resumeSubscription(subscriptionId);
        model.subscriptionIds();
        model.cancelSubscription(subscriptionId).block(TIMEOUT);
    }

    // What a dynamic start position handed to the wrapped model answers when that model resolves it
    private static @Nullable StartAt resolved(StartAt startAt) {
        StartAt resolved = startAt;
        while (resolved != null && resolved.isDynamic()) {
            resolved = resolved.get(new StartAt.SubscriptionModelContext(ReactorDurableSubscriptionModelCancelCompletionTest.class));
        }
        return resolved;
    }

    private static StartAt replayThenResume(CheckpointStorage storage) {
        return ResumeStartPositions.replayThenResume(SUBSCRIPTION_ID, storage, StartAt.checkpoint(BEGINNING));
    }

    // Holds the subscribe on that thread at the first operator it assembles once it has taken the id and released the
    // monitor, which is before it starts the subscription or returns
    private static void holdOnceItHasTakenTheId(ReactorDurableSubscriptionModel model, Thread subscriber, CountDownLatch held, CountDownLatch release) {
        Hooks.onEachOperator(PAUSE_HOOK, publisher -> {
            if (Thread.currentThread() == subscriber && held.getCount() > 0 && !Thread.holdsLock(model)
                && (model.isRunning(SUBSCRIPTION_ID) || model.isPaused(SUBSCRIPTION_ID))) {
                held.countDown();
                awaitUninterruptibly(release);
            }
            return publisher;
        });
    }

    // Answers nothing when this model asks, so this model hands the function to the wrapped model. Cancels the other id
    // when the wrapped model asks while it takes the subscribe, once the subscribes of both ids are being taken.
    private static StartAt cancelsWhileTaken(ReactorDurableSubscriptionModel model, String otherId, CountDownLatch bothBeingTaken) {
        AtomicInteger asked = new AtomicInteger();
        return StartAt.dynamic(() -> {
            int call = asked.incrementAndGet();
            if (call == 1) {
                return null;
            }
            if (call == 2) {
                bothBeingTaken.countDown();
                awaitLatch(bothBeingTaken);
                model.cancelSubscription(otherId);
            }
            return StartAt.now();
        });
    }

    // Cancels the id while the storage holds the delete, and subscribes the same id on another thread while it is
    // held, waiting there until the subscription started. Answers what that subscribe or the wait threw.
    private static @Nullable Throwable subscribeWhileTheDeleteIsHeld(ReactorDurableSubscriptionModel model, PositionStorage storage) throws Exception {
        CountDownLatch releaseDelete = new CountDownLatch(1);
        storage.releaseHeldDelete = releaseDelete;
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread subscriber = new Thread(() -> {
            try {
                subscribedAndStarted(model);
            } catch (Throwable throwable) {
                subscribeFailure.set(throwable);
            }
        });
        try {
            model.cancelSubscription(SUBSCRIPTION_ID);
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() >= 1);
            subscriber.start();
            // A subscribe that waits waits for the delete, which goes on only once it is released
            await().atMost(TIMEOUT).until(() -> !subscriber.isAlive() || subscriber.getState() != Thread.State.RUNNABLE);
            releaseDelete.countDown();
            subscriber.join(TIMEOUT.toMillis());
            assertThat(subscriber.isAlive()).as("subscribe still running once the delete was released").isFalse();
            return subscribeFailure.get();
        } finally {
            releaseDelete.countDown();
        }
    }

    // Holds the thread that cancels at the first operator it assembles once pauseHere answers true, and subscribes the
    // same id on another thread while it is held. Answers what that subscribe threw.
    private static @Nullable Throwable subscribeWhileTheCancelIsHeld(ReactorDurableSubscriptionModel model, Predicate<Object> pauseHere) throws Exception {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Void> cancelCalled = new CompletableFuture<>();
        AtomicReference<@Nullable Throwable> subscribeFailure = new AtomicReference<>();
        Thread canceller = new Thread(() -> {
            try {
                model.cancelSubscription(SUBSCRIPTION_ID);
                cancelCalled.complete(null);
            } catch (Throwable throwable) {
                cancelCalled.completeExceptionally(throwable);
            }
        });
        Thread subscriber = new Thread(() -> {
            try {
                subscribe(model);
            } catch (Throwable throwable) {
                subscribeFailure.set(throwable);
            }
        });
        Hooks.onEachOperator(PAUSE_HOOK, publisher -> {
            if (Thread.currentThread() == canceller && held.getCount() > 0 && pauseHere.test(publisher)) {
                held.countDown();
                awaitUninterruptibly(release);
            }
            return publisher;
        });
        try {
            canceller.start();
            assertThat(held.await(5, TimeUnit.SECONDS)).as("the cancel is held where the test pauses it").isTrue();
            subscriber.start();
            // A subscribe that waits waits for the cancel, which goes on only once it is released
            await().atMost(TIMEOUT).until(() -> !subscriber.isAlive() || subscriber.getState() != Thread.State.RUNNABLE);
            release.countDown();
            cancelCalled.get(5, TimeUnit.SECONDS);
            subscriber.join(TIMEOUT.toMillis());
            assertThat(subscriber.isAlive()).as("subscribe still running once the cancel was released").isFalse();
            return subscribeFailure.get();
        } finally {
            release.countDown();
            Hooks.resetOnEachOperator(PAUSE_HOOK);
        }
    }

    private static Object field(ReactorDurableSubscriptionModel model, String name) {
        try {
            Field field = ReactorDurableSubscriptionModel.class.getDeclaredField(name);
            field.setAccessible(true);
            return field.get(model);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    // A scheduler thread that has gone back to waiting for its next task
    private static boolean isIdle(Thread thread) {
        return (thread.getState() == Thread.State.WAITING || thread.getState() == Thread.State.TIMED_WAITING)
               && Arrays.stream(thread.getStackTrace()).noneMatch(frame -> frame.getClassName().startsWith("org.occurrent"));
    }

    private static Thread requireThread(AtomicReference<@Nullable Thread> thread) {
        Thread value = thread.get();
        if (value == null) {
            throw new IllegalStateException("No thread recorded");
        }
        return value;
    }

    // The cancel disposes the subscription, which can interrupt the thread held here
    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        try {
            while (latch.getCount() > 0 && System.nanoTime() < deadline) {
                try {
                    latch.await(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static void runningFromAStoredPosition(ReactorDurableSubscriptionModel model, CheckpointStorage storage) {
        storage.save(SUBSCRIPTION_ID, REACHED_BEFORE_THE_CANCEL).block(TIMEOUT);
        subscribedAndStarted(model);
    }

    private static void subscribedAndStarted(ReactorDurableSubscriptionModel model) {
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty()).waitUntilStarted().block(TIMEOUT);
    }

    private static void subscribe(ReactorDurableSubscriptionModel model) {
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), __ -> Mono.empty());
    }

    // Releases the delete the storage holds once the start position has read the storage and answered
    private static StartAt releasingOnceAnswered(StartAt startAt, CountDownLatch releaseDelete) {
        return StartAt.dynamic(context -> {
            StartAt answered = startAt.get(context);
            releaseDelete.countDown();
            return answered;
        });
    }

    // Cancels the id while the storage holds its checkpoint, so a subscribe of the id that follows takes the delete over
    // and writes the checkpoint back. A storage that evaluates a condition on a delete has removed the checkpoint once
    // this returns, and holds the write back until releaseWriteBack. One that evaluates none holds the delete until
    // releaseDelete, and the write back follows the delete
    private static void cancelledWhileTheDeleteIsHeld(ReactorDurableSubscriptionModel model, PositionStorage storage, CountDownLatch releaseDelete,
                                                      CountDownLatch releaseWriteBack) {
        if (storage.conditionalDeletes) {
            storage.releaseAppliedDelete = releaseDelete;
            storage.heldSave = REACHED_BEFORE_THE_CANCEL;
            storage.releaseHeldSave = releaseWriteBack;
            model.cancelSubscription(SUBSCRIPTION_ID);
            awaitLatch(storage.appliedDeleteApplied);
        } else {
            storage.releaseHeldDelete = releaseDelete;
            model.cancelSubscription(SUBSCRIPTION_ID);
            await().atMost(TIMEOUT).until(() -> storage.deleteAttempts.get() == 1);
        }
    }

    // A feed that hands a subscription only what is written once it has opened, as a feed opened at StartAt.now()
    // does. What is written while a checkpoint write holds up the subscription waits for it instead of being dropped
    private static Flux<CloudEvent> deliveredOnceOpened(Sinks.Many<CloudEvent> written) {
        return written.asFlux().onBackpressureBuffer();
    }

    // Records the position of each event delivered to the action
    private static Function<CloudEvent, Mono<Void>> recordingDelivered(List<String> delivered) {
        return event -> Mono.fromRunnable(() -> delivered.add(((CheckpointAwareCloudEvent) event).getCheckpoint().asString()));
    }

    private static boolean waitsInTheModel(Thread thread) {
        Thread.State state = thread.getState();
        return (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING)
               && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getClassName().startsWith(ReactorDurableSubscriptionModel.class.getName()));
    }

    // A call made on a thread of its own, one where Reactor allows blocking
    private record Call(Thread thread, CompletableFuture<Void> ended) {

        private static Call onAThreadOfItsOwn(Runnable call) {
            CompletableFuture<Void> ended = new CompletableFuture<>();
            Thread thread = new Thread(() -> {
                try {
                    call.run();
                    ended.complete(null);
                } catch (Throwable throwable) {
                    ended.completeExceptionally(throwable);
                }
            }, "caller");
            thread.start();
            return new Call(thread, ended);
        }

        // Once the call returned or threw, or it waits in this model
        private boolean endedOrWaiting() {
            return ended.isDone() || waitsInTheModel(thread);
        }

        // What the call threw, if anything
        private @Nullable Throwable outcome() throws Exception {
            try {
                ended.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                return null;
            } catch (ExecutionException e) {
                return e.getCause();
            }
        }
    }

    // A subscribe made on a thread of its own, from a start position that records whether it was asked
    private record Subscriber(Thread thread, CompletableFuture<Subscription> subscribed, AtomicBoolean asked) {

        private static Subscriber subscribing(ReactorDurableSubscriptionModel model, StartAt startAt) {
            AtomicBoolean asked = new AtomicBoolean();
            StartAt recordingAsked = StartAt.dynamic(context -> {
                asked.set(true);
                return startAt.get(context);
            });
            CompletableFuture<Subscription> subscribed = new CompletableFuture<>();
            Thread thread = new Thread(() -> {
                try {
                    subscribed.complete(model.subscribe(SUBSCRIPTION_ID, null, recordingAsked, __ -> Mono.empty()));
                } catch (Throwable throwable) {
                    subscribed.completeExceptionally(throwable);
                }
            }, "subscriber");
            thread.start();
            return new Subscriber(thread, subscribed, asked);
        }

        // Once the start position was asked, the subscribe returned or threw, or it waits in this model
        private boolean askedEndedOrWaiting() {
            return asked.get() || subscribed.isDone() || waitsInTheModel();
        }

        private boolean waitsInTheModel() {
            return ReactorDurableSubscriptionModelCancelCompletionTest.waitsInTheModel(thread);
        }

        // How the subscribe ended, or how waiting for the subscription it returned to start ended
        private @Nullable Throwable outcome() {
            return catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted().block(TIMEOUT));
        }
    }

    // Subscribes on a thread of its own, and releases the delete the storage holds once the start position has
    // answered, or once the subscription waits in this model for the checkpoint the delete removes to be written back
    private static CompletableFuture<Subscription> subscribedReleasingTheDelete(ReactorDurableSubscriptionModel model, StartAt startAt, CountDownLatch releaseDelete) {
        Subscriber subscriber = Subscriber.subscribing(model, releasingOnceAnswered(startAt, releaseDelete));
        await().atMost(TIMEOUT).until(subscriber::askedEndedOrWaiting);
        releaseDelete.countDown();
        return subscriber.subscribed();
    }

    private static CloudEvent eventAt(Checkpoint checkpoint) {
        CloudEvent event = CloudEventBuilder.v1().withId("1").withSource(URI.create("urn:test")).withType("Something").build();
        return new CheckpointAwareCloudEvent(event, checkpoint);
    }

    private static @Nullable String storedPosition(CheckpointStorage storage) {
        return storage.read(SUBSCRIPTION_ID).map(Checkpoint::asString).block(TIMEOUT);
    }

    private static void waitFor(Duration duration) {
        await().pollDelay(duration).atMost(duration.plusSeconds(5)).until(() -> true);
    }

    private static boolean hasPosition(CheckpointStorage storage) {
        return Boolean.TRUE.equals(storage.read(SUBSCRIPTION_ID).hasElement().block(TIMEOUT));
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The latch was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static class PositionStorage implements CheckpointStorage {
        private final CheckpointStorage backing;
        private volatile Mono<Void> beforeDelete = Mono.empty();
        // The first save of this position waits for releaseHeldSave and is then written whether or not anyone still
        // waits for it
        private volatile @Nullable Checkpoint heldSave;
        // The first save of this position fails
        private volatile @Nullable Checkpoint failedSave;
        private volatile CountDownLatch heldSaveEntered = new CountDownLatch(0);
        private volatile CountDownLatch releaseHeldSave = new CountDownLatch(0);
        private final CountDownLatch heldSaveApplied = new CountDownLatch(1);
        // Set, a delete waits for it and is then applied whether or not anyone still waits for it
        private volatile @Nullable CountDownLatch releaseHeldDelete;
        // Set, a delete is applied at once and answers only once it is released
        private volatile @Nullable CountDownLatch releaseAppliedDelete;
        private final CountDownLatch appliedDeleteApplied = new CountDownLatch(1);
        private final CompletableFuture<Void> heldDeleteApplied = new CompletableFuture<>();
        // How many deletes fail before one is let through, and how many the storage was asked for
        private final AtomicInteger deleteFailures = new AtomicInteger();
        private final AtomicInteger deleteAttempts = new AtomicInteger();
        // The next read answers what the storage held when it arrived, and only once releaseHeldRead is released
        private volatile boolean holdNextRead = false;
        private final CountDownLatch heldReadEntered = new CountDownLatch(1);
        private final CountDownLatch releaseHeldRead = new CountDownLatch(1);
        // Set, a read of the id a waits for it on the thread that reads, before the read is even handed back
        private volatile @Nullable CountDownLatch releaseReadOfA;
        private final CountDownLatch readOfAEntered = new CountDownLatch(1);
        // Set, the next read waits for it, and then answers what the storage holds by then
        private volatile @Nullable CountDownLatch releaseNextRead;
        private final CountDownLatch nextReadEntered = new CountDownLatch(1);
        // Whether a delete evaluates its condition, which the backing storage then does, or refuses every condition
        // but any(), as a storage written before deletes took one does
        private final boolean conditionalDeletes;

        private PositionStorage() {
            this(new InMemoryCheckpointStorage());
        }

        private PositionStorage(boolean conditionalDeletes) {
            this(new InMemoryCheckpointStorage(), conditionalDeletes);
        }

        private PositionStorage(CheckpointStorage backing) {
            this(backing, false);
        }

        private PositionStorage(CheckpointStorage backing, boolean conditionalDeletes) {
            this.backing = backing;
            this.conditionalDeletes = conditionalDeletes;
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            CountDownLatch releaseRead = releaseReadOfA;
            if (releaseRead != null && subscriptionId.equals("a")) {
                readOfAEntered.countDown();
                awaitLatch(releaseRead);
            }
            CountDownLatch releaseNext = releaseNextRead;
            if (releaseNext != null) {
                releaseNextRead = null;
                return Mono.fromRunnable(() -> {
                            nextReadEntered.countDown();
                            awaitLatch(releaseNext);
                        })
                        .subscribeOn(Schedulers.boundedElastic())
                        .then(Mono.defer(() -> backing.read(subscriptionId)));
            }
            if (!holdNextRead) {
                return backing.read(subscriptionId);
            }
            holdNextRead = false;
            // What the storage holds when the read arrives, handed back only once the test releases it
            return backing.read(subscriptionId).map(Optional::of).defaultIfEmpty(Optional.empty())
                    .map(stored -> {
                        heldReadEntered.countDown();
                        awaitLatch(releaseHeldRead);
                        return stored;
                    })
                    .subscribeOn(Schedulers.boundedElastic())
                    .flatMap(Mono::justOrEmpty);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
            Checkpoint failed = failedSave;
            if (failed != null && failed.asString().equals(checkpoint.asString())) {
                failedSave = null;
                return Mono.error(new IllegalStateException(SAVE_FAILED));
            }
            Checkpoint held = heldSave;
            if (held != null && held.asString().equals(checkpoint.asString())) {
                heldSave = null;
                CompletableFuture<Checkpoint> saved = CompletableFuture.supplyAsync(() -> {
                    heldSaveEntered.countDown();
                    awaitLatch(releaseHeldSave);
                    Checkpoint written = backing.save(subscriptionId, checkpoint, writeCondition).block(TIMEOUT);
                    heldSaveApplied.countDown();
                    return written;
                });
                return Mono.fromFuture(saved, true);
            }
            return backing.save(subscriptionId, checkpoint, writeCondition);
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return backing.writeVersion(subscriptionId);
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return backing.evaluatesWriteConditions();
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return deleting(() -> backing.delete(subscriptionId));
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            return conditionalDeletes ? deleting(() -> backing.delete(subscriptionId, condition)) : CheckpointStorage.super.delete(subscriptionId, condition);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            return conditionalDeletes && backing.evaluatesDeleteConditions();
        }

        private Mono<Void> deleting(Supplier<Mono<Void>> applied) {
            deleteAttempts.incrementAndGet();
            if (deleteFailures.getAndUpdate(failures -> Math.max(0, failures - 1)) > 0) {
                return Mono.error(new IllegalStateException(DELETE_FAILED));
            }
            CountDownLatch releaseApplied = releaseAppliedDelete;
            if (releaseApplied != null) {
                CompletableFuture<Void> deleted = CompletableFuture.runAsync(() -> {
                    applied.get().onErrorResume(CheckpointWriteConditionNotFulfilledException.class, __ -> Mono.empty()).block(TIMEOUT);
                    appliedDeleteApplied.countDown();
                    awaitLatch(releaseApplied);
                });
                return Mono.fromFuture(deleted, true);
            }
            CountDownLatch release = releaseHeldDelete;
            if (release != null) {
                CompletableFuture<Void> deleted = CompletableFuture.runAsync(() -> {
                    awaitLatch(release);
                    // A refusal is applied too, as nothing deleted
                    applied.get().onErrorResume(CheckpointWriteConditionNotFulfilledException.class, __ -> Mono.empty()).block(TIMEOUT);
                    heldDeleteApplied.complete(null);
                });
                return Mono.fromFuture(deleted, true);
            }
            return Mono.defer(() -> beforeDelete.then(Mono.defer(applied)));
        }
    }
}
