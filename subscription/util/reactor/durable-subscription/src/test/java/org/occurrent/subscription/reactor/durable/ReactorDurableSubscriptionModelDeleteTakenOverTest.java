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
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.assertj.core.api.SoftAssertions;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.QuietPositionReportingSubscriptions;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.SharedStorageMessages;
import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.LongStream;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * A subscribe or a resume that takes over the delete a cancel of the same id started starts where a subscribe with no
 * delete running would, and skips no event written after it returned.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorDurableSubscriptionModelDeleteTakenOverTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final String SUBSCRIPTION_ID = "sub";
    // A position after every event a test writes, so no event stores it
    private static final String QUIET_POSITION = "1000";
    private static final String SAVE_FAILED = "The storage cannot save right now";
    private static final String READ_FAILED = "The storage cannot read right now";
    private static final String DELETE_FAILED = "The storage lost the answer to the delete";
    private static final String START_FAILED = "The wrapped model could not start the subscription";
    private static final String EVALUATION_FAILED = "The storage cannot tell whether it evaluates a condition on a delete";
    private static final String START_POSITION_FAILED = "The start position could not be chosen right now";
    private static final String READ_CANCEL_FAILED = "The wrapped model failed while its read of where the feed is was cancelled";
    private static final String PAUSE_FAILED = "The wrapped model could not pause the subscription";

    /**
     * The subscription from the model default starts where it would with no delete running, and the subscribe returns
     * while the delete or the position write it took over is still held. It starts from the checkpoint the cancelled
     * subscription stored or was writing, or from where the feed was at the subscribe when there is none, so it skips
     * no event written after the subscribe.
     * <ul>
     *     <li>nothing-stored: storage holds nothing when the delete tries, and the try is held</li>
     *     <li>deleted-before: an earlier cancel deleted the checkpoint, and the try of a second cancel is held. On a
     *     storage that evaluates a condition on a delete, that try reads nothing and deletes nothing, so nothing is
     *     held</li>
     *     <li>write-in-flight-fails: the first position write of the cancelled subscription is held and then fails, so
     *     the delete waits for it, and an event is written after the cancel</li>
     *     <li>write-in-flight-arrives: the same, except that the write reaches the store</li>
     * </ul>
     */
    @ParameterizedTest
    @CsvSource({
            "false, nothing-stored, false", "false, nothing-stored, true",
            "false, deleted-before, false", "false, deleted-before, true",
            "true, deleted-before, false", "true, deleted-before, true",
            "true, write-in-flight-fails, false", "true, write-in-flight-fails, true",
            "false, write-in-flight-arrives, false", "false, write-in-flight-arrives, true",
            "true, write-in-flight-arrives, false", "true, write-in-flight-arrives, true"})
    void a_subscribe_that_takes_over_a_delete_starts_where_it_would_with_no_delete_running(boolean conditionalDeletes, String held, boolean mayBlock) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, held, release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            long startsAfter = heldCall.startsAfter() < 0 ? feed.present.get() : heldCall.startsAfter();

            // When
            CompletableFuture<Subscription> subscribed = mayBlock
                    ? CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), caller)
                    : CompletableFuture.completedFuture(Mono.fromCallable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)))
                    .subscribeOn(Schedulers.parallel()).block(TIMEOUT));
            Throwable returnedWhileHeld = catchThrowable(() -> subscribed.get(2, TimeUnit.SECONDS));
            List<Long> writtenWhileHeld = List.of(feed.write(), feed.write());
            release.countDown();
            long writtenAfter = feed.write();

            // Then
            subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            untilDelivered(delivered, writtenAfter);
            List<Long> expected = positionsAfter(startsAfter, writtenAfter);
            assertThat(expected).containsAll(writtenWhileHeld);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(returnedWhileHeld).as("the subscribe returning while the storage call it took over is held").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(expected);
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A resume that comes once a delete removed the checkpoint and before the write back of the subscribe that took it
     * over reached the store takes the delete over too. A write back that fails is tried again, with a warning, so the
     * resume starts from the checkpoint written back either way and skips no event.
     */
    @ParameterizedTest
    @ValueSource(strings = {"arrives", "fails once"})
    void a_resume_while_a_write_back_is_held_takes_the_delete_over(String writeBack) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch releaseDelete = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        LoggedByTheModel logged = new LoggedByTheModel();
        try {
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
            long stored = 0;
            for (int i = 0; i < 5; i++) {
                stored = feed.write();
            }
            String lastStored = String.valueOf(stored);
            await().atMost(TIMEOUT).until(() -> lastStored.equals(storage.stored()));
            storage.deleteGate = releaseDelete;
            model.cancelSubscription(SUBSCRIPTION_ID);
            assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
            onParallel(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)));
            long writtenBeforeTheWriteBack = feed.write();
            storage.ifAbsentGate = releaseWriteBack;
            storage.ifAbsentFails = writeBack.equals("fails once");
            storage.deleteGate = null;
            releaseDelete.countDown();
            assertThat(storage.ifAbsentEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("write back held").isTrue();
            assertThat(storage.stored()).as("checkpoint stored while the write back is held").isEqualTo("-");
            model.pauseSubscription(SUBSCRIPTION_ID);

            // When
            Subscription resumed = onParallel(() -> model.resumeSubscription(SUBSCRIPTION_ID));
            long writtenWhileHeld = feed.write();
            releaseWriteBack.countDown();
            long writtenAfter = feed.write();

            // Then
            Throwable refused = catchThrowable(() -> resumed.waitUntilStarted(TIMEOUT).block());
            untilDelivered(delivered, writtenAfter);
            assertThat(delivered).as("events delivered after the cancel").containsExactly(writtenBeforeTheWriteBack, writtenWhileHeld, writtenAfter);
            assertThat(refused).as("why the resume did not start").isNull();
            assertThat(logged.at(Level.WARN)).as("warnings about the write back")
                    .filteredOn(message -> message.startsWith("Could not write back the stored checkpoint of subscription " + SUBSCRIPTION_ID))
                    .hasSize(writeBack.equals("fails once") ? 1 : 0);
        } finally {
            logged.close();
            releaseDelete.countDown();
            releaseWriteBack.countDown();
            model.shutdown();
        }
    }

    /**
     * A try of the delete a cancel started removes the checkpoint, and the subscribe comes once the try has ended and
     * before the delete is retired, with no try under way. The delete still holds the checkpoint the try read, so the
     * subscribe takes it over, writes that checkpoint back and resumes from it, and skips no event written after the
     * cancel.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_try_removed_the_checkpoint_and_before_the_delete_is_retired_resumes_from_it(boolean conditionalDeletes) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService canceller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        try {
            long stored = storedBeforeTheCancel(model, storage, feed);
            // On a thread of its own, since the delete runs on the thread that cancels and is held there
            CompletableFuture<Void> cancelled = CompletableFuture.runAsync(() -> model.cancelSubscription(SUBSCRIPTION_ID), canceller);
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held before it is retired").isTrue();
            String storedOnceTheTryEnded = storage.stored();
            feed.write();
            feed.write();

            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered));
            retire.countDown();
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            assertThat(storedOnceTheTryEnded).as("checkpoint stored once the try ended").isEqualTo("-");
            assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(stored, writtenAfter));
            cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            retire.countDown();
            canceller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A try of the delete a cancel started removes the checkpoint and then fails, as when the answer of the storage is
     * lost on the way back, and the subscribe comes while the delete waits to try again. The checkpoint that try read is
     * kept, also once a later try reads nothing, so the subscribe takes the delete over, writes that checkpoint back and
     * resumes from it, and skips no event written after the cancel.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_subscribe_while_the_delete_waits_to_try_again_after_a_try_that_removed_the_checkpoint_failed_resumes_from_it(boolean conditionalDeletes) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        List<Long> delivered = new CopyOnWriteArrayList<>();
        try {
            long stored = storedBeforeTheCancel(model, storage, feed);
            storage.nextDeleteAppliesThenFails = true;
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            assertThat(storage.appliedDeleteFailed.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete applied and then failed").isTrue();
            String storedOnceTheTryFailed = storage.stored();
            feed.write();
            feed.write();

            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered));
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            assertThat(storedOnceTheTryFailed).as("checkpoint stored once the try failed").isEqualTo("-");
            assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(stored, writtenAfter));
            cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            model.shutdown();
        }
    }

    /**
     * A second cancel of the id comes while the try of the delete the first cancel started is held, so the delete of
     * the second runs once the first has ended. The first removes the checkpoint and the first cancel completes, and the
     * second starts on the thread that ended the first, where its read of storage is held. A subscribe that comes then
     * finds the first delete retired and the second one with nothing read, so it starts as with nothing stored, from
     * where the feed is, and does not resume from the checkpoint the completed cancel removed.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_subscribe_after_a_cancel_completed_does_not_resume_from_the_checkpoint_its_delete_removed_while_a_later_delete_of_the_id_reads(boolean conditionalDeletes) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch releaseFirstDelete = new CountDownLatch(1);
        CountDownLatch releaseSecondRead = new CountDownLatch(1);
        try {
            storedBeforeTheCancel(model, storage, feed);
            storage.deleteGate = releaseFirstDelete;
            CompletableFuture<Void> firstCancel = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first delete held").isTrue();
            storage.deleteGate = null;
            CompletableFuture<Void> secondCancel = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            // The first try read storage before it was held, so the next read is that of the second delete
            storage.nextReadHeldOnItsThread = releaseSecondRead;
            releaseFirstDelete.countDown();
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the second delete held").isTrue();
            firstCancel.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            String storedOnceTheFirstCancelCompleted = storage.stored();
            feed.write();
            feed.write();

            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered));
            releaseSecondRead.countDown();
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            assertThat(storedOnceTheFirstCancelCompleted).as("checkpoint stored once the first cancel completed").isEqualTo("-");
            assertThat(delivered).as("events delivered to the subscription").containsExactly(writtenAfter);
            secondCancel.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } finally {
            releaseFirstDelete.countDown();
            releaseSecondRead.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe from a start position of its own, with a persist predicate that declines every event, takes over the
     * delete a cancel of the id started, whether this model drives the feed or hands the subscription to a wrapped model
     * that manages named subscriptions. It writes back the checkpoint that delete read, so the store holds it once the
     * cancel completes.
     */
    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void a_subscribe_from_a_start_position_of_its_own_whose_predicate_stores_nothing_writes_back_the_checkpoint_a_delete_it_takes_over_read(boolean conditionalDeletes, boolean handedToTheWrappedModel) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = handedToTheWrappedModel ? new NamedFeed() : new Feed();
        AtomicBoolean storesPositions = new AtomicBoolean(true);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage, new ReactorDurableSubscriptionModelConfig(__ -> storesPositions.get()));
        CountDownLatch release = new CountDownLatch(1);
        try {
            long stored = storedBeforeTheCancel(model, storage, feed);
            storesPositions.set(false);
            storage.deleteGate = release;
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();

            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>()));
            release.countDown();
            cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            feed.write();

            // Then
            assertThat(untilStored(storage, stored)).as("checkpoint stored once the cancel completed").isEqualTo(String.valueOf(stored));
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model that manages named subscriptions takes over the delete or the position
     * write a cancel of the id left running. The start position is read at the call, from storage, from the position
     * write in flight, or from where the wrapped model is when there is neither, so the subscribe returns while that
     * storage call is held and the subscription starts where it would with no delete running. Recording that position
     * waits for the delete, and an event delivered meanwhile waits for it too.
     * <ul>
     *     <li>nothing-stored: storage holds nothing when the delete tries, and the try is held</li>
     *     <li>write-in-flight-fails: the first position write of the cancelled subscription is held and then fails, so
     *     the delete waits for it, and an event is written after the cancel</li>
     *     <li>write-in-flight-arrives: the same, except that the write reaches the store</li>
     *     <li>stored: storage holds the checkpoint of the cancelled subscription, and the try that deletes it is held</li>
     * </ul>
     */
    @ParameterizedTest
    @CsvSource({"false, nothing-stored", "false, write-in-flight-fails", "true, write-in-flight-fails",
            "false, write-in-flight-arrives", "true, write-in-flight-arrives", "false, stored", "true, stored"})
    void a_subscribe_handed_to_a_wrapped_model_that_takes_over_a_delete_starts_where_it_would_with_no_delete_running(boolean conditionalDeletes, String held) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, held, release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            long startsAfter = heldCall.startsAfter() < 0 ? feed.present.get() : heldCall.startsAfter();

            // When
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), caller);
            Throwable returnedWhileHeld = catchThrowable(() -> subscribed.get(2, TimeUnit.SECONDS));
            List<Long> writtenWhileHeld = List.of(feed.write(), feed.write());
            release.countDown();
            long writtenAfter = feed.write();

            // Then
            Throwable thrown = catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            untilDelivered(delivered, writtenAfter);
            List<Long> expected = positionsAfter(startsAfter, writtenAfter);
            assertThat(expected).containsAll(writtenWhileHeld);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(returnedWhileHeld).as("the subscribe returning while the storage call it took over is held").isNull();
                softly.assertThat(thrown).as("how waiting for the start of the subscription ended").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(expected);
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model takes over a delete that a cancel of the id left running, and recording the
     * position it read at the call fails once that delete ended. The subscription then ends as one refused for that
     * reason would. Waiting for its start fails with the failure, it is cancelled in the wrapped model, and its action
     * gets no event.
     */
    @Test
    void a_subscribe_handed_to_a_wrapped_model_whose_start_position_cannot_be_recorded_once_the_delete_it_took_over_ended_ends() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            storage.ifAbsentGate = new CountDownLatch(0);
            storage.ifAbsentFails = true;

            // When
            Subscription subscription = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), caller)
                    .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            long writtenWhileHeld = feed.write();
            release.countDown();
            Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(TIMEOUT).block());
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            assertThat(thrown).as("how waiting for the start of the subscription ended").hasStackTraceContaining(SAVE_FAILED);
            assertThat(delivered).as("events delivered to the subscription, of %s and %s", writtenWhileHeld, writtenAfter).isEmpty();
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(feed.subscriptions).as("subscriptions in the wrapped model").isEmpty());
            assertThat(model.isRunning(SUBSCRIPTION_ID)).as("the subscription running").isFalse();
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe from the model default takes over a delete whose try is held, and its start position then cannot be
     * read, so it never starts. No subscription needs the checkpoint any more, so the delete goes ahead and removes it,
     * and the cancel completes once it has. A later subscribe from the model default starts from where the feed is.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_subscribe_that_takes_over_a_delete_and_cannot_read_its_start_position_lets_the_delete_remove_the_checkpoint(boolean conditionalDeletes) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            storage.readsFail = true;
            Subscription failed = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            Throwable notStarted = catchThrowable(() -> failed.waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;

            // When
            release.countDown();
            cancelled.block(TIMEOUT);
            String storedOnceTheCancelEnded = storage.stored();
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notStarted).as("why the subscribe that took the delete over did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(storedOnceTheCancelEnded).as("checkpoint stored once the cancel completed").isEqualTo("-");
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over a delete whose try is held and cannot read its start position, so its give-back is the last
     * and a new delete must go ahead. The storage answers the cancel when it asks whether it evaluates a condition on a
     * delete, and fails when the give-back asks. Neither a conditional nor an unconditional delete is safe to run then,
     * so the cancel fails with what the storage threw instead of waiting for good, and no decision is awaited.
     */
    @Test
    void a_cancel_fails_with_what_the_storage_threw_when_the_last_give_back_cannot_tell_whether_a_delete_is_conditional() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        IllegalStateException evaluationFailed = new IllegalStateException(EVALUATION_FAILED);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            model.runBeforeATakeOverIsGivenBack(() -> storage.evaluationFails = evaluationFailed);
            storage.readsFail = true;
            Subscription failed = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            Throwable notStarted = catchThrowable(() -> failed.waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;

            // When
            release.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notStarted).as("why the subscribe that took the delete over did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(cancelEnded).as("how the cancel ended").isInstanceOf(IllegalStateException.class)
                        .hasMessage("Could not delete the stored checkpoint of cancelled subscription " + SUBSCRIPTION_ID
                                    + ", since asking the checkpoint storage whether it evaluates a condition on a delete failed. Cancel it again. "
                                    + SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .hasCause(evaluationFailed);
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once the cancel ended").isFalse();
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A cancel's delete waits for a position write of the cancelled subscription, and a subscribe takes that delete
     * over. The function of its dynamic start position throws a checked exception, which Kotlin code throws without
     * declaring it. The subscribe throws it as it is on the path that hands the subscription to a wrapped model, and
     * fails its wait with it on the path that drives the feed. Either way it gives back the id and the delete, so the
     * delete removes the checkpoint that write stores, and a later subscribe from the model default starts at its call.
     */
    @ParameterizedTest
    @ValueSource(strings = {"drives-the-feed", "handed-over"})
    void a_subscribe_that_takes_over_a_delete_and_whose_start_position_throws_a_checked_exception_at_the_call_gives_the_id_and_the_delete_back(String path) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = path.equals("handed-over") ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        Throwable threw = ThrownAtTheCall.of("checked exception", START_POSITION_FAILED);
        StartAt throwing = StartAt.dynamic(() -> {
            throw ThrownAtTheCall.undeclared(threw);
        });
        try {
            Held heldWrite = cancelWhileHeld(model, storage, feed, "write-in-flight-arrives", release);
            assertThat(heldWrite.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("position write held").isTrue();

            // When
            final Throwable failure;
            final boolean heldOnceItThrew;
            if (path.equals("handed-over")) {
                failure = catchThrowable(() -> model.subscribe(SUBSCRIPTION_ID, null, throwing, action(new CopyOnWriteArrayList<>())));
                heldOnceItThrew = model.isRunning(SUBSCRIPTION_ID) || model.isPaused(SUBSCRIPTION_ID);
                release.countDown();
            } else {
                Subscription subscription = model.subscribe(SUBSCRIPTION_ID, null, throwing, action(new CopyOnWriteArrayList<>()));
                release.countDown();
                failure = Exceptions.unwrap(catchThrowable(() -> subscription.waitUntilStarted().block(TIMEOUT)));
                heldOnceItThrew = model.isRunning(SUBSCRIPTION_ID) || model.isPaused(SUBSCRIPTION_ID);
            }
            String storedOnceTheWriteArrived = untilNothingStored(storage);

            // Then
            assertThat(failure).as("what the subscribe threw, or its wait failed with").isSameAs(threw);
            assertThat(heldOnceItThrew).as("whether the model held the id once the subscribe threw").isFalse();
            assertThat(storedOnceTheWriteArrived).as("checkpoint stored once the position write the delete waited for arrived").isEqualTo("-");
            Later later = subscribeAgain(model, feed, caller);
            assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                    .containsExactly(later.writtenAfter());
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe on a stopped model registers a subscription whose dynamic start position throws a checked exception,
     * which Kotlin code throws without declaring it. Its resume takes over a delete whose try is held, so the function
     * is asked once the checkpoint that try read is written back. The function then throws, and the subscription stays
     * paused, as it does for a RuntimeException.
     */
    @Test
    void a_resume_whose_start_position_throws_a_checked_exception_once_a_delete_it_took_over_is_written_back_keeps_the_subscription_paused() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        Throwable threw = ThrownAtTheCall.of("checked exception", START_POSITION_FAILED);
        StartAt throwing = StartAt.dynamic(() -> {
            throw ThrownAtTheCall.undeclared(threw);
        });
        try (LoggedByTheModel logged = new LoggedByTheModel()) {
            cancelWithCheckpointStored(model, storage, feed, release);
            model.stop();
            model.subscribe(SUBSCRIPTION_ID, null, throwing, action(new CopyOnWriteArrayList<>()));
            Subscription resumed = model.resumeSubscription(SUBSCRIPTION_ID);

            // When
            release.countDown();

            // Then
            Throwable notStarted = catchThrowable(() -> resumed.waitUntilStarted().toFuture().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            assertThat(notStarted).as("how waiting for the start of the resume ended").hasCauseReference(threw);
            assertThat(logged.at(Level.ERROR)).as("errors logged").containsExactly("The start position of subscription " + SUBSCRIPTION_ID
                    + " threw, so the subscription stays paused");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(model.isPaused(SUBSCRIPTION_ID)).as("whether the subscription is paused").isTrue());
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over a delete whose try is held, and a pause comes before it started. Its resume then cannot
     * read the start position, so the subscription never starts and is dropped. The delete goes ahead and removes the
     * checkpoint, and a later subscribe from the model default starts from where the feed is.
     */
    @Test
    void a_resume_that_cannot_read_its_start_position_after_a_pause_before_the_subscription_started_lets_the_delete_remove_the_checkpoint() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            // Waits for the write back after the held try before it opens the feed
            Subscription takingOver = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            model.pauseSubscription(SUBSCRIPTION_ID);
            Throwable pausedBeforeItStarted = catchThrowable(() -> takingOver.waitUntilStarted(TIMEOUT).block());
            storage.readsFail = true;
            Subscription resumed = CompletableFuture.supplyAsync(() -> model.resumeSubscription(SUBSCRIPTION_ID), caller).get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Throwable notStarted = catchThrowable(() -> resumed.waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;

            // When
            release.countDown();
            cancelled.block(TIMEOUT);
            String storedOnceTheCancelEnded = storage.stored();
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pausedBeforeItStarted).as("how the subscribe that took the delete over ended").isInstanceOf(java.util.concurrent.CancellationException.class);
                softly.assertThat(notStarted).as("why the resume did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(storedOnceTheCancelEnded).as("checkpoint stored once the cancel completed").isEqualTo("-");
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over a delete whose try is held and a second cancel ends it before it started. A subscribe
     * after that takes over both deletes and cannot read its start position, so no subscription needs the checkpoint.
     * Both deletes go ahead and remove it. That holds on the path that drives the feed, and on the one that hands the
     * subscription to a wrapped model, where the second cancel ends the first subscribe while it reads the store, or
     * once it is registered and waits for the delete to record its start position.
     */
    @ParameterizedTest
    @ValueSource(strings = {"drives-the-feed", "reads-the-store", "handed-over"})
    void a_subscribe_that_cannot_read_its_start_position_after_a_cancel_ended_one_that_took_the_delete_over_lets_the_delete_remove_the_checkpoint(String endedWhile) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        boolean readsTheStore = endedWhile.equals("reads-the-store");
        boolean handedOver = endedWhile.equals("handed-over");
        Feed feed = readsTheStore || handedOver ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            cancelWithCheckpointStored(model, storage, feed, release);
            if (readsTheStore) {
                storage.readGate = releaseRead;
            }
            CompletableFuture<Subscription> takingOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), caller);
            if (readsTheStore) {
                assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the store held").isTrue();
            } else {
                takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            Mono<Void> cancelledAgain = model.cancelSubscription(SUBSCRIPTION_ID);
            // One handed over waits for the delete it took over before it tells how it ended
            Throwable cancelledBeforeItStarted = handedOver
                    ? new java.util.concurrent.CancellationException()
                    : catchThrowable(() -> takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            releaseRead.countDown();
            storage.readsFail = true;
            Throwable notStarted = catchThrowable(() -> subscribeOn(caller, model, new CopyOnWriteArrayList<>()).waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;

            // When
            release.countDown();
            cancelledAgain.block(TIMEOUT);
            String storedOnceTheCancelEnded = storage.stored();
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(cancelledBeforeItStarted).as("how the subscribe that took the delete over ended").isInstanceOf(java.util.concurrent.CancellationException.class);
                softly.assertThat(notStarted).as("why the subscribe after the second cancel did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(storedOnceTheCancelEnded).as("checkpoint stored once the second cancel completed").isEqualTo("-");
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over the delete a first cancel of the id started, a second cancel ends it, and a later subscribe
     * takes over both deletes and cannot read its start position. Both end, so no subscription needs the checkpoint and
     * the second cancel does not complete until a delete has removed it, whichever of the two gives the deletes back
     * first. That holds on the path that drives the feed and on the one that hands the subscription to a wrapped model, where
     * the first subscribe is held reading the store when the second cancel ends it.
     * <ul>
     *     <li>later: the later subscribe gives back first, while the give-back of the one the second cancel ended is
     *     held</li>
     *     <li>ended: the one the second cancel ended gives back first, while the give-back of the later subscribe is
     *     held</li>
     * </ul>
     */
    @ParameterizedTest
    @CsvSource({"drives-the-feed, later", "drives-the-feed, ended", "reads-the-store, later", "reads-the-store, ended"})
    void a_cancel_completes_with_the_checkpoint_removed_whichever_of_two_subscribes_that_took_its_delete_over_gives_it_back_first(String path, String givesBackFirst) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        boolean readsTheStore = path.equals("reads-the-store");
        Feed feed = readsTheStore ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        boolean laterFirst = givesBackFirst.equals("later");
        ExecutorService caller = Executors.newSingleThreadExecutor();
        ExecutorService laterCaller = Executors.newSingleThreadExecutor();
        ExecutorService canceller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        AtomicReference<@Nullable ParkedGiveBack> parkNext = parkGiveBacks(model);
        ParkedGiveBack endedParked = new ParkedGiveBack();
        ParkedGiveBack laterParked = new ParkedGiveBack();
        // The delete of the second cancel is the latest of the id until it is retired, which is held until the last give-back
        // has decided. The first delete to be retired is that of the first cancel.
        CountDownLatch secondDeleteReached = new CountDownLatch(1);
        CountDownLatch retireSecondDelete = new CountDownLatch(1);
        AtomicInteger deletesRetired = new AtomicInteger();
        model.runBeforeADeleteIsRetired(() -> {
            if (deletesRetired.incrementAndGet() == 2) {
                secondDeleteReached.countDown();
                awaitLatch(retireSecondDelete);
            }
        });
        try {
            Mono<Void> firstCancel = cancelWithCheckpointStored(model, storage, feed, release);
            // One that reads the store is held there, so a wrapped model has not registered it when the second cancel ends it
            if (readsTheStore) {
                storage.readGate = releaseRead;
            }
            CompletableFuture<Subscription> endedSubscribe = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), caller);
            if (readsTheStore) {
                assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the store held").isTrue();
            } else {
                endedSubscribe.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            // On a thread of its own, since on the path that drives the feed the cancel gives the deletes back on the thread that calls it
            parkNext.set(endedParked);
            CompletableFuture<Mono<Void>> secondCancel = CompletableFuture.supplyAsync(() -> model.cancelSubscription(SUBSCRIPTION_ID), canceller);
            assertThat(endedParked.reached().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("give-back of the subscribe the second cancel ended reached").isTrue();
            // What the subscribe the second cancel ended counted, which a subscribe of the same path counts too
            int endedCounted = undecided(model);
            if (!laterFirst) {
                parkNext.set(laterParked);
            }
            storage.readsFail = true;
            CompletableFuture<Subscription> laterSubscribe = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), laterCaller);
            AtomicReference<@Nullable Throwable> laterEnded = new AtomicReference<>();
            if (laterFirst) {
                laterEnded.set(catchThrowable(() -> laterSubscribe.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block()));
                storage.readsFail = false;
                // The later subscribe counted before it failed, so what is left once it gave back is what the ended one counted
                await().atMost(TIMEOUT).until(() -> undecided(model) == endedCounted);
            } else {
                assertThat(laterParked.reached().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("give-back of the later subscribe reached").isTrue();
                storage.readsFail = false;
                endedParked.open().countDown();
                // The later subscribe is held before its give-back and counted, so what is left once the ended one gave back is what it counted
                await().atMost(TIMEOUT).until(() -> undecided(model) == endedCounted);
            }
            boolean decisionAwaitedWhileOneIsHeld = model.awaitsADeleteDecision(SUBSCRIPTION_ID);
            // The try under way removes the checkpoint, and the one still held has not given back, so it is written back
            long stored = feed.present.get();
            release.countDown();
            assertThat(untilStored(storage, stored)).as("checkpoint written back while a give-back is held").isEqualTo(String.valueOf(stored));
            // The second cancel does not start its delete until it has given back what it ended, which is the held give-back on the path that drives the feed
            if (!(path.equals("drives-the-feed") && laterFirst)) {
                assertThat(secondDeleteReached.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the second cancel held before it is retired").isTrue();
            }
            (laterFirst ? endedParked : laterParked).open().countDown();
            await().atMost(TIMEOUT).until(() -> !model.awaitsADeleteDecision(SUBSCRIPTION_ID));
            retireSecondDelete.countDown();
            if (!laterFirst) {
                laterEnded.set(catchThrowable(() -> laterSubscribe.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block()));
            }
            Mono<Void> cancelledAgain = secondCancel.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // When
            Throwable secondCancelEnded = catchThrowable(() -> cancelledAgain.block(TIMEOUT));
            String storedOnceTheSecondCancelEnded = storage.stored();
            Throwable firstCancelEnded = catchThrowable(() -> firstCancel.block(TIMEOUT));
            String storedOnceTheFirstCancelEnded = storage.stored();

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(laterEnded.get()).as("why the later subscribe did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(decisionAwaitedWhileOneIsHeld).as("a delete decision awaited while one of the two give-backs was held").isTrue();
                softly.assertThat(secondCancelEnded).as("how the second cancel ended").isNull();
                softly.assertThat(storedOnceTheSecondCancelEnded).as("checkpoint stored once the second cancel completed").isEqualTo("-");
                softly.assertThat(firstCancelEnded).as("how the first cancel ended").isNull();
                softly.assertThat(storedOnceTheFirstCancelEnded).as("checkpoint stored once the first cancel completed").isEqualTo("-");
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once both cancels completed").isFalse();
            });
        } finally {
            release.countDown();
            endedParked.open().countDown();
            laterParked.open().countDown();
            retireSecondDelete.countDown();
            releaseRead.countDown();
            canceller.shutdownNow();
            laterCaller.shutdownNow();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * Two events are written, a subscription of the id is running, and a cancel of it is held at its delete. A subscribe
     * of the id takes that delete over and its first position write is held, so it is registered with that write in
     * flight and has kept nothing. A second cancel of the id retires it and makes a newer delete, and is held before it
     * gives back what the subscribe took over. A later subscribe takes the newer delete over and cannot read its start
     * position. The held write then reaches the store, which keeps what the first subscribe took over. Whichever of that
     * keep and the give-back of the later subscribe comes last decides, and a delete goes ahead then, so the second
     * cancel does not complete until the checkpoint is removed, and no decision is awaited.
     * <ul>
     *     <li>give-back: the later subscribe gives back first, so the keep is the last to decide</li>
     *     <li>keep: the write keeps first, so the give-back of the later subscribe is the last to decide</li>
     * </ul>
     */
    @ParameterizedTest
    @ValueSource(strings = {"give-back", "keep"})
    void a_cancel_completes_with_the_checkpoint_removed_whichever_of_a_give_back_and_the_keep_by_a_position_write_in_flight_of_the_subscribe_it_retired_comes_last(String first) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        boolean giveBackFirst = first.equals("give-back");
        ExecutorService canceller = Executors.newSingleThreadExecutor();
        ExecutorService laterCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releasePin = new CountDownLatch(1);
        AtomicReference<@Nullable ParkedGiveBack> parkNext = parkGiveBacks(model);
        ParkedGiveBack cancelParked = new ParkedGiveBack();
        ParkedGiveBack laterParked = new ParkedGiveBack();
        try {
            feed.write();
            feed.write();
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
            storage.deleteGate = release;
            Mono<Void> firstCancel = model.cancelSubscription(SUBSCRIPTION_ID);
            assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
            storage.ifAbsentGate = releasePin;
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            release.countDown();
            assertThat(storage.ifAbsentEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first position write of the subscribe that took the delete over held").isTrue();
            // The newer delete then runs after nothing, so the later subscribe counts that one only
            await().atMost(TIMEOUT).until(() -> !holdsADeleteOfTheId(model));
            int takenOverByTheRetired = undecided(model);
            // On a thread of its own, since the cancel gives back what it retired on the thread that calls it
            parkNext.set(cancelParked);
            CompletableFuture<Mono<Void>> secondCancel = CompletableFuture.supplyAsync(() -> model.cancelSubscription(SUBSCRIPTION_ID), canceller);
            assertThat(cancelParked.reached().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("give-back of the subscribe the second cancel retired reached").isTrue();
            if (!giveBackFirst) {
                parkNext.set(laterParked);
            }
            storage.readsFail = true;
            CompletableFuture<Subscription> laterSubscribe = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), laterCaller);
            AtomicReference<@Nullable Throwable> laterEnded = new AtomicReference<>();
            if (giveBackFirst) {
                laterEnded.set(catchThrowable(() -> laterSubscribe.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block()));
                storage.readsFail = false;
                // The later subscribe counted before it failed, so what is left once it gave back is what the retired one took over
                await().atMost(TIMEOUT).until(() -> undecided(model) == takenOverByTheRetired);
                releasePin.countDown();
            } else {
                assertThat(laterParked.reached().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("give-back of the later subscribe reached").isTrue();
                storage.readsFail = false;
                int takenOverByTheLater = undecided(model) - takenOverByTheRetired;
                releasePin.countDown();
                // Once the keep is done what is undecided is what the later subscribe took over, which is held before it gives back
                await().atMost(TIMEOUT).until(() -> undecided(model) == takenOverByTheLater);
                laterParked.open().countDown();
                laterEnded.set(catchThrowable(() -> laterSubscribe.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block()));
            }
            // Decided by whichever came last, while the give-back of the retired subscribe is still held
            await().atMost(TIMEOUT).until(() -> !model.awaitsADeleteDecision(SUBSCRIPTION_ID));
            cancelParked.open().countDown();
            Mono<Void> cancelledAgain = secondCancel.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // When
            Throwable secondCancelEnded = catchThrowable(() -> cancelledAgain.block(TIMEOUT));
            String storedOnceTheSecondCancelEnded = storage.stored();
            boolean decisionAwaitedOnceTheSecondCancelEnded = model.awaitsADeleteDecision(SUBSCRIPTION_ID);
            Throwable firstCancelEnded = catchThrowable(() -> firstCancel.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(laterEnded.get()).as("why the later subscribe did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(secondCancelEnded).as("how the second cancel ended").isNull();
                softly.assertThat(storedOnceTheSecondCancelEnded).as("checkpoint stored once the second cancel completed").isEqualTo("-");
                softly.assertThat(decisionAwaitedOnceTheSecondCancelEnded).as("a delete decision awaited once the second cancel completed").isFalse();
                softly.assertThat(firstCancelEnded).as("how the first cancel ended").isNull();
                softly.assertThat(storage.stored()).as("checkpoint stored once both cancels completed").isEqualTo("-");
            });
        } finally {
            release.countDown();
            releasePin.countDown();
            cancelParked.open().countDown();
            laterParked.open().countDown();
            canceller.shutdownNow();
            laterCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id is held before its delete is retired, and a subscribe of the id that hands the subscription to a
     * wrapped model takes the delete over and is held in the function of its start position. A second subscribe takes it
     * over too and cannot read its start position. It gives the delete back in the step that fails its handle, which is
     * held before the writer is taken out of the ones that start. The function of the first subscribe then throws, which
     * is the last give-back, and it decides while the writer of the second is retired and not yet taken out. That writer
     * starts nothing, so a delete goes ahead in place of the cancel's, and the cancel does not complete until the
     * checkpoint is removed, and no decision is awaited.
     */
    @Test
    void a_cancel_completes_with_the_checkpoint_removed_when_the_last_give_back_decides_while_a_subscribe_that_gave_back_is_still_among_the_ones_that_start() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService refusedCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch refusedAsked = new CountDownLatch(1);
        CountDownLatch refuse = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch gaveBack = new CountDownLatch(1);
        CountDownLatch leave = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        StartAt throwsOnceReleased = StartAt.dynamic(() -> {
            refusedAsked.countDown();
            awaitLatch(refuse);
            throw new IllegalStateException(START_POSITION_FAILED);
        });
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the cancel held before it is retired").isTrue();
            CompletableFuture<Subscription> refused = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, throwsOnceReleased, action(new CopyOnWriteArrayList<>())), refusedCaller);
            assertThat(refusedAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the first subscribe asked").isTrue();
            storage.nextReadHeldOnItsThread = releaseRead;
            Subscription failing = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the second subscribe held").isTrue();
            storage.readsFail = true;
            // Runs on the thread that fails the handle, after the give-back and before the writer is taken out of the ones that start
            failing.waitUntilStarted().doOnError(__ -> {
                gaveBack.countDown();
                awaitLatch(leave);
            }).subscribe(unused -> {
            }, failure -> {
            });
            releaseRead.countDown();
            assertThat(gaveBack.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("handle of the second subscribe failed after its give-back").isTrue();
            storage.readsFail = false;

            // When
            refuse.countDown();
            Throwable refusedEnded = catchThrowable(() -> refused.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            leave.countDown();
            retire.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.block(TIMEOUT));
            String storedOnceTheCancelEnded = storage.stored();
            boolean decisionAwaitedOnceTheCancelEnded = model.awaitsADeleteDecision(SUBSCRIPTION_ID);
            Throwable failingEnded = catchThrowable(() -> failing.waitUntilStarted().block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(refusedEnded).as("how the first subscribe ended").hasStackTraceContaining(START_POSITION_FAILED);
                softly.assertThat(failingEnded).as("why the second subscribe did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(cancelEnded).as("how the cancel ended").isNull();
                softly.assertThat(storedOnceTheCancelEnded).as("checkpoint stored once the cancel completed").isEqualTo("-");
                softly.assertThat(decisionAwaitedOnceTheCancelEnded).as("a delete decision awaited once the cancel completed").isFalse();
            });
        } finally {
            release.countDown();
            retire.countDown();
            refuse.countDown();
            releaseRead.countDown();
            leave.countDown();
            refusedCaller.shutdownNow();
            model.shutdown();
        }
    }

    // The thread that fails the subscribe also has to give the delete back, and the callback must not hold it
    @Test
    void a_cancel_completes_while_the_error_callback_of_the_subscribe_that_took_its_delete_over_and_failed_to_read_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            // Held apart from the calling thread, so the subscribe returns its handle before the read fails
            storage.readGate = releaseRead;
            Subscription failing = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            storage.heldReadFails = true;
            release.countDown();
            CompletableFuture<Boolean> completedInCallback = whetherCompletedInTheErrorCallback(failing, cancelled);
            assertThat(cancelled).as("cancel while the subscribe has not failed").isNotDone();

            // When
            releaseRead.countDown();

            // Then
            assertThat(completedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("cancel completed while the error callback waited for it").isTrue();
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_cancel_completes_while_the_error_callback_of_the_subscribe_that_took_its_delete_over_and_whose_start_position_threw_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        // A dynamic start position is not asked while the try of the delete runs, so the delete is held after it
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        StartAt throwsOnceReleased = StartAt.dynamic(() -> {
            asked.countDown();
            awaitLatch(answer);
            throw new IllegalStateException(START_POSITION_FAILED);
        });
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the cancel held before it is retired").isTrue();
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, throwsOnceReleased, action(new CopyOnWriteArrayList<>())), caller);
            assertThat(asked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the subscribe asked").isTrue();
            Subscription failing = subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            CompletableFuture<Boolean> completedInCallback = whetherCompletedInTheErrorCallback(failing, cancelled);
            retire.countDown();
            assertThat(cancelled).as("cancel while the subscribe has not failed").isNotDone();

            // When
            answer.countDown();

            // Then
            assertThat(completedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("cancel completed while the error callback waited for it").isTrue();
        } finally {
            release.countDown();
            retire.countDown();
            answer.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    @Test
    void the_subscribe_that_took_the_delete_over_fails_to_start_while_the_completion_callback_of_the_cancel_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            storage.readGate = releaseRead;
            Subscription failing = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            CompletableFuture<Throwable> startFailed = new CompletableFuture<>();
            failing.waitUntilStarted().subscribe(unused -> {
            }, startFailed::complete);
            CompletableFuture<Boolean> failedInCallback = whetherFailedInTheCompletionCallback(cancelled, startFailed);
            storage.heldReadFails = true;
            // The held delete of the cancel has passed the gate, so the delete that goes ahead in its place answers on the calling thread
            storage.deleteGate = null;
            release.countDown();
            assertThat(failedInCallback).as("cancel while the subscribe has not failed").isNotDone();

            // When
            releaseRead.countDown();

            // Then
            assertThat(failedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe failed to start while the completion callback of the cancel waited for it").isTrue();
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_subscribe_that_took_the_delete_over_fails_to_start_once_its_start_position_throws_while_the_completion_callback_of_the_cancel_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch asked = new CountDownLatch(1);
        CountDownLatch answer = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        // A dynamic start position is not asked while the try of the delete runs, so the delete is held after it
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        StartAt throwsOnceReleased = StartAt.dynamic(() -> {
            asked.countDown();
            awaitLatch(answer);
            throw new IllegalStateException(START_POSITION_FAILED);
        });
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            CompletableFuture<Void> cancelEnded = cancelled.toFuture();
            // The held delete of the cancel has passed the gate, so the delete that goes ahead in its place answers on the calling thread
            storage.deleteGate = null;
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the cancel held before it is retired").isTrue();
            Subscription failing = model.subscribe(SUBSCRIPTION_ID, null, throwsOnceReleased, action(new CopyOnWriteArrayList<>()));
            assertThat(asked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the subscribe asked").isTrue();
            CompletableFuture<Throwable> startFailed = new CompletableFuture<>();
            failing.waitUntilStarted().subscribe(unused -> {
            }, startFailed::complete);
            CompletableFuture<Boolean> failedInCallback = whetherFailedInTheCompletionCallback(cancelled, startFailed);
            retire.countDown();
            assertThat(storage.heldDeleteEnded.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("held delete of the cancel ended").isTrue();
            assertThat(cancelEnded).as("cancel while the subscribe has not failed").isNotDone();

            // When
            answer.countDown();

            // Then
            assertThat(failedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe failed to start while the completion callback of the cancel waited for it").isTrue();
        } finally {
            release.countDown();
            retire.countDown();
            answer.countDown();
            model.shutdown();
        }
    }

    @Test
    void the_subscribe_that_took_the_delete_over_fails_to_start_at_shutdown_while_the_error_callback_of_the_cancel_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            storage.readGate = releaseRead;
            Subscription takenOver = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            CompletableFuture<Throwable> startFailed = new CompletableFuture<>();
            CompletableFuture<Boolean> failedInCallback = whetherFailedInTheCompletionCallback(cancelled, startFailed);
            release.countDown();
            assertThat(storage.heldDeleteEnded.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("held delete of the cancel ended").isTrue();
            // After the held delete ended, so the shutdown reaches the wait of the cancel for the subscribe before this handle
            takenOver.waitUntilStarted().subscribe(unused -> {
            }, startFailed::complete);
            assertThat(failedInCallback).as("error callback of the cancel before the shutdown").isNotDone();

            // When
            model.shutdown();

            // Then
            assertThat(failedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe failed to start while the error callback of the cancel waited for it").isTrue();
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_cancel_completes_while_the_error_callback_of_the_subscribe_that_took_its_delete_over_and_was_cancelled_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            CompletableFuture<Void> firstCancel = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            storage.readGate = releaseRead;
            Subscription cancelledBeforeItStarted = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            release.countDown();
            CompletableFuture<Boolean> completedInCallback = whetherCompletedInTheErrorCallback(cancelledBeforeItStarted, firstCancel);
            assertThat(firstCancel).as("first cancel while the subscribe waits").isNotDone();

            // When
            model.cancelSubscription(SUBSCRIPTION_ID).subscribe(unused -> {
            }, failure -> {
            });

            // Then
            assertThat(completedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first cancel completed while the error callback waited for it").isTrue();
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    @Test
    void a_cancel_completes_at_shutdown_while_the_error_callback_of_the_subscribe_that_took_its_delete_over_waits_for_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            CompletableFuture<Void> firstCancel = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            CompletableFuture<Void> firstCancelEnded = firstCancel.handle((unused, failure) -> null);
            storage.readGate = releaseRead;
            Subscription takenOver = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            // Before the held delete goes on, so the shutdown reaches this callback before the wait of the cancel for the subscribe
            CompletableFuture<Boolean> completedInCallback = whetherCompletedInTheErrorCallback(takenOver, firstCancelEnded);
            release.countDown();
            assertThat(storage.heldDeleteEnded.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("held delete of the cancel ended").isTrue();
            assertThat(firstCancel).as("first cancel while the subscribe has not decided the delete").isNotDone();
            assertThat(completedInCallback).as("error callback before the shutdown").isNotDone();

            // When
            model.shutdown();

            // Then
            assertThat(completedInCallback.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first cancel completed while the error callback waited for it").isTrue();
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    // Registers a callback on the end of the cancel, also one that fails, that blocks its thread, for a bounded time, until
    // the subscribe fails to start. Answers whether it failed in that time
    private static CompletableFuture<Boolean> whetherFailedInTheCompletionCallback(Mono<Void> cancelled, CompletableFuture<Throwable> startFailed) {
        CompletableFuture<Boolean> failedInCallback = new CompletableFuture<>();
        cancelled.doOnTerminate(() -> {
            try {
                startFailed.get(5, TimeUnit.SECONDS);
                failedInCallback.complete(true);
            } catch (TimeoutException e) {
                failedInCallback.complete(false);
            } catch (Exception e) {
                failedInCallback.completeExceptionally(e);
            }
        }).subscribe(unused -> {
        }, failedInCallback::completeExceptionally);
        return failedInCallback;
    }

    // Registers an error callback on the handle that blocks its thread, for a bounded time, until the cancel completes.
    // Answers whether it completed in that time
    private static CompletableFuture<Boolean> whetherCompletedInTheErrorCallback(Subscription failing, CompletableFuture<Void> cancelled) {
        CompletableFuture<Boolean> completedInCallback = new CompletableFuture<>();
        failing.waitUntilStarted().doOnError(__ -> {
            // Not block(), which throws at once on a Reactor thread that may not block
            try {
                cancelled.get(5, TimeUnit.SECONDS);
                completedInCallback.complete(true);
            } catch (TimeoutException e) {
                completedInCallback.complete(false);
            } catch (Exception e) {
                completedInCallback.completeExceptionally(e);
            }
        }).subscribe(unused -> {
        }, failure -> {
        });
        return completedInCallback;
    }

    /**
     * A subscribe takes over the delete a cancel of the id started and a second cancel ends it while it waits, so no
     * subscription needs the checkpoint. The first cancel completes once the subscribe has given the delete back, and
     * a delete has removed the checkpoint, whether the subscribe waits for the delete to write back on the path that
     * drives the feed or reads the store where a wrapped model is. That outcome held before the decisions on deletes
     * existed. Only the assertions on the awaited decision are new behaviour. The id awaits one until the subscribe is
     * ended, and none once both cancels completed.
     */
    @ParameterizedTest
    @ValueSource(strings = {"drives-the-feed", "reads-the-store"})
    void a_cancel_completes_once_the_subscribe_that_took_its_delete_over_is_ended_by_a_later_cancel_while_it_waits(String path) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        boolean readsTheStore = path.equals("reads-the-store");
        Feed feed = readsTheStore ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        try {
            Mono<Void> firstCancel = cancelWithCheckpointStored(model, storage, feed, release);
            if (readsTheStore) {
                storage.readGate = releaseRead;
            }
            CompletableFuture<Subscription> tookOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), caller);
            if (readsTheStore) {
                assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the store held").isTrue();
            } else {
                tookOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            }
            boolean decisionAwaitedWhileItWaits = model.awaitsADeleteDecision(SUBSCRIPTION_ID);

            // When
            Mono<Void> secondCancel = model.cancelSubscription(SUBSCRIPTION_ID);
            Throwable endedBeforeItStarted = catchThrowable(() -> tookOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            releaseRead.countDown();
            release.countDown();
            Throwable firstCancelEnded = catchThrowable(() -> firstCancel.block(TIMEOUT));
            String storedOnceTheFirstCancelEnded = storage.stored();
            Throwable secondCancelEnded = catchThrowable(() -> secondCancel.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(decisionAwaitedWhileItWaits).as("a delete decision awaited while the subscribe that took the delete over waits").isTrue();
                softly.assertThat(endedBeforeItStarted).as("how the subscribe that took the delete over ended").isInstanceOf(CancellationException.class);
                softly.assertThat(firstCancelEnded).as("how the first cancel ended").isNull();
                softly.assertThat(storedOnceTheFirstCancelEnded).as("checkpoint stored once the first cancel completed").isEqualTo("-");
                softly.assertThat(secondCancelEnded).as("how the second cancel ended").isNull();
                softly.assertThat(storage.stored()).as("checkpoint stored once both cancels completed").isEqualTo("-");
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once both cancels completed").isFalse();
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over the delete a cancel of the id started, with nothing stored, and a cancel of it comes before
     * the subscribe has taken the id. The wrapped model throws while the subscribe ends the read of where the feed was,
     * so the subscribe throws that, and still gives the delete back. The cancel completes, and no decision is awaited.
     */
    @Test
    void a_cancel_completes_once_the_subscribe_that_took_its_delete_over_throws_while_it_ends_its_reads_after_a_cancel_came_before_it_started() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        FeedThatFailsWhenItsReadIsCancelled feed = new FeedThatFailsWhenItsReadIsCancelled();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        IllegalStateException cancelFailed = new IllegalStateException(READ_CANCEL_FAILED);
        AtomicInteger asked = new AtomicInteger();
        try {
            Mono<Void> cancelled = cancelWithNothingStored(model, storage, release);
            feed.cancelFails = cancelFailed;

            // When
            // Answers true from the second time on, so a cancel comes after the check at the call and before the id is taken
            Throwable subscribeEnded = catchThrowable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(),
                    action(new CopyOnWriteArrayList<>()), () -> asked.incrementAndGet() > 1));
            release.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(subscribeEnded).as("how the subscribe that took the delete over ended").isSameAs(cancelFailed);
                softly.assertThat(cancelEnded).as("how the cancel ended").isNull();
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once the cancel completed").isFalse();
            });
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id holds its delete, and a subscribe takes it over and hands the subscription to a wrapped model.
     * The wrapped model already holds the id, made on it directly, and a pause comes meanwhile, so the refusal as a
     * duplicate puts that pause in place there. The wrapped model throws a checked exception on the pause, which
     * Kotlin code throws without declaring it. The subscribe still gives the delete back, so the cancel completes with
     * the checkpoint removed.
     */
    @Test
    void a_cancel_completes_with_the_checkpoint_removed_once_the_subscribe_that_took_its_delete_over_throws_while_it_puts_a_pause_in_place_after_a_duplicate_refusal() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        Throwable pauseFailed = ThrownAtTheCall.of("checked exception", PAUSE_FAILED);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            // Held until the wrapped model has the id and the pause is made, since the subscribe is handed over once the read answers
            storage.readGate = releaseRead;
            Subscription takingOver = model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe held").isTrue();
            feed.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>()));
            model.pauseSubscription(SUBSCRIPTION_ID);
            feed.pauseFails = pauseFailed;

            // When
            release.countDown();
            releaseRead.countDown();
            Throwable notStarted = catchThrowable(() -> takingOver.waitUntilStarted(TIMEOUT).block());
            Throwable cancelEnded = catchThrowable(() -> cancelled.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notStarted).as("why the subscribe that took the delete over did not start").hasStackTraceContaining(PAUSE_FAILED);
                softly.assertThat(cancelEnded).as("how the cancel ended").isNull();
                softly.assertThat(storage.stored()).as("checkpoint stored once the cancel completed").isEqualTo("-");
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once the cancel completed").isFalse();
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over the delete a first cancel of the id started, with nothing stored, and a second cancel
     * ends it. The wrapped model throws while that cancel ends the read of where the feed was, so the second cancel
     * throws that. Its delete still starts, and the first cancel completes once that delete has ended, with nothing
     * stored. The subscribe gave back what it took over, so no decision on the deletes of the id is left awaited.
     */
    @Test
    void a_cancel_completes_when_a_later_cancel_throws_while_it_ends_the_reads_of_the_subscribe_that_took_its_delete_over() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        FeedThatFailsWhenItsReadIsCancelled feed = new FeedThatFailsWhenItsReadIsCancelled();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        IllegalStateException cancelFailed = new IllegalStateException(READ_CANCEL_FAILED);
        try {
            Mono<Void> firstCancel = cancelWithNothingStored(model, storage, release);
            feed.cancelFails = cancelFailed;
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            boolean decisionAwaitedWhileItIsRegistered = model.awaitsADeleteDecision(SUBSCRIPTION_ID);

            // When
            Throwable secondCancelEnded = catchThrowable(() -> model.cancelSubscription(SUBSCRIPTION_ID));
            release.countDown();
            Throwable firstCancelEnded = catchThrowable(() -> firstCancel.block(TIMEOUT));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(decisionAwaitedWhileItIsRegistered).as("a delete decision awaited while the subscribe that took the delete over is registered").isTrue();
                softly.assertThat(secondCancelEnded).as("how the second cancel ended").isSameAs(cancelFailed);
                softly.assertThat(firstCancelEnded).as("how the first cancel ended").isNull();
                softly.assertThat(storage.stored()).as("checkpoint stored once the first cancel completed").isEqualTo("-");
                softly.assertThat(model.awaitsADeleteDecision(SUBSCRIPTION_ID)).as("a delete decision awaited once the first cancel completed").isFalse();
            });
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over the delete a cancel of the id started, and the delete removes the checkpoint and writes it
     * back for that subscribe. The subscribe is refused while it still reads its start position, and a delete goes
     * ahead in place of it. The cancel does not complete while the subscribe still reads, and once it has completed
     * that delete has removed the checkpoint, so a subscribe made right after starts from where the feed is. That holds
     * on the path that drives the feed, and on the one that hands the subscription to a wrapped model.
     */
    @ParameterizedTest
    @ValueSource(strings = {"drives-the-feed", "handed-over"})
    void a_cancel_completes_only_once_the_delete_that_goes_ahead_in_place_of_a_subscribe_refused_after_its_delete_ended_has_removed_the_checkpoint(String path) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = path.equals("handed-over") ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        ExecutorService readingCaller = Executors.newSingleThreadExecutor();
        ScheduledExecutorService releaser = Executors.newSingleThreadScheduledExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        CountDownLatch releaseReplacement = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            long stored = feed.present.get();
            storage.nextReadHeldOnItsThread = releaseRead;
            // The held read can run on the thread that calls subscribe, so the call is not waited for
            CompletableFuture<Subscription> takingOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), readingCaller);
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe that takes the delete over held").isTrue();
            storage.heldSave = releaseWriteBack;
            storage.heldSaveFails = false;
            release.countDown();
            assertThat(storage.saveEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("write back of the checkpoint held").isTrue();
            releaseWriteBack.countDown();
            assertThat(untilStored(storage, stored)).as("checkpoint written back for the subscribe that took the delete over").isEqualTo(String.valueOf(stored));
            CompletableFuture<Void> cancelledFuture = cancelled.toFuture();
            Throwable notCompletedWhileItReads = catchThrowable(() -> cancelledFuture.get(1, TimeUnit.SECONDS));
            storage.deleteGate = releaseReplacement;
            storage.readsFail = true;
            releaseRead.countDown();
            Throwable notStarted = catchThrowable(() -> takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;
            // Time for a cancel that does not wait for the delete in place of the refused subscribe to have completed
            releaser.schedule(releaseReplacement::countDown, 500, TimeUnit.MILLISECONDS);

            // When
            cancelled.block(TIMEOUT);
            String storedOnceTheCancelCompleted = storage.stored();
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notCompletedWhileItReads).as("how waiting a second for the cancel to complete ended, while the subscribe that took its delete over still read its start position")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(notStarted).as("why the subscribe that took the delete over did not start").hasStackTraceContaining(READ_FAILED);
                softly.assertThat(storedOnceTheCancelCompleted).as("checkpoint stored once the cancel completed").isEqualTo("-");
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            releaseWriteBack.countDown();
            releaseReplacement.countDown();
            releaser.shutdownNow();
            readingCaller.shutdownNow();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe takes over the delete a cancel of the id started, and is held reading its start position, so it
     * neither starts nor writes. The tries and the write back of that delete finish. A second cancel of the id then
     * ends the subscribe and gives the delete back, while the delete of that second cancel is held. That delete goes
     * ahead in place of the first one, so the first cancel does not complete until it has removed the checkpoint, on
     * the path that drives the feed and on the one that hands the subscription to a wrapped model.
     */
    @ParameterizedTest
    @ValueSource(strings = {"drives-the-feed", "handed-over"})
    void a_cancel_completes_only_once_the_delete_of_a_later_cancel_that_ended_the_subscribe_which_took_its_delete_over_has_removed_the_checkpoint(String path) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = path.equals("handed-over") ? new NamedFeed() : new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService readingCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch releaseWriteBack = new CountDownLatch(1);
        CountDownLatch releaseLaterDelete = new CountDownLatch(1);
        try {
            Mono<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release);
            long stored = feed.present.get();
            storage.readGate = releaseRead;
            CompletableFuture<Subscription> takingOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), readingCaller);
            assertThat(storage.readEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe that takes the delete over held").isTrue();
            storage.heldSave = releaseWriteBack;
            storage.heldSaveFails = false;
            release.countDown();
            assertThat(storage.saveEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("write back of the checkpoint held").isTrue();
            releaseWriteBack.countDown();
            assertThat(untilStored(storage, stored)).as("checkpoint written back for the subscribe that took the delete over").isEqualTo(String.valueOf(stored));
            CompletableFuture<Void> cancelledFuture = cancelled.toFuture();
            storage.deleteGate = releaseLaterDelete;

            // When
            CompletableFuture<Void> cancelledLaterFuture = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            releaseRead.countDown();
            Throwable notStarted = catchThrowable(() -> takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            Throwable notCompletedWhileTheLaterDeleteIsHeld = catchThrowable(() -> cancelledFuture.get(1, TimeUnit.SECONDS));
            releaseLaterDelete.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelledFuture.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            String storedOnceTheCancelCompleted = storage.stored();
            Throwable laterCancelEnded = catchThrowable(() -> cancelledLaterFuture.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notStarted).as("how the subscribe that took the delete over ended").isInstanceOf(CancellationException.class);
                softly.assertThat(notCompletedWhileTheLaterDeleteIsHeld).as("how waiting a second for the first cancel to complete ended, while the delete of the later cancel was held")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(cancelEnded).as("how the first cancel ended once the delete of the later cancel was released").isNull();
                softly.assertThat(storedOnceTheCancelCompleted).as("checkpoint stored once the first cancel completed").isEqualTo("-");
                softly.assertThat(laterCancelEnded).as("how the later cancel ended").isNull();
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            releaseWriteBack.countDown();
            releaseLaterDelete.countDown();
            readingCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model takes over a delete whose try is held, and is handed where the wrapped model
     * is. Another node stores an earlier position right before the subscribe records its own, and the storage settles the
     * race by position in favour of that one. The subscription is then subscribed again in the wrapped model from the
     * earlier position, so it delivers the event between the two, and every event after it once.
     */
    @Test
    void a_subscribe_handed_to_a_wrapped_model_whose_first_position_loses_to_an_earlier_one_starts_again_from_that_one() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            long storedElsewhere = feed.write();
            long handedOver = feed.write();
            storage.storedElsewhereBeforeIfAbsent = new StringBasedCheckpoint(String.valueOf(storedElsewhere));
            storage.resolvesRaceByPosition = true;

            // When
            Subscription subscription = subscribeOn(caller, model, delivered);
            List<Long> writtenWhileHeld = List.of(feed.write(), feed.write());
            untilHandedOver(feed);
            release.countDown();
            long writtenAfter = feed.write();

            // Then
            Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(TIMEOUT).block());
            untilDelivered(delivered, writtenAfter);
            String stored = untilStored(storage, writtenAfter);
            assertThat(writtenWhileHeld).containsExactly(handedOver + 1, handedOver + 2);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(thrown).as("how waiting for the start of the subscription ended").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
                softly.assertThat(stored).as("checkpoint stored").isEqualTo(String.valueOf(writtenAfter));
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * The first run of a subscription that is started again from an earlier position reports quiet positions that come
     * after events its action skipped, so none of them may be saved.
     */
    @Test
    void a_quiet_position_reported_before_the_subscription_is_started_again_from_an_earlier_position_is_not_saved() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage, new ReactorDurableSubscriptionModelConfig(1).saveQuietPositionEvery(Duration.ofNanos(1)));
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            long storedElsewhere = feed.write();
            feed.write();
            storage.storedElsewhereBeforeIfAbsent = new StringBasedCheckpoint(String.valueOf(storedElsewhere));
            storage.resolvesRaceByPosition = true;
            Subscription subscription = subscribeOn(caller, model, delivered);
            await().atMost(TIMEOUT).until(() -> feed.quietPositionSaverFor(SUBSCRIPTION_ID) != null);
            feed.write();
            feed.write();
            Function<Checkpoint, Mono<Void>> saveQuietPosition = feed.quietPositionSaverFor(SUBSCRIPTION_ID);
            assertThat(saveQuietPosition).as("save offered to the first run of the subscription").isNotNull();

            // When
            CompletableFuture<String> storedOnceTheSaveEnded = saveQuietPosition.apply(new StringBasedCheckpoint(QUIET_POSITION)).then(Mono.fromSupplier(storage::stored)).toFuture();
            release.countDown();
            long writtenAfter = feed.write();

            // Then
            String storedWhenTheSaveEnded = storedOnceTheSaveEnded.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Throwable thrown = catchThrowable(() -> subscription.waitUntilStarted(TIMEOUT).block());
            untilDelivered(delivered, writtenAfter);
            String stored = untilStored(storage, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(storedWhenTheSaveEnded).as("checkpoint stored once the save of the quiet position ended").isNotEqualTo(QUIET_POSITION);
                softly.assertThat(thrown).as("how waiting for the start of the subscription ended").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
                softly.assertThat(stored).as("checkpoint stored").isEqualTo(String.valueOf(writtenAfter));
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model whose first position loses to an earlier one is paused while it is started
     * again from that one. It stays paused, delivers nothing until it is resumed, and then delivers every event after
     * the earlier position once.
     * <ul>
     *     <li>before-the-start-again: paused right after the subscribe, while the delete it took over is still held</li>
     *     <li>before-the-cancel: paused while the wrapped model cancels the first subscription, before it is gone there</li>
     *     <li>between-the-cancel-and-the-subscribe: paused once the wrapped model no longer has the subscription, before
     *     it has it again</li>
     *     <li>after-the-subscribe: paused once the wrapped model has the subscription again, before its subscribe
     *     returned</li>
     * </ul>
     */
    @ParameterizedTest
    @ValueSource(strings = {"before-the-start-again", "before-the-cancel", "between-the-cancel-and-the-subscribe", "after-the-subscribe"})
    void a_pause_while_a_subscription_handed_to_a_wrapped_model_is_started_again_keeps_it_paused_until_it_is_resumed(String pausedWhen) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            long storedElsewhere = loseTheFirstPosition(model, storage, feed, release);
            @Nullable CountDownLatch startingAgain = switch (pausedWhen) {
                case "before-the-cancel" -> feed.holdCancel(2, true);
                case "between-the-cancel-and-the-subscribe" -> feed.holdCancel(2, false);
                case "after-the-subscribe" -> feed.holdSubscribe(3);
                default -> null;
            };

            // When
            subscribeOn(caller, model, delivered);
            final Throwable pauseFailed;
            if (startingAgain == null) {
                pauseFailed = catchThrowable(() -> model.pauseSubscription(SUBSCRIPTION_ID));
                untilHandedOver(feed);
                release.countDown();
            } else {
                untilHandedOver(feed);
                release.countDown();
                assertThat(startingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start again held").isTrue();
                pauseFailed = catchThrowable(() -> model.pauseSubscription(SUBSCRIPTION_ID));
                feed.letGo();
            }
            await().atMost(TIMEOUT).until(() -> feed.subscribes.get() >= 3);
            long writtenWhilePaused = feed.write();
            List<Long> deliveredWhilePaused = deliveredWithin(delivered, writtenWhilePaused);
            boolean pausedAnswer = model.isPaused(SUBSCRIPTION_ID);
            boolean runningAnswer = model.isRunning(SUBSCRIPTION_ID);
            Throwable resumeFailed = catchThrowable(() -> model.resumeSubscription(SUBSCRIPTION_ID));
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pauseFailed).as("how the pause ended").isNull();
                softly.assertThat(deliveredWhilePaused).as("events delivered while paused").isEmpty();
                softly.assertThat(pausedAnswer).as("isPaused while paused").isTrue();
                softly.assertThat(runningAnswer).as("isRunning while paused").isFalse();
                softly.assertThat(resumeFailed).as("how the resume ended").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
            });
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A model that hands subscriptions to a wrapped model is stopped once the wrapped model no longer has a subscription
     * it starts again from an earlier first position, and before it has it again. The subscription answers that it is
     * paused, delivers nothing while the model is stopped, and delivers every event after the earlier position once the
     * model starts again.
     */
    @Test
    void a_stop_while_a_subscription_handed_to_a_wrapped_model_is_started_again_keeps_it_paused_until_the_model_starts() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            long storedElsewhere = loseTheFirstPosition(model, storage, feed, release);
            CountDownLatch startingAgain = feed.holdCancel(2, false);

            // When
            subscribeOn(caller, model, delivered);
            untilHandedOver(feed);
            release.countDown();
            assertThat(startingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start again held").isTrue();
            model.stop();
            boolean pausedWhileStartedAgain = model.isPaused(SUBSCRIPTION_ID);
            boolean runningWhileStartedAgain = model.isRunning(SUBSCRIPTION_ID);
            feed.letGo();
            await().atMost(TIMEOUT).until(() -> feed.subscribes.get() >= 3);
            long writtenWhileStopped = feed.write();
            List<Long> deliveredWhileStopped = deliveredWithin(delivered, writtenWhileStopped);
            boolean pausedOnceStartedAgain = model.isPaused(SUBSCRIPTION_ID);
            model.start(true);
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pausedWhileStartedAgain).as("isPaused while the wrapped model does not have the subscription").isTrue();
                softly.assertThat(runningWhileStartedAgain).as("isRunning while the wrapped model does not have the subscription").isFalse();
                softly.assertThat(deliveredWhileStopped).as("events delivered while stopped").isEmpty();
                softly.assertThat(pausedOnceStartedAgain).as("isPaused once the wrapped model has the subscription again").isTrue();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
            });
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscription handed to a wrapped model is paused once the wrapped model no longer has it, while it is started
     * again from an earlier first position, and then cancelled before the wrapped model has it again. The cancel
     * completes, the subscription delivers nothing, and a later subscribe of the id from the model default starts from
     * where the feed is.
     */
    @Test
    void a_cancel_after_a_pause_while_a_subscription_handed_to_a_wrapped_model_is_started_again_ends_it() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            loseTheFirstPosition(model, storage, feed, release);
            CountDownLatch startingAgain = feed.holdCancel(2, false);

            // When
            subscribeOn(caller, model, delivered);
            untilHandedOver(feed);
            release.countDown();
            assertThat(startingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start again held").isTrue();
            Throwable pauseFailed = catchThrowable(() -> model.pauseSubscription(SUBSCRIPTION_ID));
            Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
            feed.letGo();
            Throwable cancelFailed = catchThrowable(() -> cancelled.block(TIMEOUT));
            long writtenAfterCancel = feed.write();
            List<Long> deliveredAfterCancel = deliveredWithin(delivered, writtenAfterCancel);
            boolean pausedAnswer = model.isPaused(SUBSCRIPTION_ID);
            boolean runningAnswer = model.isRunning(SUBSCRIPTION_ID);
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pauseFailed).as("how the pause ended").isNull();
                softly.assertThat(cancelFailed).as("how the cancel ended").isNull();
                softly.assertThat(deliveredAfterCancel).as("events delivered to the cancelled subscription").isEmpty();
                softly.assertThat(pausedAnswer).as("isPaused once cancelled").isFalse();
                softly.assertThat(runningAnswer).as("isRunning once cancelled").isFalse();
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe of the id comes once the wrapped model no longer has a subscription handed to it that it starts again
     * from an earlier first position, and before it has it again. It is refused as a duplicate, as the wrapped model
     * refuses it while it has the subscription, and the subscription started again delivers every event after the
     * earlier position.
     */
    @Test
    void a_subscribe_of_the_id_while_a_subscription_handed_to_a_wrapped_model_is_started_again_is_refused_as_a_duplicate() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        ExecutorService otherCaller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            long storedElsewhere = loseTheFirstPosition(model, storage, feed, release);
            CountDownLatch startingAgain = feed.holdCancel(2, false);
            subscribeOn(caller, model, delivered);
            untilHandedOver(feed);
            release.countDown();
            assertThat(startingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start again held").isTrue();

            // When
            Throwable refused = catchThrowable(() -> subscribeOn(otherCaller, model, new CopyOnWriteArrayList<>()));
            feed.letGo();
            await().atMost(TIMEOUT).until(() -> feed.subscribes.get() >= 3);
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(refused).as("how the second subscribe ended").hasCauseInstanceOf(DuplicateSubscriptionIdException.class);
                softly.assertThat(delivered).as("events delivered to the subscription started again").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
            });
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            otherCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe of the id whose start position would wait for the checkpoint a cancel deleted to be written back is
     * refused as a duplicate at the call while the model still records a subscription of the id that it handed to a
     * wrapped model. That includes a subscription whose start the wrapped model failed and of which it kept nothing, as
     * ReactorMongoSubscriptionModel does after an error it can't recover from. The start position is never asked.
     */
    @Test
    void a_subscribe_that_would_wait_is_refused_while_the_model_records_a_subscription_of_the_id_whose_start_failed_in_the_wrapped_model() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
            feed.startFails = true;
            Subscription handedOver = model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>()));
            Throwable startFailed = catchThrowable(() -> handedOver.waitUntilStarted(TIMEOUT).block());
            feed.startFails = false;
            AtomicInteger startPositionAsked = new AtomicInteger();

            // When
            Throwable refused = catchThrowable(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.dynamic(() -> {
                startPositionAsked.incrementAndGet();
                return StartAt.now();
            }), action(new CopyOnWriteArrayList<>())));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(startFailed).as("how waiting for the start of the subscription handed over ended").hasMessage(START_FAILED);
                softly.assertThat(feed.isRunning(SUBSCRIPTION_ID)).as("whether the wrapped model has a subscription of the id").isFalse();
                softly.assertThat(refused).as("how the subscribe that would wait ended").isInstanceOf(DuplicateSubscriptionIdException.class);
                softly.assertThat(startPositionAsked).as("times the start position was asked").hasValue(0);
            });
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscription handed to a wrapped model is paused right as the model, having started it again there from an
     * earlier first position, has found no state kept meanwhile left to put in place. It delivers nothing until it is
     * resumed, and then delivers every event after the earlier position, the one under way at the pause again.
     */
    @Test
    void a_pause_as_a_subscription_handed_to_a_wrapped_model_has_been_started_again_pauses_it_there() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            long storedElsewhere = loseTheFirstPosition(model, storage, feed, release);
            Called pause = callOnceNothingIsLeftToPutInPlace(model, () -> model.pauseSubscription(SUBSCRIPTION_ID));
            subscribeOn(caller, model, delivered);

            // When
            untilHandedOver(feed);
            release.countDown();
            Throwable pauseFailed = pause.ended();
            long writtenWhilePaused = feed.write();
            List<Long> deliveredWhilePaused = deliveredWithin(delivered, writtenWhilePaused);
            boolean pausedAnswer = model.isPaused(SUBSCRIPTION_ID);
            Throwable resumeFailed = catchThrowable(() -> model.resumeSubscription(SUBSCRIPTION_ID));
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pauseFailed).as("how the pause ended").isNull();
                softly.assertThat(deliveredWhilePaused).as("events delivered while paused").doesNotContain(writtenWhilePaused);
                softly.assertThat(pausedAnswer).as("isPaused while paused").isTrue();
                softly.assertThat(resumeFailed).as("how the resume ended").isNull();
                softly.assertThat(delivered.stream().distinct().toList()).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscription handed to a wrapped model is paused before it is started again there from an earlier first
     * position, and resumed right as the model has put that pause in place there and found nothing else left to put
     * in place. It delivers every event after the earlier position once, and what the resume returned starts.
     */
    @Test
    void a_resume_as_a_paused_subscription_handed_to_a_wrapped_model_has_been_started_again_resumes_it_there() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            long storedElsewhere = loseTheFirstPosition(model, storage, feed, release);
            AtomicReference<@Nullable Subscription> resumed = new AtomicReference<>();
            Called resume = callOnceNothingIsLeftToPutInPlace(model, () -> resumed.set(model.resumeSubscription(SUBSCRIPTION_ID)));
            subscribeOn(caller, model, delivered);
            model.pauseSubscription(SUBSCRIPTION_ID);

            // When
            untilHandedOver(feed);
            release.countDown();
            Throwable resumeFailed = resume.ended();
            long writtenAfter = feed.write();

            // Then
            untilDelivered(delivered, writtenAfter);
            @Nullable Subscription resumedSubscription = resumed.get();
            Throwable startFailed = catchThrowable(() -> requireNonNull(resumedSubscription).waitUntilStarted(TIMEOUT).block());
            boolean pausedAnswer = model.isPaused(SUBSCRIPTION_ID);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(resumeFailed).as("how the resume ended").isNull();
                softly.assertThat(startFailed).as("how waiting for what the resume returned ended").isNull();
                softly.assertThat(pausedAnswer).as("isPaused once resumed").isFalse();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(storedElsewhere, writtenAfter));
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id and a subscribe of it right after come while the wrapped model takes the subscribe that starts
     * a subscription handed to it again from an earlier first position. The later subscription stays in the wrapped
     * model and delivers what is written after it, and the one started again ends.
     */
    @Test
    void a_cancel_and_a_subscribe_of_the_id_while_a_subscription_handed_to_a_wrapped_model_is_subscribed_there_again_leave_the_later_one_there() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        ExecutorService otherCaller = Executors.newSingleThreadExecutor();
        List<Long> later = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        try {
            loseTheFirstPosition(model, storage, feed, release);
            CountDownLatch subscribingAgain = feed.holdSubscribe(3);
            Subscription first = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            untilHandedOver(feed);
            release.countDown();
            assertThat(subscribingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe that starts it again held").isTrue();

            // When
            Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
            Subscription laterSubscription = subscribeOn(otherCaller, model, later);
            feed.letGo();
            Throwable firstEnded = catchThrowable(() -> first.waitUntilStarted(TIMEOUT).block());
            // Completes once the start again has ended, including a cancel it sends the wrapped model
            Throwable cancelFailed = catchThrowable(() -> cancelled.block(TIMEOUT));
            laterSubscription.waitUntilStarted(TIMEOUT).block();
            long writtenAfter = feed.write();

            // Then
            untilDelivered(later, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(firstEnded).as("how waiting for the start of the first subscription ended").isInstanceOf(CancellationException.class);
                softly.assertThat(cancelFailed).as("how the cancel ended").isNull();
                softly.assertThat(later).as("events delivered to the later subscription").contains(writtenAfter);
                softly.assertThat(feed.isRunning(SUBSCRIPTION_ID)).as("the later subscription running in the wrapped model").isTrue();
            });
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            otherCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id comes while the wrapped model takes the subscribe that hands a subscription to it, and that
     * subscribe then throws a checked exception, as Kotlin code can. The subscribe throws what the wrapped model threw,
     * and the cancel completes.
     */
    @Test
    void a_cancel_while_a_wrapped_model_takes_the_hand_over_completes_once_that_subscribe_throws_a_checked_exception() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        Throwable threw = ThrownAtTheCall.of("checked exception", "subscribe failed in the wrapped model");
        try {
            CountDownLatch handingOver = feed.throwFromSubscribe(1, threw);
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(
                    () -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())), caller);
            assertThat(handingOver.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe that hands it over held").isTrue();

            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            boolean cancelEndedBeforeTheThrow = cancelled.isDone();
            feed.letGo();
            Throwable subscribeThrew = catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            Throwable cancelFailed = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            assertThat(cancelEndedBeforeTheThrow).as("cancel ended while the subscribe was held").isFalse();
            assertThat(subscribeThrew).as("what the subscribe threw").hasCauseReference(threw);
            assertThat(cancelFailed).as("how the cancel ended").isNull();
        } finally {
            feed.letGo();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id comes while the wrapped model takes the subscribe that starts a subscription handed to it again
     * from an earlier first position, and that subscribe then throws a checked exception, as Kotlin code can. The cancel
     * completes, and a later subscribe of the id delivers what is written after it.
     */
    @Test
    void a_cancel_while_a_wrapped_model_takes_the_subscribe_that_starts_a_subscription_again_completes_once_that_subscribe_throws_a_checked_exception() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(false);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        Throwable threw = ThrownAtTheCall.of("checked exception", "subscribe again failed in the wrapped model");
        try {
            loseTheFirstPosition(model, storage, feed, release);
            CountDownLatch subscribingAgain = feed.throwFromSubscribe(3, threw);
            subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            untilHandedOver(feed);
            release.countDown();
            assertThat(subscribingAgain.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscribe that starts it again held").isTrue();

            // When
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            boolean cancelEndedBeforeTheThrow = cancelled.isDone();
            feed.letGo();
            Throwable cancelFailed = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            Later later = subscribeAgain(model, feed, caller);

            // Then
            assertThat(cancelEndedBeforeTheThrow).as("cancel ended while the subscribe was held").isFalse();
            assertThat(cancelFailed).as("how the cancel ended").isNull();
            assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                    .containsExactly(later.writtenAfter());
        } finally {
            release.countDown();
            feed.letGo();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * Against a wrapped model that lets a subscribe replace the subscription of the id it has, a subscribe of the id is
     * refused while the first position of an earlier one is being recorded. Once that fails, a subscribe of the id
     * starts in the wrapped model and delivers what is written after it.
     */
    @Test
    void a_subscribe_handed_to_a_wrapped_model_whose_first_position_fails_refuses_a_later_one_of_the_id_until_it_has_ended() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        PausableFeed feed = new PausableFeed(true);
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        ExecutorService otherCaller = Executors.newSingleThreadExecutor();
        List<Long> later = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseFirstPosition = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            storage.ifAbsentGate = releaseFirstPosition;
            storage.ifAbsentFails = true;
            Subscription first = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            release.countDown();
            assertThat(storage.ifAbsentEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first position held").isTrue();
            Throwable refusedWhileHeld = catchThrowable(() -> subscribeOn(otherCaller, model, later));

            // When
            releaseFirstPosition.countDown();
            Throwable firstEnded = catchThrowable(() -> first.waitUntilStarted(TIMEOUT).block());
            // Time for the end of the first subscription to cancel the id in the wrapped model, if it does
            Thread.sleep(300);
            subscribeOn(otherCaller, model, later).waitUntilStarted(TIMEOUT).block();
            long writtenAfter = feed.write();

            // Then
            untilDelivered(later, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(refusedWhileHeld).as("how the subscribe made while the first position was held ended").hasCauseInstanceOf(DuplicateSubscriptionIdException.class);
                softly.assertThat(firstEnded).as("how waiting for the start of the first subscription ended").hasStackTraceContaining(SAVE_FAILED);
                softly.assertThat(later).as("events delivered to the later subscription").contains(writtenAfter);
                softly.assertThat(feed.isRunning(SUBSCRIPTION_ID)).as("the later subscription running in the wrapped model").isTrue();
            });
        } finally {
            release.countDown();
            releaseFirstPosition.countDown();
            feed.letGo();
            caller.shutdownNow();
            otherCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model takes over a delete whose try is held. Another node stores a position right
     * before the subscribe records its own, and the storage cannot order the two, so recording it is refused and the
     * subscription never starts. The refused write wrote nothing, so the delete goes ahead and removes the position the
     * other node stored, and a later subscribe from the model default starts from where the feed is.
     */
    @Test
    void a_subscribe_handed_to_a_wrapped_model_whose_first_position_is_refused_lets_the_delete_remove_the_checkpoint() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            // Past every event this test writes
            storage.storedElsewhereBeforeIfAbsent = new StringBasedCheckpoint("1000");

            // When
            Subscription refused = subscribeOn(caller, model, new CopyOnWriteArrayList<>());
            release.countDown();
            Throwable notStarted = catchThrowable(() -> refused.waitUntilStarted(TIMEOUT).block());
            String stored = untilNothingStored(storage);
            Later later = subscribeAgain(model, feed, caller);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(notStarted).as("why the subscribe that took the delete over did not start").hasStackTraceContaining("StartPositionAlreadyPinnedException");
                softly.assertThat(stored).as("checkpoint stored once the subscribe was refused").isEqualTo("-");
                softly.assertThat(later.delivered()).as("events a later subscribe delivered, of %s written before it", later.writtenBefore())
                        .containsExactly(later.writtenAfter());
            });
        } finally {
            release.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe handed to a wrapped model takes over a delete that writes the checkpoint back at once, and returns
     * while the write of its start position is held. It is handed the checkpoint it read and delivers what is written
     * after it.
     */
    @Test
    void a_subscribe_handed_to_a_wrapped_model_that_takes_over_a_delete_written_back_at_once_returns_while_its_start_position_is_written() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(true);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseWrites = new CountDownLatch(1);
        try {
            Held heldCall = cancelWhileHeld(model, storage, feed, "stored", release);
            assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
            storage.notOlderThanGate = releaseWrites;

            // When
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), caller);
            Throwable returnedWhileHeld = catchThrowable(() -> subscribed.get(2, TimeUnit.SECONDS));
            long writtenWhileHeld = feed.write();
            storage.notOlderThanGate = null;
            releaseWrites.countDown();
            release.countDown();
            long writtenAfter = feed.write();

            // Then
            Throwable thrown = catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            untilDelivered(delivered, writtenAfter);
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(returnedWhileHeld).as("the subscribe returning while the write of its start position is held").isNull();
                softly.assertThat(thrown).as("how waiting for the start of the subscription ended").isNull();
                softly.assertThat(delivered).as("events delivered to the subscription").containsExactlyElementsOf(positionsAfter(heldCall.startsAfter(), writtenAfter));
            });
            assertThat(writtenWhileHeld).isEqualTo(heldCall.startsAfter() + 1);
        } finally {
            release.countDown();
            releaseWrites.countDown();
            caller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscription from the model default is registered on a stopped model while storage holds 2, and the feed is at
     * 4. The start asks the storage to settle which of the two is the first position, and the storage holds that
     * answer while the caller cancels the subscription and something outside this model removes what is stored. A
     * subscribe of the id then takes the delete of the cancel over. The storage answers that it cannot compare the two
     * and wrote nothing, so 4 was never stored, and the subscribe that finds nothing stored starts from where the feed
     * was at its call, as a new subscription.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_subscribe_that_takes_over_a_delete_waiting_for_a_settled_first_position_does_not_start_from_the_position_it_never_wrote(boolean conditionalDeletes) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(conditionalDeletes);
        Feed feed = new Feed();
        feed.write();
        feed.write();
        storage.storage.save(SUBSCRIPTION_ID, new StringBasedCheckpoint("2"), CheckpointWriteCondition.any()).block(TIMEOUT);
        feed.write();
        feed.write();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch releaseResolver = new CountDownLatch(1);
        storage.resolverGate = releaseResolver;
        List<Long> delivered = new CopyOnWriteArrayList<>();

        try {
            model.stop();
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            model.start(true);
            assertThat(storage.resolverEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the start asks the storage to settle the first position").isTrue();
            feed.write();
            model.cancelSubscription(SUBSCRIPTION_ID);
            storage.storage.delete(SUBSCRIPTION_ID).block(TIMEOUT);

            // When
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered));
            long writtenAfterTheSubscribe = feed.write();
            releaseResolver.countDown();
            long writtenOnceSettled = feed.write();

            // Then
            await().atMost(TIMEOUT).until(() -> delivered.contains(writtenOnceSettled));
            assertThat(delivered).as("events delivered to the subscription").containsExactly(writtenAfterTheSubscribe, writtenOnceSettled);
        } finally {
            releaseResolver.countDown();
            model.shutdown();
        }
    }

    /**
     * A subscribe on a running model takes over the delete a cancel of the id started, and is held reading storage at
     * the call. A stop() comes before the subscribe registers the subscription, so it is registered paused, and a start
     * of the model then runs it. Once that subscription runs and delivers, the cancel has completed, as it has when no
     * stop() comes in between.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void a_cancel_completes_once_a_subscribe_that_took_its_delete_over_and_that_a_racing_stop_registered_paused_runs(boolean stopRaces) throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService readingCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        List<Long> delivered = new CopyOnWriteArrayList<>();
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            storage.nextReadHeldOnItsThread = releaseRead;
            // The held read runs on the thread that calls subscribe, so the call is not waited for
            CompletableFuture<Subscription> takingOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), readingCaller);
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe that takes the delete over held").isTrue();

            // When
            if (stopRaces) {
                model.stop();
            }
            releaseRead.countDown();
            takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            boolean pausedAfterTheCall = model.isPaused(SUBSCRIPTION_ID);
            release.countDown();
            if (stopRaces) {
                model.start(true);
            }
            await().atMost(TIMEOUT).until(() -> model.isRunning(SUBSCRIPTION_ID));
            long writtenOnceRunning = feed.write();
            await().atMost(TIMEOUT).until(() -> delivered.contains(writtenOnceRunning));
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pausedAfterTheCall).as("whether the subscribe registered the subscription paused").isEqualTo(stopRaces);
                softly.assertThat(cancelEnded).as("how the cancel ended once the subscription that took its delete over runs").isNull();
            });
        } finally {
            release.countDown();
            releaseRead.countDown();
            readingCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe on a running model takes over the delete a cancel of the id started, and a stop() before it registers
     * the subscription makes it register paused, so the cancel waits for it. The cancel logs a warning every 10 seconds
     * that names the id while it waits, and stops logging once a start of the model has run the subscription and the
     * cancel has completed.
     */
    @Test
    void a_cancel_that_waits_for_a_paused_subscribe_which_took_its_delete_over_is_logged_at_warn_every_10_seconds_until_the_subscribe_runs() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService readingCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        LoggedByTheModel logged = new LoggedByTheModel();
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            storage.nextReadHeldOnItsThread = releaseRead;
            // The held read runs on the thread that calls subscribe, so the call is not waited for
            CompletableFuture<Subscription> takingOver = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())), readingCaller);
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the subscribe that takes the delete over held").isTrue();
            model.stop();
            releaseRead.countDown();
            takingOver.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            boolean pausedAfterTheCall = model.isPaused(SUBSCRIPTION_ID);
            release.countDown();

            // When
            try {
                await().atMost(Duration.ofSeconds(15)).until(() -> !waitingForATakeOver(logged).isEmpty());
            } catch (ConditionTimeoutException noWarningCame) {
                // What was logged instead is asserted next
            }
            List<String> warnedWhileItWaited = waitingForATakeOver(logged);
            boolean completedWhileItWaited = cancelled.isDone();
            model.start(true);
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            int warnedWhenItCompleted = waitingForATakeOver(logged).size();
            Thread.sleep(11_000);

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(pausedAfterTheCall).as("whether the subscribe registered the subscription paused").isTrue();
                softly.assertThat(warnedWhileItWaited.stream().findFirst().orElse("no warning was logged")).as("first warning while the cancel waited for the paused subscribe")
                        .startsWith("The cancel of subscription " + SUBSCRIPTION_ID + " is still waiting, after 10 seconds, for a subscribe, a resume or a start of the id that took its delete over");
                softly.assertThat(completedWhileItWaited).as("whether the cancel completed while it was warned about").isFalse();
                softly.assertThat(cancelEnded).as("how the cancel ended once the subscription that took its delete over was started").isNull();
                softly.assertThat(waitingForATakeOver(logged)).as("warnings in the 11 seconds after the cancel completed").hasSize(warnedWhenItCompleted);
            });
        } finally {
            logged.close();
            release.countDown();
            releaseRead.countDown();
            readingCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * Two subscribes of the id hand a subscription to a wrapped model, take over the delete a cancel of the id started,
     * and are each held in the function of their start position. A second cancel of the id overtakes both, and its
     * delete is held. The first subscribe is refused while that delete runs, and the second once it has ended, so a new
     * delete goes ahead in place of the first cancel's. The first cancel does not complete when the second cancel has,
     * nor when the first subscribe has been refused, but only once the new delete has removed the checkpoint.
     */
    @Test
    void a_cancel_completes_only_once_the_delete_that_goes_ahead_when_the_last_of_two_subscribes_that_took_its_delete_over_is_refused_after_a_later_cancel_ended_has_ended() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService firstCaller = Executors.newSingleThreadExecutor();
        ExecutorService secondCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch firstAsked = new CountDownLatch(1);
        CountDownLatch secondAsked = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        CountDownLatch releaseLaterDelete = new CountDownLatch(1);
        CountDownLatch releaseNewDelete = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            storage.deleteGate = releaseLaterDelete;
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the first cancel held before it is retired").isTrue();
            // Each takes the delete over, and a start position that does not wait for the write back is asked at the call
            CompletableFuture<Subscription> first = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, startPositionHeldUntil(firstAsked, releaseFirst), action(new CopyOnWriteArrayList<>())), firstCaller);
            assertThat(firstAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the first subscribe asked").isTrue();
            CompletableFuture<Subscription> second = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, startPositionHeldUntil(secondAsked, releaseSecond), action(new CopyOnWriteArrayList<>())), secondCaller);
            assertThat(secondAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the second subscribe asked").isTrue();
            CompletableFuture<Void> cancelledLater = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            retire.countDown();
            await().atMost(TIMEOUT).until(() -> storage.deletesHeld.get() == 2);
            storage.deleteGate = releaseNewDelete;

            // When
            releaseFirst.countDown();
            Subscription firstRefused = first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Throwable notCompletedWhileTheLaterDeleteIsHeld = catchThrowable(() -> cancelled.get(1, TimeUnit.SECONDS));
            releaseLaterDelete.countDown();
            Throwable laterCancelEnded = catchThrowable(() -> cancelledLater.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            Throwable notCompletedWhileTheSecondSubscribeIsHeld = catchThrowable(() -> cancelled.get(1, TimeUnit.SECONDS));
            releaseSecond.countDown();
            Subscription secondRefused = second.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            await().atMost(TIMEOUT).until(() -> storage.deletesHeld.get() == 3);
            Throwable notCompletedWhileTheNewDeleteIsHeld = catchThrowable(() -> cancelled.get(1, TimeUnit.SECONDS));
            releaseNewDelete.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            String storedOnceTheCancelCompleted = storage.stored();

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(catchThrowable(() -> firstRefused.waitUntilStarted(TIMEOUT).block())).as("how the first subscribe ended").isInstanceOf(CancellationException.class);
                softly.assertThat(catchThrowable(() -> secondRefused.waitUntilStarted(TIMEOUT).block())).as("how the second subscribe ended").isInstanceOf(CancellationException.class);
                softly.assertThat(notCompletedWhileTheLaterDeleteIsHeld).as("how waiting a second for the first cancel to complete ended, while the delete of the later cancel was held")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(laterCancelEnded).as("how the later cancel ended").isNull();
                softly.assertThat(notCompletedWhileTheSecondSubscribeIsHeld).as("how waiting a second for the first cancel to complete ended, once the later cancel had completed and the second subscribe was still held")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(notCompletedWhileTheNewDeleteIsHeld).as("how waiting a second for the first cancel to complete ended, while the delete that went ahead was held")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(cancelEnded).as("how the first cancel ended once the delete that went ahead was released").isNull();
                softly.assertThat(storedOnceTheCancelCompleted).as("checkpoint stored once the first cancel completed").isEqualTo("-");
            });
        } finally {
            release.countDown();
            retire.countDown();
            releaseFirst.countDown();
            releaseSecond.countDown();
            releaseLaterDelete.countDown();
            releaseNewDelete.countDown();
            firstCaller.shutdownNow();
            secondCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * Two subscribes of the id hand a subscription to a wrapped model, take over the delete a cancel of the id started,
     * and are each held in the function of their start position. A second cancel of the id overtakes both, and the first
     * subscribe is refused, naming the delete of the second cancel as the one that goes ahead in place of the first
     * cancel's, before the delete of the first cancel is retired. The wait of the first cancel then begins with that
     * delete named while the second subscribe has not decided, so the first cancel completes only once the second
     * subscribe has been released.
     */
    @Test
    void a_cancel_whose_wait_begins_with_a_delete_already_named_to_go_ahead_in_its_place_still_waits_for_a_subscribe_that_took_its_delete_over_and_has_not_decided() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        NamedFeed feed = new NamedFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService firstCaller = Executors.newSingleThreadExecutor();
        ExecutorService secondCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch firstAsked = new CountDownLatch(1);
        CountDownLatch secondAsked = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        CountDownLatch releaseLaterDelete = new CountDownLatch(1);
        AtomicInteger heldAt = new AtomicInteger();
        model.runBeforeADeleteIsRetired(() -> {
            if (heldAt.getAndIncrement() == 0) {
                beforeRetired.countDown();
                awaitLatch(retire);
            }
        });
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            storage.deleteGate = releaseLaterDelete;
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the first cancel held before it is retired").isTrue();
            CompletableFuture<Subscription> first = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, startPositionHeldUntil(firstAsked, releaseFirst), action(new CopyOnWriteArrayList<>())), firstCaller);
            assertThat(firstAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the first subscribe asked").isTrue();
            CompletableFuture<Subscription> second = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, startPositionHeldUntil(secondAsked, releaseSecond), action(new CopyOnWriteArrayList<>())), secondCaller);
            assertThat(secondAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the second subscribe asked").isTrue();
            CompletableFuture<Void> cancelledLater = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();

            // When
            releaseFirst.countDown();
            Subscription firstRefused = first.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Throwable firstEnded = catchThrowable(() -> firstRefused.waitUntilStarted(TIMEOUT).block());
            retire.countDown();
            releaseLaterDelete.countDown();
            Throwable laterCancelEnded = catchThrowable(() -> cancelledLater.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            Throwable notCompletedWhileTheSecondSubscribeIsHeld = catchThrowable(() -> cancelled.get(1, TimeUnit.SECONDS));
            releaseSecond.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(firstEnded).as("how the first subscribe ended").isInstanceOf(CancellationException.class);
                softly.assertThat(laterCancelEnded).as("how the later cancel ended").isNull();
                softly.assertThat(notCompletedWhileTheSecondSubscribeIsHeld).as("how waiting a second for the first cancel to complete ended, while the second subscribe that took its delete over was held")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(cancelEnded).as("how the first cancel ended once the second subscribe was released").isNull();
            });
        } finally {
            release.countDown();
            retire.countDown();
            releaseFirst.countDown();
            releaseSecond.countDown();
            releaseLaterDelete.countDown();
            firstCaller.shutdownNow();
            secondCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * Two events are written, a subscription of the id is running, and a cancel of it is held at its delete. A subscribe
     * of the id takes the delete over, and its first position write is held. A pause and a resume hand the takeover on
     * to the next generation, which is held in reading storage, and the held write then reaches the store, which keeps
     * the takeover for good, so the cancel completes. The resumed generation then fails to read storage before it
     * starts. Giving back a takeover that was kept for good changes nothing, so no delete goes ahead in place of the
     * cancel's after the cancel completed, and the checkpoint the paused generation wrote stays stored.
     */
    @Test
    void a_takeover_that_a_paused_generation_kept_by_a_position_write_is_not_given_back_when_the_resumed_generation_fails_before_it_starts_so_no_delete_runs_after_the_cancel_completed() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService resumingCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch releasePin = new CountDownLatch(1);
        CountDownLatch releaseRead = new CountDownLatch(1);
        CountDownLatch releaseNewDelete = new CountDownLatch(1);
        try {
            feed.write();
            feed.write();
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
            storage.deleteGate = release;
            CompletableFuture<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID).toFuture();
            assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
            storage.ifAbsentGate = releasePin;
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            release.countDown();
            assertThat(storage.ifAbsentEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("first position write of the subscribe that took the delete over held").isTrue();
            model.pauseSubscription(SUBSCRIPTION_ID);
            storage.nextReadHeldOnItsThread = releaseRead;
            CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> model.resumeSubscription(SUBSCRIPTION_ID), resumingCaller);
            assertThat(storage.readHeldOnItsThread.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("read of the resume held").isTrue();
            boolean cancelCompletedWhileTheWriteIsHeld = cancelled.isDone();

            // When
            releasePin.countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
            String storedWhenTheCancelCompleted = storage.stored();
            storage.deleteGate = releaseNewDelete;
            storage.readsFail = true;
            releaseRead.countDown();
            Throwable resumedEnded = catchThrowable(() -> resumed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            storage.readsFail = false;
            boolean aDeleteRanAfterTheCancelCompleted;
            try {
                await().atMost(Duration.ofSeconds(3)).until(() -> storage.deletesHeld.get() == 2);
                aDeleteRanAfterTheCancelCompleted = true;
            } catch (ConditionTimeoutException noDeleteRan) {
                aDeleteRanAfterTheCancelCompleted = false;
            }
            releaseNewDelete.countDown();
            // A delete that went ahead has removed the checkpoint within this moment
            Thread.sleep(500);
            String storedInTheEnd = storage.stored();

            // Then
            boolean deleteRan = aDeleteRanAfterTheCancelCompleted;
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(cancelCompletedWhileTheWriteIsHeld).as("whether the cancel completed while the position write that keeps the takeover was held").isFalse();
                softly.assertThat(cancelEnded).as("how the cancel ended once the position write of the paused generation kept the takeover").isNull();
                softly.assertThat(storedWhenTheCancelCompleted).as("checkpoint stored when the cancel completed").isEqualTo("2");
                softly.assertThat(resumedEnded).as("how the resumed generation ended, having failed to read storage before it started").isNotNull();
                softly.assertThat(deleteRan).as("whether a delete in place of the cancel's delete ran after the cancel's Mono completed").isFalse();
                softly.assertThat(storedInTheEnd).as("checkpoint stored once the resumed generation had ended").isEqualTo("2");
            });
        } finally {
            release.countDown();
            releasePin.countDown();
            releaseRead.countDown();
            releaseNewDelete.countDown();
            resumingCaller.shutdownNow();
            model.shutdown();
        }
    }

    /**
     * A subscribe of the id takes over the delete a cancel of the id started, and its subscription to the feed is held
     * before it signals. A pause retires that generation and a resume hands the takeover on to the next one, whose
     * subscription to the feed is held too. The paused generation then subscribes to the feed late. It was retired, so
     * that does not decide the takeover the resume handed on, and the cancel keeps waiting. It completes once the
     * resumed generation subscribes.
     */
    @Test
    void a_late_feed_subscription_of_a_paused_generation_does_not_decide_the_takeovers_the_resume_handed_to_the_next_generation_so_the_cancel_completes_only_once_that_one_subscribes() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        HoldingFeed feed = new HoldingFeed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        CountDownLatch release = new CountDownLatch(1);
        Hold first = new Hold(new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1));
        Hold second = new Hold(new CountDownLatch(1), new CountDownLatch(1), new CountDownLatch(1));
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            feed.holdNext = first;
            model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>()));
            release.countDown();
            assertThat(first.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscription of the first generation to the feed held").isTrue();
            Thread.sleep(1000);
            boolean cancelCompletedBeforeThePause = cancelled.isDone();
            model.pauseSubscription(SUBSCRIPTION_ID);
            feed.holdNext = second;
            model.resumeSubscription(SUBSCRIPTION_ID);
            assertThat(second.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("subscription of the resumed generation to the feed held").isTrue();
            boolean cancelCompletedBeforeTheLateSubscription = cancelled.isDone();

            // When
            first.release().countDown();
            boolean pausedGenerationSubscribed = first.subscribed().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            Thread.sleep(1000);
            boolean cancelCompletedOnceThePausedGenerationSubscribedLate = cancelled.isDone();
            second.release().countDown();
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(cancelCompletedBeforeThePause).as("whether the cancel completed while the first generation had not subscribed to the feed").isFalse();
                softly.assertThat(cancelCompletedBeforeTheLateSubscription).as("whether the cancel completed once the resume handed the takeovers on").isFalse();
                softly.assertThat(pausedGenerationSubscribed).as("whether the paused generation subscribed to the feed late").isTrue();
                softly.assertThat(cancelCompletedOnceThePausedGenerationSubscribedLate).as("whether the cancel completed once the paused generation subscribed to the feed late, while the resumed one had not subscribed").isFalse();
                softly.assertThat(cancelEnded).as("how the cancel ended once the resumed generation subscribed").isNull();
            });
        } finally {
            release.countDown();
            first.release().countDown();
            second.release().countDown();
            model.shutdown();
        }
    }

    /**
     * A cancel of the id is held before its delete is retired, and a subscribe of the id takes the delete over. Its
     * start position is a function that is asked on a thread of the model's own and held, and then throws. A pause
     * retires the generation while the function is held, which ends the wait of the subscribe, the delete is retired,
     * and a resume hands the takeover on to the next generation, which asks the function again and holds it. The first
     * function then throws. That generation was replaced, so it gives nothing back, and the cancel keeps waiting for
     * the resumed generation, which holds the takeover. The cancel completes once the resumed generation subscribes.
     */
    @Test
    void a_start_position_that_throws_after_a_pause_and_a_resume_handed_the_takeovers_on_gives_none_back_so_the_cancel_waits_for_the_resumed_generation() throws Exception {
        // Given
        GatedStorage storage = new GatedStorage(false);
        Feed feed = new Feed();
        ReactorDurableSubscriptionModel model = new ReactorDurableSubscriptionModel(feed, storage);
        ExecutorService subscribingCaller = Executors.newSingleThreadExecutor();
        ExecutorService resumingCaller = Executors.newSingleThreadExecutor();
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch beforeRetired = new CountDownLatch(1);
        CountDownLatch retire = new CountDownLatch(1);
        CountDownLatch firstAsked = new CountDownLatch(1);
        CountDownLatch secondAsked = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch releaseSecond = new CountDownLatch(1);
        AtomicInteger asked = new AtomicInteger();
        StartAt throwsFirstAndThenAnswersNow = StartAt.dynamic(() -> {
            if (asked.getAndIncrement() == 0) {
                firstAsked.countDown();
                awaitLatch(releaseFirst);
                throw new IllegalStateException(START_POSITION_FAILED);
            }
            secondAsked.countDown();
            awaitLatch(releaseSecond);
            return StartAt.now();
        });
        model.runBeforeADeleteIsRetired(() -> {
            beforeRetired.countDown();
            awaitLatch(retire);
        });
        try {
            CompletableFuture<Void> cancelled = cancelWithCheckpointStored(model, storage, feed, release).toFuture();
            release.countDown();
            assertThat(beforeRetired.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete of the cancel held before it is retired").isTrue();
            // Takes the delete over at the call and again once reserved, and a start position that does not wait for
            // the write back is asked once the call returned
            CompletableFuture<Subscription> subscribed = CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, throwsFirstAndThenAnswersNow, action(new CopyOnWriteArrayList<>())), subscribingCaller);
            assertThat(firstAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the subscribe asked").isTrue();
            model.pauseSubscription(SUBSCRIPTION_ID);
            retire.countDown();
            await().atMost(TIMEOUT).until(() -> !holdsADeleteOfTheId(model));

            // When
            CompletableFuture<Subscription> resumed = CompletableFuture.supplyAsync(() -> model.resumeSubscription(SUBSCRIPTION_ID), resumingCaller);
            assertThat(secondAsked.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("start position of the resume asked").isTrue();
            releaseFirst.countDown();
            Throwable subscribeEnded = catchThrowable(() -> subscribed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted().block(TIMEOUT));
            Throwable notCompletedWhileTheResumedGenerationIsHeld = catchThrowable(() -> cancelled.get(1, TimeUnit.SECONDS));
            releaseSecond.countDown();
            Throwable resumeEnded = catchThrowable(() -> resumed.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS).waitUntilStarted(TIMEOUT).block());
            Throwable cancelEnded = catchThrowable(() -> cancelled.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));

            // Then
            SoftAssertions.assertSoftly(softly -> {
                softly.assertThat(subscribeEnded).as("how waiting for the start of the subscribe whose start position threw ended")
                        .isInstanceOf(CancellationException.class).hasMessageContaining("was paused before it started");
                softly.assertThat(notCompletedWhileTheResumedGenerationIsHeld).as("how waiting a second for the cancel to complete ended, while the resumed generation that held the takeovers had not subscribed")
                        .isInstanceOf(TimeoutException.class);
                softly.assertThat(resumeEnded).as("how the resumed generation ended").isNull();
                softly.assertThat(cancelEnded).as("how the cancel ended once the resumed generation subscribed").isNull();
            });
        } finally {
            release.countDown();
            retire.countDown();
            releaseFirst.countDown();
            releaseSecond.countDown();
            subscribingCaller.shutdownNow();
            resumingCaller.shutdownNow();
            model.shutdown();
        }
    }

    // The latches of a held subscription to the feed, counted down when it is entered and when it has subscribed, and
    // waited for until release opens
    private record Hold(CountDownLatch release, CountDownLatch entered, CountDownLatch subscribed) {
    }

    // A feed whose next subscribe signals onSubscribe only once its hold opens, on a thread of its own
    private static final class HoldingFeed extends Feed {
        private volatile @Nullable Hold holdNext;

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            @Nullable Hold hold = holdNext;
            if (hold == null) {
                return super.subscribe(filter, startAt);
            }
            holdNext = null;
            Flux<CloudEvent> real = super.subscribe(filter, startAt);
            return Flux.from(subscriber -> new Thread(() -> {
                hold.entered().countDown();
                awaitLatch(hold.release());
                real.subscribe(subscriber);
                hold.subscribed().countDown();
            }).start());
        }
    }

    // A start position whose function says it was asked and then waits until release opens, and answers StartAt.now()
    private static StartAt startPositionHeldUntil(CountDownLatch asked, CountDownLatch release) {
        return StartAt.dynamic(() -> {
            asked.countDown();
            awaitLatch(release);
            return StartAt.now();
        });
    }

    // Whether the model still holds a delete of the id that a cancel started, read under the lock the model retires a
    // delete under, so a delete answered as gone has been retired
    private static boolean holdsADeleteOfTheId(ReactorDurableSubscriptionModel model) {
        synchronized (field(model, "positionLock")) {
            return ((Map<?, ?>) field(model, "positionDeletes")).containsKey(SUBSCRIPTION_ID);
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

    // A give-back of a takeover that reached the hook and waits there until open opens
    private record ParkedGiveBack(CountDownLatch reached, CountDownLatch open) {
        private ParkedGiveBack() {
            this(new CountDownLatch(1), new CountDownLatch(1));
        }
    }

    // Parks the first give-back that reaches the hook once a ParkedGiveBack is set in what it answers, and none after
    // that one until another is set. Which give-back that is, is for the test to know by when it sets it.
    private static AtomicReference<@Nullable ParkedGiveBack> parkGiveBacks(ReactorDurableSubscriptionModel model) {
        AtomicReference<@Nullable ParkedGiveBack> next = new AtomicReference<>();
        model.runBeforeATakeOverIsGivenBack(() -> {
            @Nullable ParkedGiveBack parked = next.getAndSet(null);
            if (parked != null) {
                parked.reached().countDown();
                awaitLatch(parked.open());
            }
        });
        return next;
    }

    // How many takeovers of the id are neither given back nor kept, or 0 when it awaits no decision. A subscribe that
    // drives the feed counts two, the one it makes at the call and the one of its generation, and one handed to a
    // wrapped model counts one. Read under the lock the model decides under.
    private static int undecided(ReactorDurableSubscriptionModel model) {
        synchronized (field(model, "positionLock")) {
            @Nullable Object decision = ((Map<?, ?>) field(model, "deleteDecisions")).get(SUBSCRIPTION_ID);
            if (decision == null) {
                return 0;
            }
            try {
                Field undecided = decision.getClass().getDeclaredField("undecided");
                undecided.setAccessible(true);
                return undecided.getInt(decision);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    // The warnings that a cancel still waits for a subscribe, a resume or a start of the id that took its delete over
    private static List<String> waitingForATakeOver(LoggedByTheModel logged) {
        return logged.at(Level.WARN).stream()
                .filter(message -> message.startsWith("The cancel of subscription " + SUBSCRIPTION_ID + " is still waiting"))
                .toList();
    }

    // What a subscribe of the id from the model default delivered, of an event written before it and one written after
    private record Later(List<Long> delivered, long writtenBefore, long writtenAfter) {
    }

    private static Later subscribeAgain(ReactorDurableSubscriptionModel model, Feed feed, ExecutorService caller) throws Exception {
        long writtenBefore = feed.write();
        List<Long> delivered = new CopyOnWriteArrayList<>();
        subscribeOn(caller, model, delivered).waitUntilStarted(TIMEOUT).block();
        long writtenAfter = feed.write();
        untilDelivered(delivered, writtenAfter);
        return new Later(delivered, writtenBefore, writtenAfter);
    }

    private static Subscription subscribeOn(ExecutorService caller, ReactorDurableSubscriptionModel model, List<Long> delivered) throws Exception {
        return CompletableFuture.supplyAsync(() -> model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(delivered)), caller)
                .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    // Subscribes the id from the model default, waits until the checkpoint of three events is stored, then cancels it
    // while the try of the delete is held until release opens. Answers the cancel.
    private static Mono<Void> cancelWithCheckpointStored(ReactorDurableSubscriptionModel model, GatedStorage storage, Feed feed, CountDownLatch release) throws InterruptedException {
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
        long written = 0;
        for (int i = 0; i < 3; i++) {
            written = feed.write();
        }
        String lastWritten = String.valueOf(written);
        await().atMost(TIMEOUT).until(() -> lastWritten.equals(storage.stored()));
        storage.deleteGate = release;
        Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
        return cancelled;
    }

    // Cancels a subscription of the id while the try of the delete is held until release opens, writes two events, and
    // sets the storage so that another node stores the first of them right before a subscribe from the model default
    // records the second as its first position, and the race goes to the earlier one. Answers the position of the first.
    private static long loseTheFirstPosition(ReactorDurableSubscriptionModel model, GatedStorage storage, Feed feed, CountDownLatch release) throws InterruptedException {
        Held heldCall = cancelWhileHeld(model, storage, feed, "nothing-stored", release);
        assertThat(heldCall.entered().await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("storage call held").isTrue();
        long storedElsewhere = feed.write();
        feed.write();
        storage.storedElsewhereBeforeIfAbsent = new StringBasedCheckpoint(String.valueOf(storedElsewhere));
        storage.resolvesRaceByPosition = true;
        return storedElsewhere;
    }

    // Waits a second for the event to arrive, and answers what was delivered by then either way
    private static List<Long> deliveredWithin(List<Long> delivered, long position) {
        try {
            await().atMost(Duration.ofSeconds(1)).until(() -> delivered.contains(position));
        } catch (ConditionTimeoutException notDelivered) {
            // What was delivered instead is asserted next
        }
        return List.copyOf(delivered);
    }

    // The storage call a cancel left held, and the position a subscribe from the model default starts after then, or -1
    // for where the feed is at that subscribe
    private record Held(CountDownLatch entered, long startsAfter) {
    }

    // Starts a subscription of the id, then cancels it while the storage call named by held is held until release opens
    private static Held cancelWhileHeld(ReactorDurableSubscriptionModel model, GatedStorage storage, Feed feed, String held, CountDownLatch release) throws InterruptedException {
        switch (held) {
            case "nothing-stored" -> {
                model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
                storage.deleteGate = release;
                model.cancelSubscription(SUBSCRIPTION_ID);
                return new Held(storage.deleteEntered, -1);
            }
            case "deleted-before" -> {
                model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
                long written = feed.write();
                await().atMost(TIMEOUT).until(() -> String.valueOf(written).equals(storage.stored()));
                model.cancelSubscription(SUBSCRIPTION_ID).block(TIMEOUT);
                storage.deleteGate = release;
                model.cancelSubscription(SUBSCRIPTION_ID);
                // A conditional try that reads nothing makes no delete, so nothing is held then
                return new Held(storage.conditionalDeletes ? new CountDownLatch(0) : storage.deleteEntered, -1);
            }
            case "stored" -> {
                model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
                long written = feed.write();
                await().atMost(TIMEOUT).until(() -> String.valueOf(written).equals(storage.stored()));
                storage.deleteGate = release;
                model.cancelSubscription(SUBSCRIPTION_ID);
                return new Held(storage.deleteEntered, written);
            }
            default -> {
                model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
                storage.heldSave = release;
                storage.heldSaveFails = held.equals("write-in-flight-fails");
                long inFlight = feed.write();
                assertThat(storage.saveEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("position write held").isTrue();
                model.cancelSubscription(SUBSCRIPTION_ID);
                feed.write();
                return new Held(storage.saveEntered, inFlight);
            }
        }
    }

    // A call the model makes on the thread that puts the state kept for a subscription started again in place in the
    // wrapped model, once that thread has found nothing left to put there
    private record Called(CountDownLatch made, AtomicReference<@Nullable Throwable> failure) {
        // Answers how the call ended, once it has
        private @Nullable Throwable ended() throws InterruptedException {
            assertThat(made.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("call made once nothing was left to put in place").isTrue();
            return failure.get();
        }
    }

    // The subscribe returns before it reads storage, so a test lets the delete go only once it is handed over
    private static void untilHandedOver(SubscriptionModel feed) {
        await().atMost(TIMEOUT).until(() -> feed.isRunning(SUBSCRIPTION_ID) || feed.isPaused(SUBSCRIPTION_ID));
    }

    private static Called callOnceNothingIsLeftToPutInPlace(ReactorDurableSubscriptionModel model, Runnable call) {
        Called called = new Called(new CountDownLatch(1), new AtomicReference<>());
        model.runOnceNothingIsLeftToPutInPlace(() -> {
            if (called.made().getCount() > 0) {
                called.failure().set(catchThrowable(call::run));
                called.made().countDown();
            }
        });
        return called;
    }

    // Subscribes the id from StartAt.now(), then cancels it while the try of the delete is held until release opens, with
    // nothing stored. Answers the cancel.
    private static Mono<Void> cancelWithNothingStored(ReactorDurableSubscriptionModel model, GatedStorage storage, CountDownLatch release) throws InterruptedException {
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.now(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
        storage.deleteGate = release;
        Mono<Void> cancelled = model.cancelSubscription(SUBSCRIPTION_ID);
        assertThat(storage.deleteEntered.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("delete held").isTrue();
        return cancelled;
    }

    // Starts a subscription of the id from the model default and has it store the checkpoint of three events, and
    // answers the position of the last
    private static long storedBeforeTheCancel(ReactorDurableSubscriptionModel model, GatedStorage storage, Feed feed) {
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.subscriptionModelDefault(), action(new CopyOnWriteArrayList<>())).waitUntilStarted(TIMEOUT).block();
        feed.write();
        feed.write();
        long stored = feed.write();
        await().atMost(TIMEOUT).until(() -> String.valueOf(stored).equals(storage.stored()));
        return stored;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("latch released").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static List<Long> positionsAfter(long start, long last) {
        return LongStream.rangeClosed(start + 1, last).boxed().toList();
    }

    // Waits a while for the event to arrive and returns either way, since the assertion that follows says what arrived
    private static void untilDelivered(List<Long> delivered, long position) {
        try {
            await().atMost(Duration.ofSeconds(3)).until(() -> delivered.contains(position));
        } catch (ConditionTimeoutException notDelivered) {
            // What was delivered instead is asserted next
        }
    }

    // Waits a while for the checkpoint to be stored and answers what is stored either way, since the assertion that
    // follows says what it is
    private static String untilStored(GatedStorage storage, long position) {
        try {
            await().atMost(Duration.ofSeconds(3)).until(() -> String.valueOf(position).equals(storage.stored()));
        } catch (ConditionTimeoutException notStored) {
            // What is stored instead is asserted next
        }
        return storage.stored();
    }

    // Waits a while for nothing to be stored and answers what is stored either way
    private static String untilNothingStored(GatedStorage storage) {
        try {
            await().atMost(Duration.ofSeconds(3)).until(() -> "-".equals(storage.stored()));
        } catch (ConditionTimeoutException stillStored) {
            // What is stored instead is asserted next
        }
        return storage.stored();
    }

    private static Subscription onParallel(java.util.concurrent.Callable<Subscription> call) {
        return Mono.fromCallable(call).subscribeOn(Schedulers.parallel()).block(TIMEOUT);
    }

    private static Function<CloudEvent, Mono<Void>> action(List<Long> delivered) {
        return cloudEvent -> Mono.fromRunnable(() -> delivered.add(Long.parseLong(cloudEvent.getId())));
    }

    // Holds a delete, the next write back, the next position write, the next read or every conditional write at a
    // version, while the latch it was given is closed. It can also fail every read, store a checkpoint of another node
    // right before the next write on the condition that nothing is stored, settle a first-position race by position,
    // apply the next delete and then fail it, hold the next read on the thread that subscribes to it, and hold a
    // first-position race that then settles nothing.
    private static final class GatedStorage implements CheckpointStorage {
        private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        private final boolean conditionalDeletes;
        private final CountDownLatch deleteEntered = new CountDownLatch(1);
        // How many deletes were held, counting each that found deleteGate set
        private final AtomicInteger deletesHeld = new AtomicInteger();
        // Opens once a held delete has ended and what it signalled to has run
        private final CountDownLatch heldDeleteEnded = new CountDownLatch(1);
        private final CountDownLatch ifAbsentEntered = new CountDownLatch(1);
        private final CountDownLatch saveEntered = new CountDownLatch(1);
        private final CountDownLatch readEntered = new CountDownLatch(1);
        private volatile @Nullable CountDownLatch deleteGate;
        private volatile @Nullable CountDownLatch ifAbsentGate;
        private volatile boolean ifAbsentFails;
        private volatile @Nullable CountDownLatch heldSave;
        private volatile boolean heldSaveFails = true;
        private volatile @Nullable CountDownLatch readGate;
        private volatile boolean readsFail;
        // Fails only the read held by readGate, so the other reads of the storage still answer
        private volatile boolean heldReadFails;
        private volatile @Nullable RuntimeException evaluationFails;
        private volatile @Nullable CountDownLatch notOlderThanGate;
        private volatile @Nullable Checkpoint storedElsewhereBeforeIfAbsent;
        private volatile boolean resolvesRaceByPosition;
        // Set, a first-position race is held until it opens, and then answers that it cannot compare and wrote nothing
        private volatile @Nullable CountDownLatch resolverGate;
        private final CountDownLatch resolverEntered = new CountDownLatch(1);
        // Set, the next delete removes the checkpoint and then fails, as one whose answer is lost on the way back
        private volatile boolean nextDeleteAppliesThenFails;
        private final CountDownLatch appliedDeleteFailed = new CountDownLatch(1);
        // Set, the next read waits for it on the thread that subscribes to the read, which nothing else then runs on
        private volatile @Nullable CountDownLatch nextReadHeldOnItsThread;
        private final CountDownLatch readHeldOnItsThread = new CountDownLatch(1);

        private GatedStorage(boolean conditionalDeletes) {
            this.conditionalDeletes = conditionalDeletes;
        }

        private String stored() {
            Checkpoint checkpoint = storage.read(SUBSCRIPTION_ID).block();
            return checkpoint == null ? "-" : checkpoint.asString();
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return Mono.defer(() -> {
                @Nullable CountDownLatch onItsThread = nextReadHeldOnItsThread;
                if (onItsThread != null) {
                    nextReadHeldOnItsThread = null;
                    readHeldOnItsThread.countDown();
                    awaitOrFail(onItsThread);
                }
                if (readsFail) {
                    return Mono.error(new IllegalStateException(READ_FAILED));
                }
                @Nullable CountDownLatch gate = readGate;
                if (gate != null) {
                    readGate = null;
                    readEntered.countDown();
                    return held(gate).then(Mono.defer(() -> heldReadFails
                            ? Mono.error(new IllegalStateException(READ_FAILED))
                            : storage.read(subscriptionId)));
                }
                return storage.read(subscriptionId);
            });
        }

        @Override
        public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
            @Nullable CountDownLatch gate = resolverGate;
            if (gate != null) {
                resolverEntered.countDown();
                return held(gate).then(Mono.empty());
            }
            if (!resolvesRaceByPosition) {
                return Mono.empty();
            }
            return storage.read(subscriptionId)
                    .filter(stored -> Long.parseLong(stored.asString()) <= Long.parseLong(candidate.asString()))
                    .switchIfEmpty(Mono.defer(() -> storage.save(subscriptionId, candidate, CheckpointWriteCondition.any())));
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return Mono.defer(() -> {
                @Nullable Checkpoint elsewhere = storedElsewhereBeforeIfAbsent;
                if (elsewhere != null && condition instanceof CheckpointWriteCondition.IfAbsent) {
                    storedElsewhereBeforeIfAbsent = null;
                    return storage.save(subscriptionId, elsewhere, CheckpointWriteCondition.any())
                            .then(Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)));
                }
                @Nullable CountDownLatch versionGate = notOlderThanGate;
                if (versionGate != null && condition instanceof CheckpointWriteCondition.NotOlderThan) {
                    return held(versionGate).then(Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)));
                }
                @Nullable CountDownLatch saveGate = heldSave;
                if (saveGate != null) {
                    heldSave = null;
                    saveEntered.countDown();
                    return held(saveGate).then(heldSaveFails
                            ? Mono.error(new IllegalStateException(SAVE_FAILED))
                            : Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)));
                }
                @Nullable CountDownLatch gate = ifAbsentGate;
                if (gate != null && condition instanceof CheckpointWriteCondition.IfAbsent) {
                    ifAbsentGate = null;
                    ifAbsentEntered.countDown();
                    return held(gate).then(ifAbsentFails
                            ? Mono.error(new IllegalStateException(SAVE_FAILED))
                            : Mono.defer(() -> storage.save(subscriptionId, checkpoint, condition)));
                }
                return storage.save(subscriptionId, checkpoint, condition);
            });
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return storage.evaluatesWriteConditions();
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return storage.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return heldDelete(() -> storage.delete(subscriptionId));
        }

        @Override
        public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
            return conditionalDeletes ? heldDelete(() -> storage.delete(subscriptionId, condition)) : CheckpointStorage.super.delete(subscriptionId, condition);
        }

        @Override
        public boolean evaluatesDeleteConditions() {
            @Nullable RuntimeException failure = evaluationFails;
            if (failure != null) {
                throw failure;
            }
            return conditionalDeletes;
        }

        private Mono<Void> heldDelete(java.util.function.Supplier<Mono<Void>> delete) {
            return Mono.defer(() -> {
                if (nextDeleteAppliesThenFails) {
                    nextDeleteAppliesThenFails = false;
                    return delete.get()
                            .then(Mono.<Void>error(new IllegalStateException(DELETE_FAILED)))
                            .doOnError(__ -> appliedDeleteFailed.countDown());
                }
                @Nullable CountDownLatch gate = deleteGate;
                if (gate == null) {
                    return delete.get();
                }
                deleteEntered.countDown();
                deletesHeld.incrementAndGet();
                return held(gate).then(Mono.defer(delete)).doAfterTerminate(heldDeleteEnded::countDown);
            });
        }

        private static Mono<Boolean> held(CountDownLatch gate) {
            return Mono.fromCallable(() -> gate.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).subscribeOn(Schedulers.boundedElastic());
        }

        private static void awaitOrFail(CountDownLatch gate) {
            try {
                if (!gate.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new IllegalStateException("Held read was not released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    // Delivers every event written after where a subscription starts, and answers where it is at once
    private static class Feed implements CheckpointAwareSubscriptionModel {
        final AtomicLong present = new AtomicLong();
        private final Sinks.Many<CloudEvent> written = Sinks.many().replay().all();

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.defer(() -> {
                long start = startOf(startAt, present.get());
                return written.asFlux().filter(event -> Long.parseLong(event.getId()) > start);
            });
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.fromSupplier(() -> new StringBasedCheckpoint(String.valueOf(present.get())));
        }

        @Override
        // Where the feed is at the call, however late the Mono is subscribed to
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return Mono.just(new StringBasedCheckpoint(String.valueOf(present.get())));
        }

        synchronized long write() {
            long position = present.incrementAndGet();
            CloudEvent event = CloudEventBuilder.v1().withId(String.valueOf(position)).withSource(URI.create("urn:test")).withType("Something").build();
            written.tryEmitNext(new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint(String.valueOf(position))));
            return position;
        }

        private static long startOf(StartAt startAt, long present) {
            @Nullable StartAt resolved = startAt;
            while (resolved != null && resolved.isDynamic()) {
                resolved = resolved.get(new SubscriptionModelContext(ReactorDurableSubscriptionModelDeleteTakenOverTest.class));
            }
            if (resolved == null || resolved.isNow() || resolved.isDefault()) {
                return present;
            }
            return Long.parseLong(resolved.toString());
        }
    }

    // A feed for subscriptions it manages by name, each reading the events written after where it starts on a thread
    // of its own, so a write does not wait for an action. While startFails is set, a subscribe keeps nothing of the
    // id and fails its start with START_FAILED, as ReactorMongoSubscriptionModel does after an error it can't
    // recover from.
    private static final class NamedFeed extends Feed implements SubscriptionModel, QuietPositionReportingSubscriptions {
        private final Map<String, Disposable> subscriptions = new ConcurrentHashMap<>();
        private final List<QuietPositionListener> quietPositionListeners = new CopyOnWriteArrayList<>();
        private volatile boolean startFails;

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            if (startFails) {
                return new Subscription() {
                    @Override
                    public String id() {
                        return subscriptionId;
                    }

                    @Override
                    public Mono<Void> waitUntilStarted() {
                        return Mono.error(new IllegalStateException(START_FAILED));
                    }
                };
            }
            Disposable reading = subscribe(filter, startAt).publishOn(Schedulers.boundedElastic()).concatMap(action).subscribe();
            if (subscriptions.putIfAbsent(subscriptionId, reading) != null) {
                reading.dispose();
                throw new DuplicateSubscriptionIdException(subscriptionId);
            }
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

        @Override
        public void addQuietPositionListener(QuietPositionListener listener) {
            quietPositionListeners.add(listener);
        }

        @Override
        public void removeQuietPositionListener(QuietPositionListener listener) {
            quietPositionListeners.remove(listener);
        }

        // The function that saves a quiet position, as offered for the next read of the id, or null when none is
        private @Nullable Function<Checkpoint, Mono<Void>> quietPositionSaverFor(String subscriptionId) {
            return quietPositionListeners.getFirst().beforeReading(subscriptionId).block(TIMEOUT);
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            @Nullable Disposable reading = subscriptions.remove(subscriptionId);
            if (reading != null) {
                reading.dispose();
            }
            return Mono.empty();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public void stop() {
        }

        @Override
        public void shutdown() {
            subscriptions.values().forEach(Disposable::dispose);
            subscriptions.clear();
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return subscriptions.containsKey(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return false;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }
    }

    // A feed whose read of where it is never answers once cancelFails is set, and throws it when that read is cancelled, as
    // a wrapped model whose cancel fails does
    private static final class FeedThatFailsWhenItsReadIsCancelled extends Feed {
        private volatile @Nullable RuntimeException cancelFails;

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            @Nullable RuntimeException failure = cancelFails;
            if (failure == null) {
                return super.globalCheckpointAsOfNow();
            }
            return Mono.from(subscriber -> subscriber.onSubscribe(new org.reactivestreams.Subscription() {
                @Override
                public void request(long n) {
                }

                @Override
                public void cancel() {
                    throw failure;
                }
            }));
        }
    }

    // A feed for subscriptions it manages by name that it pauses, resumes, stops and starts. A subscription moves past an
    // event only once its action for it has ended, and a pause ends the action under way, so a resume delivers that
    // event again. A subscribe while stopped keeps the subscription paused. It refuses a duplicate subscribe, unless
    // it was made to let a subscribe replace the subscription of the id. holdSubscribe and holdCancel hold the call of
    // that number, counted from the first, until letGo.
    private static final class PausableFeed extends Feed implements SubscriptionModel {
        private final boolean replaces;
        private final Map<String, Reading> readings = new ConcurrentHashMap<>();
        private final AtomicInteger subscribes = new AtomicInteger();
        private final AtomicInteger cancels = new AtomicInteger();
        private final CountDownLatch held = new CountDownLatch(1);
        private final CountDownLatch letGo = new CountDownLatch(1);
        private volatile int heldSubscribe = -1;
        private volatile @Nullable Throwable thrownByTheHeldSubscribe;
        // Set, a pause throws it without declaring it
        private volatile @Nullable Throwable pauseFails;
        private volatile int heldCancel = -1;
        private volatile boolean cancelHeldBeforeItRemoves;
        private boolean stopped;

        private PausableFeed(boolean replaces) {
            this.replaces = replaces;
        }

        // Held once the subscription is in this model, before it reads anything
        private CountDownLatch holdSubscribe(int number) {
            heldSubscribe = number;
            return held;
        }

        // Held before the subscription is in this model, and throws thrown without declaring it once let go
        private CountDownLatch throwFromSubscribe(int number, Throwable thrown) {
            thrownByTheHeldSubscribe = thrown;
            return holdSubscribe(number);
        }

        private CountDownLatch holdCancel(int number, boolean beforeItRemoves) {
            cancelHeldBeforeItRemoves = beforeItRemoves;
            heldCancel = number;
            return held;
        }

        private void letGo() {
            letGo.countDown();
        }

        private void holdHere() {
            held.countDown();
            try {
                letGo.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Function<CloudEvent, Mono<Void>> action) {
            int number = subscribes.incrementAndGet();
            @Nullable Throwable thrown = thrownByTheHeldSubscribe;
            if (number == heldSubscribe && thrown != null) {
                holdHere();
                throw ThrownAtTheCall.undeclared(thrown);
            }
            Reading reading = new Reading(action, Feed.startOf(startAt, present.get()));
            synchronized (this) {
                if (!replaces && readings.containsKey(subscriptionId)) {
                    throw new DuplicateSubscriptionIdException(subscriptionId);
                }
                @Nullable Reading replaced = readings.put(subscriptionId, reading);
                if (replaced != null) {
                    replaced.stopReading();
                }
                reading.paused = stopped;
            }
            if (number == heldSubscribe) {
                holdHere();
            }
            synchronized (this) {
                if (readings.get(subscriptionId) == reading && !reading.paused) {
                    reading.read();
                }
            }
            return started(subscriptionId);
        }

        @Override
        public synchronized void pauseSubscription(String subscriptionId) {
            @Nullable Throwable failure = pauseFails;
            if (failure != null) {
                throw ThrownAtTheCall.undeclared(failure);
            }
            Reading reading = known(subscriptionId);
            if (reading.paused) {
                throw new IllegalStateException("Subscription " + subscriptionId + " is already paused");
            }
            reading.paused = true;
            reading.stopReading();
        }

        @Override
        public synchronized Subscription resumeSubscription(String subscriptionId) {
            Reading reading = known(subscriptionId);
            if (!reading.paused) {
                throw new IllegalStateException("Subscription " + subscriptionId + " is already running");
            }
            reading.paused = false;
            reading.read();
            return started(subscriptionId);
        }

        private Reading known(String subscriptionId) {
            @Nullable Reading reading = readings.get(subscriptionId);
            if (reading == null) {
                throw new IllegalStateException("No subscription " + subscriptionId);
            }
            return reading;
        }

        @Override
        public Mono<Void> cancelSubscription(String subscriptionId) {
            int number = cancels.incrementAndGet();
            if (number == heldCancel && cancelHeldBeforeItRemoves) {
                holdHere();
            }
            synchronized (this) {
                @Nullable Reading reading = readings.remove(subscriptionId);
                if (reading != null) {
                    reading.stopReading();
                }
            }
            if (number == heldCancel && !cancelHeldBeforeItRemoves) {
                holdHere();
            }
            return Mono.empty();
        }

        @Override
        public synchronized void start(boolean resumeSubscriptionsAutomatically) {
            stopped = false;
            if (resumeSubscriptionsAutomatically) {
                readings.values().stream().filter(reading -> reading.paused).forEach(reading -> {
                    reading.paused = false;
                    reading.read();
                });
            }
        }

        @Override
        public synchronized void stop() {
            stopped = true;
            readings.values().stream().filter(reading -> !reading.paused).forEach(reading -> {
                reading.paused = true;
                reading.stopReading();
            });
        }

        @Override
        public synchronized void shutdown() {
            readings.values().forEach(Reading::stopReading);
            readings.clear();
        }

        @Override
        public synchronized boolean isRunning() {
            return !stopped;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            @Nullable Reading reading = readings.get(subscriptionId);
            return reading != null && !reading.paused;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            @Nullable Reading reading = readings.get(subscriptionId);
            return reading != null && reading.paused;
        }

        private static Subscription started(String subscriptionId) {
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

        private final class Reading {
            private final Function<CloudEvent, Mono<Void>> action;
            private volatile long handled;
            private volatile boolean paused;
            private volatile @Nullable Disposable reading;

            private Reading(Function<CloudEvent, Mono<Void>> action, long startsAfter) {
                this.action = action;
                this.handled = startsAfter;
            }

            private void read() {
                reading = PausableFeed.this.subscribe(null, StartAt.checkpoint(new StringBasedCheckpoint(String.valueOf(handled))))
                        .publishOn(Schedulers.boundedElastic())
                        .concatMap(event -> action.apply(event).then(Mono.fromRunnable(() -> handled = Long.parseLong(event.getId()))))
                        .subscribe();
            }

            private void stopReading() {
                @Nullable Disposable current = reading;
                if (current != null) {
                    current.dispose();
                }
            }
        }
    }
}
