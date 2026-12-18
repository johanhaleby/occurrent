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

package org.occurrent.subscription.blocking.durable.catchup;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A shutdown that comes after the live delegate was answered that the catch-up takes a subscription over, because it lost
 * the history from the live start the last replay handed over, and before the takeover has stored where it replays again
 * from. The live delegate has let go of that live start by then, so the shutdown stores the replay origin in its place,
 * and a restart replays instead of being refused for a live start nobody has the history of.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupShutdownDuringAnAskedTakeoverTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Checkpoint LATER_TOKEN = new StringBasedCheckpoint("later-token");

    private final CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<DomainEvent> receivedAfterTheRestart = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<String> signals = new CopyOnWriteArrayList<>();
    private volatile RuntimeException failsEverySaveWith;
    private volatile CountDownLatch holdsTheSaveOfTheReplayOrigin;
    private final CountDownLatch saveOfTheReplayOriginHeld = new CountDownLatch(1);
    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private InMemoryEventStore eventStore;
    private List<DomainEvent> history;
    private InMemoryCheckpointStorage storage;
    private HistoryLosingLiveModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private StreamCatchupSubscriptionModel restarted;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        LocalDateTime time = LocalDateTime.now();
        history = List.of(nameDefined(time, "event1"), nameDefined(time, "event2"), nameDefined(time, "event3"));
        history.forEach(this::write);
        storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                saved.add(id + "=" + checkpoint.asString());
                CountDownLatch held = holdsTheSaveOfTheReplayOrigin;
                if (held != null && AbstractCatchupSubscriptionModel.isCatchupCheckpoint(checkpoint)) {
                    saveOfTheReplayOriginHeld.countDown();
                    holdUntil(held);
                }
                RuntimeException failure = failsEverySaveWith;
                if (failure != null) {
                    throw failure;
                }
                return super.save(id, checkpoint, condition);
            }
        };
        liveModel = new HistoryLosingLiveModel();
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config());
        catchup.listenForCatchup(ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                signals.add("catchupStarted");
            }

            @Override
            public void historyRead(Object episode) {
                signals.add("historyRead");
            }
        });
    }

    @AfterEach
    void shutdown() {
        failsEverySaveWith = null;
        holdsTheSaveOfTheReplayOrigin = null;
        catchup.shutdown();
        if (restarted != null) {
            restarted.shutdown();
        }
        inMemorySubscriptionModel.shutdown();
    }

    @Test
    void a_restart_after_a_shutdown_between_the_takeover_answer_and_its_save_is_not_refused_for_the_lost_live_start_and_replays_from_the_replay_origin() {
        // Given a subscription that went live, whose live start the live delegate lost, and whose takeover has been answered but not run
        Checkpoint lostLiveStart = handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        Checkpoint storedBefore = storage.read(ID);
        int savesBefore = saved.size();

        // When it is shut down before the takeover stored anything, and a new model over the same storage starts it
        Throwable thrownByTheShutdown = catchThrowable(() -> catchup.shutdown());
        Checkpoint storedAfter = storage.read(ID);
        List<String> savedByTheShutdown = List.copyOf(saved.subList(savesBefore, saved.size()));
        restarted = new StreamCatchupSubscriptionModel(liveModel.withoutHistoryBack(lostLiveStart), eventStore, config());
        Throwable thrownByTheRestart = catchThrowable(() -> assertThat(restarted.subscribe(ID, StartAt.subscriptionModelDefault(), actionOfTheRestart()).waitUntilStarted(WAIT)).isTrue());

        // Then the replay origin was stored in place of the lost live start, and the restart replays the history again
        assertAll(
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(storedBefore == null ? null : storedBefore.asString()).as("window: the position stored when the shutdown came, the lost live start").isEqualTo(lostLiveStart.asString()),
                () -> assertThat(savedByTheShutdown).as("positions the shutdown stored").containsExactly(ID + "=" + storedAfter.asString()),
                () -> assertThat(storedAfter).as("stored position, where the catch-up replays again from").matches(AbstractCatchupSubscriptionModel::isCatchupCheckpoint, "a catch-up position"),
                () -> assertThat(thrownByTheRestart).as("thrown by the restart, which a stored lost live start refuses").isNull(),
                () -> assertThat(receivedAfterTheRestart).as("events the restart replayed").containsExactlyElementsOf(history),
                () -> assertThat(signals).as("catch-up signals, so the shutdown ran no takeover replay").containsExactly("catchupStarted", "historyRead")
        );
    }

    @Test
    void a_shutdown_whose_save_of_the_replay_origin_fails_throws_naming_the_subscription_the_replay_origin_and_the_lost_live_start_and_shuts_the_live_delegate_down() {
        // Given a subscription whose live start was lost, whose takeover has been answered but not run, and a storage that fails to save
        Checkpoint lostLiveStart = handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        Checkpoint storedBefore = storage.read(ID);
        int savesBefore = saved.size();
        RuntimeException storageFailure = new IllegalStateException("the storage is down");
        failsEverySaveWith = storageFailure;

        // When it is shut down
        Throwable thrown = catchThrowable(() -> catchup.shutdown());

        // Then the shutdown throws, with what it failed to store, and the live delegate has been shut down
        List<String> attempted = List.copyOf(saved.subList(savesBefore, saved.size()));
        String replayOrigin = attempted.isEmpty() ? "no save was attempted" : attempted.get(0).substring((ID + "=").length());
        assertAll(
                () -> assertThat(attempted).as("window: the shutdown attempted one save of the replay origin, which is not the lost live start").hasSize(1)
                        .doesNotContain(ID + "=" + lostLiveStart.asString()),
                () -> assertThat(thrown).as("thrown by the shutdown").isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(ID).hasMessageContaining("\"" + replayOrigin + "\"").hasMessageContaining("\"" + lostLiveStart.asString() + "\""),
                () -> assertThat(thrown == null ? null : thrown.getCause()).as("cause of what the shutdown threw").isSameAs(storageFailure),
                () -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate").hasValue(1),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(storedBefore)
        );
    }

    @Test
    void a_shutdown_stores_nothing_when_a_cancel_withdrew_the_takeover_before_its_save_ran() {
        // Given a subscription whose takeover has been answered but not run, and a call holding its claim, so the save the shutdown starts waits for it
        handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        int savesBefore = saved.size();
        AbstractCatchupSubscriptionModel.Claim claim = catchup.claim(ID);
        CompletableFuture<Throwable> shutdown;
        Throwable thrownByTheCancel;
        boolean shutdownWaitedForTheSave;
        try {
            // When it is shut down, and cancelled by the call holding the claim before the shutdown's save gets it
            shutdown = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
            await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate, run after the shutdown kept what it saves").hasValue(1));
            shutdownWaitedForTheSave = !shutdown.isDone();
            thrownByTheCancel = catchThrowable(() -> catchup.cancelSubscription(ID));
        } finally {
            claim.close();
        }
        Throwable thrownByTheShutdown = shutdown.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();

        // Then the shutdown returned and stored nothing, so the checkpoint the cancel deleted stays deleted
        assertAll(
                () -> assertThat(shutdownWaitedForTheSave).as("window: the shutdown was still waiting for its save when the cancel ran").isTrue(),
                () -> assertThat(thrownByTheCancel).as("thrown by the cancel").isNull(),
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(saved.subList(savesBefore, saved.size())).as("positions stored after the takeover was answered").isEmpty(),
                () -> assertThat(storage.read(ID)).as("stored position").isNull(),
                () -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate").hasValue(1)
        );
    }

    @Test
    void a_shutdown_stores_nothing_when_a_resume_at_a_given_position_withdrew_the_takeover_before_its_save_ran() {
        // Given a subscription whose takeover has been answered but not run, and a call holding its claim, so the save the shutdown starts waits for it
        handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        Checkpoint storedBefore = storage.read(ID);
        int savesBefore = saved.size();
        AbstractCatchupSubscriptionModel.Claim claim = catchup.claim(ID);
        CompletableFuture<Throwable> shutdown;
        Throwable thrownByTheResume;
        boolean shutdownWaitedForTheSave;
        try {
            // When it is shut down, and resumed at a given position by the call holding the claim before the shutdown's save gets it
            shutdown = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
            await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate, run after the shutdown kept what it saves").hasValue(1));
            shutdownWaitedForTheSave = !shutdown.isDone();
            thrownByTheResume = catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(LATER_TOKEN)));
        } finally {
            claim.close();
        }
        Throwable thrownByTheShutdown = shutdown.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();

        // Then the shutdown returned and stored no replay origin over the position the resume left
        assertAll(
                () -> assertThat(shutdownWaitedForTheSave).as("window: the shutdown was still waiting for its save when the resume ran").isTrue(),
                () -> assertThat(thrownByTheResume).as("thrown by the resume").isNull(),
                () -> assertThat(liveModel.resumeCalls).as("window: resumes of the live delegate, the one at the given position").containsExactly(ID),
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(saved.subList(savesBefore, saved.size())).as("positions stored after the takeover was answered").isEmpty(),
                () -> assertThat(storage.read(ID)).as("stored position").isEqualTo(storedBefore),
                () -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate").hasValue(1)
        );
    }

    @Test
    void a_shutdown_that_begins_while_a_resume_asks_the_live_delegate_whether_the_takeover_is_due_stores_the_replay_origin_and_a_restart_is_not_refused() throws InterruptedException {
        // Given a subscription whose takeover has been answered but not run, and a resume held where it asks the live delegate whether the subscription is paused
        Checkpoint lostLiveStart = handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        int savesBefore = saved.size();
        CountDownLatch resumeAsksTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch liveDelegateAnswers = new CountDownLatch(1);
        liveModel.beforeTheNextIsPaused(() -> {
            resumeAsksTheLiveDelegate.countDown();
            holdUntil(liveDelegateAnswers);
        });
        CompletableFuture<Throwable> resume = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.resumeSubscription(ID)));
        CompletableFuture<Throwable> shutdown;
        boolean resumeAsked;
        try {
            resumeAsked = resumeAsksTheLiveDelegate.await(WAIT.toSeconds(), TimeUnit.SECONDS);

            // When the shutdown begins before the live delegate answers, and the resume goes on once it has
            shutdown = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
            await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.shutdownCalls).as("shutdowns of the live delegate, run after the shutdown kept what it saves").hasValue(1));
        } finally {
            liveDelegateAnswers.countDown();
        }
        resume.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        Throwable thrownByTheShutdown = shutdown.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        Checkpoint storedAfter = storage.read(ID);
        List<String> savedByTheShutdown = List.copyOf(saved.subList(savesBefore, saved.size()));
        restarted = new StreamCatchupSubscriptionModel(liveModel.withoutHistoryBack(lostLiveStart), eventStore, config());
        Throwable thrownByTheRestart = catchThrowable(() -> assertThat(restarted.subscribe(ID, StartAt.subscriptionModelDefault(), actionOfTheRestart()).waitUntilStarted(WAIT)).isTrue());

        // Then the replay origin was stored in place of the lost live start, and the restart replays the history again
        assertAll(
                () -> assertThat(resumeAsked).as("window: the resume asked the live delegate whether the subscription is paused").isTrue(),
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(storedAfter).as("stored position, where the catch-up replays again from").matches(AbstractCatchupSubscriptionModel::isCatchupCheckpoint, "a catch-up position"),
                () -> assertThat(savedByTheShutdown).as("positions stored after the takeover was answered").containsExactly(ID + "=" + storedAfter.asString()),
                () -> assertThat(thrownByTheRestart).as("thrown by the restart, which a stored lost live start refuses").isNull(),
                () -> assertThat(receivedAfterTheRestart).as("events the restart replayed").containsExactlyElementsOf(history),
                () -> assertThat(signals).as("catch-up signals, so no takeover replay ran").containsExactly("catchupStarted", "historyRead")
        );
    }

    @Test
    void a_resume_at_a_given_position_that_fails_after_the_shutdown_looked_for_the_takeover_gets_the_replay_origin_saved_and_the_shutdown_waits_for_it() throws InterruptedException {
        // Given a subscription whose takeover has been answered but not run, a resume at a given position held in the live delegate once it has removed the takeover,
        // a shutdown held in the live delegate once it found no takeover to save, and a save of the replay origin that waits until the test lets it return
        handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        int savesBefore = saved.size();
        RuntimeException liveDelegateFailure = new IllegalStateException("the live delegate can't resume");
        CountDownLatch resumeInTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch resumeFails = new CountDownLatch(1);
        CountDownLatch shutdownInTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch shutdownGoesOn = new CountDownLatch(1);
        CountDownLatch saveReturns = new CountDownLatch(1);
        liveModel.failingTheNextRepositioningResumeWith(liveDelegateFailure)
                .beforeTheNextResumeAt(() -> {
                    resumeInTheLiveDelegate.countDown();
                    holdUntil(resumeFails);
                })
                .duringTheNextShutdown(() -> {
                    shutdownInTheLiveDelegate.countDown();
                    holdUntil(shutdownGoesOn);
                });
        holdsTheSaveOfTheReplayOrigin = saveReturns;
        CompletableFuture<Throwable> resume = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.resumeSubscription(ID, StartAt.checkpoint(LATER_TOKEN))));
        CompletableFuture<Throwable> shutdown;
        boolean resumeWasInTheLiveDelegate;
        boolean shutdownWasInTheLiveDelegate;
        Throwable thrownByTheResume;
        boolean saveStarted;
        boolean shutdownWaitedForTheSave;
        try {
            resumeWasInTheLiveDelegate = resumeInTheLiveDelegate.await(WAIT.toSeconds(), TimeUnit.SECONDS);

            // When the shutdown looks for the takeover and finds none, and the resume then fails in the live delegate
            shutdown = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
            shutdownWasInTheLiveDelegate = shutdownInTheLiveDelegate.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            resumeFails.countDown();
            thrownByTheResume = resume.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
            saveStarted = saveOfTheReplayOriginHeld.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            shutdownGoesOn.countDown();
            shutdownWaitedForTheSave = stillRunningAfter(shutdown, Duration.ofMillis(500));
        } finally {
            resumeFails.countDown();
            shutdownGoesOn.countDown();
            saveReturns.countDown();
        }
        Throwable thrownByTheShutdown = shutdown.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        Checkpoint storedAfter = storage.read(ID);
        List<String> savedAfterTheTakeoverWasAnswered = List.copyOf(saved.subList(savesBefore, saved.size()));

        // Then the save of the replay origin started and the shutdown waited for it, and the position stored is the replay origin
        assertAll(
                () -> assertThat(resumeWasInTheLiveDelegate).as("window: the resume at a given position reached the live delegate").isTrue(),
                () -> assertThat(shutdownWasInTheLiveDelegate).as("window: the shutdown reached the live delegate").isTrue(),
                () -> assertThat(thrownByTheResume).as("thrown by the resume").isSameAs(liveDelegateFailure),
                () -> assertThat(saveStarted).as("the save of the replay origin started, though the shutdown found no takeover to save").isTrue(),
                () -> assertThat(shutdownWaitedForTheSave).as("the shutdown was still waiting while the save of the replay origin had not returned").isTrue(),
                () -> assertThat(thrownByTheShutdown).as("thrown by the shutdown").isNull(),
                () -> assertThat(storedAfter).as("stored position, where the catch-up replays again from").matches(AbstractCatchupSubscriptionModel::isCatchupCheckpoint, "a catch-up position"),
                () -> assertThat(savedAfterTheTakeoverWasAnswered).as("positions stored after the takeover was answered").contains(ID + "=" + storedAfter.asString())
        );
    }

    @Test
    void two_concurrent_shutdowns_neither_return_before_the_held_save_of_the_replay_origin_returns_and_both_report_that_it_failed() throws InterruptedException {
        // Given a subscription whose takeover has been answered but not run, a storage whose save of the replay origin waits until the test lets it fail,
        // and a first shutdown held in the live delegate once it has started that save
        handedOverAndLostItsLiveStartWithTheTakeoverHeld();
        RuntimeException storageFailure = new IllegalStateException("the storage is down");
        CountDownLatch firstShutdownInTheLiveDelegate = new CountDownLatch(1);
        CountDownLatch firstShutdownGoesOn = new CountDownLatch(1);
        CountDownLatch secondShutdownKeptItsSave = new CountDownLatch(1);
        CountDownLatch secondShutdownGoesOn = new CountDownLatch(1);
        CountDownLatch saveReturns = new CountDownLatch(1);
        liveModel.duringTheNextShutdown(() -> {
            firstShutdownInTheLiveDelegate.countDown();
            holdUntil(firstShutdownGoesOn);
        });
        failsEverySaveWith = storageFailure;
        holdsTheSaveOfTheReplayOrigin = saveReturns;
        CompletableFuture<Throwable> first = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
        CompletableFuture<Throwable> second;
        boolean firstWasInTheLiveDelegate;
        boolean saveStarted;
        boolean secondKeptItsSave;
        boolean firstWaitedForTheSave;
        boolean secondWaitedForTheSave;
        try {
            firstWasInTheLiveDelegate = firstShutdownInTheLiveDelegate.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            saveStarted = saveOfTheReplayOriginHeld.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            liveModel.beforeTheNextHistoryLossListenerRemoval(() -> {
                secondShutdownKeptItsSave.countDown();
                holdUntil(secondShutdownGoesOn);
            });

            // When a second shutdown has kept its save and is held there, the first goes on to wait for the saves, and then the second does
            second = CompletableFuture.supplyAsync(() -> catchThrowable(() -> catchup.shutdown()));
            secondKeptItsSave = secondShutdownKeptItsSave.await(WAIT.toSeconds(), TimeUnit.SECONDS);
            firstShutdownGoesOn.countDown();
            firstWaitedForTheSave = stillRunningAfter(first, Duration.ofMillis(500));
            secondShutdownGoesOn.countDown();
            secondWaitedForTheSave = stillRunningAfter(second, Duration.ofMillis(500));
        } finally {
            firstShutdownGoesOn.countDown();
            secondShutdownGoesOn.countDown();
            saveReturns.countDown();
        }
        Throwable thrownByTheFirst = first.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();
        Throwable thrownBySecond = second.orTimeout(WAIT.toSeconds(), TimeUnit.SECONDS).join();

        // Then neither shutdown returned before the save did, and both threw what the save threw
        assertAll(
                () -> assertThat(firstWasInTheLiveDelegate).as("window: the first shutdown reached the live delegate").isTrue(),
                () -> assertThat(saveStarted).as("window: the save of the replay origin started and is held").isTrue(),
                () -> assertThat(secondKeptItsSave).as("window: the second shutdown kept its save").isTrue(),
                () -> assertThat(firstWaitedForTheSave).as("the first shutdown was still waiting while the save had not returned").isTrue(),
                () -> assertThat(secondWaitedForTheSave).as("the second shutdown was still waiting while the save had not returned").isTrue(),
                () -> assertThat(thrownByTheFirst).as("thrown by the first shutdown").isInstanceOf(IllegalStateException.class).hasMessageContaining(ID).hasCause(storageFailure),
                () -> assertThat(thrownBySecond).as("thrown by the second shutdown").isInstanceOf(IllegalStateException.class).hasMessageContaining(ID).hasCause(storageFailure)
        );
    }

    // Subscribes from the beginning and waits until the replay has handed over, has the live delegate lose the history from
    // that live start, and keeps the takeover it was answered from starting. Returns the live start
    private Checkpoint handedOverAndLostItsLiveStartWithTheTakeoverHeld() {
        liveModel.defersTheNextAfterPause();
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.isRunning(ID)).as("handed over to the live delegate").isTrue());
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("history replayed").containsExactlyElementsOf(history));
        StartAt liveStart = liveModel.startOf(ID);
        Checkpoint lostLiveStart = ((StartAtCheckpoint) liveStart.get(new SubscriptionModelContext(HistoryLosingLiveModel.class))).checkpoint;
        liveModel.losesTheHistoryOf(ID, lostLiveStart);
        assertAll("window: the takeover was answered and has not run",
                () -> assertThat(liveModel.isPaused(ID)).as("paused where it lost the history").isTrue(),
                () -> assertThat(liveModel.restartedFromNow).as("restarts from now").isEmpty(),
                () -> assertThat(signals).as("catch-up signals, so no takeover replay ran").containsExactly("catchupStarted", "historyRead")
        );
        return lostLiveStart;
    }

    private static void holdUntil(CountDownLatch latch) {
        try {
            if (!latch.await(3 * WAIT.toSeconds(), TimeUnit.SECONDS)) {
                throw new IllegalStateException("A hold of the test was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while a hold of the test waited", e);
        }
    }

    private static boolean stillRunningAfter(CompletableFuture<?> call, Duration grace) {
        try {
            call.get(grace.toMillis(), TimeUnit.MILLISECONDS);
            return false;
        } catch (TimeoutException e) {
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private CatchupSubscriptionModelConfig config() {
        return new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
    }

    private Consumer<CloudEvent> action() {
        return cloudEvent -> received.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private Consumer<CloudEvent> actionOfTheRestart() {
        return cloudEvent -> receivedAfterTheRestart.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private static NameDefined nameDefined(LocalDateTime time, String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private void write(DomainEvent event) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(event));
        eventStore.write(event.eventId(), cloudEvents);
    }
}
