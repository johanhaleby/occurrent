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
import java.util.concurrent.TimeUnit;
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
