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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CatchupCheckpoints.Position;

import java.net.URI;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The live delegate's start resumes a subscription at the live start a replay handed it over at, finds that history
 * gone and asks the catch-up what to do on the thread that runs the start, which holds the catch-up's model lock.
 * Storage must hold where the takeover replays from once the catch-up answers that it takes the subscription over, as
 * when the answer comes on any other thread, since a crash after the answer otherwise leaves the lost live start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverAnsweredUnderTheModelLockStoresBeforeTheAnswerTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private InMemoryCheckpointStorage storage;
    private HistoryLosingLiveModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private final List<String> writtenIds = new CopyOnWriteArrayList<>();
    private final AtomicReference<@Nullable Checkpoint> storedWhenAnswered = new AtomicReference<>();

    @BeforeEach
    void create_a_catch_up_over_a_live_model_that_opens_and_loses_history_on_the_calling_thread() {
        eventFeed = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(eventFeed);
        storage = new InMemoryCheckpointStorage();
        for (int i = 1; i <= 3; i++) {
            writtenIds.add(write());
        }
        liveModel = new HistoryLosingLiveModel();
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    @AfterEach
    void shut_down() {
        catchup.shutdown();
        eventFeed.shutdown();
    }

    @Test
    void a_loss_a_start_finds_and_the_catch_up_answers_with_a_takeover_under_the_model_lock_has_storage_hold_where_the_takeover_replays_from_once_answered() {
        // Given a subscription handed over at a live start, and a stopped model whose live model has since lost the history from it
        List<String> received = new CopyOnWriteArrayList<>();
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN)), event -> received.add(event.getId()));
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isRunning(ID) && received.size() == writtenIds.size());
        Checkpoint liveStart = storage.read(ID);
        catchup.stop();
        liveModel.withoutHistoryBack(liveStart).betweenTheNextTakeOverPauseAndWhatFollows(() -> storedWhenAnswered.set(storage.read(ID)));

        // When the model is started, and the live model's start resumes the subscription at that live start under the model lock
        catchup.start(true);

        // Then the live model was answered with a takeover, and storage held where the takeover replays from once answered
        Checkpoint stored = storedWhenAnswered.get();
        assertAll(
                () -> assertThat(liveModel.lossesReported).as("the losses the live model reported").containsExactly(liveStart),
                () -> assertThat(stored).as("the checkpoint stored when the catch-up answered").isNotNull().satisfies(checkpoint ->
                        assertThat(CatchupCheckpoints.isPosition(checkpoint)).as("whether %s is a catch-up checkpoint and not the lost live start %s", checkpoint.asString(), liveStart.asString()).isTrue()),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).position()).as("the position the stored checkpoint replays from").isLessThanOrEqualTo(REPLAY_ORIGIN),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(liveStart)
        );
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return id;
    }
}
