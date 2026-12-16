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
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CatchupCheckpoints.Position;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A shutdown that comes after the live delegate lost the history from the live start a catch-up handed the subscription
 * over at, and after the catch-up answered that it takes the subscription over, but before the takeover started its
 * replay. The checkpoint left in storage must be one a later catch-up replays from, not the live start that was lost,
 * which no later catch-up can resume from.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupShutdownBeforeTheTakeoverStoresTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private InMemoryCheckpointStorage storage;
    private InMemorySubscriptionModel firstDelegate;
    private InMemorySubscriptionModel secondDelegate;
    private LiveStartLosingSubscriptionModel firstLiveModel;
    private StreamCatchupSubscriptionModel firstCatchup;
    private StreamCatchupSubscriptionModel secondCatchup;
    private final List<String> writtenIds = new ArrayList<>();
    private final CountDownLatch liveModelAnsweredTheLoss = new CountDownLatch(1);
    private final CountDownLatch letTheLiveModelRunTheTakeover = new CountDownLatch(1);

    @BeforeEach
    void create_a_catch_up_whose_live_model_loses_its_live_start_and_holds_the_takeover_it_was_answered_with() {
        eventFeed = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(eventFeed);
        storage = new InMemoryCheckpointStorage();
        for (int i = 1; i <= 3; i++) {
            writtenIds.add(write());
        }
        firstDelegate = new InMemorySubscriptionModel();
        // The listener runs on a thread of the live model's own that holds no lock of the catch-up, and the takeover it
        // is answered with is held until the test lets it run
        firstLiveModel = new LiveStartLosingSubscriptionModel(firstDelegate, true, false, () -> {
        }).betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
            liveModelAnsweredTheLoss.countDown();
            await().atMost(30, TimeUnit.SECONDS).until(() -> letTheLiveModelRunTheTakeover.getCount() == 0);
        });
        firstCatchup = catchupOver(firstLiveModel);
    }

    @AfterEach
    void shut_down() {
        letTheLiveModelRunTheTakeover.countDown();
        firstCatchup.shutdown();
        if (secondCatchup != null) {
            secondCatchup.shutdown();
        }
        firstDelegate.shutdown();
        if (secondDelegate != null) {
            secondDelegate.shutdown();
        }
        eventFeed.shutdown();
    }

    @Test
    void a_shutdown_before_the_takeover_stores_where_it_replays_from_leaves_a_checkpoint_a_later_catch_up_replays_from() throws Exception {
        // Given a subscription handed over at a live start the live model then lost, and a takeover held back after the answer
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(liveModelAnsweredTheLoss.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();
        Checkpoint lostLiveStart = firstLiveModel.lostLiveStarts.getFirst();

        // When the model shuts down before the takeover runs, and the held takeover then runs
        firstCatchup.shutdown();
        letTheLiveModelRunTheTakeover.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> firstLiveModel.takeOversAsked.get() == 1);

        // Then storage holds a checkpoint that replays from the origin, not the lost live start
        Checkpoint stored = storage.read(ID);
        assertThat(CatchupCheckpoints.isPosition(stored)).as("whether the stored checkpoint %s is a catch-up checkpoint and not the lost live start %s", stored.asString(), lostLiveStart.asString()).isTrue();
        Position storedStart = (Position) CatchupCheckpoints.parse(stored);
        assertThat(storedStart.position()).as("the position the stored checkpoint replays from").isLessThanOrEqualTo(REPLAY_ORIGIN);
        assertThat(storedStart.liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(lostLiveStart);

        // And a catch-up made later over the same storage resumes from the stored checkpoint, and replays from the origin
        secondDelegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel secondLiveModel = new LiveStartLosingSubscriptionModel(secondDelegate, true, false, () -> {
        }).afterARestartOf(firstLiveModel);
        secondCatchup = catchupOver(secondLiveModel);
        List<String> received = new CopyOnWriteArrayList<>();
        Subscription[] resumed = new Subscription[1];
        Throwable thrown = catchThrowable(() -> resumed[0] = secondCatchup.subscribe(ID, StartAt.subscriptionModelDefault(), event -> received.add(event.getId())));
        assertThat(thrown).as("thrown by the subscribe of the catch-up made later").isNull();
        assertThat(resumed[0].waitUntilStarted(Duration.ofSeconds(15))).as("whether the subscription of the catch-up made later started").isTrue();
        assertThat(received).as("the events from the replay origin, none skipped").containsExactlyElementsOf(writtenIds.subList((int) REPLAY_ORIGIN, writtenIds.size()));
    }

    private static StartAt fromTheBeginning() {
        return StartAt.checkpoint(GlobalCheckpoint.of(REPLAY_ORIGIN));
    }

    private StreamCatchupSubscriptionModel catchupOver(LiveStartLosingSubscriptionModel liveModel) {
        return new StreamCatchupSubscriptionModel(liveModel, eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
    }

    private String write() {
        String id = UUID.randomUUID().toString();
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return id;
    }
}
