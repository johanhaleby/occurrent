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
import org.occurrent.subscription.CheckpointWriteCondition;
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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * The live delegate lost the history from the live start a catch-up handed the subscription over at, and asks the
 * catch-up what to do. Storage must hold where the takeover replays from before the catch-up answers that it takes the
 * subscription over, since whatever ends the takeover after the answer, a shutdown behind a pause or a crash, leaves
 * that checkpoint for the next start, and the lost live start is one no later catch-up can resume from.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverStoresBeforeItIsAnsweredTest {

    private static final String ID = "subscription";
    private static final long REPLAY_ORIGIN = 0;

    private InMemorySubscriptionModel eventFeed;
    private InMemoryEventStore eventStore;
    private TakeoverStoreFailingStorage storage;
    private InMemorySubscriptionModel firstDelegate;
    private InMemorySubscriptionModel secondDelegate;
    private LiveStartLosingSubscriptionModel firstLiveModel;
    private StreamCatchupSubscriptionModel firstCatchup;
    private StreamCatchupSubscriptionModel secondCatchup;
    private final List<String> writtenIds = new CopyOnWriteArrayList<>();
    private final AtomicReference<@Nullable Checkpoint> storedWhenAnswered = new AtomicReference<>();
    private final CountDownLatch answered = new CountDownLatch(1);
    private final CountDownLatch letTheTakeoverRun = new CountDownLatch(1);
    private final CountDownLatch aPauseHoldsTheSubscription = new CountDownLatch(1);
    private final CountDownLatch letThePauseGo = new CountDownLatch(1);

    @BeforeEach
    void create_a_catch_up_whose_live_model_loses_its_live_start_after_a_write_in_the_gap() {
        eventFeed = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(eventFeed);
        storage = new TakeoverStoreFailingStorage();
        for (int i = 1; i <= 3; i++) {
            writtenIds.add(write());
        }
        firstDelegate = new InMemorySubscriptionModel();
        // The listener runs on a thread of the live model's own that holds no lock of the catch-up. What storage holds
        // is read once the catch-up answered, and the live model holds the subscription paused for the takeover and
        // runs it only once the test lets it
        firstLiveModel = new LiveStartLosingSubscriptionModel(firstDelegate, true, false, () -> writtenIds.add(write()))
                .beforeTheFirstTakeOverIsHeldPaused(() -> {
                    storedWhenAnswered.set(storage.read(ID));
                    answered.countDown();
                    awaitUpTo30Seconds(letTheTakeoverRun);
                })
                .beforeTheFirstPause(() -> {
                    aPauseHoldsTheSubscription.countDown();
                    awaitUpTo30Seconds(letThePauseGo);
                });
        firstCatchup = catchupOver(firstLiveModel);
    }

    @AfterEach
    void shut_down() {
        letThePauseGo.countDown();
        letTheTakeoverRun.countDown();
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
    void a_shutdown_that_begins_while_a_pause_holds_the_subscription_after_the_answer_leaves_a_checkpoint_a_later_catch_up_replays_from() throws Exception {
        // Given a takeover the catch-up answered, and a pause that holds the subscription before the takeover runs
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();
        Thread pause = onItsOwnThread("pause", () -> firstCatchup.pauseSubscription(ID));
        assertThat(aPauseHoldsTheSubscription.await(15, TimeUnit.SECONDS)).as("whether a pause holds the subscription").isTrue();
        letTheTakeoverRun.countDown();
        await().atMost(15, TimeUnit.SECONDS).until(() -> firstLiveModel.takeOversAsked.get() == 1);

        // When the model shuts down while the pause holds the subscription, and the pause then goes on
        Thread shutdown = onItsOwnThread("shutdown", firstCatchup::shutdown);
        await().atMost(15, TimeUnit.SECONDS).until(() -> shutdown.getState() != Thread.State.NEW && shutdown.getState() != Thread.State.RUNNABLE);
        letThePauseGo.countDown();
        pause.join(Duration.ofSeconds(15));
        shutdown.join(Duration.ofSeconds(15));

        // Then a catch-up made later over the same storage resumes and replays from the origin, none skipped
        assertThat(pause.isAlive() || shutdown.isAlive()).as("whether the pause or the shutdown is still waiting").isFalse();
        List<String> received = new CopyOnWriteArrayList<>();
        Throwable thrown = subscribeAfterARestart(received);
        assertThat(thrown).as("thrown by the subscribe of the catch-up made later").isNull();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events from the replay origin, none skipped").containsExactlyElementsOf(writtenIds.subList((int) REPLAY_ORIGIN, writtenIds.size())));
    }

    @Test
    void a_crash_after_the_answer_and_before_the_takeover_runs_leaves_a_checkpoint_a_catch_up_made_after_it_replays_from() throws Exception {
        // Given a takeover the catch-up answered, held before it runs
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> {
        });
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();

        // When a catch-up is made over the same storage without the first one shutting down, as after a crash
        List<String> received = new CopyOnWriteArrayList<>();
        Throwable thrown = subscribeAfterARestart(received);

        // Then it resumes and replays from the origin, none skipped
        assertThat(thrown).as("thrown by the subscribe of the catch-up made after the crash").isNull();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events from the replay origin, none skipped").containsExactlyElementsOf(writtenIds.subList((int) REPLAY_ORIGIN, writtenIds.size())));
    }

    @Test
    void a_store_that_throws_before_the_answer_is_tried_again_and_the_takeover_then_delivers_what_was_written_in_the_gap() throws Exception {
        // Given a storage whose first store of where the takeover replays from throws, and a takeover that runs once answered
        storage.failTheNextTakeoverStore.set(true);
        letTheTakeoverRun.countDown();
        List<String> received = new CopyOnWriteArrayList<>();

        // When the live model loses the live start the subscription was handed over at
        firstCatchup.subscribe(ID, fromTheBeginning(), event -> received.add(event.getId()));
        assertThat(answered.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and was answered with a takeover").isTrue();

        // Then the failed store was not answered with a takeover, and storage held where it replays from once answered
        Checkpoint lostLiveStart = firstLiveModel.lostLiveStarts.getFirst();
        Checkpoint stored = storedWhenAnswered.get();
        assertAll(
                () -> assertThat(firstLiveModel.listenerFailures).as("what failed the attempt the live model then made again").containsExactly(storage.failure),
                () -> assertThat(stored).as("the checkpoint stored when the catch-up answered").isNotNull().satisfies(checkpoint ->
                        assertThat(CatchupCheckpoints.isPosition(checkpoint)).as("whether %s is a catch-up checkpoint and not the lost live start %s", checkpoint.asString(), lostLiveStart.asString()).isTrue()),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).position()).as("the position the stored checkpoint replays from").isLessThanOrEqualTo(REPLAY_ORIGIN),
                () -> assertThat(((Position) CatchupCheckpoints.parse(stored)).liveFrom()).as("the live start the stored checkpoint goes live from").isEqualTo(lostLiveStart)
        );
        // And the takeover delivers what was written in the gap, none skipped
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() ->
                assertThat(received).as("the events received, the one written in the gap included").containsAll(writtenIds));
    }

    private Throwable subscribeAfterARestart(List<String> received) {
        secondDelegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel secondLiveModel = new LiveStartLosingSubscriptionModel(secondDelegate, true, false, () -> {
        }).afterARestartOf(firstLiveModel);
        secondCatchup = catchupOver(secondLiveModel);
        return catchThrowable(() -> secondCatchup.subscribe(ID, StartAt.subscriptionModelDefault(), event -> received.add(event.getId())));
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

    private static Thread onItsOwnThread(String name, Runnable call) {
        Thread thread = new Thread(call, name);
        thread.setDaemon(true);
        thread.start();
        return thread;
    }

    private static void awaitUpTo30Seconds(CountDownLatch latch) {
        await().atMost(30, TimeUnit.SECONDS).until(() -> latch.getCount() == 0);
    }

    // Once armed, the next store of where a takeover replays from throws, a catch-up position that goes live from a
    // live start the live model lost
    private final class TakeoverStoreFailingStorage extends InMemoryCheckpointStorage {
        final AtomicBoolean failTheNextTakeoverStore = new AtomicBoolean();
        final RuntimeException failure = new IllegalStateException("the store of where the takeover replays from failed on purpose");

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (CatchupCheckpoints.isPosition(checkpoint) && CatchupCheckpoints.parse(checkpoint) instanceof Position position
                && firstLiveModel.lostLiveStarts.contains(position.liveFrom()) && failTheNextTakeoverStore.compareAndSet(true, false)) {
                throw failure;
            }
            return super.save(subscriptionId, checkpoint, condition);
        }
    }
}
