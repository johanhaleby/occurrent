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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.SoftAssertions.assertSoftly;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A replay that {@code stop()} parked runs again on {@code start(true)}. Between the two, the test writes to the
 * checkpoint storage what another node would have stored meanwhile.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupRerunAfterAnotherNodeStoredACheckpointTest {

    private static final String ID = "subscription";
    private static final Duration BOUND = Duration.ofSeconds(10);
    private static final OffsetDateTime HISTORY_BEGINS = OffsetDateTime.parse("2026-01-01T00:00:00Z");
    private static final List<String> HISTORY = List.of("1", "2", "3", "4", "5");
    private static final Checkpoint TOKEN_OF_B = new StringBasedCheckpoint("token-of-b");
    private static final Checkpoint LOST_TOKEN = new StringBasedCheckpoint("lost-token");

    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
    private final AtomicInteger historyRead = new AtomicInteger();
    private final RecordingStorage storage = new RecordingStorage();
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private LiveModel wrapped;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_an_event_store_with_a_history() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory);
        wrapped = new LiveModel(inMemory);
        HISTORY.forEach(this::write);
        logged.start();
        catchupLogger().addAppender(logged);
    }

    @AfterEach
    void shut_down() {
        catchupLogger().detachAppender(logged);
        model.shutdown();
        inMemory.shutdown();
    }

    // The stored checkpoints a rerun doesn't start from
    enum NothingToStartFrom {
        NOTHING_CHANGED,
        THE_CHECKPOINT_WAS_DELETED,
        A_POSITION_WITHOUT_A_LIVE_START,
        A_CHECKPOINT_THAT_CANNOT_BE_READ,
        A_LIVE_TOKEN_WHOSE_HISTORY_IS_GONE,
        A_POSITION_WHOSE_LIVE_START_IS_GONE,
        AN_EARLIER_POSITION
    }

    @ParameterizedTest
    @EnumSource(NothingToStartFrom.class)
    void a_replay_run_again_starts_from_its_own_last_position_when_the_stored_checkpoint_is_no_place_to_start_from(NothingToStartFrom stored) {
        // Given
        model(1);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        Checkpoint own = storage.read(ID);
        long ownPosition = positionOf(own);
        switch (stored) {
            case NOTHING_CHANGED -> {
            }
            case THE_CHECKPOINT_WAS_DELETED -> storage.delete(ID);
            case A_POSITION_WITHOUT_A_LIVE_START -> storage.save(ID, GlobalCheckpoint.of(4));
            case A_CHECKPOINT_THAT_CANNOT_BE_READ -> storage.save(ID, new StringBasedCheckpoint("position:unreadable"));
            case A_LIVE_TOKEN_WHOSE_HISTORY_IS_GONE -> storage.save(ID, LOST_TOKEN);
            case A_POSITION_WHOSE_LIVE_START_IS_GONE -> storage.save(ID, at(4, own, LOST_TOKEN));
            case AN_EARLIER_POSITION -> storage.save(ID, at(1, own, CatchupCheckpoints.parse(own).liveFrom()));
        }

        // When
        List<String> delivered = runTheReplayAgain();

        // Then
        assertThat(delivered).as("delivered by the rerun, own position %s", ownPosition).containsExactlyElementsOf(after(ownPosition));
    }

    @Test
    void a_replay_that_stored_no_position_runs_again_from_its_first_start() {
        // Given
        model(1000);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        assertThat(storage.read(ID)).as("stored by the parked replay").isNull();

        // When
        List<String> delivered = runTheReplayAgain();

        // Then
        assertThat(delivered).containsExactly("1", "2", "3", "4", "5", "6");
    }

    @Test
    void a_replay_run_again_starts_from_a_later_position_another_node_stored_and_does_not_move_it_back() {
        // Given
        model(1);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        Checkpoint own = storage.read(ID);
        storage.save(ID, at(4, own, CatchupCheckpoints.parse(own).liveFrom()));
        storage.saved.clear();

        // When
        List<String> delivered = runTheReplayAgain();

        // Then
        assertSoftly(softly -> {
            // The live start is stored once the history is read, and isn't a catch-up position
            softly.assertThat(storage.saved).filteredOn(CatchupCheckpoints::isPosition).as("positions stored by the rerun, none before position 4")
                    .isNotEmpty().allSatisfy(saved -> assertThat(positionOf(saved)).isGreaterThanOrEqualTo(4));
            softly.assertThat(delivered).as("delivered by the rerun").containsExactly("5", "6");
        });
    }

    @Test
    void a_replay_run_again_goes_live_from_the_live_token_another_node_stored_without_replaying_and_tells_the_listener_the_history_is_read() {
        // Given
        model(1);
        listenForCatchup();
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        assertThat(historyRead).as("history read before the rerun").hasValue(0);
        storage.save(ID, TOKEN_OF_B);
        storage.saved.clear();

        // When
        List<String> delivered = runTheReplayAgain();

        // Then
        assertSoftly(softly -> {
            softly.assertThat(storage.saved).as("stored by the rerun over the live token of B").isEmpty();
            softly.assertThat(delivered).as("delivered by the rerun").containsExactly("6");
            softly.assertThat(wrapped.subscribedAt).as("where the live model was subscribed").containsExactly(TOKEN_OF_B.asString());
            softly.assertThat(historyRead).as("times the listener was told that the history is read").hasValue(1);
        });
    }

    @Test
    void a_replay_run_again_keeps_to_its_own_position_and_warns_when_reading_the_stored_checkpoint_fails() {
        // Given
        model(1);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        long ownPosition = positionOf(storage.read(ID));
        storage.save(ID, TOKEN_OF_B);
        storage.failTheNextRead.set(true);

        // When
        List<String> delivered = runTheReplayAgain();

        // Then
        assertThat(delivered).as("delivered by the rerun").containsExactlyElementsOf(after(ownPosition));
        assertThat(logged.list).filteredOn(event -> event.getLevel() == Level.WARN).extracting(ILoggingEvent::getFormattedMessage)
                .anyMatch(message -> message.startsWith("Couldn't read whether another node stored a checkpoint for catch-up subscription " + ID));
    }

    enum StoredSince {NOTHING_NEW, A_LIVE_TOKEN, A_LATER_POSITION}

    @ParameterizedTest
    @EnumSource(StoredSince.class)
    void a_replay_from_an_explicit_start_over_a_checkpoint_stored_before_it_never_starts_from_the_stored_checkpoint_when_run_again(StoredSince storedSince) {
        // Given a checkpoint from an earlier life of the subscription
        model(1);
        storage.save(ID, new StringBasedCheckpoint("token-of-an-earlier-life"));
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        Checkpoint own = storage.read(ID);
        long ownPosition = positionOf(own);
        switch (storedSince) {
            case NOTHING_NEW -> {
            }
            case A_LIVE_TOKEN -> storage.save(ID, TOKEN_OF_B);
            case A_LATER_POSITION -> storage.save(ID, at(5, own, CatchupCheckpoints.parse(own).liveFrom()));
        }

        // When
        List<String> delivered = runTheReplayAgain();

        // Then the whole history from the explicit start reached the action
        assertThat(delivered).as("delivered by the rerun, own position %s", ownPosition).containsExactlyElementsOf(after(ownPosition));
        assertThat(received).as("delivered in all").containsAll(HISTORY);
    }

    enum TimeStoredByAnotherNode {AN_EARLIER_TIME, A_LATER_TIME}

    @ParameterizedTest
    @EnumSource(TimeStoredByAnotherNode.class)
    void a_replay_by_time_run_again_starts_from_the_later_of_its_own_time_and_the_one_another_node_stored(TimeStoredByAnotherNode stored) {
        // Given a store that writes no position, so the replay is by time
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        HISTORY.forEach(this::write);
        model(1);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(TimeBasedCheckpoint.beginningOfTime()));
        CatchupCheckpoints.Time own = (CatchupCheckpoints.Time) CatchupCheckpoints.parse(storage.read(ID));
        long ownEvent = Duration.between(HISTORY_BEGINS, OffsetDateTime.parse(own.time())).toSeconds();
        assertThat(ownEvent).as("the event whose time the parked replay stored").isBetween(2L, 4L);
        long storedEvent = stored == TimeStoredByAnotherNode.AN_EARLIER_TIME ? 1 : 5;
        assertThat(own.liveFrom()).isNotNull();
        storage.save(ID, new StringBasedCheckpoint(CatchupCheckpoints.format(HISTORY_BEGINS.plusSeconds(storedEvent).toString(), own.replayOrigin(), own.liveFrom())));

        // When
        List<String> delivered = runTheReplayAgain();

        // Then a replay by time delivers the event at its start time too
        long startsAt = Math.max(ownEvent, storedEvent);
        assertThat(delivered).as("delivered by the rerun, own event %s, stored event %s", ownEvent, storedEvent).containsExactlyElementsOf(after(startsAt - 1));
    }

    @Test
    void a_replay_whose_first_read_of_the_stored_checkpoint_failed_never_starts_from_it_when_run_again() {
        // Given a checkpoint from an earlier life of the subscription, and a storage that fails the read of the first run
        model(1000);
        Checkpoint earlierLife = new StringBasedCheckpoint("token-of-an-earlier-life");
        storage.save(ID, earlierLife);
        storage.failTheNextReadOfAReplayThread.set(true);
        stopTheReplayOnItsThirdEvent(StartAt.checkpoint(GlobalCheckpoint.of(0)));
        assertThat(logged.list).as("warnings of the first run").filteredOn(event -> event.getLevel() == Level.WARN).extracting(ILoggingEvent::getFormattedMessage)
                .anyMatch(message -> message.startsWith("Couldn't read whether another node stored a checkpoint for catch-up subscription " + ID));
        assertThat(storage.read(ID)).as("stored when the replay is parked").isEqualTo(earlierLife);

        // When
        List<String> delivered = runTheReplayAgain();

        // Then the whole history from the explicit start is delivered
        assertThat(delivered).as("delivered by the rerun").containsExactlyElementsOf(after(0));
    }

    private void model(int persistEveryNEvents) {
        model = new StreamCatchupSubscriptionModel(wrapped, eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(persistEveryNEvents)));
    }

    private void listenForCatchup() {
        model.listenForCatchup(ID, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                historyRead.incrementAndGet();
            }
        });
    }

    private void stopTheReplayOnItsThirdEvent(StartAt startAt) {
        AtomicBoolean stops = new AtomicBoolean(true);
        model.subscribe(ID, null, startAt, event -> {
            received.add(event.getId());
            if (event.getId().equals("3") && stops.compareAndSet(true, false)) {
                model.stop();
            }
        });
        await("the replay is parked").atMost(BOUND).until(() -> !model.isRunning() && model.hasParkedReplay(ID));
        assertThat(received).as("delivered before the stop").containsExactly("1", "2", "3");
    }

    // Returns what the action received from here on, once it has received an event written after the handover
    private List<String> runTheReplayAgain() {
        int before = received.size();
        model.start(true);
        await("the replay handed over to the live model").atMost(BOUND).until(() -> !wrapped.subscribedAt.isEmpty());
        write("6");
        await("the live event is delivered").atMost(BOUND).untilAsserted(() -> assertThat(received).contains("6"));
        return List.copyOf(received.subList(before, received.size()));
    }

    // The history after the position, and the live event written after the handover
    private static List<String> after(long position) {
        return IntStream.rangeClosed((int) position + 1, 6).mapToObj(String::valueOf).toList();
    }

    private static Checkpoint at(long position, Checkpoint own, @Nullable Checkpoint liveFrom) {
        CatchupCheckpoints.Position parsed = (CatchupCheckpoints.Position) CatchupCheckpoints.parse(own);
        assertThat(parsed.replayTo()).as("replay to of %s", own.asString()).isNotNull();
        assertThat(liveFrom).isNotNull();
        return new StringBasedCheckpoint(CatchupCheckpoints.format(position, parsed.replayOrigin(), parsed.replayTo(), liveFrom));
    }

    private static long positionOf(Checkpoint checkpoint) {
        return ((CatchupCheckpoints.Position) CatchupCheckpoints.parse(checkpoint)).position();
    }

    private void write(String id) {
        CloudEvent event = CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("test.event").withTime(HISTORY_BEGINS.plusSeconds(Long.parseLong(id))).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
    }

    private static Logger catchupLogger() {
        return (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
    }

    private static final class RecordingStorage extends InMemoryCheckpointStorage {
        final CopyOnWriteArrayList<Checkpoint> saved = new CopyOnWriteArrayList<>();
        final AtomicBoolean failTheNextRead = new AtomicBoolean();
        final AtomicBoolean failTheNextReadOfAReplayThread = new AtomicBoolean();

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            boolean onAReplayThread = Thread.currentThread().getName().startsWith("occurrent-catchup-");
            if (failTheNextRead.compareAndSet(true, false) || onAReplayThread && failTheNextReadOfAReplayThread.compareAndSet(true, false)) {
                throw new IllegalStateException("The storage can't be read");
            }
            return super.read(subscriptionId);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            saved.add(checkpoint);
            return super.save(subscriptionId, checkpoint, condition);
        }
    }

    // Has the history of every live token but LOST_TOKEN, and records where it was subscribed
    private static final class LiveModel extends HookedSubscriptionModel {
        final CopyOnWriteArrayList<String> subscribedAt = new CopyOnWriteArrayList<>();

        LiveModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return !checkpoint.asString().equals(LOST_TOKEN.asString());
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            Subscription subscription = super.subscribe(subscriptionId, filter, startAt, action);
            StartAt resolved = startAt.get(new StartAt.SubscriptionModelContext(LiveModel.class));
            subscribedAt.add(resolved instanceof StartAt.StartAtCheckpoint at ? at.checkpoint.asString() : String.valueOf(resolved));
            return subscription;
        }
    }
}
