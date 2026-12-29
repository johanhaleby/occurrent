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
import org.occurrent.subscription.internal.SharedStorageMessages;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.api.blocking.internal.ForwardingSubscription;
import org.occurrent.subscription.inmemory.InMemorySubscription;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import java.util.OptionalLong;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.CatchupCheckpoints;

import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * Tests for {@link CatchupSubscriptionModel} in DCB mode (replay and resume by {@code position}, see ADR 20).
 * <p>
 * These use the in-memory event store and subscription model so the DCB-specific logic (position-windowed replay,
 * position resume, the query post-filter and the multi-window paging) is exercised deterministically without a
 * database. The in-memory subscription model is not position aware, so a small {@link CheckpointAwareInMemorySubscriptionModel}
 * test double adapts it: it translates the concrete resume position the catch-up hands over into {@code StartAt.now()}
 * (the in-memory model only supports now and default) and reports a stub global position. The faithful change-stream
 * resume across the catch-up to live seam is exercised against a real MongoDB change stream by
 * {@code DcbCatchupSubscriptionModelMongoTest}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DcbCatchupSubscriptionModelTest {

    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CheckpointAwareInMemorySubscriptionModel subscriptionModel;
    private InMemoryEventStore eventStore;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private LocalDateTime time;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        subscriptionModel = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel);
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        time = LocalDateTime.now();
    }

    @AfterEach
    void shutdown() {
        inMemorySubscriptionModel.shutdown();
    }

    // The same two signals the stream model sends, through the dispatcher a DCB projection actually subscribes on.
    // The start arrives before anything this catch-up delivers, the boundary arrives after the history that was
    // already there and before the events appended since the catch-up started.
    @Test
    void tells_a_listener_when_a_catch_up_starts_and_when_its_history_has_been_read() {
        appendTagged("name:1", nameDefined("history"));

        CopyOnWriteArrayList<String> signals = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Object> episodes = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        boolean sendsThem = subscription.listenForCatchup("subscription", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                signals.add("started");
                episodes.add(episode);
            }

            @Override
            public void historyRead(Object episode) {
                signals.add("historyRead");
                episodes.add(episode);
            }
        });
        assertThat(sendsThem).isTrue();

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            signals.add("delivered");
            // Appended from inside the history read, so it cannot be part of it and what delivers it is the rest of
            // the catch-up.
            if (signals.stream().filter("delivered"::equals).count() == 1) {
                appendTagged("name:1", nameDefined("appendedDuringTheHistoryRead"));
            }
        }).waitUntilStarted();

        await().untilAsserted(() -> assertThat(signals).containsExactly("started", "delivered", "historyRead", "delivered"));
        assertThat(episodes).hasSize(2);
        assertThat(episodes.get(0)).isSameAs(episodes.get(1));
        assertThat(subscription.isCatchingUp("subscription")).isFalse();
    }

    @Test
    void replays_matching_dcb_events_from_the_beginning_of_the_sequence_in_position_order() {
        NameDefined name1 = nameDefined("name1");
        NameDefined name2 = nameDefined("name2");
        NameDefined name3 = nameDefined("name3");
        appendTagged("name:1", name1);
        appendTagged("other:1", nameDefined("ignored"));
        appendTagged("name:1", name2);
        appendTagged("name:1", name3);

        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        AtomicBoolean replayedOnVirtualThread = new AtomicBoolean(false);
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            replayedOnVirtualThread.set(Thread.currentThread().isVirtual());
            received.add(cloudEventConverter.toDomainEvent(cloudEvent));
        }).waitUntilStarted();

        await().untilAsserted(() -> {
            assertThat(received).containsExactly(name1, name2, name3);
            assertThat(replayedOnVirtualThread).isTrue();
        });
    }

    @Test
    void delivers_events_written_during_and_after_catchup_through_the_live_handover_without_duplicates() {
        NameDefined historic1 = nameDefined("historic1");
        NameDefined historic2 = nameDefined("historic2");
        appendTagged("name:1", historic1);
        appendTagged("name:1", historic2);

        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received)).waitUntilStarted();
        await().untilAsserted(() -> assertThat(received).containsExactly(historic1, historic2));

        NameDefined live1 = nameDefined("live1");
        NameDefined live2 = nameDefined("live2");
        appendTagged("name:1", live1);
        appendTagged("other:1", nameDefined("ignoredLive"));
        appendTagged("name:1", live2);

        await().untilAsserted(() -> {
            assertThat(received).containsExactly(historic1, historic2, live1, live2);
            assertThat(received).doesNotHaveDuplicates();
        });
    }

    @Test
    void resumes_replay_after_a_supplied_dcb_position_and_skips_earlier_events() {
        NameDefined position1 = nameDefined("position1");
        NameDefined position2 = nameDefined("position2");
        NameDefined position3 = nameDefined("position3");
        appendTagged("name:1", position1); // position 1
        appendTagged("name:1", position2); // position 2
        appendTagged("name:1", position3); // position 3

        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(2, new StringBasedCheckpoint("in-memory-global-position"), 0, 3)), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).containsExactly(position3));
    }

    @Test
    void resumes_replay_from_a_dcb_position_read_back_from_storage() {
        appendTagged("name:1", nameDefined("position1")); // position 1
        NameDefined position2 = nameDefined("position2");
        appendTagged("name:1", position2);                // position 2

        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", GlobalCheckpoint.of(1, new StringBasedCheckpoint("in-memory-global-position"), 0, 2));

        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).containsExactly(position2));
    }

    @Test
    void a_start_at_a_bare_dcb_position_above_zero_is_refused_before_anything_is_stored_or_delivered() {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        // When
        Subscription started = subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(2)), toDomainEvents(received));

        // Then
        assertThatThrownBy(() -> started.waitUntilStarted(Duration.ofSeconds(20)))
                .isInstanceOf(CatchupCannotResumeException.class)
                .hasMessageContaining("subscription")
                .hasMessageContaining("after position 2")
                .hasMessageContaining("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                .hasMessageNotContaining("Cancel the subscription first, which deletes the checkpoint stored for it.")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageContaining("EventMetadata.getCheckpoint()");
        assertThat(storage.read("subscription")).as("the stored checkpoint").isNull();
        assertThat(received).as("delivered").isEmpty();
    }

    @Test
    void a_start_at_dcb_position_zero_replays_the_whole_history() {
        // Given
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        history.forEach(event -> appendTagged("name:1", event));
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        // When
        subscription.subscribe("subscription", DcbStartAt.beginning().toStartAt(), toDomainEvents(received)).waitUntilStarted();

        // Then
        await().untilAsserted(() -> assertThat(received).containsExactlyElementsOf(history));
    }

    @Test
    void a_bare_dcb_position_above_zero_stored_by_0_34_is_refused_and_left_as_it_was() {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", GlobalCheckpoint.of(2));
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        // When
        Subscription started = subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received));

        // Then
        assertThatThrownBy(() -> started.waitUntilStarted(Duration.ofSeconds(20)))
                .isInstanceOf(CatchupCannotResumeException.class)
                .hasMessageContaining("subscription")
                .hasMessageContaining("after position 2")
                .hasMessageContaining("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                .hasMessageNotContaining("Cancel the subscription first, which deletes the checkpoint stored for it.")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageContaining("EventMetadata.getCheckpoint()");
        assertThat(storage.read("subscription")).as("the stored checkpoint").isEqualTo(GlobalCheckpoint.of(2));
        assertThat(received).as("delivered").isEmpty();
    }

    @Test
    void a_stored_bare_time_is_refused_when_the_dcb_catch_up_starts_from_its_default_and_is_left_as_it_was() {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        Checkpoint bareTime = TimeBasedCheckpoint.from(OffsetDateTime.parse("2026-01-01T10:00:02Z"));
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", bareTime);
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        // When
        Throwable failure = catchThrowable(() -> subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received)));

        // Then
        assertThat(failure).isInstanceOf(CatchupCannotResumeException.class)
                .hasMessageContaining("subscription")
                .hasMessageContaining("holds no live start")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageContaining("EventMetadata.getCheckpoint()");
        assertThat(storage.read("subscription")).as("the stored checkpoint").isEqualTo(bareTime);
        assertThat(received).as("delivered").isEmpty();
    }

    @Test
    void a_stored_beginning_of_time_is_not_refused_when_the_dcb_catch_up_starts_from_its_default() {
        // Given the beginning of time stored without a live start, no event has an earlier time
        appendTagged("name:1", nameDefined("e1"));
        Checkpoint beginningOfTime = TimeBasedCheckpoint.beginningOfTime();
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", beginningOfTime);
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        // When
        Throwable failure = catchThrowable(() -> subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received)).waitUntilStarted(Duration.ofSeconds(10)));

        // Then the start is not refused and the subscription delivers what is appended to it
        assertThat(failure).as("the start failure").isNull();
        NameDefined appendedAfterTheStart = nameDefined("appendedAfterTheStart");
        appendTagged("name:1", appendedAfterTheStart);
        await().untilAsserted(() -> assertThat(received).contains(appendedAfterTheStart));
    }

    @Test
    void live_only_subscription_applies_the_dcb_query_post_filter() {
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        // Default start with nothing stored subscribes live (no replay), mirroring the stream path.
        subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received)).waitUntilStarted();

        NameDefined matching = nameDefined("matching");
        appendTagged("name:1", matching);
        appendTagged("other:1", nameDefined("nonMatching"));

        await().untilAsserted(() -> assertThat(received).containsExactly(matching));
    }

    @Test
    void replays_across_multiple_position_windows() {
        List<NameDefined> events = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"), nameDefined("e4"), nameDefined("e5"));
        events.forEach(event -> appendTagged("name:1", event));

        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        // A window of 2 positions forces the replay to page across several windows to cover all five events.
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100).dcbCatchupPositionWindowSize(2));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).containsExactlyElementsOf(events));
    }

    @Test
    void position_catchup_fails_loudly_instead_of_silently_resuming_at_now_when_the_delegate_reports_no_resume_token() {
        appendTagged("name:1", nameDefined("position1"));

        CheckpointAwareSubscriptionModel nullCheckpointSubscriptionModel = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public @Nullable Checkpoint globalCheckpoint() {
                return null;
            }
        };
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(nullCheckpointSubscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));

        Subscription started = subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
        });

        assertThat(started).isInstanceOf(CatchupSubscription.class);
        Future<Subscription> delegatedSubscription = ((CatchupSubscription) started).delegatedSubscription();
        assertThatThrownBy(() -> delegatedSubscription.get(10, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasCauseInstanceOf(IllegalStateException.class)
                .cause().hasMessageContaining("no resume token");
    }

    /**
     * Before per-attempt identity (issue #737, finding 4), the running-catch-up marker was keyed only by
     * {@code subscriptionId}, with no way to tell a cancelled attempt's own entry from a later attempt's. A
     * cancelled replay whose virtual thread had not yet noticed would finish after a resubscribe for the same id had
     * already started a second replay, and blindly remove that second replay's marker instead of its own. See the
     * identical test on {@code StreamCatchupSubscriptionModelTest} for the blocking stream side of the same fix.
     */
    @Test
    void a_cancelled_replays_late_completion_does_not_disturb_a_later_attempts_bookkeeping_for_the_same_id() throws InterruptedException {
        appendTagged("name:1", nameDefined("event1"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        String subscriptionId = "subscription";

        CountDownLatch firstReplayReached = new CountDownLatch(1);
        CountDownLatch releaseFirstReplay = new CountDownLatch(1);
        Subscription first = subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            firstReplayReached.countDown();
            awaitLatch(releaseFirstReplay);
        });
        assertThat(firstReplayReached.await(5, TimeUnit.SECONDS)).isTrue();

        // Cancel while the first attempt is still blocked inside its replay, then resubscribe the same id before
        // that blocked thread has had any chance to notice the cancellation.
        subscription.cancelSubscription(subscriptionId);

        CountDownLatch secondReplayReached = new CountDownLatch(1);
        CountDownLatch releaseSecondReplay = new CountDownLatch(1);
        Subscription second = subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            secondReplayReached.countDown();
            awaitLatch(releaseSecondReplay);
        });
        assertThat(secondReplayReached.await(500, TimeUnit.MILLISECONDS)).as("the second attempt entered the action while the cancelled call is still in it").isFalse();

        // Release the stale first attempt, which the second attempt waits for, and then the second is in flight, mid-replay, unresolved.
        releaseFirstReplay.countDown();
        assertThat(secondReplayReached.await(5, TimeUnit.SECONDS)).as("the second attempt enters the action once the cancelled call has returned").isTrue();
        assertThat(first.waitUntilStarted(Duration.ofSeconds(5)))
                .as("a cancelled attempt must not resurrect itself as the live subscription once its stale thread "
                        + "finally runs")
                .isFalse();

        assertThat(subscription.isCatchingUp(subscriptionId))
                .as("the second attempt is still legitimately in flight; its own marker must have survived the "
                        + "first attempt's stale cleanup")
                .isTrue();

        releaseSecondReplay.countDown();
        assertThat(second.waitUntilStarted(Duration.ofSeconds(5)))
                .as("the subscription actually in use must hand over to live delivery, not be told it was "
                        + "cancelled by someone else's stale attempt")
                .isTrue();
    }

    /**
     * Issue #1517. A cancel and then a stop each wait up to ACTION_WAIT for an action still running, and both give up
     * with a WARN. The stop drops the attempt the cancel ended, and a replay that runs later must still wait for the
     * action to return, so its first call to the action never runs alongside the earlier one.
     */
    @Test
    @Timeout(30)
    void a_replay_started_after_a_cancel_and_a_stop_waits_for_the_cancelled_replays_action_that_outlasts_both_waits() throws Exception {
        appendTagged("name:1", nameDefined("event1"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        String subscriptionId = "subscription";

        CountDownLatch firstActionReached = new CountDownLatch(1);
        CountDownLatch releaseFirstAction = new CountDownLatch(1);
        CountDownLatch secondActionReached = new CountDownLatch(1);
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);
        try {
            subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
                firstActionReached.countDown();
                awaitLatch(releaseFirstAction);
            });
            assertThat(firstActionReached.await(5, TimeUnit.SECONDS)).isTrue();

            // Both give up on the blocked action after their wait, so the first call is still in it afterwards
            subscription.cancelSubscription(subscriptionId);
            subscription.stop();
            subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> secondActionReached.countDown());
            subscription.start(true);

            assertThat(stillRanWarnings(logged)).as("the warnings logged by the cancel and the stop, that both gave up waiting").satisfiesExactly(
                    message -> assertThat(message).startsWith("A cancel returned while the action of subscription subscription still ran"),
                    message -> assertThat(message).startsWith("A stop returned while the action of subscription subscription still ran"));
            assertThat(earlierAttemptsDoneOfCurrentAttempt(subscription, subscriptionId))
                    .as("the second replay is registered and still waits for the first call to the action, that a cancel and a stop gave up waiting for, to return")
                    .isNotNull()
                    .isNotDone();
            assertThat(secondActionReached.getCount()).as("the second replay has not entered the action while the first call to it is still in it").isEqualTo(1);
            releaseFirstAction.countDown();
            assertThat(secondActionReached.await(5, TimeUnit.SECONDS)).as("the second replay enters the action once the first call has returned").isTrue();
        } finally {
            releaseFirstAction.countDown();
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    /**
     * Issue #827 (deferred from PR 823's per-attempt identity fix, #737), the DCB side of the same gap the blocking
     * stream catch-up has. The identity check made the ownership decision itself atomic, but not what followed it.
     * A cancellation landing after this attempt decided it was still current, but before the delegate subscribe
     * below actually ran, found nothing left in the map to flag, and the delegate did not know the id yet either,
     * so the cancellation was silently lost and the delegate went live anyway. Closing the gap needs a lock
     * spanning the whole handover, not just the decision.
     */
    @Test
    void a_cancellation_racing_the_final_delegate_subscribe_is_not_lost() throws InterruptedException {
        appendTagged("name:1", nameDefined("event1"));
        String subscriptionId = "subscription";
        CountDownLatch reachedFinishing = new CountDownLatch(1);
        CountDownLatch releaseFinishing = new CountDownLatch(1);
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100)) {
            @Override
            protected boolean endReplayIfStillCurrent(String subscriptionId) {
                boolean stillCurrent = super.endReplayIfStillCurrent(subscriptionId);
                reachedFinishing.countDown();
                awaitLatch(releaseFinishing);
                return stillCurrent;
            }
        };

        subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
        });
        assertThat(reachedFinishing.await(5, TimeUnit.SECONDS)).isTrue();

        // Races the cancellation against the still-in-flight delegate subscribe, on its own thread since it must
        // not deadlock this test on locked (post-fix) code, where it blocks until the handover below completes.
        Thread cancel = new Thread(() -> subscription.cancelSubscription(subscriptionId));
        cancel.start();

        // Unlocked (pre-fix) code lets this cancellation run its fast no-op path (nothing is left to flag, the
        // delegate does not know the id yet) well within this window; locked (post-fix) code blocks it here until
        // releaseFinishing below, so this reliably times out there instead.
        cancel.join(500);

        releaseFinishing.countDown();
        cancel.join(Duration.ofSeconds(5).toMillis());

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(subscription.isRunning(subscriptionId))
                        .as("a cancellation racing the handover must still end the subscription, not be silently "
                                + "lost to a delegate subscribe that had already committed to going live")
                        .isFalse());
    }

    /**
     * Issue #827, the checkpoint-delete manifestation of the same gap on the DCB side. A finishing attempt's
     * temporary checkpoint delete runs after it already relinquished ownership of the id. Unguarded, a fresh
     * attempt for the same id can register and save its own position in that gap, and the stale delete then
     * removes the fresh attempt's position instead of its own. Closing the gap needs holding the same lock across
     * the delete and gating a fresh attempt's registration on it too.
     */
    @Test
    void a_finishing_attempts_late_checkpoint_delete_does_not_clobber_a_fresh_attempts_saved_position() throws InterruptedException {
        appendTagged("name:1", nameDefined("event1"));
        String subscriptionId = "subscription";

        CountDownLatch freshSaved = new CountDownLatch(1);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                Checkpoint saved = super.save(id, checkpoint, condition);
                freshSaved.countDown();
                return saved;
            }
        };
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));

        CountDownLatch reachedFinishing = new CountDownLatch(1);
        CountDownLatch releaseFinishing = new CountDownLatch(1);
        // Only the FIRST call (the stale attempt's) pauses here; the fresh attempt started below reaches this same
        // overridden method too, for its own identity decision, and must not be blocked by it as well.
        AtomicBoolean firstCallToEndReplayIfStillCurrent = new AtomicBoolean(true);
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")), config) {
            @Override
            protected boolean endReplayIfStillCurrent(String subscriptionId) {
                boolean stillCurrent = super.endReplayIfStillCurrent(subscriptionId);
                if (firstCallToEndReplayIfStillCurrent.compareAndSet(true, false)) {
                    reachedFinishing.countDown();
                    awaitLatch(releaseFinishing);
                }
                return stillCurrent;
            }
        };

        // Resolves to a real DCB position for the catch-up's own replay, but to null for the delegate, so the
        // finishing tail's "delegate must not run" branch deletes the temporary catch-up position once done.
        StartAt neverDelegates = StartAt.dynamic(context ->
                context.hasSubscriptionModelType(CheckpointAwareInMemorySubscriptionModel.class) ? null : StartAt.checkpoint(GlobalCheckpoint.of(0)));

        subscription.subscribe(subscriptionId, neverDelegates, cloudEvent -> {
        });
        assertThat(reachedFinishing.await(5, TimeUnit.SECONDS)).isTrue();

        // A fresh, normally-delegating attempt for the same id, started on its own thread while the first is
        // blocked right after deciding it is still current but before its own delete runs.
        AtomicReference<Throwable> freshFailure = new AtomicReference<>();
        Thread freshAttempt = new Thread(() -> {
            try {
                subscription.cancelSubscription(subscriptionId);
                subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
                }).waitUntilStarted();
            } catch (Throwable e) {
                freshFailure.set(e);
            }
        });
        freshAttempt.start();

        // Unlocked (pre-fix) code lets this fresh attempt register and save well within this window; locked
        // (post-fix) code cannot even register until releaseFinishing below, so this reliably times out there
        // instead, which is exactly why the real assertion is the one after both attempts have finished, not this
        // wait.
        freshSaved.await(500, TimeUnit.MILLISECONDS);

        releaseFinishing.countDown();
        freshAttempt.join(Duration.ofSeconds(5).toMillis());

        assertThat(freshFailure.get()).as("what the fresh attempt's cancel and subscribe threw").isNull();
        assertThat(freshSaved.await(5, TimeUnit.SECONDS))
                .as("the fresh attempt must have saved its own position by the time both attempts have finished")
                .isTrue();
        assertThat(storage.read(subscriptionId))
                .as("a finishing attempt's late, now-stale checkpoint delete must not remove a fresh attempt's own "
                        + "saved position for the same id")
                .isNotNull();
    }

    @Test
    void a_live_subscribe_for_the_same_id_while_a_catch_up_still_replays_is_refused_and_the_catch_up_goes_live_with_its_own_delegate_subscribe() throws Exception {
        appendTagged("name:1", nameDefined("event1"));
        String subscriptionId = "subscription";
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));

        CatchupSubscription replaying = (CatchupSubscription) subscription.subscribe(subscriptionId, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            received.add(nameOf(cloudEvent));
            replayReached.countDown();
            awaitLatch(releaseReplay);
        });
        assertThat(replayReached.await(5, TimeUnit.SECONDS)).isTrue();

        // A live subscribe for the same id, bypassing catch-up entirely since StartAt.now() is not a DCB catch-up
        // position, while the catch-up above is still blocked mid-replay
        Throwable thrown = catchThrowable(() -> subscription.subscribe(subscriptionId, StartAt.now(), cloudEvent -> {
        }));
        releaseReplay.countDown();

        assertThat(thrown).as("the live subscribe for an id whose catch-up still replays").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(replaying.delegatedSubscription().get(5, TimeUnit.SECONDS))
                .as("the catch-up keeps its own delegate subscribe instead of being cancelled by the refused live subscribe")
                .isNotInstanceOf(CancelledSubscription.class);
        appendTagged("name:1", nameDefined("event2"));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(received).containsExactly("event1", "event2"));
        assertThat(subscription.isRunning(subscriptionId)).as("the subscription runs once the catch-up went live").isTrue();
    }

    @Test
    void a_subscribe_for_the_same_id_while_a_dcb_replay_runs_is_refused_whichever_catch_up_it_routes_to_and_the_replay_delivers_every_event() throws Exception {
        appendTagged("name:1", nameDefined("event1"), nameDefined("event2"));
        String subscriptionId = "subscription";
        CountDownLatch replayReached = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CopyOnWriteArrayList<String> receivedByFirst = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> receivedByRefused = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        DcbSubscriptionFilter dcbEvents = DcbSubscriptionFilter.filter(DcbCriteria.tags(Tag.parse("name:1")));
        CatchupSubscription first = (CatchupSubscription) subscription.subscribe(subscriptionId, dcbEvents, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            receivedByFirst.add(nameOf(cloudEvent));
            replayReached.countDown();
            awaitLatch(releaseReplay);
        });
        assertThat(replayReached.await(5, TimeUnit.SECONDS)).isTrue();

        // Once through the DCB catch-up, once through the stream catch-up the dispatcher routes a time start to,
        // and once as a live subscribe
        Throwable dcbCatchup = catchThrowable(() -> subscription.subscribe(subscriptionId, dcbEvents, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> receivedByRefused.add(nameOf(cloudEvent))));
        Throwable streamCatchup = catchThrowable(() -> subscription.subscribe(subscriptionId, StartAtTime.beginningOfTime(), cloudEvent -> receivedByRefused.add(nameOf(cloudEvent))));
        Throwable live = catchThrowable(() -> subscription.subscribe(subscriptionId, StartAt.now(), cloudEvent -> receivedByRefused.add(nameOf(cloudEvent))));
        releaseReplay.countDown();

        assertThat(dcbCatchup).as("the second DCB catch-up subscribe").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(streamCatchup).as("the stream catch-up subscribe for an id a DCB replay runs").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(live).as("the live subscribe").isInstanceOf(DuplicateSubscriptionIdException.class);
        assertThat(first.delegatedSubscription().get(5, TimeUnit.SECONDS)).as("the first catch-up hands over").isNotInstanceOf(CancelledSubscription.class);
        await().atMost(Duration.ofSeconds(5)).until(() -> !subscription.isCatchingUp(subscriptionId));
        appendTagged("name:1", nameDefined("event3"));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(receivedByFirst).as("what the first subscription received").containsExactly("event1", "event2", "event3"));
        assertThat(receivedByRefused).as("what the refused subscriptions received").isEmpty();
    }

    @Test
    void a_dual_mode_subscribe_without_a_filter_from_a_position_checkpoint_is_refused_before_anything_is_stored_or_delivered_and_leaves_the_id_free() {
        appendToStream("stream-1", nameDefined("stream1"));
        appendTagged("name:1", nameDefined("dcb1"));
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        CheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                saved.add(checkpoint.asString());
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        Throwable subscribe = catchThrowable(() -> subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> received.add(nameOf(cloudEvent))));
        Throwable subscribePaused = catchThrowable(() -> subscription.subscribePaused("subscription", null, StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> received.add(nameOf(cloudEvent))));

        assertThat(List.of(subscribe, subscribePaused)).allSatisfy(refusal -> assertThat(refusal).isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Subscription 'subscription'")
                .hasMessageContaining("StreamSubscriptionFilter").hasMessageContaining("DcbSubscriptionFilter").hasMessageContaining("AgnosticSubscriptionFilter"));
        assertThat(saved).as("what the refused subscribes stored").isEmpty();
        assertThat(storage.read("subscription")).as("the checkpoint stored for the refused id").isNull();
        assertThat(received).as("what the refused subscribes delivered").isEmpty();
        assertThat(subscription.isRunning("subscription")).as("the refused id runs").isFalse();

        subscription.subscribe("subscription", DcbSubscriptionFilter.filter(DcbCriteria.tags(Tag.parse("name:1"))), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> received.add(nameOf(cloudEvent))).waitUntilStarted();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(received).as("what a subscribe with a filter for the same id receives").containsExactly("dcb1"));
    }

    @Test
    void a_dual_mode_restore_from_a_delivered_position_checkpoint_delivers_the_stream_events_after_it_with_a_stream_filter_and_is_refused_without_one() {
        appendToStream("stream-1", nameDefined("stream1"));
        appendTagged("name:1", nameDefined("dcb1"));
        appendToStream("stream-1", nameDefined("stream2"));
        appendTagged("name:1", nameDefined("dcb2"));
        appendToStream("stream-1", nameDefined("stream3"));
        StreamSubscriptionFilter streamEvents = StreamSubscriptionFilter.filter(Filter.streamId("stream-1"));
        CatchupSubscriptionModel firstProcess = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        ConcurrentHashMap<String, String> checkpointDeliveredWith = new ConcurrentHashMap<>();
        firstProcess.subscribe("projection", streamEvents, StartAt.checkpoint(GlobalCheckpoint.of(0)),
                cloudEvent -> checkpointDeliveredWith.put(nameOf(cloudEvent), EventMetadata.from(cloudEvent).getCheckpoint().orElseThrow())).waitUntilStarted();
        await().atMost(Duration.ofSeconds(5)).until(() -> checkpointDeliveredWith.size() == 3);
        firstProcess.cancelSubscription("projection");
        StartAt restore = StartAt.checkpoint(new StringBasedCheckpoint(checkpointDeliveredWith.get("stream1")));
        CatchupSubscriptionModel secondProcess = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        Throwable withoutFilter = catchThrowable(() -> secondProcess.subscribe("projection", restore, cloudEvent -> received.add(nameOf(cloudEvent))));
        Throwable withStreamFilter = catchThrowable(() -> secondProcess.subscribe("projection", streamEvents, restore, cloudEvent -> received.add(nameOf(cloudEvent))));
        await().atMost(Duration.ofSeconds(5)).until(() -> secondProcess.isRunning("projection") && !secondProcess.isCatchingUp("projection"));

        assertThat(received).as("the stream events after the checkpoint").containsExactly("stream2", "stream3");
        assertThat(withStreamFilter).as("the restore with a stream filter").isNull();
        assertThat(withoutFilter).as("the restore without a filter").isExactlyInstanceOf(IllegalArgumentException.class).hasMessageContaining("Subscription 'projection'");
    }

    @Test
    void a_dual_mode_subscribe_without_a_filter_from_the_beginning_of_time_a_time_or_a_marked_time_checkpoint_reaches_the_stream_catch_up() {
        appendToStream("stream-1", nameDefined("stream1"));
        appendTagged("name:1", nameDefined("dcb1"));
        appendToStream("stream-1", nameDefined("stream2"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        StringBasedCheckpoint markedTime = new StringBasedCheckpoint(CatchupCheckpoints.format("2026-10-01T12:00:00Z", "2026-10-01T11:00:00Z", new StringBasedCheckpoint("live-start")));
        CopyOnWriteArrayList<String> fromTheBeginning = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> fromATime = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> fromAMarkedTime = new CopyOnWriteArrayList<>();

        subscription.subscribe("beginning", StartAtTime.beginningOfTime(), cloudEvent -> fromTheBeginning.add(nameOf(cloudEvent))).waitUntilStarted();
        subscription.subscribe("time", StartAtTime.offsetDateTime(OffsetDateTime.parse("2026-10-01T12:00:00Z")), cloudEvent -> fromATime.add(nameOf(cloudEvent))).waitUntilStarted();
        subscription.subscribe("marked-time", StartAt.checkpoint(markedTime), cloudEvent -> fromAMarkedTime.add(nameOf(cloudEvent))).waitUntilStarted();

        // A stream event no DCB catch-up delivers, so receiving it shows the stream catch-up ran
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            assertThat(fromTheBeginning).as("from the beginning of time").contains("stream1", "stream2");
            assertThat(fromATime).as("from a time").contains("stream1", "stream2");
            assertThat(fromAMarkedTime).as("from a marked time checkpoint").contains("stream1", "stream2");
        });
    }

    @Test
    void every_n_counts_on_across_the_windows_of_one_catch_up() {
        for (int i = 0; i < 6; i++) {
            appendTagged("name:1", nameDefined("e" + i));
        }
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        CheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                saved.add(checkpoint.asString());
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(3)).dcbCatchupPositionWindowSize(2));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).hasSize(6));
        // The stored checkpoints also hold the live start, so only their positions are compared
        assertThat(saved.stream().map(StringBasedCheckpoint::new).filter(GlobalCheckpoint::isGlobalCheckpoint).map(GlobalCheckpoint::positionOf))
                .as("every third event of six, read in windows of two").contains(3L, 6L);
    }

    @Test
    void each_event_a_dcb_replay_delivers_carries_the_checkpoint_stored_right_after_it() {
        appendTagged("name:1", nameDefined("event1"), nameDefined("event2"));
        appendTagged("name:1", nameDefined("event3"));
        CopyOnWriteArrayList<String> log = new CopyOnWriteArrayList<>();
        CheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                log.add("saved:" + checkpoint.asString());
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        CopyOnWriteArrayList<CloudEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            log.add("delivered:" + EventMetadata.from(cloudEvent).getCheckpoint().orElse("none"));
            received.add(cloudEvent);
        }).waitUntilStarted();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(entriesRightAfterEachDelivery(log)).hasSize(3));
        assertThat(entriesRightAfterEachDelivery(log)).as("what is stored right after each replayed event").containsExactlyElementsOf(deliveriesAsSaves(log));
        assertThat(deliveredCheckpoints(log).stream().map(StringBasedCheckpoint::new).map(GlobalCheckpoint::positionOf))
                .as("the position each delivered checkpoint holds").containsExactly(1L, 2L, 3L);
        assertThat(received).as("the replayed events").allSatisfy(cloudEvent -> assertThat(cloudEvent).isInstanceOf(CheckpointAwareCloudEvent.class));
    }

    @Test
    void a_stored_live_start_the_model_no_longer_has_replays_again_from_the_beginning_and_goes_live_from_a_start_read_now() {
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"), nameDefined("e4"));
        history.forEach(event -> appendTagged("name:1", event));
        StringBasedCheckpoint agedOut = new StringBasedCheckpoint("aged out live start");
        CopyOnWriteArrayList<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> liveStarts = new CopyOnWriteArrayList<>();
        CheckpointAwareSubscriptionModel lostHistory = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                StartAt resolved = startAt.get(new StartAt.SubscriptionModelContext(InMemorySubscriptionModel.class));
                liveStarts.add(String.valueOf(resolved));
                return super.subscribe(subscriptionId, filter, resolved == null ? startAt : resolved, action);
            }

            @Override
            public boolean canResumeFrom(Checkpoint checkpoint) {
                resumeProbes.add(checkpoint);
                return !checkpoint.equals(agedOut);
            }
        };
        CopyOnWriteArrayList<String> saved = new CopyOnWriteArrayList<>();
        CheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                saved.add(checkpoint.asString());
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(lostHistory, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(3, agedOut, 0, 4)), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).containsExactlyElementsOf(history));
        StringBasedCheckpoint liveStartReadNow = new StringBasedCheckpoint("in-memory-global-position");
        assertThat(resumeProbes).containsExactly(agedOut, liveStartReadNow);
        assertThat(liveStarts).containsExactly(StartAt.checkpoint(liveStartReadNow).toString());
        assertThat(saved.stream().filter(checkpoint -> checkpoint.contains("origin:")))
                .as("the checkpoints the replay stores carry the new live start and the same origin")
                .containsExactly(GlobalCheckpoint.of(1, liveStartReadNow, 0, 4).asString(), GlobalCheckpoint.of(2, liveStartReadNow, 0, 4).asString(),
                        GlobalCheckpoint.of(3, liveStartReadNow, 0, 4).asString(), GlobalCheckpoint.of(4, liveStartReadNow, 0, 4).asString());
    }

    @Test
    void a_stored_live_start_the_model_no_longer_has_is_refused_when_the_replay_began_above_the_beginning_and_is_left_as_it_was() {
        // Given
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"), nameDefined("e4"));
        history.forEach(event -> appendTagged("name:1", event));
        StringBasedCheckpoint agedOut = new StringBasedCheckpoint("aged out live start");
        CopyOnWriteArrayList<String> liveStarts = new CopyOnWriteArrayList<>();
        CheckpointAwareSubscriptionModel lostHistory = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                liveStarts.add(String.valueOf(startAt));
                return super.subscribe(subscriptionId, filter, startAt, action);
            }

            @Override
            public boolean canResumeFrom(Checkpoint checkpoint) {
                return !checkpoint.equals(agedOut);
            }
        };
        Checkpoint stored = GlobalCheckpoint.of(3, agedOut, 1, 4);
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", stored);
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(lostHistory, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        // When
        // Then the subscribe refuses before anything replays
        assertThatThrownBy(() -> subscription.subscribe("subscription", StartAt.subscriptionModelDefault(), toDomainEvents(received)))
                .isInstanceOf(CatchupCannotResumeException.class)
                .hasMessageContaining("subscription")
                .hasMessageContaining("from the beginning again")
                .hasMessageContaining("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                .hasMessageNotContaining("Cancel the subscription first, which deletes the checkpoint stored for it.")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT);
        assertThat(storage.read("subscription")).as("the stored checkpoint").isEqualTo(stored);
        assertThat(received).as("delivered").isEmpty();
        assertThat(liveStarts).as("nothing handed over").isEmpty();
    }

    @Test
    @Timeout(30)
    void a_live_start_the_model_loses_during_a_replay_that_began_above_the_beginning_is_refused_instead_of_replaying_again() {
        // Given
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        history.forEach(event -> appendTagged("name:1", event));
        StringBasedCheckpoint live = new StringBasedCheckpoint("some live start");
        CopyOnWriteArrayList<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
        CheckpointAwareSubscriptionModel losesEveryLiveStart = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public boolean canResumeFrom(Checkpoint checkpoint) {
                resumeProbes.add(checkpoint);
                return resumeProbes.size() <= 2;
            }
        };
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(losesEveryLiveStart, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        try {
            // When
            Subscription started = subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(1, live, 1, 3)), toDomainEvents(received));

            // Then
            assertThatThrownBy(() -> started.waitUntilStarted(Duration.ofSeconds(20)))
                    .isInstanceOf(CatchupCannotResumeException.class)
                    .hasMessageContaining("subscription")
                    .hasMessageContaining("from the beginning again")
                    .hasMessageContaining("If the subscription stores its checkpoint, cancel it first, which deletes that checkpoint. ")
                    .hasMessageNotContaining("Cancel the subscription first, which deletes the checkpoint stored for it.")
                    .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                    .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT);
            assertThat(resumeProbes).as("asked when subscribed, before the replay and once after it, which did not run again").hasSize(3);
            assertThat(received).as("delivered by the one replay").containsExactly(history.get(1), history.get(2));
        } finally {
            subscription.shutdown();
        }
    }

    static Stream<Checkpoint> catchUpCheckpointsOfTheTimeKind() {
        String time = TimeBasedCheckpoint.from(OffsetDateTime.parse("2026-01-01T10:00:02Z")).asString();
        return Stream.of(CatchupTimeCheckpoint.of(time, new StringBasedCheckpoint("some live start"), TimeBasedCheckpoint.beginningOfTime().asString()),
                TimeBasedCheckpoint.from(OffsetDateTime.parse("2026-01-01T10:00:02Z")), new StringBasedCheckpoint(time));
    }

    @ParameterizedTest
    @MethodSource("catchUpCheckpointsOfTheTimeKind")
    void a_dcb_catch_up_replaces_a_stored_checkpoint_written_by_a_time_catch_up_with_the_live_start_it_read_before_the_replay(Checkpoint storedByATimeCatchUp) {
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        history.forEach(event -> appendTagged("name:1", event));
        CopyOnWriteArrayList<String> liveStarts = new CopyOnWriteArrayList<>();
        CheckpointAwareSubscriptionModel recording = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                StartAt resolved = startAt.get(new StartAt.SubscriptionModelContext(InMemorySubscriptionModel.class));
                liveStarts.add(String.valueOf(resolved));
                return super.subscribe(subscriptionId, filter, resolved == null ? startAt : resolved, action);
            }
        };
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        storage.save("subscription", storedByATimeCatchUp);
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(recording, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));

        subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received)).waitUntilStarted();

        await().untilAsserted(() -> assertThat(received).containsExactlyElementsOf(history));
        StringBasedCheckpoint liveStartReadNow = new StringBasedCheckpoint("in-memory-global-position");
        assertThat(liveStarts).as("the wrapped model goes live from the live start read before the replay, not from the checkpoint a time catch-up stored")
                .containsExactly(StartAt.checkpoint(liveStartReadNow).toString());
        assertThat(storage.read("subscription")).isEqualTo(liveStartReadNow);
    }

    @Test
    @Timeout(30)
    void a_catch_up_whose_live_start_the_model_loses_during_every_replay_fails_after_four_replays_instead_of_replaying_forever() {
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        history.forEach(event -> appendTagged("name:1", event));
        CopyOnWriteArrayList<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<String> liveStarts = new CopyOnWriteArrayList<>();
        CheckpointAwareSubscriptionModel losesEveryLiveStart = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                liveStarts.add(String.valueOf(startAt));
                return super.subscribe(subscriptionId, filter, startAt, action);
            }

            @Override
            public boolean canResumeFrom(Checkpoint checkpoint) {
                resumeProbes.add(checkpoint);
                return false;
            }
        };
        CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(losesEveryLiveStart, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        try {
            Subscription started = subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), toDomainEvents(received));

            assertThatThrownBy(() -> started.waitUntilStarted(Duration.ofSeconds(20)))
                    .isInstanceOf(CatchupCannotResumeException.class)
                    .hasMessageContaining("subscription")
                    .hasMessageContaining("4 replays")
                    .hasMessageMatching("(?s).*replays\\. The longest replay took \\d+ ms .*")
                    .hasMessageContaining("oplog");
            assertThat(received).as("the whole history once for each of the 4 replays")
                    .containsExactlyElementsOf(Stream.generate(() -> history).limit(4).flatMap(List::stream).toList());
            assertThat(resumeProbes).as("asked once after each replay").hasSize(4);
            assertThat(liveStarts).as("nothing handed over").isEmpty();
        } finally {
            subscription.shutdown();
        }
    }

    @Test
    void a_shutdown_during_the_replay_stores_no_position_past_the_history_so_a_restart_delivers_all_of_it() {
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"), nameDefined("e4"), nameDefined("e5"));
        history.forEach(event -> appendTagged("name:1", event));
        CheckpointStorage storage = new InMemoryCheckpointStorage();
        StartAt fromTheStoredPositionOrTheBeginning = StartAt.dynamic(__ -> storage.exists("subscription") ? StartAt.subscriptionModelDefault() : StartAt.checkpoint(GlobalCheckpoint.of(0)));
        CountDownLatch handlingFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseFirstEvent = new CountDownLatch(1);
        CopyOnWriteArrayList<CloudEvent> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel first = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1000)));
        first.subscribe("subscription", fromTheStoredPositionOrTheBeginning, cloudEvent -> {
            received.add(cloudEvent);
            if (received.size() == 1) {
                handlingFirstEvent.countDown();
                awaitLatch(releaseFirstEvent);
            }
        });
        awaitLatch(handlingFirstEvent);

        first.shutdown();
        releaseFirstEvent.countDown();
        await().atMost(Duration.ofSeconds(5)).until(() -> !first.isCatchingUp("subscription"));

        assertThat(storage.read("subscription")).as("position stored by a replay the shutdown cut short").isNull();
        InMemorySubscriptionModel restartedLive = new InMemorySubscriptionModel();
        try {
            CopyOnWriteArrayList<CloudEvent> afterRestart = new CopyOnWriteArrayList<>();
            DcbCatchupSubscriptionModel second = new DcbCatchupSubscriptionModel(new CheckpointAwareInMemorySubscriptionModel(restartedLive), eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                    new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1000)));
            second.subscribe("subscription", fromTheStoredPositionOrTheBeginning, afterRestart::add);
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(Stream.concat(received.stream(), afterRestart.stream()).map(CloudEvent::getId).distinct())
                    .as("history delivered across the shutdown and the restart")
                    .containsExactlyInAnyOrderElementsOf(history.stream().map(DomainEvent::eventId).toList()));
        } finally {
            restartedLive.shutdown();
        }
    }

    @Test
    void a_replay_that_stop_cut_short_runs_again_from_the_last_position_it_stored_so_the_stored_position_never_moves_back() {
        List<NameDefined> history = List.of(nameDefined("e1"), nameDefined("e2"), nameDefined("e3"), nameDefined("e4"), nameDefined("e5"), nameDefined("e6"));
        history.forEach(event -> appendTagged("name:1", event));
        CopyOnWriteArrayList<Long> stored = new CopyOnWriteArrayList<>();
        CheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                // The wrapped model's own position, stored once the replay hands over, is not a position in the history
                if (GlobalCheckpoint.isGlobalCheckpoint(checkpoint)) {
                    stored.add(GlobalCheckpoint.positionOf(checkpoint));
                }
                return super.save(subscriptionId, checkpoint, condition);
            }
        };
        CountDownLatch handlingThirdEvent = new CountDownLatch(1);
        CountDownLatch releaseThirdEvent = new CountDownLatch(1);
        CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
        DcbCatchupSubscriptionModel model = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)).dcbCatchupPositionWindowSize(2));
        model.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            received.add(cloudEvent.getId());
            if (received.size() == 3) {
                handlingThirdEvent.countDown();
                awaitLatch(releaseThirdEvent);
            }
        });
        awaitLatch(handlingThirdEvent);

        model.stop();
        model.start(true);
        releaseThirdEvent.countDown();

        List<String> historyIds = history.stream().map(DomainEvent::eventId).toList();
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(received).containsAll(historyIds));
        await().atMost(Duration.ofSeconds(5)).until(() -> !model.isCatchingUp("subscription"));
        assertThat(stored).as("positions stored during the replay, in the order they were stored").isSorted();
        assertThat(received).as("delivered in all").containsExactlyElementsOf(historyIds);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private String nameOf(CloudEvent cloudEvent) {
        return ((NameDefined) cloudEventConverter.toDomainEvent(cloudEvent)).name();
    }

    /**
     * Issues #1515 and #1526, on the DCB replay. A cancel waits for the action of an event its replay already let
     * through, and the replay lets no further event through.
     */
    @Test
    @Timeout(30)
    void a_cancel_returns_only_once_the_action_of_the_event_the_replay_delivered_has_returned() throws InterruptedException {
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        RecordedAction action = new RecordedAction(() -> sleepFor(200));
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(action.firstCallEntered.await(5, TimeUnit.SECONDS)).as("the first call is in the action").isTrue();

            long before = System.nanoTime();
            subscription.cancelSubscription("subscription");
            Duration took = Duration.ofNanos(System.nanoTime() - before);
            List<String> whenTheCancelReturned = List.copyOf(action.calls);

            assertThat(whenTheCancelReturned).as("the calls to the action when the cancel returned").containsExactly("call 1 enters", "call 1 returns");
            assertThat(took).as("how long the cancel took with the action returning after 200 ms").isLessThan(Duration.ofMillis(700));
            assertThat(stillRanWarnings(logged)).as("the warnings logged").isEmpty();
            sleepFor(500);
            assertThat(action.calls).as("the calls to the action after the cancel returned").containsExactly("call 1 enters", "call 1 returns");
        } finally {
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_stop_returns_only_once_the_action_of_the_event_the_replay_delivered_has_returned() throws InterruptedException {
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        RecordedAction action = new RecordedAction(() -> sleepFor(200));
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(action.firstCallEntered.await(5, TimeUnit.SECONDS)).as("the first call is in the action").isTrue();

            long before = System.nanoTime();
            subscription.stop();
            Duration took = Duration.ofNanos(System.nanoTime() - before);
            List<String> whenTheStopReturned = List.copyOf(action.calls);

            assertThat(whenTheStopReturned).as("the calls to the action when the stop returned").containsExactly("call 1 enters", "call 1 returns");
            assertThat(took).as("how long the stop took with the action returning after 200 ms").isLessThan(Duration.ofMillis(700));
            assertThat(stillRanWarnings(logged)).as("the warnings logged").isEmpty();
            sleepFor(500);
            assertThat(action.calls).as("the calls to the action after the stop returned").containsExactly("call 1 enters", "call 1 returns");
        } finally {
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_returns_after_about_a_second_and_logs_a_warning_when_the_action_runs_longer_and_the_replay_delivers_no_further_event() throws InterruptedException {
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        RecordedAction action = new RecordedAction(() -> awaitLatch(releaseTheAction));
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(action.firstCallEntered.await(5, TimeUnit.SECONDS)).as("the first call is in the action").isTrue();

            long before = System.nanoTime();
            subscription.cancelSubscription("subscription");
            Duration took = Duration.ofNanos(System.nanoTime() - before);

            assertThat(took).as("how long the cancel took with the action still running").isBetween(Duration.ofMillis(900), Duration.ofSeconds(5));
            assertThat(action.calls).as("the calls to the action when the cancel returned").containsExactly("call 1 enters");
            assertThat(stillRanWarnings(logged)).as("the warnings logged").singleElement()
                    .satisfies(message -> assertThat(message).startsWith("A cancel returned while the action of subscription subscription still ran").contains("1000 ms"));

            releaseTheAction.countDown();
            sleepFor(500);
            assertThat(action.calls).as("the calls to the action once it was released").containsExactly("call 1 enters", "call 1 returns");
        } finally {
            releaseTheAction.countDown();
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_stop_returns_after_about_a_second_and_logs_a_warning_when_the_action_runs_longer_and_the_replay_delivers_no_further_event() throws InterruptedException {
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"), nameDefined("e3"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        CountDownLatch releaseTheAction = new CountDownLatch(1);
        RecordedAction action = new RecordedAction(() -> awaitLatch(releaseTheAction));
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(action.firstCallEntered.await(5, TimeUnit.SECONDS)).as("the first call is in the action").isTrue();

            long before = System.nanoTime();
            subscription.stop();
            Duration took = Duration.ofNanos(System.nanoTime() - before);

            assertThat(took).as("how long the stop took with the action still running").isBetween(Duration.ofMillis(900), Duration.ofSeconds(5));
            assertThat(action.calls).as("the calls to the action when the stop returned").containsExactly("call 1 enters");
            assertThat(stillRanWarnings(logged)).as("the warnings logged").singleElement()
                    .satisfies(message -> assertThat(message).startsWith("A stop returned while the action of subscription subscription still ran").contains("1000 ms"));

            releaseTheAction.countDown();
            sleepFor(500);
            assertThat(action.calls).as("the calls to the action once it was released").containsExactly("call 1 enters", "call 1 returns");
        } finally {
            releaseTheAction.countDown();
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    /**
     * Issue #1258, on the DCB replay. A cancel that comes while the replay stores a position has to end with no
     * position stored, whether the write lands before or after the cancel deletes the stored one.
     */
    @Test
    @Timeout(30)
    void a_cancel_that_comes_while_the_replay_stores_a_position_leaves_no_stored_position_once_the_store_is_released() throws InterruptedException {
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        CountDownLatch saveEntered = new CountDownLatch(1);
        CountDownLatch releaseTheSave = new CountDownLatch(1);
        AtomicBoolean blocked = new AtomicBoolean();
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                if (blocked.compareAndSet(false, true)) {
                    saveEntered.countDown();
                    awaitLatch(releaseTheSave);
                }
                return super.save(id, checkpoint, condition);
            }
        };
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();

            Thread cancel = new Thread(() -> subscription.cancelSubscription("subscription"));
            cancel.start();
            await().atMost(Duration.ofSeconds(5)).until(() -> !cancel.isAlive() || cancel.getState() == Thread.State.WAITING);
            releaseTheSave.countDown();
            cancel.join(5000);

            assertThat(cancel.isAlive()).as("the cancel returned once the store was released").isFalse();
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();
            sleepFor(500);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription later").isNull();
        } finally {
            releaseTheSave.countDown();
            subscription.shutdown();
        }
    }

    /**
     * A subscribe that goes straight to the live delegate has to wait for a cancelled replay whose call to the action
     * still runs, as a subscribe that starts a replay does, so the action never runs twice at once. The cancel gave up
     * waiting for that call after a second, and deleted the position, so the default start finds no position.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("startsThatGoStraightToLive")
    @Timeout(30)
    void a_subscribe_that_goes_straight_to_live_after_a_cancel_gave_up_on_a_replays_call_does_not_run_the_action_until_that_call_has_returned(StartAt liveStart) throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("history"));
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        CopyOnWriteArrayList<String> calls = new CopyOnWriteArrayList<>();
        AtomicInteger entered = new AtomicInteger();
        CountDownLatch replayCallEntered = new CountDownLatch(1);
        CountDownLatch liveCallEntered = new CountDownLatch(1);
        CountDownLatch releaseReplayCall = new CountDownLatch(1);
        Consumer<CloudEvent> action = cloudEvent -> {
            int call = entered.incrementAndGet();
            calls.add("call " + call + " enters");
            if (call == 1) {
                replayCallEntered.countDown();
                awaitLatch(releaseReplayCall);
            } else {
                liveCallEntered.countDown();
            }
            calls.add("call " + call + " returns");
        };
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);
        Call subscribeLive = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(replayCallEntered.await(5, TimeUnit.SECONDS)).as("the replay's call is in the action").isTrue();
            subscription.cancelSubscription("subscription");
            assertThat(stillRanWarnings(logged)).as("the warnings logged by the cancel, which gave up on the replay's call").hasSize(1);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();

            // When
            subscribeLive = Call.start(() -> subscription.subscribe("subscription", liveStart, action));
            // A live event arrives, written again until the window ends, since one written before the live subscription exists is not delivered to it
            long windowEnds = System.nanoTime() + Duration.ofMillis(1500).toNanos();
            while (System.nanoTime() < windowEnds && !liveCallEntered.await(100, TimeUnit.MILLISECONDS)) {
                appendTagged("name:1", nameDefined("live"));
            }

            // Then
            assertThat(liveCallEntered.getCount() == 0)
                    .as("a second call entered the action while the replay's call was still in it, calls: %s", calls)
                    .isFalse();

            // When the replay's call is released
            releaseReplayCall.countDown();

            // Then the live event reaches the action
            long deliveryWindowEnds = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (System.nanoTime() < deliveryWindowEnds && !liveCallEntered.await(100, TimeUnit.MILLISECONDS)) {
                appendTagged("name:1", nameDefined("live"));
            }
            assertThat(liveCallEntered.getCount() == 0)
                    .as("the live event was delivered to the action once the replay's call was released, calls: %s", calls)
                    .isTrue();
        } finally {
            releaseReplayCall.countDown();
            if (subscribeLive != null) {
                subscribeLive.join();
            }
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    private static Stream<Arguments> startsThatGoStraightToLive() {
        return Stream.of(
                Arguments.of(Named.of("the default start, which finds no stored position", StartAt.subscriptionModelDefault())),
                Arguments.of(Named.of("now", StartAt.now())),
                Arguments.of(Named.of("a dynamic start the model declines", StartAt.dynamic(context -> null))));
    }

    @Test
    @Timeout(30)
    void a_cancel_called_from_inside_the_action_of_a_replay_does_not_wait_for_that_action() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")));
        AtomicLong cancelTookMillis = new AtomicLong(-1);
        CountDownLatch cancelReturned = new CountDownLatch(1);
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            // When
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
                long before = System.nanoTime();
                subscription.cancelSubscription("subscription");
                cancelTookMillis.set(Duration.ofNanos(System.nanoTime() - before).toMillis());
                cancelReturned.countDown();
            });

            // Then
            assertThat(cancelReturned.await(5, TimeUnit.SECONDS)).as("the cancel made from the action returned").isTrue();
            assertThat(cancelTookMillis.get()).as("how many milliseconds the cancel from inside the action took").isLessThan(500);
            assertThat(stillRanWarnings(logged)).as("the warnings logged").isEmpty();
        } finally {
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_stop_over_a_stream_replay_and_a_dcb_replay_that_are_both_in_their_actions_waits_once_for_both_and_logs_one_warning_naming_both() throws InterruptedException {
        // Given
        appendToStream("stream-1", nameDefined("stream1"));
        appendTagged("name:1", nameDefined("dcb1"));
        CatchupSubscriptionModel subscription = new CatchupSubscriptionModel(subscriptionModel, eventStore, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100));
        CountDownLatch bothEntered = new CountDownLatch(2);
        CountDownLatch releaseTheActions = new CountDownLatch(1);
        Consumer<CloudEvent> action = cloudEvent -> {
            bothEntered.countDown();
            awaitLatch(releaseTheActions);
        };
        Logger catchupLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        ListAppender<ILoggingEvent> logged = new ListAppender<>();
        logged.start();
        catchupLog.addAppender(logged);

        try {
            subscription.subscribe("stream-subscription", StreamSubscriptionFilter.filter(Filter.streamId("stream-1")), StartAtTime.beginningOfTime(), action);
            subscription.subscribe("dcb-subscription", DcbSubscriptionFilter.filter(DcbCriteria.tags(Tag.parse("name:1"))), StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(bothEntered.await(5, TimeUnit.SECONDS)).as("both replays are in their actions").isTrue();

            // When
            long before = System.nanoTime();
            subscription.stop();
            Duration took = Duration.ofNanos(System.nanoTime() - before);

            // Then
            assertThat(took).as("how long the stop took with both actions running").isLessThan(Duration.ofMillis(1900));
            assertThat(stillRanWarnings(logged)).as("the warnings logged").singleElement()
                    .satisfies(message -> assertThat(message).startsWith("A stop returned while the action of subscriptions ").contains("stream-subscription").contains("dcb-subscription"));
        } finally {
            releaseTheActions.countDown();
            catchupLog.detachAppender(logged);
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_pause_returns_while_the_replay_stores_a_position_instead_of_waiting_for_the_store() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        DcbCatchupSubscriptionModel subscription = new DcbCatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")), storingDuringCatchupConfig(storage));
        Call pause = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();

            // When
            pause = Call.start(() -> subscription.pauseSubscription("subscription"));

            // Then
            assertThat(pause.returnsWithin(Duration.ofSeconds(2))).as("the pause returned while the replay's store was blocked").isTrue();
            assertThat(pause.failure()).as("what the pause threw").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (pause != null) {
                pause.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_pause_through_the_dispatcher_returns_while_the_replay_stores_a_position_instead_of_waiting_for_the_store() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call pause = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();

            // When
            pause = Call.start(() -> subscription.pauseSubscription("subscription"));

            // Then
            assertThat(pause.returnsWithin(Duration.ofSeconds(2))).as("the pause returned while the replay's store was blocked").isTrue();
            assertThat(pause.failure()).as("what the pause threw").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (pause != null) {
                pause.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_stop_returns_while_the_replay_stores_a_position_instead_of_waiting_for_the_store() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call stop = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();

            // When
            stop = Call.start(subscription::stop);

            // Then
            assertThat(stop.returnsWithin(Duration.ofSeconds(2))).as("the stop returned while the replay's store was blocked").isTrue();
            assertThat(stop.failure()).as("what the stop threw").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (stop != null) {
                stop.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void the_position_a_replay_was_storing_when_a_stop_came_is_stored_once_the_store_is_released() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call stop = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();
            stop = Call.start(subscription::stop);
            stop.returnsWithin(Duration.ofSeconds(1));

            // When
            storage.releaseTheSave.countDown();

            // Then
            assertThat(stop.returnsWithin(Duration.ofSeconds(5))).as("the stop returned once the store was released").isTrue();
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(storage.read("subscription")).as("the position stored for the stopped subscription").isNotNull());
        } finally {
            storage.releaseTheSave.countDown();
            if (stop != null) {
                stop.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_that_comes_before_the_replay_checks_whether_to_store_a_position_leaves_no_stored_position() throws InterruptedException {
        // Given the replay held in its action, which it leaves for the check that comes before the store
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        RecordedAction action = new RecordedAction(() -> awaitLatch(storage.releaseTheSave));

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), action);
            assertThat(action.firstCallEntered.await(5, TimeUnit.SECONDS)).as("the first call is in the action").isTrue();

            // When
            subscription.cancelSubscription("subscription");
            storage.releaseTheSave.countDown();

            // Then
            await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(action.calls).as("the calls to the action").containsExactly("call 1 enters", "call 1 returns"));
            sleepFor(300);
            assertThat(storage.saveEntered.getCount()).as("the number of saves the replay began").isEqualTo(1);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_that_comes_while_the_replay_stores_a_position_returns_only_after_the_store_has_returned_and_leaves_no_stored_position() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call cancel = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();

            // When
            cancel = Call.start(() -> {
                subscription.cancelSubscription("subscription");
                storage.events.add("cancel returns");
            });

            // Then
            assertThat(cancel.returnsWithin(Duration.ofMillis(500))).as("the cancel returned while the replay's store was blocked").isFalse();
            storage.releaseTheSave.countDown();
            assertThat(cancel.returnsWithin(Duration.ofSeconds(5))).as("the cancel returned once the store was released").isTrue();
            assertThat(cancel.failure()).as("what the cancel threw").isNull();
            assertThat(storage.events).as("the order the storage was asked to do things and the cancel returned in").containsSubsequence("save returns", "deleted", "cancel returns");
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();
            sleepFor(300);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription later").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (cancel != null) {
                cancel.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_that_comes_after_a_stop_parked_the_replay_while_it_stores_a_position_still_waits_for_the_store_and_leaves_no_stored_position() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call stop = null;
        Call cancel = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();
            stop = Call.start(subscription::stop);
            stop.returnsWithin(Duration.ofSeconds(1));

            // When
            cancel = Call.start(() -> {
                subscription.cancelSubscription("subscription");
                storage.events.add("cancel returns");
            });

            // Then
            assertThat(cancel.returnsWithin(Duration.ofMillis(500))).as("the cancel returned while the replay's store was blocked").isFalse();
            storage.releaseTheSave.countDown();
            assertThat(cancel.returnsWithin(Duration.ofSeconds(5))).as("the cancel returned once the store was released").isTrue();
            assertThat(cancel.failure()).as("what the cancel threw").isNull();
            assertThat(storage.events).as("the order the storage was asked to do things and the cancel returned in").containsSubsequence("save returns", "deleted", "cancel returns");
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();

            subscription.start(true);
            sleepFor(300);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription once the model started again").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (stop != null) {
                stop.join();
            }
            if (cancel != null) {
                cancel.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_that_comes_while_the_replays_store_then_fails_goes_on_and_deletes_and_leaves_no_stored_position() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        storage.saveFailure = new IllegalStateException("the store failed");
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call cancel = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();
            cancel = Call.start(() -> subscription.cancelSubscription("subscription"));
            cancel.returnsWithin(Duration.ofMillis(300));

            // When
            storage.releaseTheSave.countDown();

            // Then
            assertThat(cancel.returnsWithin(Duration.ofSeconds(5))).as("the cancel returned once the store failed").isTrue();
            assertThat(cancel.failure()).as("what the cancel threw").isNull();
            assertThat(storage.events).as("what the storage was asked to do").contains("deleted").doesNotContain("save returns");
            sleepFor(300);
            assertThat(storage.read("subscription")).as("the position stored for the cancelled subscription").isNull();
        } finally {
            storage.releaseTheSave.countDown();
            if (cancel != null) {
                cancel.join();
            }
            subscription.shutdown();
        }
    }

    @Test
    @Timeout(30)
    void a_cancel_whose_delete_of_the_stored_position_throws_throws_that_to_its_caller() throws InterruptedException {
        // Given
        appendTagged("name:1", nameDefined("e1"), nameDefined("e2"));
        BlockingSaveStorage storage = new BlockingSaveStorage();
        IllegalStateException deleteFailure = new IllegalStateException("the delete failed");
        storage.deleteFailure = deleteFailure;
        CatchupSubscriptionModel subscription = storingDuringCatchup(storage);
        Call cancel = null;

        try {
            subscription.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), cloudEvent -> {
            });
            assertThat(storage.saveEntered.await(5, TimeUnit.SECONDS)).as("the replay is storing a position").isTrue();
            cancel = Call.start(() -> subscription.cancelSubscription("subscription"));
            cancel.returnsWithin(Duration.ofMillis(300));

            // When
            storage.releaseTheSave.countDown();

            // Then
            assertThat(cancel.returnsWithin(Duration.ofSeconds(5))).as("the cancel returned once the store was released").isTrue();
            assertThat(cancel.failure()).as("what the cancel threw").isSameAs(deleteFailure);
        } finally {
            storage.releaseTheSave.countDown();
            if (cancel != null) {
                cancel.join();
            }
            subscription.shutdown();
        }
    }

    private CatchupSubscriptionModel storingDuringCatchup(CheckpointStorage storage) {
        return new CatchupSubscriptionModel(subscriptionModel, eventStore, DcbCriteria.tags(Tag.parse("name:1")), storingDuringCatchupConfig(storage));
    }

    private static CatchupSubscriptionModelConfig storingDuringCatchupConfig(CheckpointStorage storage) {
        return new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
    }

    // A call made on a thread of its own, so a test can ask whether it has returned while something it waits for is held
    private static final class Call {
        private final CountDownLatch returned = new CountDownLatch(1);
        private final AtomicReference<@Nullable Throwable> failure = new AtomicReference<>();
        private final Thread thread;

        private Call(Runnable call) {
            thread = new Thread(() -> {
                try {
                    call.run();
                } catch (Throwable e) {
                    failure.set(e);
                } finally {
                    returned.countDown();
                }
            });
        }

        static Call start(Runnable call) {
            Call started = new Call(call);
            started.thread.start();
            return started;
        }

        boolean returnsWithin(Duration timeout) {
            try {
                return returned.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }

        @Nullable Throwable failure() {
            return failure.get();
        }

        void join() throws InterruptedException {
            thread.join(5000);
        }
    }

    // A checkpoint storage whose first save waits until the test lets it through, and then fails when asked to or stores
    // the checkpoint. Records, in order, what returned from a save and a delete that went through.
    private static final class BlockingSaveStorage extends InMemoryCheckpointStorage {
        final CountDownLatch saveEntered = new CountDownLatch(1);
        final CountDownLatch releaseTheSave = new CountDownLatch(1);
        final CopyOnWriteArrayList<String> events = new CopyOnWriteArrayList<>();
        volatile @Nullable RuntimeException saveFailure;
        volatile @Nullable RuntimeException deleteFailure;
        private final AtomicBoolean blocked = new AtomicBoolean();

        @Override
        public Checkpoint save(String id, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (blocked.compareAndSet(false, true)) {
                saveEntered.countDown();
                awaitLatch(releaseTheSave);
                RuntimeException failure = saveFailure;
                if (failure != null) {
                    throw failure;
                }
            }
            Checkpoint saved = super.save(id, checkpoint, condition);
            events.add("save returns");
            return saved;
        }

        @Override
        public void delete(String subscriptionId) {
            RuntimeException failure = deleteFailure;
            if (failure != null) {
                throw failure;
            }
            super.delete(subscriptionId);
            events.add("deleted");
        }
    }

    private static @Nullable CompletableFuture<?> earlierAttemptsDoneOfCurrentAttempt(CatchupSubscriptionModel model, String subscriptionId) throws ReflectiveOperationException {
        Field dcbModelField = CatchupSubscriptionModel.class.getDeclaredField("dcbCatchupSubscriptionModel");
        dcbModelField.setAccessible(true);
        Field currentAttemptField = AbstractCatchupSubscriptionModel.class.getDeclaredField("currentAttempt");
        currentAttemptField.setAccessible(true);
        Object attempt = ((Map<?, ?>) currentAttemptField.get(dcbModelField.get(model))).get(subscriptionId);
        if (attempt == null) {
            return null;
        }
        Field earlierAttemptsDoneField = attempt.getClass().getDeclaredField("earlierAttemptsDone");
        earlierAttemptsDoneField.setAccessible(true);
        return (CompletableFuture<?>) earlierAttemptsDoneField.get(attempt);
    }

    private static List<String> stillRanWarnings(ListAppender<ILoggingEvent> logged) {
        return new ArrayList<>(logged.list).stream()
                .filter(event -> event.getLevel() == Level.WARN)
                .map(ILoggingEvent::getFormattedMessage)
                .filter(message -> message.contains("still ran for an event its catch-up replay delivered"))
                .toList();
    }

    private static void sleepFor(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    // Records when each call to it enters and returns, and runs inTheFirstCall in the first one
    private static final class RecordedAction implements Consumer<CloudEvent> {
        final CopyOnWriteArrayList<String> calls = new CopyOnWriteArrayList<>();
        final CountDownLatch firstCallEntered = new CountDownLatch(1);
        private final AtomicInteger entered = new AtomicInteger();
        private final Runnable inTheFirstCall;

        RecordedAction(Runnable inTheFirstCall) {
            this.inTheFirstCall = inTheFirstCall;
        }

        @Override
        public void accept(CloudEvent cloudEvent) {
            int call = entered.incrementAndGet();
            calls.add("call " + call + " enters");
            if (call == 1) {
                firstCallEntered.countDown();
                inTheFirstCall.run();
            }
            calls.add("call " + call + " returns");
        }
    }

    @Test
    @Timeout(60)
    void an_event_held_after_the_handover_is_recovered_through_the_catch_up_handle_without_touching_the_checkpoint_storage() {
        // Given an in-memory subscription model whose retries give up
        inMemorySubscriptionModel.shutdown();
        inMemorySubscriptionModel = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(2).backoff(Backoff.fixed(10)));
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        AtomicReference<Subscription> inMemorySubscription = new AtomicReference<>();
        CheckpointAwareSubscriptionModel live = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                Subscription made = super.subscribe(subscriptionId, filter, startAt, action);
                inMemorySubscription.set(made);
                return made;
            }
        };
        PoisonableCheckpointStorage storage = new PoisonableCheckpointStorage();
        DcbCatchupSubscriptionModel catchup = new DcbCatchupSubscriptionModel(live, eventStore, DcbCriteria.tags(Tag.parse("name:1")),
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        NameDefined history = nameDefined("history");
        NameDefined beforeHold = nameDefined("live");
        NameDefined held = nameDefined("held");
        NameDefined suffix = nameDefined("suffix");
        NameDefined sentinel = nameDefined("sentinel");
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        AtomicBoolean failing = new AtomicBoolean();
        RuntimeException handlerFailure = new RuntimeException("the handler failed");

        appendTagged("name:1", history);
        Subscription handle = catchup.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            if (failing.get()) {
                throw handlerFailure;
            }
            delivered.add(event.getId());
        });
        assertThat(handle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the subscription started").isTrue();
        appendTagged("name:1", beforeHold);
        await().untilAsserted(() -> assertThat(delivered).containsExactly(history.eventId(), beforeHold.eventId()));
        delivered.clear();

        failing.set(true);
        appendTagged("name:1", held);
        // Waits on the in-memory subscription's own handle, so the hold is known to exist before the catch-up's handle is asked
        await().untilAsserted(() -> assertThat(((InMemorySubscription) inMemorySubscription.get()).hold()).as("the hold of the in-memory subscription").isPresent());
        appendTagged("name:1", suffix);

        // When
        assertThat(InMemorySubscription.holdOf(handle)).as("the hold reached through the catch-up handle").isPresent();
        InMemorySubscription.Hold hold = InMemorySubscription.holdOf(handle).orElseThrow();
        assertThat(hold.cause()).isSameAs(handlerFailure);
        assertThat(hold.event().getId()).isEqualTo(held.eventId());
        storage.poisoned.set(true);
        failing.set(false);

        // Then
        assertThat(hold.recover()).isEqualTo(InMemorySubscription.Recovery.ACCEPTED);
        await().untilAsserted(() -> assertThat(delivered).contains(suffix.eventId()));
        appendTagged("name:1", sentinel);
        await().untilAsserted(() -> assertThat(delivered).contains(sentinel.eventId()));
        assertThat(delivered).containsExactly(held.eventId(), suffix.eventId(), sentinel.eventId());
        assertThat(storage.callsWhilePoisoned).as("checkpoint storage calls made after the recovery").hasValue(0);
        catchup.shutdown();
    }

    @Test
    @Timeout(60)
    void a_resume_that_would_replay_a_held_event_from_the_stored_position_is_refused_until_the_hold_is_recovered() {
        // Given an in-memory subscription model whose retries give up
        inMemorySubscriptionModel.shutdown();
        inMemorySubscriptionModel = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(2).backoff(Backoff.fixed(10)));
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
        DurableSubscriptionModel durable = new DurableSubscriptionModel(new PositionedInMemorySubscriptionModel(inMemorySubscriptionModel), storage);
        DcbCatchupSubscriptionModel catchup = new DcbCatchupSubscriptionModel(durable, eventStore,
                DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        NameDefined history = nameDefined("history");
        NameDefined held = nameDefined("held");
        NameDefined suffix = nameDefined("suffix");
        NameDefined sentinel = nameDefined("sentinel");
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        AtomicBoolean failing = new AtomicBoolean();

        appendTagged("name:1", history);
        Subscription handle = catchup.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            if (failing.get()) {
                throw new IllegalArgumentException("the handler failed");
            }
            delivered.add(event.getId());
        });
        assertThat(handle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the subscription started").isTrue();
        await().untilAsserted(() -> assertThat(delivered).containsExactly(history.eventId()));
        delivered.clear();

        failing.set(true);
        appendTagged("name:1", held);
        await().untilAsserted(() -> assertThat(InMemorySubscription.holdOf(handle)).as("the hold of the in-memory subscription").isPresent());
        appendTagged("name:1", suffix);
        catchup.pauseSubscription("subscription");
        // The handover stored a live token, so save the position of the replayed history, which is from before the held event
        storage.save("subscription", GlobalCheckpoint.of(1));
        failing.set(false);

        // When
        Throwable thrown = catchThrowable(() -> catchup.resumeSubscription("subscription"));

        // Then
        assertThat(thrown).as("what the resume that would replay threw").isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("from the position a catch-up stored for it");
        assertThat(InMemorySubscription.holdOf(handle).orElseThrow().recover()).isEqualTo(InMemorySubscription.Recovery.ACCEPTED);
        await().untilAsserted(() -> assertThat(delivered).contains(suffix.eventId()));
        assertThat(storage.read("subscription")).as("the position the durable model stored for the recovered event").isInstanceOf(StringBasedCheckpoint.class);
        catchup.resumeSubscription("subscription");
        appendTagged("name:1", sentinel);
        await().untilAsserted(() -> assertThat(delivered).contains(sentinel.eventId()));
        assertThat(delivered).containsExactly(held.eventId(), suffix.eventId(), sentinel.eventId());
        catchup.shutdown();
    }

    @Test
    @Timeout(60)
    void a_resume_replays_no_event_that_the_hold_delivered_after_the_resume_read_the_stored_position() {
        // Given an in-memory subscription model whose retries give up
        inMemorySubscriptionModel.shutdown();
        inMemorySubscriptionModel = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(2).backoff(Backoff.fixed(10)));
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        PoisonableCheckpointStorage storage = new PoisonableCheckpointStorage();
        DurableSubscriptionModel durable = new DurableSubscriptionModel(new PositionedInMemorySubscriptionModel(inMemorySubscriptionModel), storage);
        DcbCatchupSubscriptionModel catchup = new DcbCatchupSubscriptionModel(durable, eventStore,
                DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        NameDefined history = nameDefined("history");
        NameDefined held = nameDefined("held");
        NameDefined suffix = nameDefined("suffix");
        NameDefined sentinel = nameDefined("sentinel");
        CopyOnWriteArrayList<String> delivered = new CopyOnWriteArrayList<>();
        AtomicBoolean failing = new AtomicBoolean();

        appendTagged("name:1", history);
        Subscription handle = catchup.subscribe("subscription", StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
            if (failing.get()) {
                throw new IllegalArgumentException("the handler failed");
            }
            delivered.add(event.getId());
        });
        assertThat(handle.waitUntilStarted(Duration.ofSeconds(10))).as("whether the subscription started").isTrue();
        await().untilAsserted(() -> assertThat(delivered).containsExactly(history.eventId()));
        delivered.clear();

        failing.set(true);
        appendTagged("name:1", held);
        await().untilAsserted(() -> assertThat(InMemorySubscription.holdOf(handle)).as("the hold of the in-memory subscription").isPresent());
        appendTagged("name:1", suffix);
        catchup.pauseSubscription("subscription");
        // A replay needs the live start to run, and replays through position 3, which is the suffix event
        storage.save("subscription", new StringBasedCheckpoint(CatchupCheckpoints.format(1, 0, 3, new StringBasedCheckpoint("token-1"))));
        failing.set(false);
        InMemorySubscription live = ForwardingSubscription.find(handle, InMemorySubscription.class).orElseThrow();
        AtomicReference<InMemorySubscription.@Nullable Recovery> recovery = new AtomicReference<>();
        storage.afterNextRead(() -> {
            recovery.set(InMemorySubscription.holdOf(handle).orElseThrow().recover());
            await().untilAsserted(() -> {
                assertThat(delivered).containsExactly(held.eventId(), suffix.eventId());
                assertThat(live.hasUnsettledWork()).as("whether the in-memory subscription keeps unsettled work").isFalse();
            });
        });

        // When
        // Waits for the handle, so the later event is written once the resume has started
        Throwable thrown = catchThrowable(() -> assertThat(catchup.resumeSubscription("subscription").waitUntilStarted(Duration.ofSeconds(10)))
                .as("whether the resumed subscription started").isTrue());

        // Then
        assertThat(thrown).as("what the resume threw").isNull();
        assertThat(recovery).as("the recovery made after the resume read the stored position").hasValue(InMemorySubscription.Recovery.ACCEPTED);
        appendTagged("name:1", sentinel);
        await().untilAsserted(() -> assertThat(delivered).contains(sentinel.eventId()));
        assertThat(delivered).as("what reached the handler").containsExactly(held.eventId(), suffix.eventId(), sentinel.eventId());
        catchup.shutdown();
    }

    @Test
    @Timeout(60)
    void a_start_resumes_a_paused_subscription_while_the_checkpoint_read_of_a_running_one_hangs() throws InterruptedException {
        // Given a running subscription and a paused one, and a checkpoint read of the running one that doesn't answer
        CountDownLatch readHeld = new CountDownLatch(1);
        CountDownLatch releaseTheRead = new CountDownLatch(1);
        InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage() {
            @Override
            public @Nullable Checkpoint read(String id) {
                if (id.equals("running")) {
                    readHeld.countDown();
                    awaitLatch(releaseTheRead);
                }
                return super.read(id);
            }
        };
        AtomicBoolean started = new AtomicBoolean();
        CountDownLatch takenBack = new CountDownLatch(1);
        CheckpointAwareInMemorySubscriptionModel live = new CheckpointAwareInMemorySubscriptionModel(inMemorySubscriptionModel) {
            @Override
            public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
                Subscription subscription = super.subscribe(subscriptionId, filter, startAt, action);
                if (started.get() && subscriptionId.equals("paused")) {
                    takenBack.countDown();
                }
                return subscription;
            }

            @Override
            public Subscription resumeSubscription(String subscriptionId) {
                Subscription subscription = super.resumeSubscription(subscriptionId);
                if (started.get() && subscriptionId.equals("paused")) {
                    takenBack.countDown();
                }
                return subscription;
            }
        };
        DcbCatchupSubscriptionModel catchup = new DcbCatchupSubscriptionModel(live, eventStore, DcbCriteria.tags(Tag.parse("name:1")), new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage)));
        CountDownLatch received = new CountDownLatch(1);
        NameDefined event = nameDefined("after the start");
        catchup.subscribe("running", StartAt.now(), cloudEvent -> {
        }).waitUntilStarted();
        catchup.subscribe("paused", StartAt.now(), cloudEvent -> {
            if (cloudEventConverter.toDomainEvent(cloudEvent).eventId().equals(event.eventId())) {
                received.countDown();
            }
        }).waitUntilStarted();
        catchup.pauseSubscription("paused");

        try {
            // When a start is made, and the event is appended once the live delegate has the paused subscription back or two seconds have passed
            started.set(true);
            Thread start = new Thread(() -> catchup.start(true), "start-under-test");
            start.setDaemon(true);
            start.start();
            boolean pausedTakenBack = takenBack.await(2, TimeUnit.SECONDS);
            appendTagged("name:1", event);

            // Then the paused subscription receives the event within two seconds
            assertThat(received.await(2, TimeUnit.SECONDS))
                    .as(() -> "whether the paused subscription received the event, with a read of the running one " + (readHeld.getCount() == 0 ? "made and held back" : "never made")
                            + " and the paused one " + (pausedTakenBack ? "" : "not ") + "taken back by the live delegate within two seconds")
                    .isTrue();
        } finally {
            releaseTheRead.countDown();
            catchup.shutdown();
        }
    }

    private static final class PoisonableCheckpointStorage extends InMemoryCheckpointStorage {
        final AtomicBoolean poisoned = new AtomicBoolean();
        final AtomicInteger callsWhilePoisoned = new AtomicInteger();
        private final AtomicReference<@Nullable Runnable> afterNextRead = new AtomicReference<>();

        // Runs once, between the next read of the stored value and its return
        void afterNextRead(Runnable action) {
            afterNextRead.set(action);
        }

        private void refuseIfPoisoned() {
            if (poisoned.get()) {
                callsWhilePoisoned.incrementAndGet();
                throw new IllegalStateException("Poisoned checkpoint storage");
            }
        }

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            refuseIfPoisoned();
            Checkpoint read = super.read(subscriptionId);
            Runnable action = afterNextRead.getAndSet(null);
            if (action != null) {
                action.run();
            }
            return read;
        }

        @Override
        public boolean exists(String subscriptionId) {
            refuseIfPoisoned();
            return super.exists(subscriptionId);
        }

        @Override
        public OptionalLong writeVersion(String subscriptionId) {
            refuseIfPoisoned();
            return super.writeVersion(subscriptionId);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            refuseIfPoisoned();
            return super.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public void delete(String subscriptionId) {
            refuseIfPoisoned();
            super.delete(subscriptionId);
        }
    }

    private NameDefined nameDefined(String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private Consumer<CloudEvent> toDomainEvents(List<DomainEvent> target) {
        return cloudEvent -> target.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private void appendTagged(String tag, DomainEvent... events) {
        List<CloudEvent> cloudEvents = cloudEventConverter.toCloudEvents(List.of(events)).stream()
                .map(event -> DcbCloudEvents.withTags(event, List.of(Tag.parse(tag))))
                .toList();
        eventStore.append(cloudEvents);
    }

    private void appendToStream(String streamId, DomainEvent event) {
        eventStore.write(streamId, cloudEventConverter.toCloudEvents(List.of(event)));
    }

    private static List<String> entriesRightAfterEachDelivery(List<String> log) {
        return IntStream.range(0, log.size() - 1).filter(i -> log.get(i).startsWith("delivered:")).mapToObj(i -> log.get(i + 1)).toList();
    }

    private static List<String> deliveriesAsSaves(List<String> log) {
        return deliveredCheckpoints(log).stream().map(checkpoint -> "saved:" + checkpoint).toList();
    }

    private static List<String> deliveredCheckpoints(List<String> log) {
        return log.stream().filter(entry -> entry.startsWith("delivered:")).map(entry -> entry.substring("delivered:".length())).toList();
    }

    /**
     * Adapts the (non position aware) {@link InMemorySubscriptionModel} to {@link CheckpointAwareSubscriptionModel} for
     * these tests. The catch-up hands over to the live phase with a concrete checkpoint, but the in-memory
     * model only supports {@code now}/{@code default}, so any position start is translated to {@code now}. The stub
     * global position is enough for the catch-up to take its normal handover path.
     */
    private static class CheckpointAwareInMemorySubscriptionModel implements CheckpointAwareSubscriptionModel {
        private final InMemorySubscriptionModel delegate;

        private CheckpointAwareInMemorySubscriptionModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            StartAt resolved = startAt.get(new StartAt.SubscriptionModelContext(InMemorySubscriptionModel.class));
            StartAt startAtToUse = resolved != null && resolved.isDefault() ? StartAt.subscriptionModelDefault() : StartAt.now();
            return delegate.subscribe(subscriptionId, filter, startAtToUse, action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }
    }

    // Gives live events a position for a durable model to store. The durable model is only repositionable when the model it wraps is,
    // and the in-memory model below has no positions to seek to, so a resume continues from its own queue
    private static final class PositionedInMemorySubscriptionModel extends CheckpointAwareInMemorySubscriptionModel implements RepositionableSubscriptions {
        private final AtomicInteger positions = new AtomicInteger();

        private PositionedInMemorySubscriptionModel(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return super.subscribe(subscriptionId, filter, startAt,
                    event -> action.accept(new CheckpointAwareCloudEvent(event, new StringBasedCheckpoint("token-" + positions.incrementAndGet()))));
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            return resumeSubscription(subscriptionId);
        }
    }

}
