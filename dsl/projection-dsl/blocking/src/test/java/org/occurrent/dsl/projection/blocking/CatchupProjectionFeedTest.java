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

package org.occurrent.dsl.projection.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.service.blocking.ApplicationService;
import org.occurrent.application.service.blocking.ExecuteOptions;
import org.occurrent.application.service.blocking.generic.GenericApplicationService;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.projection.MaterializedViewOptions;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.MaterializedView;
import org.occurrent.dsl.view.ReplayAware;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.AppendId;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.WriteConditionNotFulfilledException;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.occurrent.subscription.synchronous.blocking.SynchronousSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.fail;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupProjectionFeedTest {

    private static final URI SOURCE = URI.create("urn:occurrent:test");

    @Test
    void catches_up_from_the_store_then_folds_live_domain_events() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);
        feed.catchUp();

        assertThat(repo.get("counter")).isEqualTo(2);

        // A live domain event is folded directly, no CloudEvent involved.
        feed.acceptAndWait(new Counted("3"));
        assertThat(repo.get("counter")).isEqualTo(3);
    }

    // A subscription to the in-memory store runs on the thread that writes. A projection that writes while it applies a
    // replayed event therefore runs a subscription handler inside its own catch-up, and one that passes the event on
    // to another feed that is not live is refused, with the event already stored.
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void a_write_from_a_replayed_projection_that_a_subscription_passes_on_to_a_feed_that_is_not_live_throws_the_another_handover_refusal_with_the_event_stored() {
        // Given
        PushSubscriptionModel pushModel = new PushSubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(pushModel::accept);
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        ConcurrentHashMap<String, Integer> repoB = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feedB = feed("counter-b", store, converter, repoB, null);
        pushModel.subscribe("pass-on-to-feed-b", event -> {
            if (event.getId().equals("written-by-the-projection")) {
                feedB.acceptAndWait(converter.toDomainEvent(event));
            }
        });
        AtomicReference<Throwable> thrownByWrite = new AtomicReference<>();
        ConcurrentHashMap<String, Integer> mapA = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repoA = ViewStateRepository.create(mapA::get, mapA::put);
        Projection<Integer, Counted, String> writingProjection = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter-a")
                .on(Counted.class, (state, event) -> {
                    if (event.eventId().equals("1")) {
                        thrownByWrite.set(catchThrowable(() -> store.write("written", converter.toCloudEvents(List.of(new Counted("written-by-the-projection"))))));
                    }
                    return state + 1;
                })
                .build();
        CatchupProjectionFeed<Counted> feedA = CatchupProjectionFeed.create("counter-a", writingProjection, repoA, store, converter, Counted::eventId, null);
        feedA.liveFeedReady();

        // When
        feedA.catchUp();

        // Then
        assertThat(thrownByWrite.get()).as("what the write threw")
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
        assertThat(store.read("written").events().map(CloudEvent::getId)).as("the event the write threw for is stored").containsExactly("written-by-the-projection");
        assertThat(repoB).as("feed B did not fold the refused event").isEmpty();
    }

    // The in-memory store passes the event on after storing it, so the write that throws has stored it and the write
    // again finds it already written. Feed B, whose replay had read the store before the write, never folds it.
    // Only a replay that starts after the write does, as the fresh feed's does.
    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS)
    void a_refused_write_from_a_replayed_projection_is_stored_once_and_written_again_as_already_written_but_the_feed_that_was_not_live_never_folds_it() throws Exception {
        // Given
        PushSubscriptionModel pushModel = new PushSubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(pushModel::accept);
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));

        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CountDownLatch bReplayingTheLastEvent = new CountDownLatch(1);
        CountDownLatch releaseB = new CountDownLatch(1);
        ConcurrentHashMap<String, Integer> repoB = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> holdingProjection = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter-b")
                .on(Counted.class, (state, event) -> {
                    foldedByB.add(event.eventId());
                    if (event.eventId().equals("1")) {
                        bReplayingTheLastEvent.countDown();
                        awaitOrFail(releaseB);
                    }
                    return state + 1;
                })
                .build();
        CheckpointStorage markerB = new InMemoryCheckpointStorage();
        CatchupProjectionFeed<Counted> feedB = CatchupProjectionFeed.create("counter-b", holdingProjection,
                ViewStateRepository.create(repoB::get, repoB::put), store, converter, Counted::eventId, markerB);
        feedB.liveFeedReady();
        pushModel.subscribe("pass-on-to-feed-b", event -> {
            if (event.getId().equals("derived-from-1")) {
                feedB.acceptAndWait(converter.toDomainEvent(event));
            }
        });

        AtomicReference<Throwable> firstWrite = new AtomicReference<>();
        AtomicReference<Throwable> secondWrite = new AtomicReference<>();
        ConcurrentHashMap<String, Integer> mapA = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> followingTheAdvice = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter-a")
                .on(Counted.class, (state, event) -> {
                    if (event.eventId().equals("1")) {
                        List<CloudEvent> derived = converter.toCloudEvents(List.of(new Counted("derived-from-1")));
                        firstWrite.set(catchThrowable(() -> store.write("derived-from-" + event.eventId(), WriteCondition.streamVersionEq(0), derived)));
                        secondWrite.set(catchThrowable(() -> store.write("derived-from-" + event.eventId(), WriteCondition.streamVersionEq(0), derived)));
                    }
                    return state + 1;
                })
                .build();
        CatchupProjectionFeed<Counted> feedA = CatchupProjectionFeed.create("counter-a", followingTheAdvice,
                ViewStateRepository.create(mapA::get, mapA::put), store, converter, Counted::eventId, null);
        feedA.liveFeedReady();

        FutureTask<Void> catchingUpB = new FutureTask<>(feedB::catchUp, null);
        Thread bThread = new Thread(catchingUpB, "feed-b-catch-up");
        try {
            bThread.start();
            awaitOrFail(bReplayingTheLastEvent);

            // When
            feedA.catchUp();

            // Then
            assertThat(firstWrite.get()).as("first write").isInstanceOf(IllegalStateException.class)
                    .hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
            assertThat(secondWrite.get()).as("second write on the same condition").isInstanceOf(WriteConditionNotFulfilledException.class);
            assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("the derived event is stored once").containsExactly("derived-from-1");

            releaseB.countDown();
            assertThat(catchingUpB).succeedsWithin(Duration.ofSeconds(5));
            assertThat(feedB.isReadyForLiveDelivery()).as("feed B is live").isTrue();
            assertThat(foldedByB).as("what feed B folded").containsExactly("1");
            assertThat(repoB.get("counter-b")).as("feed B's read model").isEqualTo(1);

            feedB.catchUp();
            assertThat(foldedByB).as("what feed B folded after a second catch-up").containsExactly("1");

            List<String> foldedByFresh = new CopyOnWriteArrayList<>();
            ConcurrentHashMap<String, Integer> repoFresh = new ConcurrentHashMap<>();
            Projection<Integer, Counted, String> freshProjection = Projection.<Integer, Counted, String>builder(0)
                    .id(event -> "counter-fresh")
                    .on(Counted.class, (state, event) -> {
                        foldedByFresh.add(event.eventId());
                        return state + 1;
                    })
                    .build();
            CatchupProjectionFeed<Counted> freshFeed = CatchupProjectionFeed.create("counter-fresh", freshProjection, ViewStateRepository.create(repoFresh::get, repoFresh::put),
                    store, converter, Counted::eventId, null);
            freshFeed.liveFeedReady();
            freshFeed.catchUp();
            assertThat(foldedByFresh).as("what a fresh feed folded").containsExactlyInAnyOrder("1", "derived-from-1");
        } finally {
            releaseB.countDown();
            bThread.interrupt();
        }
    }

    // Synchronous subscriptions run on the thread that executes the command, so the application service's write of a
    // derived event from inside a replayed projection dispatches to the subscription inside feed A's catch-up.
    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void an_application_service_write_from_a_replayed_projection_that_a_synchronous_subscription_passes_on_to_a_feed_that_is_not_live_throws_with_the_event_stored() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        ConcurrentHashMap<String, Integer> repoB = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feedB = feed("counter-b", store, converter, repoB, null);
        SynchronousSubscriptionModel subscriptions = new SynchronousSubscriptionModel();
        subscriptions.subscribe("pass-on-to-feed-b", null, StartAt.now(), event -> {
            if (event.getId().equals("derived-from-1")) {
                feedB.acceptAndWait(converter.toDomainEvent(event));
            }
        });
        ApplicationService<Counted> applicationService = GenericApplicationService.<Counted>builder(store, converter)
                .synchronousSubscriptions(subscriptions)
                .build();
        AtomicReference<Throwable> thrownByExecute = new AtomicReference<>();
        ConcurrentHashMap<String, Integer> mapA = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> writingProjection = Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter-a")
                .on(Counted.class, (state, event) -> {
                    if (event.eventId().equals("1")) {
                        thrownByExecute.set(catchThrowable(() -> applicationService.execute("derived-from-" + event.eventId(), ExecuteOptions.empty(), events -> List.of(new Counted("derived-from-1")))));
                    }
                    return state + 1;
                })
                .build();
        CatchupProjectionFeed<Counted> feedA = CatchupProjectionFeed.create("counter-a", writingProjection,
                ViewStateRepository.create(mapA::get, mapA::put), store, converter, Counted::eventId, null);
        feedA.liveFeedReady();

        // When
        feedA.catchUp();

        // Then
        assertThat(thrownByExecute.get()).as("what execute threw")
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"))
                .hasNoCause();
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("the event execute threw for is stored once").containsExactly("derived-from-1");
        assertThat(repoB).as("feed B did not fold the refused event").isEmpty();
    }

    @Test
    void accept_or_defer_returns_deferred_before_the_feed_is_live_and_never_folds_the_event_afterwards() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);

        RoutingOutcome plain = feed.acceptOrDefer(new Counted("early"));
        RoutingOutcome withMetadata = feed.acceptOrDefer(metadata("early-stream", 7L), new Counted("early-with-metadata"));

        assertThat(plain).isEqualTo(RoutingOutcome.DEFERRED);
        assertThat(withMetadata).isEqualTo(RoutingOutcome.DEFERRED);
        assertThat(repo).isEmpty();

        feed.catchUp();

        assertThat(repo.get("counter")).as("only the stored event, the deferred ones were not kept").isEqualTo(1);
    }

    @Test
    void accept_or_defer_returns_delivered_once_the_feed_is_live_and_the_event_is_folded() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);
        feed.catchUp();

        RoutingOutcome outcome = feed.acceptOrDefer(new Counted("3"));

        assertThat(outcome).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(repo.get("counter")).isEqualTo(3);
    }

    @Test
    void accept_or_defer_with_metadata_hands_the_metadata_to_the_fold_and_returns_delivered_once_live() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        ConcurrentHashMap<String, Long> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Long, String> repository = ViewStateRepository.create(repo::get, repo::put);
        Projection<Long, Counted, String> projection = Projection.<Long, Counted, String>builder(0L)
                .id((metadata, event) -> metadata.getStreamId())
                .on(Counted.class, (state, metadata, event) -> metadata.getPosition())
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "positions", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        RoutingOutcome outcome = feed.acceptOrDefer(metadata("live-stream", 99L), new Counted("3"));

        assertThat(outcome).isEqualTo(RoutingOutcome.DELIVERED);
        assertThat(repo.get("live-stream")).isEqualTo(99L);
    }

    @Test
    void accept_or_defer_returns_deferred_after_the_catch_up_was_stopped_before_the_feed_went_live() {
        InMemoryEventStore store = new InMemoryEventStore();
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, countedConverter(), repo, null);

        feed.stopCatchUp();
        RoutingOutcome outcome = feed.acceptOrDefer(new Counted("after-stop"));

        assertThat(outcome).isEqualTo(RoutingOutcome.DEFERRED);
        assertThat(repo).isEmpty();
    }

    @Test
    void accept_or_defer_throws_after_a_catch_up_failure_instead_of_returning_an_outcome() {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", projection(), repository, failingReader(), countedConverter(), Counted::eventId, null);
        feed.liveFeedReady();
        Throwable replayFailure = catchThrowable(feed::catchUp);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        Throwable plain = catchThrowable(() -> feed.acceptOrDefer(new Counted("x")));
        Throwable withMetadata = catchThrowable(() -> feed.acceptOrDefer(EventMetadata.empty(), new Counted("y")));

        assertThat(plain).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
        assertThat(withMetadata).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
    }

    @Test
    void accept_and_wait_waits_for_the_catch_up_and_folds_the_event_instead_of_deferring_it() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);
        FutureTask<Void> plain = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("early")));
        FutureTask<Void> withMetadata = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(metadata("early-stream", 7L), new Counted("early-with-metadata")));

        feed.catchUp();

        assertThat(plain).succeedsWithin(Duration.ofSeconds(5));
        assertThat(withMetadata).succeedsWithin(Duration.ofSeconds(5));
        assertThat(repo.get("counter")).as("the replayed event and both events accepted before the feed was live").isEqualTo(3);
    }

    @Test
    void a_stopped_catch_up_forwards_replay_abandoned_to_a_replay_aware_view_instead_of_replay_completed() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        List<String> calls = new CopyOnWriteArrayList<>();
        ReplayAwareView view = new ReplayAwareView(calls);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        // Stops from inside the first fold, so the stop is in place before the replay considers delivering "2" and
        // the abandon runs on a replay genuinely still in flight.
        view.onUpdate = feed::stopCatchUp;

        feed.catchUp();

        assertThat(calls).containsExactly("replayStarted", "update:1", "replayAbandoned");
    }

    @Test
    void a_replay_aware_view_whose_replay_started_throws_is_told_the_replay_was_abandoned() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> calls = new CopyOnWriteArrayList<>();
        ReplayAwareView view = new ReplayAwareView(calls);
        view.onReplayStarted = () -> {
            throw new IllegalStateException("replayStarted threw");
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        // When
        Throwable thrown = catchThrowable(feed::catchUp);

        // Then
        assertAll(
                () -> assertThat(thrown).as("what the catch-up threw").hasMessage("replayStarted threw"),
                () -> assertThat(calls).as("what the view was told").containsExactly("replayStarted", "replayAbandoned"));
    }

    @Test
    void catch_up_threads_event_metadata_into_the_fold() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Long> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Long, String> repository = ViewStateRepository.create(repo::get, repo::put);
        // Keyed by the stream id from the metadata and folding the global position: both come from the replayed
        // CloudEvent, so if the catch-up did not thread the metadata, keying on getStreamId() would fail on empty metadata.
        Projection<Long, Counted, String> projection = Projection.<Long, Counted, String>builder(0L)
                .id((metadata, event) -> metadata.getStreamId())
                .on(Counted.class, (state, metadata, event) -> metadata.getPosition())
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "positions", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        feed.catchUp();

        // Keyed under the stream id "s" from the metadata, folded to the last replayed event's position rather than to
        // the 0 that an empty-metadata fold would leave behind.
        long lastPosition = store.read("s").eventList().stream()
                .mapToLong(cloudEvent -> EventMetadata.from(cloudEvent).getPosition()).max().orElseThrow();
        assertThat(repo).containsOnlyKeys("s");
        assertThat(repo.get("s")).isEqualTo(lastPosition);
    }

    @Test
    void a_live_domain_event_fed_with_metadata_lands_under_the_metadata_derived_key() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Long> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Long, String> repository = ViewStateRepository.create(repo::get, repo::put);
        // Keyed by the stream id from the metadata and folding the global position, same shape as issue 389's
        // headline bug: catches up correctly, then a live event supplies its own metadata via acceptAndWait(metadata, event).
        Projection<Long, Counted, String> projection = Projection.<Long, Counted, String>builder(0L)
                .id((metadata, event) -> metadata.getStreamId())
                .on(Counted.class, (state, metadata, event) -> metadata.getPosition())
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "positions", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        feed.acceptAndWait(metadata("live-stream", 99L), new Counted("3"));

        assertThat(repo).containsKey("live-stream");
        assertThat(repo.get("live-stream")).isEqualTo(99L);
    }

    @Test
    void a_live_domain_event_fed_without_metadata_for_a_position_keyed_projection_throws_IllegalStateException() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));

        ConcurrentHashMap<Long, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, Long> repository = ViewStateRepository.create(repo::get, repo::put);
        // Keyed on getPosition(), the accessor that returns null on empty metadata rather than throwing. Before the
        // fix this silently dropped the live event and returned normally instead of surfacing the missing metadata.
        Projection<Integer, Counted, Long> projection = Projection.<Integer, Counted, Long>builder(0)
                .id((metadata, event) -> metadata.getPosition())
                .on(Counted.class, (state, event) -> state + 1)
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "positions-key", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("2")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("would have been skipped silently");
    }

    @Test
    void a_projection_declared_metadata_keyed_but_ignoring_the_metadata_does_not_throw_on_a_plain_live_event() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        // Declared through id(BiFunction), so metadataKeyed() is true, but the key itself never reads the metadata,
        // so it always returns a real id and the metadata guard must never trip for it.
        Projection<Integer, Counted, String> projection = Projection.<Integer, Counted, String>builder(0)
                .id((metadata, event) -> event.eventId())
                .on(Counted.class, (state, event) -> state + 1)
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "ignoring-metadata", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("live-1")));

        assertThat(thrown).isNull();
        assertThat(repo.get("live-1")).isEqualTo(1);
    }

    @Test
    void an_event_keyed_projection_whose_id_returns_null_skips_that_event_and_still_folds_the_rest() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        // id(Function), not id(BiFunction): metadataKeyed() stays false, so a null id here is the documented "skip",
        // not the metadata guard's failure mode.
        Projection<Integer, Counted, String> projection = Projection.<Integer, Counted, String>builder(0)
                .id(event -> event.eventId().equals("skip-me") ? null : "counter")
                .on(Counted.class, (state, event) -> state + 1)
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "skip-null-id", projection, repository, store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("skip-me")));
        feed.acceptAndWait(new Counted("keep-me"));

        assertThat(thrown).isNull();
        assertThat(repo.get("counter")).isEqualTo(1);
    }

    @Test
    void a_hand_written_materialized_view_gets_the_one_argument_form_for_accept_and_wait_event_and_the_metadata_form_for_accept_and_wait_metadata_event() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        List<String> callsReceived = new CopyOnWriteArrayList<>();
        MaterializedView<Counted> view = overloadRecordingView(callsReceived);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "split-overload", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feed.catchUp();

        feed.acceptAndWait(new Counted("plain"));
        feed.acceptAndWait(metadata("s", 1L), new Counted("with-metadata"));

        assertThat(callsReceived).containsExactly("event-only:plain", "metadata:with-metadata");
    }

    @Test
    void a_replayed_event_always_gets_the_metadata_form_never_the_one_argument_form() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        List<String> callsReceived = new CopyOnWriteArrayList<>();
        MaterializedView<Counted> view = overloadRecordingView(callsReceived);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "replay-overload", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        feed.catchUp();

        // A replayed event has a CloudEvent behind it, so it always carries metadata and must take the metadata route.
        // Live and replayed deliveries share one carrier whose metadata is nullable, so this pins that a replayed one is
        // never constructed without it and so can never fall through to the one-argument overload.
        assertThat(callsReceived).containsExactly("metadata:1", "metadata:2");
    }

    @Test
    void an_event_both_replayed_and_delivered_live_during_catch_up_is_folded_once() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);

        // "2" also arrives live before the catch-up completes (the replay-to-live overlap).
        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("2")));
        feed.catchUp();

        assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
        // Deduped by the domain event id: folded once (via the replay), so the count is 2, not 3.
        assertThat(repo.get("counter")).isEqualTo(2);
    }

    // The replay applies the overlapping event and the live copy is suppressed, which is right. What used to go
    // missing with it was the recording. An applied append is written down on a live delivery, so a projection wired
    // to record appends applied the event and never recorded it, and waitUntilApplied kept answering false.
    @Test
    void an_event_both_replayed_and_delivered_live_during_catch_up_is_recorded_as_applied() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        AppendId appendId = store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))))
                .appendId().orElseThrow();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        MaterializedView<Counted> view = Projections.recordingAppliedAppends(
                Projections.materializedView(projection(), repository, "counter"), "counter", appliedAppends);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        // "2" also arrives live before the catch-up completes, carrying the metadata a broker source reads off the
        // message rather than the no-metadata overload the test above uses.
        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(metadataOf(store, "2"), new Counted("2")));
        feed.catchUp();

        assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
        assertThat(repo.get("counter")).isEqualTo(2);
        assertThat(appliedAppends.hasApplied("counter", appendId)).isTrue();
    }

    // Projection.id returning null skips an event, so the replay can deliver an event without applying it. Its live
    // copy is still suppressed as a duplicate of that delivery, and must not record the append, because nothing in
    // the read model came from it.
    @Test
    void an_event_the_replay_skipped_is_not_recorded_as_applied_when_its_live_copy_is_suppressed() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        AppendId appendId = store.write("s", converter.toCloudEvents(List.of(new Counted("1")))).appendId().orElseThrow();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        MaterializedView<Counted> view = Projections.recordingAppliedAppends(
                Projections.materializedView(skippingEveryEvent(), repository, "counter"), "counter", appliedAppends);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        // One copy buffers during the catch-up and one arrives after it, the two moments a copy can be suppressed.
        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(metadataOf(store, "1"), new Counted("1")));
        feed.catchUp();
        feed.acceptAndWait(metadataOf(store, "1"), new Counted("1"));

        assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
        assertThat(repo).isEmpty();
        assertThat(appliedAppends.hasApplied("counter", appendId)).isFalse();
    }

    // A stopped replay discards what a coalescing view buffered. The live copy of an event that replay delivered has
    // to be applied after goLive(), not skipped as a duplicate of a delivery whose work was thrown away.
    @Test
    void an_event_a_stopped_replay_delivered_is_applied_when_its_live_copy_arrives_after_go_live() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        AppendId appendId = store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))))
                .appendId().orElseThrow();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        // A batch larger than the history, so the view writes nothing before the stop discards what it buffered.
        MaterializedView<Counted> view = Projections.recordingAppliedAppends(
                Projections.materializedView(stoppingTheReplayAtTheFirstEvent(feedRef), repository, RetryStrategy.none(), new MaterializedViewOptions(100)),
                "counter", appliedAppends);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feedRef.set(feed);

        feed.catchUp();
        assertThat(repo).isEmpty();

        feed.goLive();
        feed.acceptAndWait(metadataOf(store, "1"), new Counted("1"));

        assertThat(repo.get("counter")).isEqualTo(1);
        assertThat(appliedAppends.hasApplied("counter", appendId)).isTrue();
    }

    // goLive() after a finished catch-up replays nothing. The live copy of an event that replay applied is still
    // suppressed, and its append is still recorded, because the copy reaches the source whose replay applied it.
    @Test
    void go_live_after_a_finished_catch_up_still_records_an_append_whose_live_copy_is_suppressed() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        AppendId appendId = store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))))
                .appendId().orElseThrow();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        AppliedAppendStore appliedAppends = AppliedAppendStore.inMemory();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        MaterializedView<Counted> view = Projections.recordingAppliedAppends(
                Projections.materializedView(projection(), repository, "counter"), "counter", appliedAppends);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();

        feed.catchUp();
        feed.goLive();
        feed.acceptAndWait(metadataOf(store, "2"), new Counted("2"));

        assertThat(repo.get("counter")).isEqualTo(2);
        assertThat(appliedAppends.hasApplied("counter", appendId)).isTrue();
    }

    // catchUp() after goLive() runs a replay on a live feed. Events that arrive live while it runs, a copy of an event
    // the replay already delivered and one it never reads, must reach the read model when the replay is stopped,
    // though a coalescing view throws away everything it buffered during that replay.
    @Test
    void events_that_arrive_live_while_a_replay_runs_on_a_live_feed_are_applied_after_that_replay_is_stopped() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"), new Counted("3"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        List<FutureTask<Void>> fedDuringTheReplay = new CopyOnWriteArrayList<>();
        // A batch larger than the history, so the view writes nothing before the stop discards what it buffered.
        MaterializedView<Counted> view = Projections.materializedView(
                receivingLiveEventsThenStoppingTheReplayAtTheSecondEvent(feedRef, fedDuringTheReplay), repository, RetryStrategy.none(), new MaterializedViewOptions(100));
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feedRef.set(feed);

        feed.goLive();
        feed.catchUp();

        assertThat(fedDuringTheReplay).hasSize(2).allSatisfy(fed -> assertThat(fed).succeedsWithin(Duration.ofSeconds(5)));
        assertThat(repo.get("counter")).isEqualTo(2);
    }

    // The fold of "2" calls catchUp(), and that catch-up replays "1", which cannot start before the fold returns
    @Test
    void catch_up_from_the_feeds_own_live_fold_returns_without_waiting_and_replays_after_that_fold() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2")) {
                feedRef.get().catchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();
        FutureTask<Void> accepting = new FutureTask<>(() -> feed.acceptAndWait(new Counted("2")), null);
        Thread thread = new Thread(accepting, "live-delivery");
        thread.start();

        try {
            assertThat(accepting).succeedsWithin(Duration.ofSeconds(5));
            assertThat(folded).containsExactly("2", "1");
            feed.acceptAndWait(new Counted("3"));
            assertThat(folded).containsExactly("2", "1", "3");
        } finally {
            thread.interrupt();
        }
    }

    // The fold of "2" calls catchUp() during acceptOrDefer. Its replay of "1" runs on a thread of its own, which is held
    // here, so acceptOrDefer returning at all shows it did not wait for the replay or run it.
    @Test
    void accept_or_defer_returns_delivered_before_a_catch_up_its_fold_asked_for_replays_on_another_thread() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicReference<String> replayThread = new AtomicReference<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("2")) {
                feedRef.get().catchUp();
            } else if (event.eventId().equals("1")) {
                replayThread.set(Thread.currentThread().getName());
                replaying.countDown();
                try {
                    releaseReplay.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();
        FutureTask<RoutingOutcome> accepting = new FutureTask<>(() -> feed.acceptOrDefer(new Counted("2")));
        Thread thread = new Thread(accepting, "accept-or-defer-caller");

        try {
            thread.start();

            assertThat(accepting).as("acceptOrDefer while the replay of 1 is held")
                    .succeedsWithin(Duration.ofSeconds(5)).isEqualTo(RoutingOutcome.DELIVERED);
            assertThat(replaying.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(replayThread.get()).isNotEqualTo("accept-or-defer-caller");
            releaseReplay.countDown();
            feed.acceptAndWait(new Counted("3"));
            assertThat(folded).containsExactly("2", "1", "3");
        } finally {
            releaseReplay.countDown();
            thread.interrupt();
        }
    }

    // The fold of "1" stops the running replay and then asks for a catch-up. The replay stops before "2" without
    // writing the marker, and the catch-up the fold asked for replays the whole history once the fold returns.
    @Test
    void catch_up_from_the_feeds_own_fold_after_stop_catch_up_does_not_undo_the_stop_of_the_running_replay() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        AtomicBoolean asked = new AtomicBoolean();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("1") && asked.compareAndSet(false, true)) {
                feedRef.get().stopCatchUp();
                feedRef.get().catchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();
        FutureTask<Void> catchingUp = new FutureTask<>(feed::catchUp, null);
        Thread thread = new Thread(catchingUp, "catch-up");
        thread.start();

        try {
            assertThat(catchingUp).succeedsWithin(Duration.ofSeconds(5));
            assertThat(folded).containsExactly("1", "1", "2");
            assertThat(marker.exists("counter")).isTrue();
        } finally {
            thread.interrupt();
        }
    }

    // The fold of "3" asks for a catch-up and then stops it before it starts. The catch-up replays nothing and writes
    // no marker, and a catch-up asked for after that stop replays the whole history.
    @Test
    void stop_catch_up_from_the_feeds_own_fold_stops_the_catch_up_it_asked_for_before_that_replay_starts() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("3")) {
                feedRef.get().catchUp();
                feedRef.get().stopCatchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();

        feed.acceptAndWait(new Counted("3"));

        assertThat(folded).containsExactly("3");
        assertThat(marker.exists("counter")).isFalse();

        feed.catchUp();

        assertThat(folded).containsExactly("3", "1", "2");
        assertThat(marker.exists("counter")).isTrue();
    }

    // The same with an empty history, where the replay has no event to look for the stop before.
    @Test
    void stop_catch_up_from_the_feeds_own_fold_stops_the_catch_up_it_asked_for_with_an_empty_history() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            feedRef.get().catchUp();
            feedRef.get().stopCatchUp();
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();

        feed.acceptAndWait(new Counted("3"));

        assertThat(folded).containsExactly("3");
        assertThat(marker.exists("counter")).isFalse();

        feed.catchUp();

        assertThat(marker.exists("counter")).isTrue();
    }

    // The fold of "3" asks for a catch-up, stops it and asks again. The second ask comes after the stop, so the
    // catch-up replays the whole history once the fold returns.
    @Test
    void a_catch_up_the_feeds_own_fold_asks_for_after_stopping_the_one_it_asked_for_still_replays() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("3")) {
                feedRef.get().catchUp();
                feedRef.get().stopCatchUp();
                feedRef.get().catchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();

        feed.acceptAndWait(new Counted("3"));

        assertThat(folded).containsExactly("3", "1", "2");
        assertThat(marker.exists("counter")).isTrue();
    }

    // The same with the second ask from the fold of "4" on another thread, while the fold of "3" waits for it.
    @Test
    void a_catch_up_a_fold_on_another_thread_asks_for_after_the_stop_still_replays() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        CountDownLatch stopped = new CountDownLatch(1);
        CountDownLatch askedAgain = new CountDownLatch(1);
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            try {
                if (event.eventId().equals("3")) {
                    feedRef.get().catchUp();
                    feedRef.get().stopCatchUp();
                    stopped.countDown();
                    assertThat(askedAgain.await(5, TimeUnit.SECONDS)).isTrue();
                } else if (event.eventId().equals("4")) {
                    assertThat(stopped.await(5, TimeUnit.SECONDS)).isTrue();
                    feedRef.get().catchUp();
                    askedAgain.countDown();
                }
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();
        FutureTask<Void> first = new FutureTask<>(() -> feed.acceptAndWait(new Counted("3")), null);
        FutureTask<Void> second = new FutureTask<>(() -> feed.acceptAndWait(new Counted("4")), null);
        Thread firstThread = new Thread(first, "fold-3");
        Thread secondThread = new Thread(second, "fold-4");
        firstThread.start();
        secondThread.start();

        try {
            assertThat(first).succeedsWithin(Duration.ofSeconds(5));
            assertThat(second).succeedsWithin(Duration.ofSeconds(5));
            assertThat(folded).containsExactlyInAnyOrder("3", "4", "1", "2");
            assertThat(folded.subList(2, 4)).containsExactly("1", "2");
            assertThat(marker.exists("counter")).isTrue();
        } finally {
            firstThread.interrupt();
            secondThread.interrupt();
        }
    }

    // The fold of "3" asks first but reaches the handover last, since its marker lookup blocks until the fold of "4"
    // has stopped the catch-up and asked again. The ask of "4" came after the stop, so the catch-up still replays.
    @Test
    void a_catch_up_asked_for_after_a_stop_replays_when_an_ask_from_before_the_stop_reaches_the_handover_after_it() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch lookingUpMarker = new CountDownLatch(1);
        CountDownLatch askedAfterStop = new CountDownLatch(1);
        AtomicBoolean blockLookup = new AtomicBoolean();
        CheckpointStorage marker = new InMemoryCheckpointStorage() {
            @Override
            public boolean exists(String subscriptionId) {
                if (Thread.currentThread().getName().equals("fold-3") && blockLookup.compareAndSet(true, false)) {
                    lookingUpMarker.countDown();
                    awaitOrFail(askedAfterStop);
                }
                return super.exists(subscriptionId);
            }
        };
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("3")) {
                blockLookup.set(true);
                feedRef.get().catchUp();
            } else if (event.eventId().equals("4")) {
                awaitOrFail(lookingUpMarker);
                feedRef.get().stopCatchUp();
                feedRef.get().catchUp();
                askedAfterStop.countDown();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();
        FutureTask<Void> first = new FutureTask<>(() -> feed.acceptAndWait(new Counted("3")), null);
        FutureTask<Void> second = new FutureTask<>(() -> feed.acceptAndWait(new Counted("4")), null);
        Thread firstThread = new Thread(first, "fold-3");
        Thread secondThread = new Thread(second, "fold-4");
        firstThread.start();
        secondThread.start();

        try {
            assertThat(first).succeedsWithin(Duration.ofSeconds(5));
            assertThat(second).succeedsWithin(Duration.ofSeconds(5));
            assertThat(folded).containsExactlyInAnyOrder("3", "4", "1", "2");
            assertThat(folded.subList(2, 4)).containsExactly("1", "2");
            assertThat(marker.exists("counter")).isTrue();
        } finally {
            firstThread.interrupt();
            secondThread.interrupt();
        }
    }

    // A stop after both asks stops the one catch-up they asked for.
    @Test
    void stop_catch_up_after_two_asks_from_the_feeds_own_fold_stops_the_catch_up_they_asked_for() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (event.eventId().equals("3")) {
                feedRef.get().catchUp();
                feedRef.get().catchUp();
                feedRef.get().stopCatchUp();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);
        feed.goLive();

        feed.acceptAndWait(new Counted("3"));

        assertThat(folded).containsExactly("3");
        assertThat(marker.exists("counter")).isFalse();
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void a_live_event_not_in_the_replay_is_folded_after_the_catch_up() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);

        // "3" is not in history but arrives live during catch-up; it must not be lost.
        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("3")));
        feed.catchUp();

        assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
        assertThat(repo.get("counter")).isEqualTo(3);
    }

    @Test
    void accept_and_wait_during_the_catch_up_returns_only_once_the_event_is_folded() throws InterruptedException {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create("counter", holdingTheReplayAt("1", folded, replaying, releaseReplay, null),
                Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        Thread catchingUp = new Thread(feed::catchUp, "catch-up");
        catchingUp.start();
        try {
            awaitLatch(replaying);

            AtomicReference<List<String>> foldedWhenAcceptReturned = new AtomicReference<>();
            FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> {
                feed.acceptAndWait(new Counted("live"));
                foldedWhenAcceptReturned.set(List.copyOf(folded));
            });

            assertThat(fed).as("acceptAndWait(..) still waiting while the replay holds its event").isNotDone();
            releaseReplay.countDown();
            catchingUp.join(5_000);
            assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
            assertThat(foldedWhenAcceptReturned.get()).as("what was folded when acceptAndWait(..) returned").containsExactly("1", "live");
        } finally {
            releaseReplay.countDown();
        }
    }

    @Test
    void stopping_the_catch_up_while_accept_and_wait_waits_makes_accept_and_wait_throw_and_folds_nothing_live() throws InterruptedException {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create("counter", holdingTheReplayAt("1", folded, replaying, releaseReplay, null),
                Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        Thread catchingUp = new Thread(feed::catchUp, "catch-up");
        catchingUp.start();
        try {
            awaitLatch(replaying);
            FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("live")));

            feed.stopCatchUp();
            releaseReplay.countDown();
            catchingUp.join(5_000);

            Throwable thrownByAccept = catchThrowable(() -> fed.get(5, TimeUnit.SECONDS));
            assertThat(thrownByAccept).as("what acceptAndWait(..) threw once the catch-up stopped")
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(HandoverMessages.stoppedBeforeApplied("projection feed"));
            assertThat(folded).containsExactly("1");
        } finally {
            releaseReplay.countDown();
        }
    }

    @Test
    void a_catch_up_failing_while_accept_and_wait_waits_makes_accept_and_wait_throw_the_failure() throws InterruptedException {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        IllegalStateException foldFailure = new IllegalStateException("fold failed");
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create("counter", holdingTheReplayAt("1", folded, replaying, releaseReplay, foldFailure),
                Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        AtomicReference<Throwable> thrownByCatchUp = new AtomicReference<>();
        Thread catchingUp = new Thread(() -> thrownByCatchUp.set(catchThrowable(feed::catchUp)), "catch-up");
        catchingUp.start();
        try {
            awaitLatch(replaying);
            FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("live")));

            releaseReplay.countDown();
            catchingUp.join(5_000);

            assertThat(thrownByCatchUp.get()).isSameAs(foldFailure);
            Throwable thrownByAccept = catchThrowable(() -> fed.get(5, TimeUnit.SECONDS));
            assertThat(thrownByAccept).as("what acceptAndWait(..) threw once the catch-up failed")
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(HandoverMessages.catchUpFailed("projection feed"))
                    .hasCauseReference(foldFailure);
            assertThat(folded).isEmpty();
        } finally {
            releaseReplay.countDown();
        }
    }

    // goLive() returning while catchUp() still replayed left the feed refusing live events after the caller was told
    // it is live.
    @Test
    void goLive_while_the_catch_up_replays_returns_only_once_that_replay_has_ended() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create("counter", holdingTheReplayAt("1", folded, replaying, releaseReplay, null),
                Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        Thread catchingUp = new Thread(feed::catchUp, "catch-up");
        catchingUp.start();
        try {
            awaitLatch(replaying);
            FutureTask<Void> wentLive = goLiveWaitingForTheReplay(feed::goLive);

            assertThat(wentLive).as("goLive() while the replay is held").isNotDone();
            releaseReplay.countDown();
            wentLive.get(5, TimeUnit.SECONDS);
            assertThat(feed.acceptOrDefer(EventMetadata.empty(), new Counted("live"))).isEqualTo(RoutingOutcome.DELIVERED);
            assertThat(folded).containsExactly("1", "live");
        } finally {
            releaseReplay.countDown();
            catchingUp.join(5_000);
        }
    }

    @Test
    void goLive_while_the_catch_up_replays_throws_when_that_replay_fails() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        CountDownLatch replaying = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        IllegalStateException foldFailure = new IllegalStateException("fold failed");
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create("counter", holdingTheReplayAt("1", folded, replaying, releaseReplay, foldFailure),
                Filter.all(), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        Thread catchingUp = new Thread(() -> catchThrowable(feed::catchUp), "catch-up");
        catchingUp.start();
        try {
            awaitLatch(replaying);
            FutureTask<Void> wentLive = goLiveWaitingForTheReplay(feed::goLive);

            assertThat(wentLive).as("goLive() while the replay is held").isNotDone();
            releaseReplay.countDown();
            assertThat(catchThrowable(() -> wentLive.get(5, TimeUnit.SECONDS))).as("what goLive() threw once the replay failed")
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(HandoverMessages.catchUpFailed("projection feed"))
                    .hasCauseReference(foldFailure);
            assertThat(feed.refusesPermanently()).isTrue();
        } finally {
            releaseReplay.countDown();
            catchingUp.join(5_000);
        }
    }

    @Test
    void stopping_a_feed_whose_catch_up_never_started_makes_a_waiting_accept_and_wait_throw() {
        InMemoryEventStore store = new InMemoryEventStore();
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, countedConverter(), repo, null);
        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("live")));

        feed.stopCatchUp();

        Throwable thrownByAccept = catchThrowable(() -> fed.get(5, TimeUnit.SECONDS));
        assertThat(thrownByAccept).as("what acceptAndWait(..) threw once the feed stopped")
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(HandoverMessages.stoppedBeforeApplied("projection feed"));
        assertThat(repo).isEmpty();
    }

    // Records every event it folds, and holds the replay at the given event until released. Not replay aware, so it
    // folds each replayed event as the replay delivers it rather than batching them until the replay completes
    private static MaterializedView<Counted> holdingTheReplayAt(String held, List<String> folded, CountDownLatch reached,
                                                               CountDownLatch release, RuntimeException failure) {
        return event -> {
            if (event.eventId().equals(held)) {
                reached.countDown();
                awaitLatch(release);
                if (failure != null) {
                    throw failure;
                }
            }
            folded.add(event.eventId());
        };
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch reached within the timeout").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    @Test
    void a_restart_skips_the_replay_when_the_catchup_marker_exists() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();

        feed("counter", store, converter, repo, marker).catchUp();
        assertThat(repo.get("counter")).isEqualTo(2);

        // Restart: a fresh feed over the same store, repository, and marker. The replay is skipped, so the persisted
        // count is not re-folded (which would double it to 4).
        CatchupProjectionFeed<Counted> restarted = feed("counter", store, converter, repo, marker);
        restarted.catchUp();
        assertThat(repo.get("counter")).isEqualTo(2);

        restarted.acceptAndWait(new Counted("3"));
        assertThat(repo.get("counter")).isEqualTo(3);
    }

    @Test
    void a_checkpoint_another_component_stored_under_the_id_makes_the_catch_up_skip_the_replay() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        marker.save("counter", new StringBasedCheckpoint("resume-token-xyz"));

        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, marker);
        feed.catchUp();

        assertThat(repo.get("counter")).as("nothing replayed").isNull();
        feed.acceptAndWait(new Counted("3"));
        assertThat(repo.get("counter")).isEqualTo(1);
    }

    @Test
    void a_catch_up_asked_from_inside_a_replayed_fold_runs_after_the_replay_finds_the_marker_and_skips() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        List<String> folded = new CopyOnWriteArrayList<>();
        AtomicInteger replays = new AtomicInteger();
        AtomicReference<CatchupProjectionFeed<Counted>> feedRef = new AtomicReference<>();
        AtomicBoolean asked = new AtomicBoolean();
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
        AtomicBoolean markerStoredWhenAsked = new AtomicBoolean();
        MaterializedView<Counted> view = event -> {
            folded.add(event.eventId());
            if (asked.compareAndSet(false, true)) {
                markerStoredWhenAsked.set(marker.exists("counter"));
                feedRef.get().catchUp();
            }
        };
        PositionOrderedReader counting = new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                replays.incrementAndGet();
                return store.readInPositionOrder(filter, range);
            }

            @Override
            public long currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return store.writesPosition();
            }
        };
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", view, Filter.all(), counting, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        feedRef.set(feed);

        feed.catchUp();

        assertThat(folded).containsExactly("1", "2");
        assertThat(markerStoredWhenAsked).as("the marker is stored after the replay, so it is not there when the fold asks").isFalse();
        assertThat(replays).as("one replay read, so the catch-up the fold asked for found the marker and skipped").hasValue(1);
        assertThat(marker.exists("counter")).as("marker stored once the replay finished").isTrue();
    }

    @Test
    void overflowing_the_live_buffer_during_catch_up_fails_loud() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", projection(), repository, store, converter, Counted::eventId, null, new CatchupThenLiveOptions(10, 2));

        FutureTask<Void> first = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("l1")));
        FutureTask<Void> second = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("l2")));
        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("l3")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("buffer overflowed");
        feed.stopCatchUp();
        assertThat(first).failsWithin(Duration.ofSeconds(5));
        assertThat(second).failsWithin(Duration.ofSeconds(5));
    }

    @Test
    void the_live_path_never_encodes_to_a_cloud_event() {
        InMemoryEventStore store = new InMemoryEventStore();
        AtomicInteger toCloudEventCalls = new AtomicInteger();
        AtomicInteger toDomainEventCalls = new AtomicInteger();
        CloudEventConverter<Counted> converter = countingConverter(toCloudEventCalls, toDomainEventCalls);
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        int encodesAfterHistoryWrite = toCloudEventCalls.get();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", store, converter, repo, null);
        feed.catchUp();
        feed.acceptAndWait(new Counted("2"));

        // The catch-up decodes the one replayed event; the live path does neither encode nor decode.
        assertThat(toDomainEventCalls.get()).isEqualTo(1);
        assertThat(toCloudEventCalls.get()).isEqualTo(encodesAfterHistoryWrite);
        assertThat(repo.get("counter")).isEqualTo(2);
    }

    @Test
    void a_reader_that_does_not_write_positions_fails_fast_at_construction() {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CloudEventConverter<Counted> converter = countedConverter();
        PositionOrderedReader reader = positionlessReader();

        Throwable thrown = catchThrowable(() ->
                CatchupProjectionFeed.create("counter", projection(), repository, reader, converter, Counted::eventId, null));

        assertThat(thrown).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("writesPosition");
    }

    @Test
    void a_catch_up_failure_makes_accept_and_wait_fail_fast_instead_of_buffering() {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CloudEventConverter<Counted> converter = countedConverter();
        PositionOrderedReader reader = failingReader();

        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", projection(), repository, reader, converter, Counted::eventId, null);
        feed.liveFeedReady();

        Throwable replayFailure = catchThrowable(feed::catchUp);
        assertThat(replayFailure).isInstanceOf(IllegalStateException.class).hasMessageContaining("replay boom");

        Throwable thrown = catchThrowable(() -> feed.acceptAndWait(new Counted("x")));

        assertThat(thrown).isInstanceOf(IllegalStateException.class).hasMessageContaining("Catch-up failed");
    }

    @Test
    void go_live_delivers_buffered_events_without_ever_reading_history() {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        // Throws if replay() is ever called, so a passing test proves goLive() never reads history.
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", projection(), repository, failingReader(), countedConverter(), Counted::eventId, null);

        FutureTask<Void> fed = feedWaitingForTheCatchUp(() -> feed.acceptAndWait(new Counted("1")));
        feed.goLive();

        assertThat(fed).succeedsWithin(Duration.ofSeconds(5));
        assertThat(repo.get("counter")).isEqualTo(1);

        feed.acceptAndWait(new Counted("2"));
        assertThat(repo.get("counter")).isEqualTo(2);
    }

    @Test
    void go_live_writes_no_completion_marker_so_a_later_catch_up_still_replays_history() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"), new Counted("2"))));
        InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();

        feed("counter", store, converter, new ConcurrentHashMap<>(), marker).goLive();

        assertThat(marker.exists("counter")).isFalse();

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        feed("counter", store, converter, repo, marker).catchUp();

        assertThat(repo.get("counter")).isEqualTo(2);
    }

    @Test
    void calling_go_live_twice_is_harmless() {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feed = feed("counter", new InMemoryEventStore(), countedConverter(), repo, null);

        feed.goLive();
        feed.acceptAndWait(new Counted("1"));
        feed.goLive();
        feed.acceptAndWait(new Counted("2"));

        assertThat(repo.get("counter")).isEqualTo(2);
    }

    @Test
    void a_null_event_id_fails_fast_instead_of_silently_dropping() {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));

        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(
                "counter", projection(), repository, store, converter, event -> null, null);
        feed.liveFeedReady();

        Throwable thrown = catchThrowable(feed::catchUp);

        assertThat(thrown).isInstanceOf(NullPointerException.class).hasMessageContaining("eventId function returned null");
    }

    // --- helpers ---

    private static EventMetadata metadata(String streamId, long position) {
        Map<String, Object> data = new HashMap<>();
        data.put(OccurrentCloudEventExtension.STREAM_ID, streamId);
        data.put(OccurrentCloudEventExtension.POSITION, position);
        return new EventMetadata(data);
    }

    private static CatchupProjectionFeed<Counted> feed(String id, InMemoryEventStore store, CloudEventConverter<Counted> converter,
                                                             Map<String, Integer> repo, CheckpointStorage marker) {
        ViewStateRepository<Integer, String> repository = ViewStateRepository.create(repo::get, repo::put);
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(id, projection(), repository, store, converter, Counted::eventId, marker);
        feed.liveFeedReady();
        return feed;
    }

    // The stored CloudEvent's metadata, which is where the append id lives, so a live copy fed here carries what a
    // broker source would have read off the message.
    private static EventMetadata metadataOf(InMemoryEventStore store, String eventId) {
        try (Stream<CloudEvent> events = store.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            return events.filter(event -> event.getId().equals(eventId))
                    .findFirst()
                    .map(EventMetadata::from)
                    .orElseThrow();
        }
    }

    private static Projection<Integer, Counted, String> projection() {
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> "counter")
                .on(Counted.class, (state, event) -> state + 1)
                .build();
    }

    // Stops the replay from inside the first event's id lookup, so that event is buffered and then discarded.
    private static Projection<Integer, Counted, String> stoppingTheReplayAtTheFirstEvent(AtomicReference<CatchupProjectionFeed<Counted>> feed) {
        AtomicBoolean stopped = new AtomicBoolean();
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> {
                    if (stopped.compareAndSet(false, true)) {
                        feed.get().stopCatchUp();
                    }
                    return "counter";
                })
                .on(Counted.class, (state, event) -> state + 1)
                .build();
    }

    // While the replay reads its second event, the feed receives two live events, a copy of the first event and one
    // the replay never reads, and the replay is then stopped. Fed from their own threads, since each waits for the
    // drain this replay's thread runs once it stops.
    private static Projection<Integer, Counted, String> receivingLiveEventsThenStoppingTheReplayAtTheSecondEvent(
            AtomicReference<CatchupProjectionFeed<Counted>> feed, List<FutureTask<Void>> fed) {
        AtomicInteger lookups = new AtomicInteger();
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> {
                    if (lookups.incrementAndGet() == 2) {
                        fed.add(feedWaitingForTheCatchUp(() -> feed.get().acceptAndWait(new Counted("1"))));
                        fed.add(feedWaitingForTheCatchUp(() -> feed.get().acceptAndWait(new Counted("live"))));
                        feed.get().stopCatchUp();
                    }
                    return "counter";
                })
                .on(Counted.class, (state, event) -> state + 1)
                .build();
    }

    // acceptAndWait(..) returns only once the catch-up has folded the event, so an event fed ahead of the catch-up comes from
    // its own thread, already waiting in the buffer when this returns
    // A waiting acceptAndWait(..) parks in Object.wait()
    private static FutureTask<Void> feedWaitingForTheCatchUp(Runnable accept) {
        return startedAndWaiting(accept, "live-delivery", "acceptAndWait(..)");
    }

    // A goLive() waiting for the replay parks in Object.wait() too
    private static FutureTask<Void> goLiveWaitingForTheReplay(Runnable goLive) {
        return startedAndWaiting(goLive, "go-live", "goLive()");
    }

    private static FutureTask<Void> startedAndWaiting(Runnable call, String threadName, String what) {
        FutureTask<Void> calling = new FutureTask<>(call, null);
        Thread thread = new Thread(calling, threadName);
        thread.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            if (!thread.isAlive()) {
                fail(what + " ended without waiting");
            }
            if (System.nanoTime() > deadline) {
                fail(what + " did not start waiting within 5 seconds, it is " + thread.getState());
            }
            Thread.onSpinWait();
        }
        return calling;
    }

    private static Projection<Integer, Counted, String> skippingEveryEvent() {
        return Projection.<Integer, Counted, String>builder(0)
                .id(event -> null)
                .on(Counted.class, (state, event) -> state + 1)
                .build();
    }

    private static CloudEventConverter<Counted> countedConverter() {
        return countingConverter(new AtomicInteger(), new AtomicInteger());
    }

    private static CloudEventConverter<Counted> countingConverter(AtomicInteger toCloudEvent, AtomicInteger toDomainEvent) {
        return new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(Counted domainEvent) {
                toCloudEvent.incrementAndGet();
                return CloudEventBuilder.v1()
                        .withId(domainEvent.eventId())
                        .withSource(SOURCE)
                        .withType("Counted")
                        .build();
            }

            @Override
            public Counted toDomainEvent(CloudEvent cloudEvent) {
                toDomainEvent.incrementAndGet();
                return new Counted(cloudEvent.getId());
            }

            @Override
            public String getCloudEventType(Class<? extends Counted> type) {
                return "Counted";
            }
        };
    }

    private static PositionOrderedReader positionlessReader() {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return Stream.empty();
            }

            @Override
            public long currentPosition() {
                return 0;
            }

            @Override
            public boolean writesPosition() {
                return false;
            }
        };
    }

    private static PositionOrderedReader failingReader() {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                throw new IllegalStateException("replay boom");
            }

            @Override
            public long currentPosition() {
                return 0;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    record Counted(String eventId) {
    }

    // Implements both MaterializedView overloads differently, so a test can tell which route a delivery took.
    private static MaterializedView<Counted> overloadRecordingView(List<String> callsReceived) {
        return new MaterializedView<>() {
            @Override
            public void update(Counted event) {
                callsReceived.add("event-only:" + event.eventId());
            }

            @Override
            public void update(EventMetadata metadata, Counted event) {
                callsReceived.add("metadata:" + event.eventId());
            }
        };
    }

    private static final class ReplayAwareView implements MaterializedView<Counted>, ReplayAware {
        private final List<String> calls;
        private Runnable onUpdate = () -> {
        };
        private Runnable onReplayStarted = () -> {
        };

        private ReplayAwareView(List<String> calls) {
            this.calls = calls;
        }

        @Override
        public void update(Counted event) {
            calls.add("update:" + event.eventId());
            onUpdate.run();
        }

        @Override
        public void update(EventMetadata metadata, Counted event) {
            update(event);
        }

        @Override
        public void replayStarted() {
            calls.add("replayStarted");
            onReplayStarted.run();
        }

        @Override
        public void replayCompleted() {
            calls.add("replayCompleted");
        }

        @Override
        public void replayAbandoned() {
            calls.add("replayAbandoned");
        }
    }
}
