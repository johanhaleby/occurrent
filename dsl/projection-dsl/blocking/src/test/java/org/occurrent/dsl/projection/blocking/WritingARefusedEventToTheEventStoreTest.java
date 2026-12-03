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
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.WriteConditionNotFulfilledException;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.occurrent.subscription.synchronous.blocking.SynchronousSubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * What the documentation section "Writing a refused event to the event store" claims, shown on the in-memory event
 * store. The section is what {@link HandoverMessages#acceptedFromOwnDelivery(String)} and
 * {@link HandoverMessages#acceptedFromAnotherHandover(String)} link to. The stream a derived event is written to is named
 * after the code and the triggering event's id, never after the feed.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class WritingARefusedEventToTheEventStoreTest {

    private static final URI SOURCE = URI.create("urn:occurrent:test");

    // Recipe 1, one write of everything derived from a triggering event

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void one_conditional_write_of_everything_derived_from_a_triggering_event_stores_it_all_and_a_second_write_on_the_same_condition_gets_write_condition_not_fulfilled() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        AtomicReference<Throwable> firstWrite = new AtomicReference<>();
        AtomicReference<Throwable> secondWrite = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(), event -> {
            List<CloudEvent> derived = converter.toCloudEvents(List.of(new Counted("d1"), new Counted("d2")));
            String stream = "derived-from-" + event.eventId();
            firstWrite.set(catchThrowable(() -> store.write(stream, WriteCondition.streamVersionEq(0), derived)));
            secondWrite.set(catchThrowable(() -> store.write(stream, WriteCondition.streamVersionEq(0), derived)));
        });

        // When
        feedA.catchUp();

        // Then
        assertThat(firstWrite.get()).as("first write").isNull();
        assertThat(secondWrite.get()).as("second write on the same condition").isInstanceOf(WriteConditionNotFulfilledException.class);
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("the stream named after the triggering event").containsExactly("d1", "d2");
        assertThat(store.read("counter-a-1").events().map(CloudEvent::getId)).as("a stream named after the feed").isEmpty();
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void a_rebuild_of_the_writing_projection_under_a_new_feed_id_writes_the_same_stream_name_and_stores_nothing_twice() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        AtomicReference<Throwable> writeByOriginal = new AtomicReference<>();
        AtomicReference<Throwable> writeByRebuild = new AtomicReference<>();
        CatchupProjectionFeed<Counted> original = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(),
                event -> writeByOriginal.set(catchThrowable(() -> writeDerivedFrom(event, store, converter))));
        CatchupProjectionFeed<Counted> rebuild = feedTriggeredBy("1", "counter-a-rebuilt", store, converter, new CopyOnWriteArrayList<>(),
                event -> writeByRebuild.set(catchThrowable(() -> writeDerivedFrom(event, store, converter))));
        original.catchUp();

        // When
        rebuild.catchUp();

        // Then
        assertThat(writeByOriginal.get()).as("write by the original feed").isNull();
        assertThat(writeByRebuild.get()).as("write by the rebuilt feed").isInstanceOf(WriteConditionNotFulfilledException.class);
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("the derived stream").containsExactly("d1", "d2");
        try (Stream<CloudEvent> everything = store.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            assertThat(everything.map(CloudEvent::getId)).as("everything in the store").containsExactlyInAnyOrder("1", "d1", "d2");
        }
    }

    // Recipe 2, the application service without synchronous subscriptions

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void executing_a_decision_that_derives_an_event_only_when_the_stream_is_empty_a_second_time_finds_the_event_writes_nothing_and_returns_normally() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        ApplicationService<Counted> applicationService = GenericApplicationService.<Counted>builder(store, converter).build();

        // When
        Throwable first = catchThrowable(() -> applicationService.execute("derived-from-1", ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of()));
        Throwable second = catchThrowable(() -> applicationService.execute("derived-from-1", ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of()));

        // Then
        assertThat(first).as("first execute").isNull();
        assertThat(second).as("second execute").isNull();
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).containsExactly("d1");
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void executing_the_same_decision_again_after_an_execute_that_threw_once_it_had_stored_the_event_writes_nothing_and_returns_normally() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        AtomicInteger deliveries = new AtomicInteger();
        SynchronousSubscriptionModel subscriptions = new SynchronousSubscriptionModel();
        subscriptions.subscribe("fails-on-the-first-delivery", null, StartAt.now(), event -> {
            if (deliveries.incrementAndGet() == 1) {
                throw new IllegalStateException("subscription failed after the event was stored");
            }
        });
        ApplicationService<Counted> applicationService = GenericApplicationService.<Counted>builder(store, converter)
                .synchronousSubscriptions(subscriptions)
                .build();
        Throwable first = catchThrowable(() -> applicationService.execute("derived-from-1", ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of()));

        // When
        Throwable second = catchThrowable(() -> applicationService.execute("derived-from-1", ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of()));

        // Then
        assertThat(first).as("first execute").hasMessage("subscription failed after the event was stored");
        assertThat(second).as("second execute").isNull();
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("stored").containsExactly("d1");
        assertThat(deliveries.get()).as("deliveries to the subscription").isEqualTo(1);
    }

    // Recipe 3, a subscription model that runs subscriptions on its own threads

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS)
    void a_subscription_on_the_in_memory_subscription_model_that_feeds_a_feed_that_is_not_live_waits_for_its_catch_up_and_the_feed_applies_the_derived_event_once() throws Exception {
        // Given
        InMemorySubscriptionModel subscriptionModel = new InMemorySubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(subscriptionModel);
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
        CatchupProjectionFeed<Counted> feedB = CatchupProjectionFeed.create("counter-b", holdingProjection,
                ViewStateRepository.create(repoB::get, repoB::put), store, converter, Counted::eventId, new InMemoryCheckpointStorage());
        feedB.liveFeedReady();
        CountDownLatch subscriptionCalledFeedB = new CountDownLatch(1);
        CountDownLatch subscriptionReturnedFromFeedB = new CountDownLatch(1);
        AtomicReference<Throwable> thrownByAcceptAndWait = new AtomicReference<>();
        subscriptionModel.subscribe("pass-on-to-feed-b", null, StartAt.now(), event -> {
            if (event.getId().equals("d1")) {
                subscriptionCalledFeedB.countDown();
                try {
                    feedB.acceptAndWait(converter.toDomainEvent(event));
                } catch (Throwable t) {
                    thrownByAcceptAndWait.set(t);
                } finally {
                    subscriptionReturnedFromFeedB.countDown();
                }
            }
        });
        AtomicReference<Throwable> writeByA = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(),
                event -> writeByA.set(catchThrowable(() -> writeDerivedFrom(event, store, converter))));

        FutureTask<Void> catchingUpB = new FutureTask<>(feedB::catchUp, null);
        Thread bThread = new Thread(catchingUpB, "feed-b-catch-up");
        try {
            bThread.start();
            awaitOrFail(bReplayingTheLastEvent);

            // When
            feedA.catchUp();
            awaitOrFail(subscriptionCalledFeedB);

            // Then
            assertThat(writeByA.get()).as("write from feed A's replayed projection").isNull();
            assertThat(subscriptionReturnedFromFeedB.getCount()).as("the subscription is still waiting while feed B is not live").isEqualTo(1);

            releaseB.countDown();
            awaitOrFail(subscriptionReturnedFromFeedB);
            assertThat(thrownByAcceptAndWait.get()).as("what acceptAndWait threw").isNull();
            assertThat(catchingUpB).succeedsWithin(Duration.ofSeconds(5));
            assertThat(foldedByB).as("what feed B folded").containsExactlyInAnyOrder("1", "d1");
            assertThat(repoB.get("counter-b")).as("feed B's read model").isEqualTo(2);
        } finally {
            releaseB.countDown();
            bThread.interrupt();
            subscriptionModel.shutdown();
        }
    }

    @Test
    @Timeout(value = 20, unit = TimeUnit.SECONDS)
    void a_subscription_on_the_in_memory_subscription_model_that_feeds_the_derived_event_back_to_the_writing_feed_waits_for_its_catch_up_and_the_feed_applies_it_once() {
        // Given
        InMemorySubscriptionModel subscriptionModel = new InMemorySubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(subscriptionModel);
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> foldedByA = new CopyOnWriteArrayList<>();
        CountDownLatch subscriptionCalledFeedA = new CountDownLatch(1);
        CountDownLatch subscriptionReturnedFromFeedA = new CountDownLatch(1);
        AtomicReference<Throwable> thrownByAcceptAndWait = new AtomicReference<>();
        AtomicReference<Throwable> writeByA = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, foldedByA, event -> {
            writeByA.set(catchThrowable(() -> writeDerivedFrom(event, store, converter)));
            awaitOrFail(subscriptionCalledFeedA);
        });
        subscriptionModel.subscribe("feed-the-derived-event-back-to-feed-a", null, StartAt.now(), event -> {
            if (event.getId().equals("d1")) {
                subscriptionCalledFeedA.countDown();
                try {
                    feedA.acceptAndWait(converter.toDomainEvent(event));
                } catch (Throwable t) {
                    thrownByAcceptAndWait.set(t);
                } finally {
                    subscriptionReturnedFromFeedA.countDown();
                }
            }
        });

        try {
            // When
            feedA.catchUp();
            awaitOrFail(subscriptionReturnedFromFeedA);

            // Then
            assertThat(writeByA.get()).as("write from feed A's replayed projection").isNull();
            assertThat(thrownByAcceptAndWait.get()).as("what acceptAndWait threw").isNull();
            assertThat(feedA.isReadyForLiveDelivery()).as("feed A is live").isTrue();
            assertThat(foldedByA).as("what feed A folded").containsExactlyInAnyOrder("1", "d1");
        } finally {
            subscriptionModel.shutdown();
        }
    }

    // Recipe 1 against a push subscription model that the store calls on the writing thread

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void a_write_of_two_events_from_a_replayed_projection_throws_the_refusal_after_storing_both_and_the_push_model_stops_before_handing_the_second_event_to_its_consumer() {
        // Given
        PushSubscriptionModel pushModel = new PushSubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(pushModel::accept);
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        CatchupProjectionFeed<Counted> feedB = feedTriggeredBy("none", "counter-b", store, converter, new CopyOnWriteArrayList<>(), event -> {
        });
        List<String> recordedBySubscription = new CopyOnWriteArrayList<>();
        pushModel.subscribe("records-then-passes-events-on-to-feed-b", event -> {
            recordedBySubscription.add(event.getId());
            feedB.acceptAndWait(converter.toDomainEvent(event));
        });
        AtomicReference<Throwable> thrownByWrite = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(),
                event -> thrownByWrite.set(catchThrowable(() -> writeDerivedFrom(event, store, converter))));

        // When
        feedA.catchUp();

        // Then
        assertThat(thrownByWrite.get()).as("what the write threw")
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("stored").containsExactly("d1", "d2");
        assertThat(recordedBySubscription).as("what the subscription got before the model stopped").containsExactly("d1");
    }

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void the_same_write_from_a_replayed_projection_does_not_throw_and_hands_both_events_to_the_consumer_when_the_feed_it_passes_them_on_to_is_live() {
        // Given
        PushSubscriptionModel pushModel = new PushSubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(pushModel::accept);
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> feedB = feedTriggeredBy("none", "counter-b", store, converter, foldedByB, event -> {
        });
        feedB.catchUp();
        List<String> recordedBySubscription = new CopyOnWriteArrayList<>();
        pushModel.subscribe("records-then-passes-events-on-to-feed-b", event -> {
            recordedBySubscription.add(event.getId());
            feedB.acceptAndWait(converter.toDomainEvent(event));
        });
        AtomicReference<Throwable> thrownByWrite = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(),
                event -> thrownByWrite.set(catchThrowable(() -> writeDerivedFrom(event, store, converter))));

        // When
        feedA.catchUp();

        // Then
        assertThat(thrownByWrite.get()).as("what the write threw").isNull();
        assertThat(recordedBySubscription).as("what the subscription got").containsExactly("d1", "d2");
        assertThat(foldedByB).as("what feed B folded").containsExactly("1", "d1", "d2");
    }

    // Recipe 2 against a synchronous subscription, with no transaction executor

    @Test
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void an_execute_from_a_replayed_projection_that_a_synchronous_subscription_passes_on_to_a_feed_that_is_not_live_throws_the_refusal_and_executing_again_stores_nothing_more_and_returns_normally() {
        // Given
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEventConverter<Counted> converter = countedConverter();
        store.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        ConcurrentHashMap<String, Integer> repoB = new ConcurrentHashMap<>();
        CatchupProjectionFeed<Counted> feedB = feedTriggeredBy("none", "counter-b", store, converter, foldedByB, event -> {
        });
        SynchronousSubscriptionModel subscriptions = new SynchronousSubscriptionModel();
        subscriptions.subscribe("pass-on-to-feed-b", null, StartAt.now(), event -> feedB.acceptAndWait(converter.toDomainEvent(event)));
        ApplicationService<Counted> applicationService = GenericApplicationService.<Counted>builder(store, converter)
                .synchronousSubscriptions(subscriptions)
                .build();
        AtomicReference<Throwable> first = new AtomicReference<>();
        AtomicReference<Throwable> second = new AtomicReference<>();
        AtomicReference<List<String>> storedAfterFirst = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feedTriggeredBy("1", "counter-a", store, converter, new CopyOnWriteArrayList<>(), event -> {
            String stream = "derived-from-" + event.eventId();
            first.set(catchThrowable(() -> applicationService.execute(stream, ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of())));
            storedAfterFirst.set(store.read(stream).events().map(CloudEvent::getId).toList());
            second.set(catchThrowable(() -> applicationService.execute(stream, ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of())));
        });

        // When
        feedA.catchUp();

        // Then
        assertThat(first.get()).as("first execute").isInstanceOf(IllegalStateException.class).hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
        assertThat(storedAfterFirst.get()).as("stored by the execute that threw").containsExactly("d1");
        assertThat(second.get()).as("second execute").isNull();
        assertThat(store.read("derived-from-1").events().map(CloudEvent::getId)).as("stored after the second execute").containsExactly("d1");
        assertThat(foldedByB).as("feed B still lacks the event").isEmpty();
        assertThat(repoB).isEmpty();
    }

    private static void writeDerivedFrom(Counted triggering, InMemoryEventStore store, CloudEventConverter<Counted> converter) {
        store.write("derived-from-" + triggering.eventId(), WriteCondition.streamVersionEq(0),
                converter.toCloudEvents(List.of(new Counted("d1"), new Counted("d2"))));
    }

    // A feed whose projection counts every event it folds, records the id of each, and runs onTrigger when it folds the triggering one
    private static CatchupProjectionFeed<Counted> feedTriggeredBy(String triggeringEventId, String feedId, InMemoryEventStore store,
                                                                   CloudEventConverter<Counted> converter, List<String> folded,
                                                                   Consumer<Counted> onTrigger) {
        ConcurrentHashMap<String, Integer> repo = new ConcurrentHashMap<>();
        Projection<Integer, Counted, String> projection = Projection.<Integer, Counted, String>builder(0)
                .id(event -> feedId)
                .on(Counted.class, (state, event) -> {
                    folded.add(event.eventId());
                    if (event.eventId().equals(triggeringEventId)) {
                        onTrigger.accept(event);
                    }
                    return state + 1;
                })
                .build();
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(feedId, projection, ViewStateRepository.create(repo::get, repo::put), store, converter, Counted::eventId, null);
        feed.liveFeedReady();
        return feed;
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEventConverter<Counted> countedConverter() {
        return new CloudEventConverter<>() {
            @Override
            public CloudEvent toCloudEvent(Counted domainEvent) {
                return CloudEventBuilder.v1()
                        .withId(domainEvent.eventId())
                        .withSource(SOURCE)
                        .withType("Counted")
                        .build();
            }

            @Override
            public Counted toDomainEvent(CloudEvent cloudEvent) {
                return new Counted(cloudEvent.getId());
            }

            @Override
            public String getCloudEventType(Class<? extends Counted> type) {
                return "Counted";
            }
        };
    }

    record Counted(String eventId) {
    }
}
