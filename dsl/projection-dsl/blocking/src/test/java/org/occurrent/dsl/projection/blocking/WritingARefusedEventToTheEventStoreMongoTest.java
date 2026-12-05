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

import com.mongodb.ConnectionString;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.service.blocking.ApplicationService;
import org.occurrent.application.service.blocking.ExecuteOptions;
import org.occurrent.application.service.blocking.generic.GenericApplicationService;
import org.occurrent.application.service.spring.SpringTransactionExecutor;
import org.occurrent.dsl.projection.Projection;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.mongodb.spring.blocking.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.blocking.SpringMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.HandoverMessages;
import org.occurrent.subscription.mongodb.spring.blocking.SpringMongoSubscriptionModel;
import org.occurrent.subscription.synchronous.blocking.SynchronousSubscriptionModel;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * What the documentation section "Writing a refused event to the event store" claims, shown on a real MongoDB event
 * store: that a refusal inside a transaction rolls the derived event back so nothing is stored, and that a subscription
 * model running on its own threads waits for a feed that is not live and the feed applies the event once.
 */
@Testcontainers
@Timeout(120)
@DisplayNameGeneration(ReplaceUnderscores.class)
class WritingARefusedEventToTheEventStoreMongoTest {

    private static final URI SOURCE = URI.create("urn:occurrent:test");
    private static final String COLLECTION = "events";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flush = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private MongoClient mongoClient;
    private MongoTemplate mongoTemplate;
    private MongoTransactionManager transactionManager;
    private SpringMongoEventStore eventStore;
    private CloudEventConverter<Counted> converter;

    @BeforeEach
    void initialize() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + "." + COLLECTION);
        mongoClient = MongoClients.create(connectionString);
        SimpleMongoClientDatabaseFactory databaseFactory = new SimpleMongoClientDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase()));
        transactionManager = new MongoTransactionManager(databaseFactory);
        mongoTemplate = new MongoTemplate(databaseFactory);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName(COLLECTION)
                .transactionConfig(transactionManager)
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .withStreamPosition()
                .build();
        eventStore = new SpringMongoEventStore(mongoTemplate, config);
        converter = countedConverter();
    }

    @AfterEach
    void closeClient() {
        mongoClient.close();
    }

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void an_execute_in_a_transaction_from_a_replayed_projection_that_a_synchronous_subscription_passes_on_to_a_feed_that_is_not_live_throws_the_refusal_and_stores_nothing_every_time_it_is_executed() {
        // Given
        eventStore.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        List<String> foldedByB = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> feedB = feed("none", "counter-b", foldedByB, event -> {
        });
        SynchronousSubscriptionModel subscriptions = new SynchronousSubscriptionModel();
        subscriptions.subscribe("pass-on-to-feed-b", null, StartAt.now(), event -> feedB.acceptAndWait(converter.toDomainEvent(event)));
        ApplicationService<Counted> applicationService = GenericApplicationService.<Counted>builder(eventStore, converter)
                .synchronousSubscriptions(subscriptions)
                .transactionExecutor(new SpringTransactionExecutor(transactionManager))
                .build();
        AtomicReference<Throwable> first = new AtomicReference<>();
        AtomicReference<Throwable> second = new AtomicReference<>();
        AtomicReference<List<String>> storedAfterFirst = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feed("1", "counter-a", new CopyOnWriteArrayList<>(), event -> {
            String stream = "derived-from-" + event.eventId();
            first.set(catchThrowable(() -> applicationService.execute(stream, ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of())));
            storedAfterFirst.set(eventStore.read(stream).events().map(CloudEvent::getId).toList());
            second.set(catchThrowable(() -> applicationService.execute(stream, ExecuteOptions.empty(), events -> events.isEmpty() ? List.of(new Counted("d1")) : List.of())));
        });

        // When
        feedA.catchUp();

        // Then
        assertThat(first.get()).as("first execute").isInstanceOf(IllegalStateException.class).hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
        assertThat(storedAfterFirst.get()).as("stored after the first execute").isEmpty();
        assertThat(second.get()).as("second execute").isInstanceOf(IllegalStateException.class).hasMessage(HandoverMessages.acceptedFromAnotherHandover("projection feed"));
        assertThat(eventStore.read("derived-from-1").events().map(CloudEvent::getId)).as("stored after the second execute").isEmpty();
        assertThat(foldedByB).as("feed B still lacks the event").isEmpty();
    }

    @Test
    @Timeout(value = 90, unit = TimeUnit.SECONDS)
    void a_spring_mongo_subscription_that_feeds_a_feed_that_is_not_live_waits_for_its_catch_up_and_the_feed_applies_the_derived_event_once() throws Exception {
        // Given
        eventStore.write("s", converter.toCloudEvents(List.of(new Counted("1"))));
        SpringMongoSubscriptionModel subscriptionModel = new SpringMongoSubscriptionModel(mongoTemplate, COLLECTION, TimeRepresentation.RFC_3339_STRING);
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
                ViewStateRepository.create(repoB::get, repoB::put), eventStore, converter, Counted::eventId, new InMemoryCheckpointStorage());
        feedB.liveFeedReady();
        AtomicBoolean subscriptionCalledFeedB = new AtomicBoolean();
        AtomicBoolean subscriptionReturnedFromFeedB = new AtomicBoolean();
        AtomicReference<Throwable> thrownByAcceptAndWait = new AtomicReference<>();
        Subscription subscription = subscriptionModel.subscribe("pass-on-to-feed-b", StartAt.now(), event -> {
            if (event.getId().equals("d1")) {
                subscriptionCalledFeedB.set(true);
                try {
                    feedB.acceptAndWait(converter.toDomainEvent(event));
                } catch (Throwable t) {
                    thrownByAcceptAndWait.set(t);
                } finally {
                    subscriptionReturnedFromFeedB.set(true);
                }
            }
        });
        AtomicReference<Throwable> writeByA = new AtomicReference<>();
        CatchupProjectionFeed<Counted> feedA = feed("1", "counter-a", new CopyOnWriteArrayList<>(),
                event -> writeByA.set(catchThrowable(() -> eventStore.write("derived-from-" + event.eventId(), WriteCondition.streamVersionEq(0),
                        converter.toCloudEvents(List.of(new Counted("d1")))))));

        FutureTask<Void> catchingUpB = new FutureTask<>(feedB::catchUp, null);
        Thread bThread = new Thread(catchingUpB, "feed-b-catch-up");
        try {
            assertThat(subscription.waitUntilStarted(Duration.ofSeconds(20))).as("the subscription never started").isTrue();
            bThread.start();
            awaitOrFail(bReplayingTheLastEvent);

            // When
            feedA.catchUp();
            await().atMost(Duration.ofSeconds(30)).untilTrue(subscriptionCalledFeedB);

            // Then
            assertThat(writeByA.get()).as("write from feed A's replayed projection").isNull();
            assertThat(subscriptionReturnedFromFeedB).as("the subscription is still waiting while feed B is not live").isFalse();

            releaseB.countDown();
            await().atMost(Duration.ofSeconds(30)).untilTrue(subscriptionReturnedFromFeedB);
            assertThat(thrownByAcceptAndWait.get()).as("what acceptAndWait threw").isNull();
            assertThat(catchingUpB).succeedsWithin(Duration.ofSeconds(10));
            assertThat(feedB.isReadyForLiveDelivery()).as("feed B is live").isTrue();
            assertThat(foldedByB).as("what feed B folded").containsExactlyInAnyOrder("1", "d1");
            assertThat(repoB.get("counter-b")).as("feed B's read model").isEqualTo(2);
        } finally {
            releaseB.countDown();
            bThread.interrupt();
            subscriptionModel.shutdown();
        }
    }

    // A feed over the Mongo store whose projection records the id of every event it folds and runs onTrigger when it folds the triggering one
    private CatchupProjectionFeed<Counted> feed(String triggeringEventId, String feedId, List<String> folded, Consumer<Counted> onTrigger) {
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
        CatchupProjectionFeed<Counted> feed = CatchupProjectionFeed.create(feedId, projection, ViewStateRepository.create(repo::get, repo::put), eventStore, converter, Counted::eventId, null);
        feed.liveFeedReady();
        return feed;
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            assertThat(latch.await(20, TimeUnit.SECONDS)).isTrue();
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
                        .withTime(OffsetDateTime.now())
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
