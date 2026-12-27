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

package org.occurrent.dsl.projection.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.dsl.projection.reactor.ResumePositionFixtures.Counted;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.cloudevents.core.builder.CloudEventBuilder.v1;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.dsl.projection.reactor.ResumePositionFixtures.converter;
import static org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING;

/**
 * Checks the restart contract that the {@link CatchupProjectionFeed} class javadoc states, on MongoDB. An append
 * reserves a position before the previous catch-up reads the head of the store and commits after that catch-up has
 * stored its marker, so the marker covers the position. The restarted catch-up doesn't apply the event. The restart
 * gets it because the feeder delivers it again. Every start is a fresh feed over the same store and marker storage,
 * which is what a restart is.
 */
@Testcontainers
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupProjectionFeedRestartGetsAnEventReservedBelowTheMarkerFromTheLiveSourceTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final String FEED_ID = "reserved-below-the-marker";

    @Container
    private static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private final InMemoryCheckpointStorage marker = new InMemoryCheckpointStorage();
    private MongoClient mongoClient;
    private ReactorMongoEventStore eventStore;
    private TransactionalOperator callerTransaction;

    @BeforeEach
    void create_event_store() {
        // A database of its own, so every test starts with the position counter at 0
        String database = "reserved_below_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl(database));
        mongoClient = MongoClients.create(connectionString);
        SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(mongoClient, requireNonNull(connectionString.getDatabase()));
        ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(factory);
        EventStoreConfig config = new EventStoreConfig.Builder()
                .eventStoreCollectionName("events")
                .transactionConfig(transactionManager)
                .timeRepresentation(RFC_3339_STRING)
                .build();
        eventStore = new ReactorMongoEventStore(new ReactiveMongoTemplate(factory), config);
        callerTransaction = TransactionalOperator.create(transactionManager);
    }

    @AfterEach
    void close_client() {
        mongoClient.close();
    }

    @Test
    void a_restart_folds_an_event_reserved_below_the_marker_when_the_live_source_delivers_it_again() {
        write("first");
        CompletableFuture<Void> releaseHeld = new CompletableFuture<>();
        CompletableFuture<Void> heldCommitted = holdAppendAfterItsReservation("held", releaseHeld);
        catchUp();
        assertThat(marker.read(FEED_ID).block(TIMEOUT)).as("the stored marker covers the position the held append reserved")
                .isEqualTo(GlobalCheckpoint.of(2));
        releaseHeld.complete(null);
        assertThat(heldCommitted).succeedsWithin(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

        List<String> folded = new CopyOnWriteArrayList<>();
        CatchupProjectionFeed<Counted> restarted = feed(folded);
        restarted.catchUp().block(TIMEOUT);
        assertThat(folded).as("the events applied by the restarted catch-up, before the live copy").doesNotContain("held");

        // A broker that keeps the backlog of a consumer that was offline delivers the held event again
        CompletableFuture<Void> redelivery = restarted.acceptAndWait(new Counted("held")).toFuture();

        assertThat(redelivery).succeedsWithin(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertThat(folded).containsExactly("held");
    }

    private List<String> catchUp() {
        List<String> folded = new CopyOnWriteArrayList<>();
        feed(folded).catchUp().block(TIMEOUT);
        return folded;
    }

    private CatchupProjectionFeed<Counted> feed(List<String> folded) {
        return ReadyFeeds.create(FEED_ID, (Counted event) -> Mono.fromRunnable(() -> folded.add(event.eventId())),
                Filter.all(), eventStore, converter(), Counted::eventId, marker);
    }

    private void write(String eventId) {
        eventStore.write(eventId, Flux.just(cloudEvent(eventId))).block(TIMEOUT);
    }

    // The position is reserved outside the caller's transaction, so the counter moves while the event stays uncommitted
    private CompletableFuture<Void> holdAppendAfterItsReservation(String eventId, CompletableFuture<Void> release) {
        CountDownLatch reserved = new CountDownLatch(1);
        CompletableFuture<Void> committed = callerTransaction.transactional(eventStore.write(eventId, Flux.just(cloudEvent(eventId)))
                        .doOnSuccess(__ -> reserved.countDown())
                        .then(Mono.fromFuture(release)))
                .toFuture();
        try {
            assertThat(reserved.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("the held append reserved its position").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
        assertThat(eventStore.currentPosition().block(TIMEOUT)).as("the counter after the held reservation").isEqualTo(2L);
        return committed;
    }

    private static CloudEvent cloudEvent(String eventId) {
        return v1().withId(eventId)
                .withSource(URI.create("urn:occurrent:reserved-below-the-marker"))
                .withType("Counted")
                .withTime(OffsetDateTime.now())
                .withData("{}".getBytes(UTF_8))
                .build();
    }
}
