/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.subscription.mongodb.spring.reactor;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.IThrowableProxy;
import ch.qos.logback.core.AppenderBase;
import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClient;
import com.mongodb.reactivestreams.client.MongoClients;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.testing.mongodb.OccurrentMongoFlush;
import org.occurrent.testsupport.mongodb.MongoTestDatabase;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;

import static java.time.ZoneOffset.UTC;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * A dynamic {@link StartAt} is asked on a thread of the model's own, and ending a run cannot stop a function that blocks
 * and ignores interruption. A later run of the same subscription waits for that call to return instead of asking the
 * function again on another thread, so a loop that pauses and resumes a stuck subscription does not start one more
 * thread each time.
 */
@Testcontainers
@Timeout(30)
@DisplayNameGeneration(ReplaceUnderscores.class)
class ReactorMongoSubscriptionModelOneStartPositionCallAtATimeTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    // Longer than every wait of a test, so a stuck function returns only once a test releases it
    private static final Duration LONGEST_BLOCK = Duration.ofSeconds(15);
    private static final String START_POSITION_THREAD = "occurrent-reactor-mongodb-dynamic-start-position";

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion()
                    .withReuse(true);

    @RegisterExtension
    OccurrentMongoFlush flushMongoDBExtension = OccurrentMongoFlush.everyCollectionIn(MongoTestDatabase.of(mongoDBContainer));

    private final CountDownLatch release = new CountDownLatch(1);
    // Releases the first of two stuck calls alone
    private final CountDownLatch releaseFirst = new CountDownLatch(1);
    private final BlockingQueue<String> refusals = new LinkedBlockingQueue<>();
    private final AtomicInteger calls = new AtomicInteger();
    // A permit for each call of the stuck function and for each run that logs it waits for an earlier call
    private final Semaphore askedOrWaiting = new Semaphore(0);
    private final Map<String, CountDownLatch> deliveries = Map.of("a", new CountDownLatch(1), "b", new CountDownLatch(1));
    private final Logger modelLogger = (Logger) LoggerFactory.getLogger(ReactorMongoSubscriptionModel.class);
    private final WaitsLogged waitsLogged = new WaitsLogged();

    private MongoClient mongoClient;
    private ReactorMongoEventStore eventStore;
    private ReactorMongoSubscriptionModel subscriptionModel;
    private Set<Thread> threadsBeforeTheTest;

    @BeforeEach
    void createModelAndEventStore() {
        threadsBeforeTheTest = startPositionThreads();
        waitsLogged.start();
        modelLogger.addAppender(waitsLogged);
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".reactiveonestartpositioncall");
        String database = requireNonNull(connectionString.getDatabase());
        mongoClient = MongoClients.create(connectionString);
        ReactiveMongoTemplate mongoTemplate = new ReactiveMongoTemplate(mongoClient, database);
        String eventCollection = "events-" + UUID.randomUUID();
        subscriptionModel = new ReactorMongoSubscriptionModel(mongoTemplate, eventCollection, TimeRepresentation.RFC_3339_STRING);
        EventStoreConfig eventStoreConfig = new EventStoreConfig.Builder()
                .eventStoreCollectionName(eventCollection)
                .transactionConfig(new ReactiveMongoTransactionManager(new SimpleReactiveMongoDatabaseFactory(mongoClient, database)))
                .timeRepresentation(TimeRepresentation.RFC_3339_STRING)
                .build();
        eventStore = new ReactorMongoEventStore(mongoTemplate, eventStoreConfig);
    }

    @AfterEach
    void releaseAndShutdown() {
        release.countDown();
        releaseFirst.countDown();
        modelLogger.detachAppender(waitsLogged);
        subscriptionModel.shutdown();
        mongoClient.close();
    }

    @Test
    void pausing_and_resuming_a_subscription_whose_start_position_is_stuck_asks_it_once_and_starts_once_it_returns() throws InterruptedException {
        // Given
        subscribeCounting("a", stuckUntilReleased());
        awaitAskedOrWaiting();

        // When
        for (int attempt = 0; attempt < 4; attempt++) {
            subscriptionModel.pauseSubscription("a");
            subscriptionModel.resumeSubscription("a");
            awaitAskedOrWaiting();
        }
        subscriptionModel.pauseSubscription("a");
        Subscription last = subscriptionModel.resumeSubscription("a");
        awaitAskedOrWaiting();

        // Then
        assertThat(calls.get()).as("calls of the start position before it returns").isEqualTo(1);
        assertThat(newStartPositionThreads()).as("live threads asking a start position").hasSize(1);

        release.countDown();
        last.waitUntilStarted().block(TIMEOUT);
        writeEvent();

        assertThat(subscriptionModel.isRunning("a")).isTrue();
        assertThat(deliveries.get("a").await(TIMEOUT.toMillis(), MILLISECONDS)).as("'a' received the event written after it started").isTrue();
        assertThat(calls.get()).as("calls of the start position").isEqualTo(2);
    }

    @Test
    void a_stuck_start_position_of_one_subscription_does_not_hold_up_the_start_of_another() throws InterruptedException {
        // Given
        subscribeCounting("a", stuckUntilReleased());
        awaitAskedOrWaiting();

        // When
        subscribeCounting("b", StartAt.now()).waitUntilStarted().block(TIMEOUT);
        writeEvent();

        // Then
        assertThat(deliveries.get("b").await(TIMEOUT.toMillis(), MILLISECONDS)).as("'b' received the event").isTrue();
        assertThat(newStartPositionThreads()).as("live threads asking a start position").hasSize(1);
        assertThat(calls.get()).as("calls of the start position").isEqualTo(1);
    }

    @Test
    void a_cancel_while_a_run_waits_for_an_earlier_call_keeps_the_start_position_from_being_asked_again() throws InterruptedException {
        // Given
        subscribeCounting("a", stuckUntilReleased());
        awaitAskedOrWaiting();
        subscriptionModel.pauseSubscription("a");
        subscriptionModel.resumeSubscription("a");
        awaitAskedOrWaiting();

        // When
        subscriptionModel.cancelSubscription("a").block(TIMEOUT);
        release.countDown();
        awaitNoStartPositionThreads();

        // Then
        assertThat(calls.get()).as("calls of the start position").isEqualTo(1);
    }

    @Test
    void a_subscribe_after_a_cancel_asks_its_own_start_position_at_once_while_the_cancelled_one_is_still_stuck() throws InterruptedException {
        // Given
        List<String> deliveredToCancelled = new CopyOnWriteArrayList<>();
        BlockingQueue<String> deliveredToResubscribed = new LinkedBlockingQueue<>();
        AtomicInteger healthyCalls = new AtomicInteger();
        StartAt healthy = StartAt.dynamic(() -> {
            healthyCalls.incrementAndGet();
            return StartAt.now();
        });
        subscriptionModel.subscribe("a", stuckUntilReleased(), event -> Mono.fromRunnable(() -> deliveredToCancelled.add(event.getId())));
        awaitAskedOrWaiting();
        List<Thread> stuckThreads = newStartPositionThreads();

        // When
        subscriptionModel.cancelSubscription("a").block(TIMEOUT);
        Subscription resubscribed = subscriptionModel.subscribe("a", healthy, event -> Mono.fromRunnable(() -> deliveredToResubscribed.add(event.getId())));

        // Then
        assertThatCode(() -> resubscribed.waitUntilStarted().block(TIMEOUT)).as("start of the new subscription while the cancelled call is stuck").doesNotThrowAnyException();
        assertThat(stuckThreads).as("threads still in the cancelled call").hasSize(1).allMatch(Thread::isAlive);
        String eventId = writeEvent();
        assertThat(deliveredToResubscribed.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("event delivered to the new action").isEqualTo(eventId);
        assertThat(healthyCalls.get()).as("calls of the new start position").isEqualTo(1);

        release.countDown();
        for (Thread thread : stuckThreads) {
            thread.join(TIMEOUT.toMillis());
        }

        assertThat(stuckThreads).as("threads of the cancelled call after it returned").noneMatch(Thread::isAlive);
        String secondEventId = writeEvent();
        assertThat(deliveredToResubscribed.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("event delivered to the new action after the cancelled call returned").isEqualTo(secondEventId);
        assertThat(deliveredToResubscribed.poll(500, MILLISECONDS)).as("further event delivered to the new action").isNull();
        assertThat(deliveredToCancelled).as("events delivered to the cancelled action").isEmpty();
        assertThat(healthyCalls.get()).as("calls of the new start position after the cancelled call returned").isEqualTo(1);
    }

    @Test
    void a_subscribe_does_not_ask_its_start_position_while_two_calls_of_cancelled_subscribes_have_not_returned() throws Exception {
        // Given
        leaveTwoCallsOfAOutstanding();
        AtomicInteger healthyCalls = new AtomicInteger();

        // When
        CompletableFuture<Void> started = subscribeCounting("a", healthyStartPosition(healthyCalls)).waitUntilStarted().toFuture();

        // Then
        assertThat(refusals.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("WARN that the start position was not asked")
                .contains("Subscription a ")
                .contains("have not returned");
        // Long enough for a few retries
        Thread.sleep(2_000);
        assertThat(started).as("start of the third subscribe").isNotDone();
        assertThat(healthyCalls.get()).as("calls of the healthy start position").isZero();
        assertThat(calls.get()).as("calls of the stuck start positions").isEqualTo(2);
        assertThat(newStartPositionThreads()).as("live threads asking a start position").hasSize(2);
    }

    @Test
    void a_subscription_with_two_outstanding_start_position_calls_does_not_hold_up_the_start_of_another() throws InterruptedException {
        // Given
        leaveTwoCallsOfAOutstanding();
        subscribeCounting("a", healthyStartPosition(new AtomicInteger()));
        assertThat(refusals.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("WARN that the start position was not asked").isNotNull();

        // When
        Subscription b = subscribeCounting("b", healthyStartPosition(new AtomicInteger()));

        // Then
        assertThatCode(() -> b.waitUntilStarted().block(TIMEOUT)).as("start of the other subscription").doesNotThrowAnyException();
        writeEvent();
        assertThat(deliveries.get("b").await(TIMEOUT.toMillis(), MILLISECONDS)).as("'b' received the event").isTrue();
    }

    @Test
    void a_subscribe_asks_its_start_position_again_once_one_of_the_two_outstanding_calls_returns() throws InterruptedException {
        // Given
        Thread firstCall = leaveTwoCallsOfAOutstanding();
        AtomicInteger healthyCalls = new AtomicInteger();
        subscribeCounting("a", healthyStartPosition(healthyCalls));
        assertThat(refusals.poll(TIMEOUT.toMillis(), MILLISECONDS)).as("WARN that the start position was not asked").isNotNull();
        subscriptionModel.cancelSubscription("a").block(TIMEOUT);
        releaseFirst.countDown();
        firstCall.join(TIMEOUT.toMillis());
        assertThat(firstCall.isAlive()).as("thread of the released call").isFalse();

        // When
        Subscription subscription = subscribeCounting("a", healthyStartPosition(healthyCalls));

        // Then
        assertThatCode(() -> subscription.waitUntilStarted().block(TIMEOUT)).as("start once a call has returned").doesNotThrowAnyException();
        writeEvent();
        assertThat(deliveries.get("a").await(TIMEOUT.toMillis(), MILLISECONDS)).as("'a' received the event").isTrue();
        assertThat(healthyCalls.get()).as("calls of the healthy start position").isEqualTo(1);
    }

    // Leaves two calls of "a" outstanding, each from a cancelled subscribe, and returns the thread of the first one
    private Thread leaveTwoCallsOfAOutstanding() throws InterruptedException {
        subscribeCounting("a", stuckUntil(releaseFirst));
        awaitAskedOrWaiting();
        List<Thread> firstCall = newStartPositionThreads();
        assertThat(firstCall).as("thread of the first call").hasSize(1);
        subscriptionModel.cancelSubscription("a").block(TIMEOUT);
        subscribeCounting("a", stuckUntilReleased());
        awaitAskedOrWaiting();
        subscriptionModel.cancelSubscription("a").block(TIMEOUT);
        return firstCall.get(0);
    }

    private static StartAt healthyStartPosition(AtomicInteger healthyCalls) {
        return StartAt.dynamic(() -> {
            healthyCalls.incrementAndGet();
            return StartAt.now();
        });
    }

    private void awaitAskedOrWaiting() throws InterruptedException {
        assertThat(askedOrWaiting.tryAcquire(TIMEOUT.toMillis(), MILLISECONDS)).as("whether the start position was asked or a run waits for an earlier call").isTrue();
    }

    // A start position asked again after the stuck call returns gets its thread before that call's thread ends, so this
    // joins every new thread until none is left
    private void awaitNoStartPositionThreads() throws InterruptedException {
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        List<Thread> threads;
        while (!(threads = newStartPositionThreads()).isEmpty()) {
            assertThat(System.nanoTime()).as("whether every thread asking a start position ended in time").isLessThan(deadline);
            for (Thread thread : threads) {
                thread.join(TIMEOUT.toMillis());
            }
        }
    }

    private Subscription subscribeCounting(String id, StartAt startAt) {
        return subscriptionModel.subscribe(id, startAt, __ -> {
            deliveries.get(id).countDown();
            return Mono.empty();
        });
    }

    // Blocks until the test releases it, and ignores interruption, as a call stuck on a socket read does
    private StartAt stuckUntilReleased() {
        return stuckUntil(release);
    }

    private StartAt stuckUntil(CountDownLatch latch) {
        return StartAt.dynamic(() -> {
            calls.incrementAndGet();
            askedOrWaiting.release();
            long deadline = System.nanoTime() + LONGEST_BLOCK.toNanos();
            boolean interrupted = false;
            while (true) {
                try {
                    latch.await(deadline - System.nanoTime(), NANOSECONDS);
                    break;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            return StartAt.now();
        });
    }

    private List<Thread> newStartPositionThreads() {
        return startPositionThreads().stream().filter(thread -> !threadsBeforeTheTest.contains(thread)).toList();
    }

    private static Set<Thread> startPositionThreads() {
        return Set.copyOf(Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.isAlive() && thread.getName().equals(START_POSITION_THREAD))
                .toList());
    }

    private String writeEvent() {
        CloudEvent event = CloudEventBuilder.v1()
                .withId(UUID.randomUUID().toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType("NameDefined")
                .withTime(OffsetDateTime.now(UTC))
                .build();
        eventStore.write(event.getId(), 0, Flux.just(event)).block(TIMEOUT);
        return event.getId();
    }

    // Gives a permit for each WARN that a run waits for an earlier call of its start position, and keeps the message of
    // each WARN that a run did not ask its start position
    private final class WaitsLogged extends AppenderBase<ILoggingEvent> {
        @Override
        protected void append(ILoggingEvent event) {
            if (!event.getLevel().equals(Level.WARN)) {
                return;
            }
            if (event.getFormattedMessage().startsWith("Subscription a waits for an earlier call of its start position")) {
                askedOrWaiting.release();
            }
            IThrowableProxy thrown = event.getThrowableProxy();
            if (event.getFormattedMessage().startsWith("Error caught for change stream of subscription a:")
                    && thrown != null && thrown.getClassName().equals(IllegalStateException.class.getName())) {
                refusals.add(thrown.getMessage());
            }
        }
    }
}
