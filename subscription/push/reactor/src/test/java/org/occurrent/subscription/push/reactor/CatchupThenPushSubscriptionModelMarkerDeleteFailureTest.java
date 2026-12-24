package org.occurrent.subscription.push.reactor;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.inmemory.reactor.InMemoryCheckpointStorage;
import org.occurrent.subscription.internal.CatchupMarkers;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

class CatchupThenPushSubscriptionModelMarkerDeleteFailureTest {

    @Test
    void a_subscribe_after_a_cancel_whose_marker_delete_failed_replays_the_whole_history_again() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(1);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = historyOf("1", "2");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker);
        caughtUp(model, marker);

        // When
        model.cancelSubscription("sub");
        reader.append(List.of(event("3")));
        List<String> afterTheCancel = subscribe(model);
        feed.accept(event("live")).block(Duration.ofSeconds(5));

        // Then
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(afterTheCancel).contains("live"));
        assertThat(afterTheCancel).as("events delivered to the subscription made after a cancel whose marker delete failed").containsExactly("1", "2", "3", "live");
    }

    @Test
    void a_subscribe_after_a_cancel_replays_the_whole_history_and_tries_the_marker_delete_again_while_it_keeps_failing() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader reader = historyOf("1", "2");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(reader, feed, marker);
        caughtUp(model, marker);

        // When
        model.cancelSubscription("sub");
        reader.append(List.of(event("3")));
        List<String> afterTheCancel = subscribe(model);
        feed.accept(event("live")).block(Duration.ofSeconds(5));

        // Then
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(afterTheCancel).contains("live"));
        assertThat(afterTheCancel).as("events delivered to the subscription made after a cancel whose marker delete keeps failing").containsExactly("1", "2", "3", "live");
        assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker, the cancel and then the subscribe").isEqualTo(2);
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_to_the_next_subscribe_in_the_same_model_when_the_marker_write_failed_after_storing_the_head_and_the_marker_delete_failed_too() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        marker.failTheFirstSaveAfterStoringIt();
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, feed, marker);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Function<CloudEvent, Mono<Void>> handler = e -> Mono.fromRunnable(() -> delivered.add(e.getId()));

        // When the catch-up fails after the marker was stored, so its failure forgets the marker and that delete fails
        Throwable failure = catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5)));
        assertThat(failure).as("failure of the first catch-up").hasMessageContaining("The marker store accepted the head and then failed");
        assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the failure").isGreaterThanOrEqualTo(1);
        // The same id is restarted in the same model by a cancel and a subscribe
        model.cancelSubscription("sub");
        delivered.clear();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5));

        // Then
        assertThat(delivered).as("events delivered to the subscription made after the failure whose marker delete failed").contains("X");
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_after_a_restart_when_the_marker_write_failed_after_storing_the_head_and_the_marker_delete_failed_too() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        marker.failTheFirstSaveAfterStoringIt();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        List<String> delivered = new CopyOnWriteArrayList<>();
        Function<CloudEvent, Mono<Void>> handler = e -> Mono.fromRunnable(() -> delivered.add(e.getId()));

        // When the catch-up fails after the marker was stored, so its failure forgets the marker and that delete fails
        Throwable failure = catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5)));
        assertThat(failure).as("failure of the first catch-up").hasMessageContaining("The marker store accepted the head and then failed");
        assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the failure").isGreaterThanOrEqualTo(1);
        // A restart is a fresh model over the same marker storage, which has no memory of the failed delete
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        delivered.clear();
        restarted.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5));

        // Then
        assertThat(delivered).as("events delivered to the subscription made after a restart following a failure whose marker delete failed").contains("X");
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_after_a_restart_when_the_live_buffer_overflowed_while_the_marker_was_stored_and_the_marker_delete_failed() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        // X reaches the catch-up only live, and Y finds no room left in its buffer of one, while the marker is stored
        AtomicReference<Throwable> overflow = new AtomicReference<>();
        marker.whileTheFirstSaveRuns(() -> {
            feed.accept(event("X")).subscribe(null, refused -> {
            });
            return feed.accept(event("Y")).doOnError(overflow::set).onErrorResume(refused -> Mono.empty());
        });
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, feed, marker, new CatchupThenLiveOptions(CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE, 1));
        List<String> delivered = new CopyOnWriteArrayList<>();
        Function<CloudEvent, Mono<Void>> handler = e -> Mono.fromRunnable(() -> delivered.add(e.getId()));

        // When the overflow fails the catch-up after its marker was stored, so its failure forgets the marker and that delete fails
        Throwable failure = catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5)));
        assertThat(overflow.get()).as("the live event the buffer had no room for").hasMessageContaining("buffer overflowed");
        assertThat(failure).as("failure of the first catch-up").isNotNull();
        assertThat(delivered).as("events delivered by the failed catch-up").doesNotContain("X");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the failure").isGreaterThanOrEqualTo(1));
        // A restart is a fresh model over the same marker storage, which has no memory of the failed delete
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        delivered.clear();
        restarted.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler).waitUntilStarted().block(Duration.ofSeconds(5));

        // Then
        assertThat(delivered).as("events delivered to the subscription made after a restart following an overflow whose marker delete failed").contains("X");
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_after_a_restart_when_it_arrived_live_while_the_marker_was_stored_and_was_cancelled_before_its_delivery_completed_and_the_marker_delete_failed() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        // X reaches the catch-up only live, while the marker is stored
        marker.whileTheFirstSaveRuns(() -> {
            feed.accept(event("X")).subscribe(null, refused -> {
            });
            return Mono.empty();
        });
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, feed, marker);
        AtomicInteger deliveriesOfX = new AtomicInteger();
        Sinks.Empty<Void> xHandled = Sinks.empty();
        Function<CloudEvent, Mono<Void>> stuckOnX = e -> e.getId().equals("X")
                ? Mono.defer(() -> {
                    deliveriesOfX.incrementAndGet();
                    return xHandled.asMono();
                })
                : Mono.empty();

        // When the first live delivery of X never completes, and the cancel that ends it fails to delete the marker
        catchThrowable(() -> model.subscribe("sub", null, StartAt.subscriptionModelDefault(), stuckOnX).waitUntilStarted().block(Duration.ofSeconds(5)));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(deliveriesOfX.get()).as("deliveries of X to the handler").isEqualTo(1));
        model.cancelSubscription("sub");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the cancel").isGreaterThanOrEqualTo(1));
        // A restart is a fresh model over the same marker storage, which has no memory of the failed delete
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        List<String> delivered = new CopyOnWriteArrayList<>();
        restarted.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> Mono.fromRunnable(() -> delivered.add(e.getId()))).waitUntilStarted().block(Duration.ofSeconds(5));

        // Then
        assertThat(delivered).as("events delivered to the subscription made after a restart following a cancel during the live delivery of X whose marker delete failed").contains("X");
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_after_a_restart_when_it_arrived_live_while_the_marker_was_stored_and_its_handler_failed_and_the_marker_delete_failed() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        // X reaches the catch-up only live, while the marker is stored, from a caller that waits for the result
        AtomicReference<Throwable> answerToTheCaller = new AtomicReference<>();
        marker.whileTheFirstSaveRuns(() -> {
            feed.accept(event("X")).subscribe(null, answerToTheCaller::set);
            return Mono.empty();
        });
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, feed, marker);
        Function<CloudEvent, Mono<Void>> failingOnX = e -> e.getId().equals("X")
                ? Mono.error(new RuntimeException("The handler could not handle X"))
                : Mono.empty();

        // When the buffered delivery of X fails, and the cancel after it fails to delete the marker
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), failingOnX).waitUntilStarted().block(Duration.ofSeconds(5));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(answerToTheCaller.get()).as("answer to the caller that offered X").hasMessageContaining("The handler could not handle X"));
        // Deliveries run one at a time, so the delivery of Y means the handover is done with X
        feed.accept(event("Y")).block(Duration.ofSeconds(5));
        model.cancelSubscription("sub");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the cancel").isGreaterThanOrEqualTo(1));
        // A restart is a fresh model over the same marker storage, which has no memory of the failed delete
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        List<String> delivered = new CopyOnWriteArrayList<>();
        restarted.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> Mono.fromRunnable(() -> delivered.add(e.getId()))).waitUntilStarted().block(Duration.ofSeconds(5));

        // Then
        assertThat(delivered).as("events delivered to the subscription made after a restart following a failed delivery of X whose marker delete failed").contains("X");
    }

    @Test
    void an_event_the_replay_did_not_read_is_delivered_after_a_restart_when_it_arrived_live_after_the_marker_was_confirmed_and_its_handler_failed_and_the_marker_delete_failed() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1", "X");
        AtomicBoolean firstReplay = new AtomicBoolean(true);
        // The head already covers X while the first replay does not read it, as if X committed after the head was read.
        PositionOrderedReader lateCommit = new PositionOrderedReader() {
            @Override
            public Flux<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                Flux<CloudEvent> read = store.readInPositionOrder(filter, range);
                return firstReplay.compareAndSet(true, false) ? read.filter(e -> !e.getId().equals("X")) : read;
            }

            @Override
            public Mono<Long> currentPosition() {
                return store.currentPosition();
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(lateCommit, feed, marker);
        Function<CloudEvent, Mono<Void>> failingOnX = e -> e.getId().equals("X")
                ? Mono.error(new RuntimeException("The handler could not handle X"))
                : Mono.empty();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), failingOnX).waitUntilStarted().block(Duration.ofSeconds(5));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").block())
                .as("confirmed catch-up marker")
                .isInstanceOf(GlobalCheckpoint.class)
                .matches(stored -> !CatchupMarkers.isUnconfirmed(stored), "is confirmed"));

        // When X arrives live after the marker was confirmed, its delivery fails, and the cancel after it fails to delete the marker
        Throwable answerToTheCaller = catchThrowable(() -> feed.accept(event("X")).block(Duration.ofSeconds(5)));
        assertThat(answerToTheCaller).as("answer to the caller that offered X").hasMessageContaining("The handler could not handle X");
        model.cancelSubscription("sub");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the cancel").isGreaterThanOrEqualTo(1));
        // A restart is a fresh model over the same marker storage, which has no memory of the failed delete
        CatchupThenPushSubscriptionModel restarted = new CatchupThenPushSubscriptionModel(lateCommit, ReadyFeeds.pushModel(), marker);
        List<String> delivered = subscribe(restarted);

        // Then
        assertThat(delivered).as("events delivered to the subscription made after a restart following a failed live delivery of X, after the marker was confirmed, whose marker delete failed").contains("X");
    }

    @Test
    void a_failed_live_event_at_or_below_the_head_a_model_confirmed_leaves_the_later_head_another_model_confirmed_in_the_shared_marker() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(Integer.MAX_VALUE);
        InMemoryReactivePositionOrderedReader store = historyOf("1");
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        Function<CloudEvent, Mono<Void>> failingOnX = e -> e.getId().equals("X")
                ? Mono.error(new RuntimeException("The handler could not handle X"))
                : Mono.empty();
        long head = store.currentPosition().block();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), failingOnX).waitUntilStarted().block(Duration.ofSeconds(5));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").block().asString())
                .as("catch-up marker confirmed by the first model")
                .isEqualTo(GlobalCheckpoint.of(head).asString()));
        // Another instance catches the same subscription up over more history and confirms a later head
        store.append(List.of(event("2"), event("3")));
        long laterHead = store.currentPosition().block();
        subscribe(new CatchupThenPushSubscriptionModel(store, ReadyFeeds.pushModel(), marker));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").block().asString())
                .as("catch-up marker confirmed by the second model")
                .isEqualTo(GlobalCheckpoint.of(laterHead).asString()));

        // When an event at the first model's head arrives live at that model and its delivery fails
        Throwable answerToTheCaller = catchThrowable(() -> feed.accept(OccurrentCloudEventExtension.withPosition(event("X"), head)).block(Duration.ofSeconds(5)));
        assertThat(answerToTheCaller).as("answer to the caller that offered X").hasMessageContaining("The handler could not handle X");
        // Marker operations run in the order they were queued, so the delete by the cancel starts after the reopen is done
        model.cancelSubscription("sub");
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.deleteAttempts.get()).as("attempts to delete the marker by the cancel").isGreaterThanOrEqualTo(1));

        // Then
        assertThat(marker.read("sub").block().asString())
                .as("shared catch-up marker after a failed live delivery in the first model")
                .isEqualTo(GlobalCheckpoint.of(laterHead).asString());
    }

    @Test
    void the_marker_stays_confirmed_when_the_delivery_of_a_live_event_above_the_confirmed_head_fails() {
        // Given
        MarkerWhoseDeleteFails marker = new MarkerWhoseDeleteFails(0);
        PushSubscriptionModel feed = ReadyFeeds.pushModel();
        InMemoryReactivePositionOrderedReader store = historyOf("1");
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, marker);
        Function<CloudEvent, Mono<Void>> failingOnX = e -> e.getId().equals("X")
                ? Mono.error(new RuntimeException("The handler could not handle X"))
                : Mono.empty();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), failingOnX).waitUntilStarted().block(Duration.ofSeconds(5));
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").block())
                .as("confirmed catch-up marker")
                .isInstanceOf(GlobalCheckpoint.class)
                .matches(stored -> !CatchupMarkers.isUnconfirmed(stored), "is confirmed"));
        CloudEvent aboveTheHead = OccurrentCloudEventExtension.withPosition(event("X"), store.currentPosition().block() + 1);

        // When
        Throwable answerToTheCaller = catchThrowable(() -> feed.accept(aboveTheHead).block(Duration.ofSeconds(5)));

        // Then
        assertThat(answerToTheCaller).as("answer to the caller that offered X").hasMessageContaining("The handler could not handle X");
        // The marker is watched for a while, in case it is reopened after the caller got its answer
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").block())
                .as("catch-up marker after the failed delivery of an event above the head")
                .isInstanceOf(GlobalCheckpoint.class)
                .matches(stored -> !CatchupMarkers.isUnconfirmed(stored), "is confirmed"));
    }

    private static void caughtUp(CatchupThenPushSubscriptionModel model, MarkerWhoseDeleteFails marker) {
        subscribe(model);
        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> assertThat(marker.read("sub").hasElement().block()).as("catch-up marker written").isTrue());
    }

    private static List<String> subscribe(CatchupThenPushSubscriptionModel model) {
        List<String> delivered = new CopyOnWriteArrayList<>();
        model.subscribe("sub", null, StartAt.subscriptionModelDefault(), e -> Mono.fromRunnable(() -> delivered.add(e.getId()))).waitUntilStarted().block(Duration.ofSeconds(5));
        return delivered;
    }

    private static InMemoryReactivePositionOrderedReader historyOf(String... ids) {
        InMemoryReactivePositionOrderedReader reader = new InMemoryReactivePositionOrderedReader();
        reader.append(java.util.Arrays.stream(ids).map(CatchupThenPushSubscriptionModelMarkerDeleteFailureTest::event).toList());
        return reader;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    private static class MarkerWhoseDeleteFails implements CheckpointStorage {
        private final InMemoryCheckpointStorage backing = new InMemoryCheckpointStorage();
        private final AtomicInteger failuresLeft;
        private final AtomicInteger deleteAttempts = new AtomicInteger();
        private final AtomicBoolean firstSaveFailsAfterStoring = new AtomicBoolean();
        private final AtomicReference<Supplier<Mono<Void>>> whileFirstSaveRuns = new AtomicReference<>();

        private MarkerWhoseDeleteFails(int failures) {
            this.failuresLeft = new AtomicInteger(failures);
        }

        @Override
        public Mono<Checkpoint> read(String subscriptionId) {
            return backing.read(subscriptionId);
        }

        private void failTheFirstSaveAfterStoringIt() {
            firstSaveFailsAfterStoring.set(true);
        }

        private void whileTheFirstSaveRuns(Supplier<Mono<Void>> action) {
            whileFirstSaveRuns.set(action);
        }

        @Override
        public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition writeCondition) {
            Supplier<Mono<Void>> action = whileFirstSaveRuns.getAndSet(null);
            Mono<Void> whileSaving = action == null ? Mono.empty() : Mono.defer(action);
            return whileSaving.then(backing.save(subscriptionId, checkpoint, writeCondition).flatMap(saved -> firstSaveFailsAfterStoring.compareAndSet(true, false)
                    ? Mono.error(new RuntimeException("The marker store accepted the head and then failed")) : Mono.just(saved)));
        }

        @Override
        public Mono<Long> writeVersion(String subscriptionId) {
            return backing.writeVersion(subscriptionId);
        }

        @Override
        public Mono<Void> delete(String subscriptionId) {
            return Mono.defer(() -> {
                deleteAttempts.incrementAndGet();
                return failuresLeft.getAndDecrement() > 0 ? Mono.error(new RuntimeException("The marker store is unavailable")) : backing.delete(subscriptionId);
            });
        }
    }
}
