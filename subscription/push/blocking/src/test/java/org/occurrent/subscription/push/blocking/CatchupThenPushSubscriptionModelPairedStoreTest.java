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

package org.occurrent.subscription.push.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.OccurrentExtensionGetter;
import org.occurrent.condition.Condition;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.RegisteringSubscribable;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static java.lang.Thread.State.BLOCKED;
import static java.lang.Thread.State.TERMINATED;
import static java.lang.Thread.State.WAITING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelPairedStoreTest {

    private static final Duration DELIVERY = Duration.ofSeconds(5);
    // Two ticks of the paired reader, so an event that is not handled within it was not going to be
    private static final Duration LONGER_THAN_A_TICK = Duration.ofMillis(1100);
    private static final URI SOURCE = URI.create("urn:occurrent:test");

    private final List<CatchupThenPushSubscriptionModel> models = new ArrayList<>();
    private final List<CountDownLatch> releaseOnTeardown = new ArrayList<>();

    @AfterEach
    void shutdownModels() {
        releaseOnTeardown.forEach(CountDownLatch::countDown);
        models.forEach(CatchupThenPushSubscriptionModel::shutdown);
    }

    @Test
    void a_stream_write_whose_notification_is_overtaken_is_handled_before_the_write_that_overtook_it() throws Exception {
        assertThatAnOvertakenNotificationKeepsThePositionOrder(store -> store.write("s1", List.of(cloudEvent("A", "Created"))),
                store -> store.write("s1", List.of(cloudEvent("B", "Updated"))), false);
    }

    @Test
    void a_stream_write_whose_notification_is_overtaken_is_handled_and_observed_in_position_order() throws Exception {
        assertThatAnOvertakenNotificationKeepsThePositionOrder(store -> store.write("s1", List.of(cloudEvent("A", "Created"))),
                store -> store.write("s1", List.of(cloudEvent("B", "Updated"))), true);
    }

    @Test
    void a_dcb_append_whose_notification_is_overtaken_is_handled_before_the_append_that_overtook_it() throws Exception {
        assertThatAnOvertakenNotificationKeepsThePositionOrder(store -> store.append(List.of(tagged("A", "Created"))),
                store -> store.append(List.of(tagged("B", "Updated"))), false);
    }

    @Test
    void a_dcb_append_whose_notification_is_overtaken_is_handled_and_observed_in_position_order() throws Exception {
        assertThatAnOvertakenNotificationKeepsThePositionOrder(store -> store.append(List.of(tagged("A", "Created"))),
                store -> store.append(List.of(tagged("B", "Updated"))), true);
    }

    private void assertThatAnOvertakenNotificationKeepsThePositionOrder(Consumer<InMemoryEventStore> writeA, Consumer<InMemoryEventStore> writeB,
                                                                       boolean observed) throws Exception {
        // Given
        List<String> observedDeliveries = new CopyOnWriteArrayList<>();
        PushSubscriptionModel feed = observed
                ? new PushSubscriptionModel(DataFieldReader.refusing(), (event, outcome) -> observedDeliveries.add(event.getId() + ":" + outcome))
                : new PushSubscriptionModel();
        feed.liveFeedReady();
        CountDownLatch aNotificationHeld = new CountDownLatch(1);
        CountDownLatch releaseANotification = latchReleasedOnTeardown();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            if (idsOf(events).contains("A")) {
                aNotificationHeld.countDown();
                awaitLatch(releaseANotification);
            }
            feed.accept(events);
        });
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // When
        CompletableFuture<Void> aWrite = CompletableFuture.runAsync(() -> writeA.accept(store));
        assertThat(aNotificationHeld.await(5, TimeUnit.SECONDS)).as("A is stored and its notification is held").isTrue();
        writeB.accept(store);

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled once B's notification woke the reader").containsExactly("A", "B"));
        if (observed) {
            assertThat(observedDeliveries).as("what the observer was told").containsExactly("A:" + RoutingOutcome.DELIVERED, "B:" + RoutingOutcome.DELIVERED);
        }
        releaseANotification.countDown();
        aWrite.get(5, TimeUnit.SECONDS);
    }

    @Test
    void a_notification_that_arrives_after_its_event_was_handled_handles_nothing_again() throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        CountDownLatch aNotificationHeld = new CountDownLatch(1);
        CountDownLatch releaseANotification = latchReleasedOnTeardown();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            if (idsOf(events).contains("A")) {
                aNotificationHeld.countDown();
                awaitLatch(releaseANotification);
            }
            feed.accept(events);
        });
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();
        CompletableFuture<Void> aWrite = CompletableFuture.runAsync(() -> store.write("s1", List.of(cloudEvent("A", "Created"))));
        assertThat(aNotificationHeld.await(5, TimeUnit.SECONDS)).as("A is stored and its notification is held").isTrue();
        store.write("s1", List.of(cloudEvent("B", "Updated")));
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("A", "B"));

        // When
        releaseANotification.countDown();
        aWrite.get(5, TimeUnit.SECONDS);

        // Then
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled after A's late notification reached the feed").containsExactly("A", "B"));
    }

    @Test
    void a_commit_whose_notification_never_arrives_is_handled_by_the_tick() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            // The announcement is empty and passes, every commit notification is lost
            if (events.isEmpty()) {
                feed.accept(events);
            }
        });
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // When
        store.write("s1", List.of(cloudEvent("1", "Created")));

        // Then
        await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> assertThat(handled).as("handled with no notification").containsExactly("1"));
    }

    @Test
    void a_subscription_blocked_in_its_handler_does_not_hold_up_a_subscription_of_another_model_on_the_same_store() {
        // Given
        PushSubscriptionModel blockedFeed = readyFeed();
        PushSubscriptionModel healthyFeed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(events -> {
            blockedFeed.accept(events);
            healthyFeed.accept(events);
        });
        CatchupThenPushSubscriptionModel blockedModel = paired(store, blockedFeed, null);
        CatchupThenPushSubscriptionModel healthyModel = paired(store, healthyFeed, null);
        CountDownLatch blockedAtFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseBlocked = latchReleasedOnTeardown();
        List<String> blockedHandled = new CopyOnWriteArrayList<>();
        List<String> healthyHandled = new CopyOnWriteArrayList<>();
        blockedModel.subscribe("blocked", null, StartAt.subscriptionModelDefault(), e -> {
            if (e.getId().equals("1")) {
                blockedAtFirstEvent.countDown();
                awaitLatch(releaseBlocked);
            }
            blockedHandled.add(e.getId());
        }).waitUntilStarted();
        healthyModel.subscribe("healthy", null, StartAt.subscriptionModelDefault(), e -> healthyHandled.add(e.getId())).waitUntilStarted();

        // When
        store.write("s1", List.of(cloudEvent("1", "Created")));
        store.write("s1", List.of(cloudEvent("2", "Updated")));
        store.write("s1", List.of(cloudEvent("3", "Updated")));

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(healthyHandled).as("the healthy subscription").containsExactly("1", "2", "3"));
        assertThat(blockedAtFirstEvent.getCount()).as("the blocked handler is inside event 1").isZero();
        assertThat(blockedHandled).as("the blocked subscription while its handler is blocked").isEmpty();
        releaseBlocked.countDown();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(blockedHandled).as("the blocked subscription once released").containsExactly("1", "2", "3"));
    }

    @Test
    void an_event_written_while_the_model_is_stopped_is_handled_once_it_starts_again() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);

        assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(store, model, () -> model.stop(), () -> model.start(true));
    }

    @Test
    void an_event_written_while_a_model_with_a_catchup_marker_is_stopped_is_handled_once_it_starts_again() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, new InMemoryCheckpointStorage());

        assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(store, model, () -> model.stop(), () -> model.start(true));
    }

    @Test
    void an_event_written_while_the_model_is_stopped_is_handled_once_the_subscription_is_resumed_after_a_start_without_resuming() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);

        assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(store, model, () -> {
            model.stop();
            // Not running yet, since start(false) leaves the subscription paused
            model.start(false);
        }, () -> model.resumeSubscription("proj"));
    }

    @Test
    void an_event_written_while_the_model_is_stopped_is_handled_once_the_subscription_is_resumed_without_starting_the_model() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);

        assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(store, model, () -> model.stop(), () -> model.resumeSubscription("proj"));
    }

    @Test
    void an_event_written_while_the_subscription_is_paused_is_handled_once_it_is_resumed() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);

        assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(store, model, () -> model.pauseSubscription("proj"), () -> model.resumeSubscription("proj"));
    }

    private static void assertThatAnEventWrittenWhileHeldIsHandledOnceLetRun(InMemoryEventStore store, CatchupThenPushSubscriptionModel model,
                                                                             Runnable hold, Runnable letRun) {
        // Given
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        List<String> handled = new CopyOnWriteArrayList<>();
        assertThat(model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted(DELIVERY)).isTrue();
        assertThat(handled).containsExactly("e1");
        hold.run();

        // When
        store.write("s1", List.of(cloudEvent("e2", "Updated")));
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled while the subscription is held").containsExactly("e1"));
        letRun.run();

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled once it runs again, before any later write").containsExactly("e1", "e2"));
        store.write("s1", List.of(cloudEvent("e3", "Updated")));
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled after the next write").containsExactly("e1", "e2", "e3"));
    }

    @Test
    void a_handler_that_throws_gets_the_same_event_again_before_the_events_after_it() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        AtomicBoolean failedOnce = new AtomicBoolean();
        List<String> attempted = new CopyOnWriteArrayList<>();
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
            attempted.add(e.getId());
            if (e.getId().equals("e2") && failedOnce.compareAndSet(false, true)) {
                throw new IllegalStateException("failing on purpose, once");
            }
            handled.add(e.getId());
        }).waitUntilStarted();

        // When
        store.write("s1", List.of(cloudEvent("e2", "Updated")));
        store.write("s1", List.of(cloudEvent("e3", "Updated")));

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled without throwing").containsExactly("e1", "e2", "e3"));
        assertThat(attempted).as("every call of the handler").containsExactly("e1", "e2", "e2", "e3");
    }

    @Test
    void a_filtered_subscription_handles_only_the_matching_events_of_a_batch_written_while_stopped_in_position_order() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", StreamSubscriptionFilter.filter(Filter.type("Updated")), StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()))
                .waitUntilStarted();
        model.stop();
        store.write("s1", List.of(cloudEvent("2", "Updated"), cloudEvent("3", "Created"), cloudEvent("4", "Updated"), cloudEvent("5", "Deleted"), cloudEvent("6", "Updated")));

        // When
        model.start(true);

        // Then
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).containsExactly("2", "4", "6"));
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() -> assertThat(handled).containsExactly("2", "4", "6"));
    }

    @Test
    void delete_all_is_refused_while_a_paired_subscription_is_registered() {
        assertThatTheEditIsRefusedAndChangesNothing(InMemoryEventStore::deleteAll);
    }

    @Test
    void delete_event_stream_is_refused_while_a_paired_subscription_is_registered() {
        assertThatTheEditIsRefusedAndChangesNothing(store -> store.deleteEventStream("s1"));
    }

    @Test
    void delete_event_is_refused_while_a_paired_subscription_is_registered() {
        assertThatTheEditIsRefusedAndChangesNothing(store -> store.deleteEvent("1", SOURCE));
    }

    @Test
    void delete_by_filter_is_refused_while_a_paired_subscription_is_registered() {
        assertThatTheEditIsRefusedAndChangesNothing(store -> store.delete(Filter.all()));
    }

    @Test
    void update_event_is_refused_while_a_paired_subscription_is_registered() {
        assertThatTheEditIsRefusedAndChangesNothing(store -> store.updateEvent("1", SOURCE, e -> CloudEventBuilder.v1(e).withType("Rewritten").build()));
    }

    private void assertThatTheEditIsRefusedAndChangesNothing(Consumer<InMemoryEventStore> edit) {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();
        List<String> before = contentsOf(store);

        // When
        Throwable refusal = catchThrowable(() -> edit.accept(store));

        // Then
        assertThat(refusal).as("the edit while the subscription is registered").isInstanceOf(IllegalStateException.class);
        assertThat(contentsOf(store)).as("the store after the refused edit").isEqualTo(before);
    }

    @Test
    void delete_all_works_again_once_the_paired_subscription_is_cancelled() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();

        // When
        model.cancelSubscription("proj");
        store.deleteAll();

        // Then
        assertThat(contentsOf(store)).isEmpty();
    }

    @Test
    void feeding_a_single_event_to_a_paired_feed_is_refused() {
        PushSubscriptionModel feed = pairedFeedWithASubscription();

        assertThatThrownBy(() -> feed.accept(cloudEvent("x", "Created"))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void offering_an_event_to_a_paired_feed_is_refused() {
        PushSubscriptionModel feed = pairedFeedWithASubscription();

        assertThatThrownBy(() -> feed.acceptOrDefer(cloudEvent("x", "Created"))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void feeding_a_list_of_events_to_a_paired_feed_is_refused() {
        PushSubscriptionModel feed = pairedFeedWithASubscription();

        assertThatThrownBy(() -> feed.accept(List.of(cloudEvent("x", "Created")))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_write_to_a_second_store_whose_listener_is_a_paired_feed_is_refused_after_it_is_stored() {
        // Given
        PushSubscriptionModel feed = pairedFeedWithASubscription();
        InMemoryEventStore secondStore = new InMemoryEventStore(feed::accept);

        // When
        Throwable refusal = catchThrowable(() -> secondStore.write("other", List.of(cloudEvent("x", "Created"))));

        // Then
        assertThat(refusal).as("the write to the second store").isInstanceOf(IllegalStateException.class);
        assertThat(contentsOf(secondStore)).as("the second store after the refused notification").containsExactly("x:Created");
    }

    private PushSubscriptionModel pairedFeedWithASubscription() {
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted();
        return feed;
    }

    @Test
    void a_model_whose_reader_is_not_the_store_is_fed_by_the_push_feed() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = track(new CatchupThenPushSubscriptionModel(CatchupThenPushSubscriptionModelTest.externallyFed(store), feed, null));
        store.write("s1", List.of(cloudEvent("1", "Created")));
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // When
        feed.accept(cloudEvent("2", "Updated"));

        // Then
        assertThat(handled).as("handled on the feeding thread").containsExactly("1", "2");
    }

    @Test
    void a_catchup_marker_stored_before_the_subscribe_does_not_skip_the_replay_of_a_paired_subscription() {
        // Given
        CheckpointStorage marker = new InMemoryCheckpointStorage();
        marker.save("proj", new StringBasedCheckpoint("caught-up-earlier"));
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, marker);
        store.write("s1", List.of(cloudEvent("1", "Created"), cloudEvent("2", "Updated")));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId())).waitUntilStarted();

        // Then
        assertThat(handled).as("replayed although a marker is stored").containsExactly("1", "2");
    }

    @Test
    void two_events_with_the_same_id_and_source_in_two_streams_are_both_handled() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId() + "@" + OccurrentExtensionGetter.getStreamId(e)))
                .waitUntilStarted();
        await().atMost(DELIVERY).until(() -> model.isReadyForLiveDelivery("proj"));

        // When
        store.write("A", List.of(cloudEvent("X", "Created")));
        store.write("B", List.of(cloudEvent("X", "Created")));
        store.write("A", List.of(cloudEvent("C", "Updated")));

        // Then
        await().atMost(DELIVERY).until(() -> handled.contains("C@A"));
        assertThat(handled).as("handled once the event after both was handled").containsExactly("X@A", "X@B", "C@A");
    }

    @Test
    void stop_returns_without_waiting_for_a_handler_call_already_running() throws Exception {
        assertThatTheCallReturnsWithoutWaitingForTheRunningHandler(CatchupThenPushSubscriptionModel::stop, true);
    }

    @Test
    void pausing_the_subscription_returns_without_waiting_for_a_handler_call_already_running() throws Exception {
        assertThatTheCallReturnsWithoutWaitingForTheRunningHandler(model -> model.pauseSubscription("proj"), true);
    }

    @Test
    void cancelling_the_subscription_returns_without_waiting_for_a_handler_call_already_running() throws Exception {
        assertThatTheCallReturnsWithoutWaitingForTheRunningHandler(model -> model.cancelSubscription("proj"), true);
    }

    @Test
    void shutdown_returns_without_waiting_for_a_handler_call_already_running() throws Exception {
        assertThatTheCallReturnsWithoutWaitingForTheRunningHandler(CatchupThenPushSubscriptionModel::shutdown, false);
    }

    private void assertThatTheCallReturnsWithoutWaitingForTheRunningHandler(Consumer<CatchupThenPushSubscriptionModel> call, boolean handlesNoLaterWrite) throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        AtomicBoolean inHandler = new AtomicBoolean();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = latchReleasedOnTeardown();
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
            if (e.getId().equals("held")) {
                inHandler.set(true);
                entered.countDown();
                awaitLatch(release);
                inHandler.set(false);
            }
            handled.add(e.getId());
        }).waitUntilStarted();
        await().atMost(DELIVERY).until(() -> model.isReadyForLiveDelivery("proj"));
        store.write("s1", List.of(cloudEvent("held", "Created")));
        assertThat(entered.await(5, TimeUnit.SECONDS)).as("the handler is running").isTrue();

        // When
        AtomicBoolean inHandlerWhenTheCallReturned = new AtomicBoolean();
        CountDownLatch returned = new CountDownLatch(1);
        new Thread(() -> {
            call.accept(model);
            inHandlerWhenTheCallReturned.set(inHandler.get());
            returned.countDown();
        }).start();
        // Under the 5 seconds a shutdown can wait, so a call that waits for the handler fails the check below
        boolean returnedWhileTheHandlerRan = returned.await(3, TimeUnit.SECONDS);
        release.countDown();

        // Then
        assertThat(returnedWhileTheHandlerRan).as("the call returned while the handler call was running").isTrue();
        assertThat(inHandlerWhenTheCallReturned.get()).as("in the handler when the call returned").isTrue();
        if (handlesNoLaterWrite) {
            await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled once the handler was released").containsExactly("held"));
            store.write("s1", List.of(cloudEvent("later", "Updated")));
            await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                    assertThat(handled).as("handled after the call returned").containsExactly("held"));
        }
    }

    @Test
    void shutdown_does_not_deliver_an_event_written_while_it_runs() throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger mostRunningAtOnce = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = latchReleasedOnTeardown();
        List<String> handled = new CopyOnWriteArrayList<>();
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
            mostRunningAtOnce.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                if (e.getId().equals("held")) {
                    entered.countDown();
                    awaitLatch(release);
                }
                handled.add(e.getId());
            } finally {
                running.decrementAndGet();
            }
        }).waitUntilStarted();
        await().atMost(DELIVERY).until(() -> model.isReadyForLiveDelivery("proj"));
        store.write("s1", List.of(cloudEvent("held", "Created")));
        assertThat(entered.await(5, TimeUnit.SECONDS)).as("the handler is running").isTrue();
        FutureTask<Void> shutdown = new FutureTask<>(model::shutdown, null);
        new Thread(shutdown).start();
        // The store is open for deletes once the shutdown has closed the reader
        await().atMost(DELIVERY).pollInterval(Duration.ofMillis(5)).ignoreExceptions().until(() -> {
            store.deleteEventStream("no-such-stream");
            return true;
        });

        // When
        store.write("s1", List.of(cloudEvent("written-during-shutdown", "Updated")));
        release.countDown();
        shutdown.get(10, TimeUnit.SECONDS);

        // Then
        await().atMost(DELIVERY).until(() -> handled.contains("held"));
        assertThat(handled).as("handled by a subscription being shut down").containsExactly("held");
        assertThat(mostRunningAtOnce.get()).as("handler calls running at once").isEqualTo(1);
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled after the shutdown returned").containsExactly("held"));
    }

    @Test
    void an_event_fed_to_the_push_feed_while_a_paired_subscription_registers_is_refused_and_the_catchup_succeeds() {
        // Given
        FeedWithAGapAfterRegistering feed = new FeedWithAGapAfterRegistering();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        AtomicReference<Throwable> fedInTheGap = new AtomicReference<>();
        feed.inTheGap = () -> fedInTheGap.set(catchThrowable(() -> feed.accept(cloudEvent("fed", "Created"))));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(fedInTheGap.get()).as("what feeding the push feed in the gap threw").isInstanceOf(IllegalStateException.class);
        assertThat(subscription.waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        store.write("s1", List.of(cloudEvent("e2", "Updated")));
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled").containsExactly("e1", "e2"));
    }

    @Test
    void a_store_write_while_a_paired_subscription_registers_is_handled_once() {
        // Given
        FeedWithAGapAfterRegistering feed = new FeedWithAGapAfterRegistering();
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        AtomicReference<Throwable> writeInTheGap = new AtomicReference<>();
        feed.inTheGap = () -> writeInTheGap.set(catchThrowable(() -> store.write("s1", List.of(cloudEvent("gap", "Created")))));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(writeInTheGap.get()).as("what writing to the store in the gap threw").isNull();
        assertThat(subscription.waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled").containsExactly("gap"));
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled after the first time").containsExactly("gap"));
    }

    @Test
    void shutdown_returns_only_once_a_racing_paired_subscribe_has_released_its_claim() throws Exception {
        // Given
        CountDownLatch claimed = new CountDownLatch(1);
        CountDownLatch proceed = latchReleasedOnTeardown();
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new StoreHoldingItsClaim(feed::accept, claimed, proceed);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        FutureTask<Void> subscribe = new FutureTask<>(() -> {
            try {
                model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
                });
            } catch (IllegalStateException refused) {
                // Refused, or installed and then closed by the shutdown, depending on which takes the model first
            }
            return null;
        });
        Thread subscriber = new Thread(subscribe);
        subscriber.start();
        assertThat(claimed.await(5, TimeUnit.SECONDS)).as("the subscribe has claimed the store").isTrue();
        FutureTask<Throwable> shutdown = new FutureTask<>(() -> {
            model.shutdown();
            return catchThrowable(() -> store.deleteEventStream("no-such-stream"));
        });
        Thread shutter = new Thread(shutdown);

        // When
        shutter.start();
        await().atMost(DELIVERY).until(() -> shutter.getState() == TERMINATED || isBlockedOn(shutter, subscriber));
        proceed.countDown();
        subscribe.get(5, TimeUnit.SECONDS);
        Throwable deleteRightAfterShutdown = shutdown.get(10, TimeUnit.SECONDS);

        // Then
        assertThat(deleteRightAfterShutdown).as("a delete right after shutdown returned").isNull();
        assertThatCode(store::deleteAll).as("a delete once both have returned").doesNotThrowAnyException();
    }

    @Test
    void an_observer_told_about_a_commit_in_the_registration_gap_cannot_feed_the_push_feed() {
        // Given
        AtomicReference<PushSubscriptionModel> feedRef = new AtomicReference<>();
        AtomicBoolean inTheGap = new AtomicBoolean();
        AtomicReference<RoutingOutcome> fedFromObserver = new AtomicReference<>();
        AtomicReference<Throwable> thrownFromObserver = new AtomicReference<>();
        FeedWithAGapAfterRegistering feed = new FeedWithAGapAfterRegistering((event, outcome) -> {
            // Once, for the gap commit, since the refused feed below tells the observer too
            if (inTheGap.compareAndSet(true, false)) {
                thrownFromObserver.set(catchThrowable(() -> fedFromObserver.set(feedRef.get().acceptOrDefer(cloudEvent("fed", "Created")))));
            }
        });
        feedRef.set(feed);
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        feed.inTheGap = () -> {
            inTheGap.set(true);
            store.write("s1", List.of(cloudEvent("gap", "Created")));
        };
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(thrownFromObserver.get()).as("what feeding the push feed from the observer threw").isNull();
        assertThat(fedFromObserver.get()).as("the outcome of feeding the push feed from the observer").isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(subscription.waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled from the store").containsExactly("gap"));
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled after the observer fed the push feed").containsExactly("gap"));
    }

    @Test
    void a_commit_in_the_registration_gap_is_reported_deferred_and_handled_by_the_catchup() {
        // Given
        List<String> observed = new CopyOnWriteArrayList<>();
        FeedWithAGapAfterRegistering feed = new FeedWithAGapAfterRegistering((event, outcome) -> observed.add(event.getId() + ":" + outcome));
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        feed.inTheGap = () -> store.write("s1", List.of(cloudEvent("gap", "Created")));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(observed).as("what the observer was told").containsExactly("gap:" + RoutingOutcome.DEFERRED);
        assertThat(subscription.waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled from the store").containsExactly("gap"));
    }

    @Test
    void shutdown_returns_only_once_a_cancel_that_took_the_reader_while_it_waited_for_a_replay_has_released_its_claim() throws Exception {
        // Given
        CountDownLatch releasing = new CountDownLatch(1);
        CountDownLatch proceed = latchReleasedOnTeardown();
        CountDownLatch inHandler = new CountDownLatch(1);
        CountDownLatch releaseHandler = latchReleasedOnTeardown();
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new StoreWrappingItsRelease(feed::accept, release -> () -> {
            releasing.countDown();
            awaitLatch(proceed);
            release.run();
        });
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
            inHandler.countDown();
            awaitLatch(releaseHandler);
        });
        assertThat(inHandler.await(5, TimeUnit.SECONDS)).as("the catch-up is inside the handler").isTrue();
        FutureTask<Throwable> shutdown = new FutureTask<>(() -> {
            model.shutdown();
            return catchThrowable(store::deleteAll);
        });
        Thread shutter = new Thread(shutdown);
        shutter.start();
        // The shutdown has left the model monitor and waits for the replay in flight
        await().atMost(DELIVERY).until(() -> shutter.getState() == Thread.State.TIMED_WAITING);
        Thread canceller = new Thread(() -> model.cancelSubscription("proj"));
        canceller.start();
        assertThat(releasing.await(5, TimeUnit.SECONDS)).as("the cancel is closing its reader").isTrue();

        // When
        releaseHandler.countDown();
        await().atMost(Duration.ofSeconds(10)).until(() -> shutter.getState() == TERMINATED || isWaitingInsideAReaderClose(shutter));
        proceed.countDown();
        Throwable deleteRightAfterShutdown = shutdown.get(10, TimeUnit.SECONDS);
        canceller.join(5000);

        // Then
        assertThat(deleteRightAfterShutdown).as("a delete right after shutdown returned").isNull();
    }

    @Test
    void a_store_write_from_the_paired_filter_while_it_decides_on_a_commit_in_the_registration_gap_leaves_that_commit_accepted() {
        // Given
        AtomicReference<InMemoryEventStore> storeRef = new AtomicReference<>();
        AtomicBoolean firstRead = new AtomicBoolean(true);
        FeedWithAGapAfterRegistering feed = new FeedWithAGapAfterRegistering((cloudEvent, path) -> {
            // Once, for the gap commit, so the nested commit is decided on inside the gap commit's decision
            if (firstRead.compareAndSet(true, false)) {
                storeRef.get().write("s2", List.of(cloudEvent("nested", "Created")));
            }
            return Optional.of("match");
        }, PushObserver.noop());
        feed.liveFeedReady();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader((cloudEvent, path) -> Optional.of("match"));
        storeRef.set(store);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        AtomicReference<Throwable> writeInTheGap = new AtomicReference<>();
        feed.inTheGap = () -> writeInTheGap.set(catchThrowable(() -> store.write("s1", List.of(cloudEvent("gap", "Created")))));
        List<String> handled = new CopyOnWriteArrayList<>();

        // When
        Subscription subscription = model.subscribe("proj", StreamSubscriptionFilter.filter(Filter.data("field", Condition.eq("match"))),
                StartAt.subscriptionModelDefault(), e -> handled.add(e.getId()));

        // Then
        assertThat(firstRead.get()).as("whether the paired filter is still to read the gap commit").isFalse();
        assertThat(writeInTheGap.get()).as("what writing to the store in the gap threw").isNull();
        assertThat(subscription.waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        await().atMost(DELIVERY).untilAsserted(() -> assertThat(handled).as("handled from the store").containsExactly("gap", "nested"));
        await().during(LONGER_THAN_A_TICK).atMost(LONGER_THAN_A_TICK.plusSeconds(1)).untilAsserted(() ->
                assertThat(handled).as("handled after the first time").containsExactly("gap", "nested"));
    }

    @Test
    void a_cancel_from_the_store_data_field_reader_while_shutdown_closes_the_paired_reader_lets_both_return() throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        AtomicReference<CatchupThenPushSubscriptionModel> modelRef = new AtomicReference<>();
        AtomicReference<Thread> shutterRef = new AtomicReference<>();
        CountDownLatch reading = new CountDownLatch(1);
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader((cloudEvent, path) -> {
            reading.countDown();
            Thread counting = Thread.currentThread();
            // Inside count, holding the store's lock that the shutdown's close needs to release the claim
            await().atMost(DELIVERY).until(() -> isBlockedInsideAReaderCloseOn(shutterRef.get(), counting));
            modelRef.get().cancelSubscription("proj");
            return Optional.of("match");
        });
        // Not tracked, so a deadlocked model cannot hang the teardown
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        modelRef.set(model);
        assertThat(feed.isPairedWith(store)).as("the feed is paired with the store").isTrue();
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        assertThat(model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        AtomicReference<Throwable> thrownByCount = new AtomicReference<>();
        Thread counter = new Thread(() -> thrownByCount.set(catchThrowable(() -> store.count(Filter.data("field", Condition.eq("match"))))));
        counter.setDaemon(true);
        Thread shutter = new Thread(model::shutdown);
        shutter.setDaemon(true);
        shutterRef.set(shutter);
        counter.start();
        assertThat(reading.await(5, TimeUnit.SECONDS)).as("the count is reading a data field").isTrue();

        // When
        shutter.start();
        shutter.join(DELIVERY.toMillis());
        counter.join(DELIVERY.toMillis());

        // Then
        assertThat(shutter.isAlive()).as("whether the shutdown is still running").isFalse();
        assertThat(counter.isAlive()).as("whether the count is still running").isFalse();
        assertThat(thrownByCount.get()).as("what the count threw").isNull();
        assertThatCode(store::deleteAll).as("a delete once both have returned").doesNotThrowAnyException();
    }

    @Test
    void a_call_into_the_model_from_the_store_data_field_reader_while_a_cancel_closes_the_paired_reader_lets_both_return() throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        AtomicReference<CatchupThenPushSubscriptionModel> modelRef = new AtomicReference<>();
        AtomicReference<Thread> cancellerRef = new AtomicReference<>();
        CountDownLatch reading = new CountDownLatch(1);
        InMemoryEventStore store = new InMemoryEventStore(feed::accept).withDataFieldReader((cloudEvent, path) -> {
            reading.countDown();
            Thread counting = Thread.currentThread();
            // Inside count, holding the store's lock that the cancel's close needs to release the claim
            await().atMost(DELIVERY).until(() -> isBlockedInsideAReaderCloseOn(cancellerRef.get(), counting));
            modelRef.get().cancelSubscription("other");
            return Optional.of("match");
        });
        // Not tracked, so a deadlocked model cannot hang the teardown
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, feed, null);
        modelRef.set(model);
        assertThat(feed.isPairedWith(store)).as("the feed is paired with the store").isTrue();
        store.write("s1", List.of(cloudEvent("e1", "Created")));
        assertThat(model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted(DELIVERY)).as("the catch-up started").isTrue();
        AtomicReference<Throwable> thrownByCount = new AtomicReference<>();
        Thread counter = new Thread(() -> thrownByCount.set(catchThrowable(() -> store.count(Filter.data("field", Condition.eq("match"))))));
        counter.setDaemon(true);
        Thread canceller = new Thread(() -> model.cancelSubscription("proj"));
        canceller.setDaemon(true);
        cancellerRef.set(canceller);
        counter.start();
        assertThat(reading.await(5, TimeUnit.SECONDS)).as("the count is reading a data field").isTrue();

        // When
        canceller.start();
        canceller.join(DELIVERY.toMillis());
        counter.join(DELIVERY.toMillis());

        // Then
        assertThat(canceller.isAlive()).as("whether the cancel is still running").isFalse();
        assertThat(counter.isAlive()).as("whether the count is still running").isFalse();
        assertThat(thrownByCount.get()).as("what the count threw").isNull();
        assertThatCode(store::deleteAll).as("a delete once both have returned").doesNotThrowAnyException();
    }

    @Test
    void shutdown_removes_the_live_feed_registration_before_it_closes_the_paired_reader() {
        // Given
        AtomicReference<Set<String>> registeredWhenClosing = new AtomicReference<>();
        AtomicReference<Throwable> fedWhenClosing = new AtomicReference<>();
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new StoreWrappingItsRelease(feed::accept, release -> () -> {
            registeredWhenClosing.set(feed.subscriptionIds());
            fedWhenClosing.set(catchThrowable(() -> feed.acceptOrDefer(cloudEvent("late", "Created"))));
            release.run();
        });
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        assertThat(model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }).waitUntilStarted(DELIVERY)).isTrue();

        // When
        model.shutdown();

        // Then
        assertThat(registeredWhenClosing.get()).as("the live feed registrations when the reader was closed").isEmpty();
        assertThat(fedWhenClosing.get()).as("what feeding the push feed when the reader was closed threw").isInstanceOf(IllegalStateException.class);
    }

    private static final class FeedWithAGapAfterRegistering extends PushSubscriptionModel {
        volatile Runnable inTheGap = () -> {
        };

        FeedWithAGapAfterRegistering() {
        }

        FeedWithAGapAfterRegistering(PushObserver observer) {
            super(DataFieldReader.refusing(), observer);
        }

        FeedWithAGapAfterRegistering(DataFieldReader dataFieldReader, PushObserver observer) {
            super(dataFieldReader, observer);
        }

        @Override
        Subscription subscribeCatchupThenPush(String subscriptionId, SubscriptionFilter filter, StartAt startAt, RegisteringSubscribable.RoutingAction action, boolean holdPaused) {
            Subscription subscription = super.subscribeCatchupThenPush(subscriptionId, filter, startAt, action, holdPaused);
            inTheGap.run();
            return subscription;
        }
    }

    private static final class StoreHoldingItsClaim extends InMemoryEventStore {
        private final CountDownLatch claimed;
        private final CountDownLatch proceed;

        StoreHoldingItsClaim(Consumer<List<CloudEvent>> listener, CountDownLatch claimed, CountDownLatch proceed) {
            super(listener);
            this.claimed = claimed;
            this.proceed = proceed;
        }

        @Override
        public Runnable claimAppendOnly(String owner) {
            Runnable release = super.claimAppendOnly(owner);
            claimed.countDown();
            awaitLatch(proceed);
            return release;
        }
    }

    private static final class StoreWrappingItsRelease extends InMemoryEventStore {
        private final UnaryOperator<Runnable> wrap;

        StoreWrappingItsRelease(Consumer<List<CloudEvent>> listener, UnaryOperator<Runnable> wrap) {
            super(listener);
            this.wrap = wrap;
        }

        @Override
        public Runnable claimAppendOnly(String owner) {
            return wrap.apply(super.claimAppendOnly(owner));
        }
    }

    @Test
    void a_paired_subscribe_after_shutdown_is_refused_and_leaves_the_store_open_for_deletes() {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        model.shutdown();

        // When
        Throwable thrown = catchThrowable(() -> model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
        }));

        // Then
        assertThat(thrown).as("what the subscribe after shutdown threw").isInstanceOf(IllegalStateException.class);
        assertThatCode(store::deleteAll).as("a delete after the refused subscribe").doesNotThrowAnyException();
        assertThat(contentsOf(store)).isEmpty();
    }

    @Test
    void a_paired_subscribe_waiting_for_the_model_while_it_shuts_down_leaves_the_store_open_for_deletes() throws Exception {
        // Given
        PushSubscriptionModel feed = readyFeed();
        InMemoryEventStore store = new InMemoryEventStore(feed::accept);
        CatchupThenPushSubscriptionModel model = paired(store, feed, null);
        store.write("s1", List.of(cloudEvent("1", "Created")));
        FutureTask<Void> subscribe = new FutureTask<>(() -> {
            try {
                model.subscribe("proj", null, StartAt.subscriptionModelDefault(), e -> {
                });
            } catch (IllegalStateException refused) {
                // Refused, or installed and then closed by the shutdown, depending on which takes the model first
            }
            return null;
        });
        FutureTask<Void> shutdown = new FutureTask<>(model::shutdown, null);
        Thread holder = Thread.currentThread();

        // When
        synchronized (model) {
            Thread subscriber = new Thread(subscribe);
            subscriber.start();
            await().atMost(DELIVERY).until(() -> isBlockedOn(subscriber, holder));
            Thread shutter = new Thread(shutdown);
            shutter.start();
            await().atMost(DELIVERY).until(() -> shutter.getState() == TERMINATED || isBlockedOn(shutter, holder));
        }
        subscribe.get(5, TimeUnit.SECONDS);
        shutdown.get(10, TimeUnit.SECONDS);

        // Then
        assertThatCode(store::deleteAll).as("a delete once both have returned").doesNotThrowAnyException();
        assertThat(contentsOf(store)).isEmpty();
    }

    private static boolean isBlockedOn(Thread thread, Thread lockHolder) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId());
        return info != null && info.getThreadState() == BLOCKED && info.getLockOwnerId() == lockHolder.threadId();
    }

    private static boolean isBlockedInsideAReaderCloseOn(Thread thread, Thread lockHolder) {
        if (thread == null) {
            return false;
        }
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId(), Integer.MAX_VALUE);
        return info != null && info.getThreadState() == BLOCKED && info.getLockOwnerId() == lockHolder.threadId() && isInsideAReaderClose(info);
    }

    private static boolean isWaitingInsideAReaderClose(Thread thread) {
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(thread.threadId(), Integer.MAX_VALUE);
        return info != null && info.getThreadState() == WAITING && isInsideAReaderClose(info);
    }

    private static boolean isInsideAReaderClose(ThreadInfo info) {
        String pairedReader = CatchupThenPushSubscriptionModel.class.getName() + "$PairedReader";
        return Arrays.stream(info.getStackTrace()).anyMatch(frame -> frame.getClassName().equals(pairedReader) && frame.getMethodName().equals("close"));
    }

    private CatchupThenPushSubscriptionModel paired(InMemoryEventStore store, PushSubscriptionModel feed, CheckpointStorage marker) {
        CatchupThenPushSubscriptionModel model = track(new CatchupThenPushSubscriptionModel(store, feed, marker));
        assertThat(feed.isPairedWith(store)).as("the feed is paired with the store").isTrue();
        return model;
    }

    private CatchupThenPushSubscriptionModel track(CatchupThenPushSubscriptionModel model) {
        models.add(model);
        return model;
    }

    private CountDownLatch latchReleasedOnTeardown() {
        CountDownLatch latch = new CountDownLatch(1);
        releaseOnTeardown.add(latch);
        return latch;
    }

    private static PushSubscriptionModel readyFeed() {
        PushSubscriptionModel feed = new PushSubscriptionModel();
        feed.liveFeedReady();
        return feed;
    }

    private static List<String> contentsOf(InMemoryEventStore store) {
        try (var events = store.readInPositionOrder(Filter.all(), PositionRange.fromBeginning())) {
            return events.map(e -> e.getId() + ":" + e.getType()).toList();
        }
    }

    private static List<String> idsOf(List<CloudEvent> events) {
        return events.stream().map(CloudEvent::getId).toList();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("The latch was not released in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static CloudEvent tagged(String id, String type) {
        return DcbCloudEvents.withTags(cloudEvent(id, type), List.of(Tag.parse("course:c1")));
    }

    private static CloudEvent cloudEvent(String id, String type) {
        return CloudEventBuilder.v1().withId(id).withSource(SOURCE).withType(type).build();
    }
}
