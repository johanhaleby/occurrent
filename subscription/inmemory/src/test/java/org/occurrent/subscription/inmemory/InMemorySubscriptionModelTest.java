/*
 * Copyright 2021 Johan Haleby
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

package org.occurrent.subscription.inmemory;


import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.filtermatching.jackson.JacksonDataFieldReader;
import org.occurrent.functional.CheckedFunction;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.retry.Backoff;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.inmemory.internal.WorkerThreads;
import org.occurrent.time.TimeConversion;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.condition.Condition.eq;

public class InMemorySubscriptionModelTest {

    private InMemoryEventStore inMemoryEventStore;
    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private ObjectMapper objectMapper;

    @BeforeEach
    void event_store_and_subscription_model_are_initialized_before_each_test() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        inMemoryEventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        objectMapper = new ObjectMapper();
    }

    @AfterEach
    void shutdown() {
        inMemorySubscriptionModel.shutdown();
    }

    @Test
    void inmemory_subscription_model_refuses_a_subscription_id_that_already_exists() {
        // Given
        String subscriptionId = UUID.randomUUID().toString();
        inMemorySubscriptionModel.subscribe(subscriptionId, __ -> System.out.println("hello")).waitUntilStarted();

        // When
        Throwable throwable = catchThrowable(() -> inMemorySubscriptionModel.subscribe(subscriptionId, __ -> System.out.println("hello")).waitUntilStarted());

        // Then
        assertThat(throwable).isExactlyInstanceOf(DuplicateSubscriptionIdException.class).hasMessage("Subscription " + subscriptionId + " is already defined.");
    }

    @Test
    void refuses_a_start_position_it_does_not_support() {
        Throwable throwable = catchThrowable(() -> inMemorySubscriptionModel.subscribe("subscription1", StartAt.checkpoint(new StringBasedCheckpoint("343")), __ -> {
        }));

        assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessage("InMemorySubscriptionModel only supports starting from 'now' and 'default' (StartAt.now() or StartAt.subscriptionModelDefault())");
    }
    
    @Test
    void inmemory_subscription_model_allows_cancelling_a_subscription() throws InterruptedException {
        // Given
        LocalDateTime now = LocalDateTime.now();
        CountDownLatch eventReceived = new CountDownLatch(1);
        String subscriberId = UUID.randomUUID().toString();
        inMemorySubscriptionModel.subscribe(subscriberId, __ -> eventReceived.countDown()).waitUntilStarted(Duration.of(10, ChronoUnit.SECONDS));
        NameDefined nameDefined1 = new NameDefined(UUID.randomUUID().toString(), now, "name", "name1");

        // When
        inMemoryEventStore.write("1", serialize(nameDefined1));
        // The subscription is async so we need to wait for it
        assertThat(eventReceived.await(1, SECONDS))
                .as("the event must have been delivered before the subscription is cancelled")
                .isTrue();

        inMemorySubscriptionModel.cancelSubscription(subscriberId);

        // Then
        assertAll(
                () -> assertThat(inMemorySubscriptionModel.isRunning(subscriberId)).isFalse(),
                () -> assertThat(inMemorySubscriptionModel.isPaused(subscriberId)).isFalse()
        );
    }

    @Test
    void a_cancelled_subscription_delivers_none_of_the_events_it_had_queued() throws InterruptedException {
        // Given: the action holds on to the first event, so the next two wait in the subscription's queue
        CountDownLatch handlingFirstEvent = new CountDownLatch(1);
        CountDownLatch releaseFirstEvent = new CountDownLatch(1);
        CopyOnWriteArrayList<CloudEvent> handled = new CopyOnWriteArrayList<>();
        String subscriptionId = UUID.randomUUID().toString();
        inMemorySubscriptionModel.subscribe(subscriptionId, e -> {
            handled.add(e);
            handlingFirstEvent.countDown();
            try {
                releaseFirstEvent.await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }).waitUntilStarted(Duration.of(10, ChronoUnit.SECONDS));
        LocalDateTime now = LocalDateTime.now();
        inMemoryEventStore.write("1", serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name1")));
        inMemoryEventStore.write("2", serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name2")));
        inMemoryEventStore.write("3", serialize(new NameDefined(UUID.randomUUID().toString(), now, "name", "name3")));
        assertThat(handlingFirstEvent.await(5, SECONDS)).isTrue();

        // When
        inMemorySubscriptionModel.cancelSubscription(subscriptionId);
        releaseFirstEvent.countDown();
        Thread.sleep(1000);

        // Then
        assertThat(handled).describedAs("events delivered to the cancelled subscription").hasSize(1);
    }

    @Test
    void a_subscription_goes_on_delivering_after_the_action_withdrew_an_event() throws InterruptedException {
        // Given
        CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<>();
        CountDownLatch laterEventsHandled = new CountDownLatch(2);
        String subscriptionId = UUID.randomUUID().toString();
        inMemorySubscriptionModel.subscribe(subscriptionId, cloudEvent -> {
            if (cloudEvent.getId().equals("withdrawn")) {
                throw new AttemptNotMade("withdrawn");
            }
            handled.add(cloudEvent.getId());
            laterEventsHandled.countDown();
        }).waitUntilStarted(Duration.of(10, ChronoUnit.SECONDS));
        LocalDateTime now = LocalDateTime.now();

        // When
        inMemoryEventStore.write("1", serialize(new NameDefined("withdrawn", now, "name", "name1")));
        inMemoryEventStore.write("2", serialize(new NameDefined("later1", now, "name", "name2")));
        inMemoryEventStore.write("3", serialize(new NameDefined("later2", now, "name", "name3")));
        laterEventsHandled.await(5, SECONDS);

        // Then
        assertThat(handled).as("the events the action handled after the one it withdrew").containsExactly("later1", "later2");
    }

    @Test
    void a_subscription_that_is_cancelled_while_the_action_withdraws_an_event_ends_its_task_without_an_exception() throws InterruptedException {
        // Given
        ObservableWorkerThreads workerThreads = new ObservableWorkerThreads();
        InMemorySubscriptionModel model = new InMemorySubscriptionModel(RetryStrategy.fixed(200), DataFieldReader.refusing(), workerThreads);
        InMemoryEventStore eventStore = new InMemoryEventStore(model);
        CountDownLatch handlingEvent = new CountDownLatch(1);
        CountDownLatch cancelled = new CountDownLatch(1);
        String subscriptionId = UUID.randomUUID().toString();

        try {
            model.subscribe(subscriptionId, cloudEvent -> {
                handlingEvent.countDown();
                try {
                    cancelled.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                throw new AttemptNotMade("withdrawn");
            }).waitUntilStarted(Duration.of(10, ChronoUnit.SECONDS));
            eventStore.write("1", serialize(new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name1")));
            assertThat(handlingEvent.await(5, SECONDS)).as("the event is in the action").isTrue();

            // When
            model.cancelSubscription(subscriptionId);
            cancelled.countDown();
            boolean taskEnded = workerThreads.workerEnded.await(5, SECONDS);

            // Then
            assertAll(
                    () -> assertThat(taskEnded).as("the subscription's task ended").isTrue(),
                    () -> assertThat(workerThreads.thrownByAWorker).as("what left the subscription's task").isEmpty()
            );
        } finally {
            cancelled.countDown();
            model.shutdown();
        }
    }

    @Nested
    @DisplayName("when a subscription holds an event")
    class When_a_subscription_holds_an_event {

        private InMemorySubscriptionModel model;

        @AfterEach
        void shutdown_the_model() {
            if (model != null) {
                model.shutdown();
            }
        }

        @Test
        void it_is_neither_running_nor_paused_while_a_sibling_settles_two_batches_in_order() {
            // Given
            model = new InMemorySubscriptionModel(RetryStrategy.none());
            List<String> handledBySibling = new CopyOnWriteArrayList<>();
            InMemorySubscription held = (InMemorySubscription) model.subscribe("held", cloudEvent -> {
                throw new IllegalStateException("boom");
            });
            model.subscribe("sibling", cloudEvent -> handledBySibling.add(cloudEvent.getId()));

            // When
            model.accept(List.of(cloudEvent("1"), cloudEvent("2")));
            InMemorySubscription.Hold hold = awaitHold(held);
            model.accept(List.of(cloudEvent("3"), cloudEvent("4")));
            Awaitility.await().atMost(5, SECONDS).until(() -> handledBySibling.size() >= 4);

            // Then
            assertAll(
                    () -> assertThat(model.isRunning("held")).isFalse(),
                    () -> assertThat(model.isPaused("held")).isFalse(),
                    () -> assertThat(model.isRunning("sibling")).isTrue(),
                    () -> assertThat(hold.event().getId()).isEqualTo("1"),
                    () -> assertThat(hold.stage()).isEqualTo(InMemorySubscription.Stage.HANDLING),
                    () -> assertThat(handledBySibling).containsExactly("1", "2", "3", "4")
            );
        }

        @Test
        void recovery_runs_the_held_event_and_those_behind_it_once_each_without_matching_the_held_one_again() {
            // Given a filter on a payload field, so that each call of the matcher is one read
            List<String> matched = new CopyOnWriteArrayList<>();
            List<String> invocations = new CopyOnWriteArrayList<>();
            DataFieldReader jackson = new JacksonDataFieldReader();
            model = new InMemorySubscriptionModel(RetryStrategy.none(), (cloudEvent, path) -> {
                matched.add(cloudEvent.getId());
                return jackson.read(cloudEvent, path);
            });
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("recovering",
                    StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> {
                        invocations.add(cloudEvent.getId());
                        if (invocations.size() == 1) {
                            throw new IllegalStateException("boom");
                        }
                    });
            model.accept(List.of(eventWithAmount("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);
            model.accept(List.of(eventWithAmount("2"), eventWithAmount("3")));

            // When
            InMemorySubscription.Recovery recovery = hold.recover();
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(recovery).isEqualTo(InMemorySubscription.Recovery.ACCEPTED),
                    () -> assertThat(invocations).containsExactly("1", "1", "2", "3"),
                    () -> assertThat(matched).containsExactly("1", "2", "3"),
                    () -> assertThat(subscription.hold()).isEmpty(),
                    () -> assertThat(model.isRunning("recovering")).isTrue()
            );
        }

        @Test
        @Timeout(value = 30, unit = SECONDS)
        void events_its_filter_rejects_settle_while_the_hold_lasts_and_the_accepted_ones_are_handled_in_order_after_the_held_one() {
            // Given a subscription that accepts one type only and holds the first event of that type
            List<String> invocations = new CopyOnWriteArrayList<>();
            model = new InMemorySubscriptionModel(RetryStrategy.none());
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("filtering",
                    StreamSubscriptionFilter.filter(Filter.type("Test")), cloudEvent -> {
                        invocations.add(cloudEvent.getId());
                        if (invocations.size() == 1) {
                            throw new IllegalStateException("boom");
                        }
                    });
            model.accept(List.of(cloudEvent("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);

            // When
            IntStream.range(0, 1_000).forEach(i -> model.accept(List.of(eventOfOtherType("other-" + i))));
            model.accept(List.of(eventOfOtherType("other-before"), cloudEvent("2"), eventOfOtherType("other-between"), cloudEvent("3")));
            // The wait only gives the worker time, the assertion below is what decides
            catchThrowable(() -> Awaitility.await().atMost(5, SECONDS).until(() -> subscription.queued() == 3));
            int queuedWhileHeld = subscription.queued();
            hold.recover();
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(queuedWhileHeld).as("only the held event and the two accepted ones behind it are unsettled").isEqualTo(3),
                    () -> assertThat(invocations).containsExactly("1", "1", "2", "3")
            );
        }

        @Test
        @Timeout(value = 10, unit = SECONDS)
        void an_event_reaches_its_action_before_its_filter_has_matched_the_next_one_of_the_same_publish() {
            // Given a filter whose matching of the second event waits for the first one to be handled
            CountDownLatch firstHandled = new CountDownLatch(1);
            AtomicBoolean handledWhileMatchingTheSecond = new AtomicBoolean();
            List<String> invocations = new CopyOnWriteArrayList<>();
            DataFieldReader jackson = new JacksonDataFieldReader();
            model = new InMemorySubscriptionModel(RetryStrategy.none(), (cloudEvent, path) -> {
                if (cloudEvent.getId().equals("2")) {
                    try {
                        handledWhileMatchingTheSecond.set(firstHandled.await(5, SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
                return jackson.read(cloudEvent, path);
            });
            model.subscribe("waiting-matcher", StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> {
                invocations.add(cloudEvent.getId());
                firstHandled.countDown();
            });

            // When
            model.accept(List.of(eventWithAmount("1"), eventWithAmount("2")));
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(handledWhileMatchingTheSecond).as("the first event was handled while the second was being matched").isTrue(),
                    () -> assertThat(invocations).containsExactly("1", "2")
            );
        }

        @Test
        void two_racing_recoveries_of_one_hold_accept_one_and_run_the_held_event_once_more() throws Exception {
            // Given
            List<String> invocations = new CopyOnWriteArrayList<>();
            model = new InMemorySubscriptionModel(RetryStrategy.none());
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("raced", cloudEvent -> {
                invocations.add(cloudEvent.getId());
                if (invocations.size() == 1) {
                    throw new IllegalStateException("boom");
                }
            });
            model.accept(List.of(cloudEvent("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);
            CountDownLatch start = new CountDownLatch(1);
            Callable<InMemorySubscription.Recovery> recover = () -> {
                assertThat(start.await(5, SECONDS)).isTrue();
                return hold.recover();
            };
            FutureTask<InMemorySubscription.Recovery> first = new FutureTask<>(recover);
            FutureTask<InMemorySubscription.Recovery> second = new FutureTask<>(recover);
            new Thread(first).start();
            new Thread(second).start();

            // When
            start.countDown();
            List<InMemorySubscription.Recovery> recoveries = List.of(first.get(5, SECONDS), second.get(5, SECONDS));
            model.accept(List.of(cloudEvent("2")));
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(recoveries).containsExactlyInAnyOrder(
                            InMemorySubscription.Recovery.ACCEPTED, InMemorySubscription.Recovery.ALREADY_REQUESTED),
                    () -> assertThat(invocations).containsExactly("1", "1", "2")
            );
        }

        @Test
        void a_matcher_that_keeps_throwing_holds_the_event_at_the_matching_stage() {
            // Given
            AtomicInteger reads = new AtomicInteger();
            List<String> invocations = new CopyOnWriteArrayList<>();
            IllegalStateException unreadable = new IllegalStateException("unreadable");
            model = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(3).backoff(Backoff.none()), (cloudEvent, path) -> {
                reads.incrementAndGet();
                throw unreadable;
            });
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("unmatchable",
                    StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> invocations.add(cloudEvent.getId()));

            // When
            model.accept(List.of(eventWithAmount("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);

            // Then
            assertAll(
                    () -> assertThat(hold.stage()).isEqualTo(InMemorySubscription.Stage.MATCHING),
                    () -> assertThat(hold.event().getId()).isEqualTo("1"),
                    () -> assertThat(hold.subscriptionId()).isEqualTo("unmatchable"),
                    () -> assertThat(hold.cause()).isSameAs(unreadable),
                    () -> assertThat(reads).as("maxAttempts reads on the subscription's thread").hasValue(3),
                    () -> assertThat(invocations).isEmpty()
            );
        }

        @Test
        @Timeout(value = 30, unit = SECONDS)
        void a_matcher_that_gives_up_behind_an_action_hold_keeps_that_hold_and_the_commit_order_until_recovery() {
            // Given an action that fails until recovery, and a filter that can't read the second event until then
            AtomicBoolean actionFails = new AtomicBoolean(true);
            AtomicBoolean secondEventUnreadable = new AtomicBoolean(true);
            IllegalStateException actionFailure = new IllegalStateException("boom");
            List<String> reads = new CopyOnWriteArrayList<>();
            List<String> invocations = new CopyOnWriteArrayList<>();
            DataFieldReader jackson = new JacksonDataFieldReader();
            ObservableWorkerThreads workerThreads = new ObservableWorkerThreads();
            model = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(3).backoff(Backoff.none()), (cloudEvent, path) -> {
                reads.add(cloudEvent.getId());
                if (cloudEvent.getId().equals("2") && secondEventUnreadable.get()) {
                    throw new IllegalStateException("unreadable");
                }
                return jackson.read(cloudEvent, path);
            }, workerThreads);
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("behind-a-hold",
                    StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> {
                        invocations.add(cloudEvent.getId());
                        if (actionFails.get()) {
                            throw actionFailure;
                        }
                    });
            model.accept(List.of(eventWithAmount("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);

            // When the matcher gives up on the second event, and a third one arrives after that
            model.accept(List.of(eventWithAmount("2")));
            // The worker only parks once it has dealt with the matcher giving up
            Awaitility.await().atMost(5, SECONDS).until(() -> Collections.frequency(reads, "2") == 3
                    && workerThreads.workers.get(0).getState() == Thread.State.WAITING);
            model.accept(List.of(eventWithAmount("3")));
            InMemorySubscription.Hold holdAfterMatcherGaveUp = subscription.hold().orElseThrow();
            int queuedWhileHeld = subscription.queued();
            List<String> invocationsWhileHeld = List.copyOf(invocations);
            actionFails.set(false);
            secondEventUnreadable.set(false);
            hold.recover();
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(holdAfterMatcherGaveUp).isSameAs(hold),
                    () -> assertThat(hold.event().getId()).isEqualTo("1"),
                    () -> assertThat(hold.stage()).isEqualTo(InMemorySubscription.Stage.HANDLING),
                    () -> assertThat(hold.cause()).isSameAs(actionFailure),
                    () -> assertThat(queuedWhileHeld).as("the held event and the two behind it are unsettled").isEqualTo(3),
                    () -> assertThat(invocationsWhileHeld).containsExactly("1", "1", "1"),
                    () -> assertThat(invocations).containsExactly("1", "1", "1", "1", "2", "3"),
                    () -> assertThat(reads).containsExactly("1", "2", "2", "2", "2", "3")
            );
        }

        @Test
        @Timeout(value = 30, unit = SECONDS)
        void a_recovery_while_the_matcher_retries_an_event_behind_the_hold_calls_the_held_action_before_that_event_can_be_held() {
            // Given an action that fails until recovery, and a filter that can't read the third event and blocks on its first try
            AtomicBoolean actionFails = new AtomicBoolean(true);
            AtomicBoolean firstReadOfThirdEvent = new AtomicBoolean(true);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<InMemorySubscription> subscriptionRef = new AtomicReference<>();
            List<String> reads = new CopyOnWriteArrayList<>();
            List<String> invocations = new CopyOnWriteArrayList<>();
            List<Boolean> holdPresentAtInvocation = new CopyOnWriteArrayList<>();
            DataFieldReader jackson = new JacksonDataFieldReader();
            model = new InMemorySubscriptionModel(RetryStrategy.retry().maxAttempts(3).backoff(Backoff.none()), (cloudEvent, path) -> {
                reads.add(cloudEvent.getId());
                if (cloudEvent.getId().equals("3")) {
                    if (firstReadOfThirdEvent.getAndSet(false)) {
                        entered.countDown();
                        awaitLatch(release);
                    }
                    throw new IllegalStateException("unreadable");
                }
                return jackson.read(cloudEvent, path);
            }, new ObservableWorkerThreads());
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("recovery-during-matcher-retries",
                    StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> {
                        invocations.add(cloudEvent.getId());
                        holdPresentAtInvocation.add(subscriptionRef.get().hold().isPresent());
                        if (cloudEvent.getId().equals("1") && actionFails.get()) {
                            throw new IllegalStateException("boom");
                        }
                    });
            subscriptionRef.set(subscription);
            model.accept(List.of(eventWithAmount("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);
            model.accept(List.of(eventWithAmount("2")));
            model.accept(List.of(eventWithAmount("3")));
            awaitLatch(entered);

            // When the hold is recovered while the matcher is inside its first attempt on the third event
            actionFails.set(false);
            hold.recover();
            release.countDown();
            Awaitility.await().atMost(5, SECONDS).until(() -> subscription.hold().map(h -> h.event().getId().equals("3")).orElse(false));
            InMemorySubscription.Hold holdOnThirdEvent = subscription.hold().orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(invocations).containsExactly("1", "1", "1", "1", "2"),
                    () -> assertThat(holdPresentAtInvocation).containsExactly(false, false, false, false, false),
                    () -> assertThat(holdOnThirdEvent).isNotSameAs(hold),
                    () -> assertThat(holdOnThirdEvent.stage()).isEqualTo(InMemorySubscription.Stage.MATCHING),
                    // One read in the round that the recovery stopped, then a fresh round of three attempts
                    () -> assertThat(Collections.frequency(reads, "3")).isEqualTo(4)
            );
        }

        @Test
        @Timeout(value = 30, unit = SECONDS)
        void a_recovery_during_the_last_matcher_attempt_on_an_event_behind_the_hold_calls_the_held_action_before_that_event_can_be_held() {
            // Given no retries, an action that fails until recovery, and a filter that can't read the third event and blocks on its first try
            AtomicBoolean actionFails = new AtomicBoolean(true);
            AtomicBoolean firstReadOfThirdEvent = new AtomicBoolean(true);
            CountDownLatch entered = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            AtomicReference<InMemorySubscription> subscriptionRef = new AtomicReference<>();
            List<String> reads = new CopyOnWriteArrayList<>();
            List<String> invocations = new CopyOnWriteArrayList<>();
            List<Boolean> holdPresentAtInvocation = new CopyOnWriteArrayList<>();
            DataFieldReader jackson = new JacksonDataFieldReader();
            model = new InMemorySubscriptionModel(RetryStrategy.none(), (cloudEvent, path) -> {
                reads.add(cloudEvent.getId());
                if (cloudEvent.getId().equals("3")) {
                    if (firstReadOfThirdEvent.getAndSet(false)) {
                        entered.countDown();
                        awaitLatch(release);
                    }
                    throw new IllegalStateException("unreadable");
                }
                return jackson.read(cloudEvent, path);
            }, new ObservableWorkerThreads());
            InMemorySubscription subscription = (InMemorySubscription) model.subscribe("recovery-during-last-matcher-attempt",
                    StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> {
                        invocations.add(cloudEvent.getId());
                        holdPresentAtInvocation.add(subscriptionRef.get().hold().isPresent());
                        if (cloudEvent.getId().equals("1") && actionFails.get()) {
                            throw new IllegalStateException("boom");
                        }
                    });
            subscriptionRef.set(subscription);
            model.accept(List.of(eventWithAmount("1")));
            InMemorySubscription.Hold hold = awaitHold(subscription);
            model.accept(List.of(eventWithAmount("2")));
            model.accept(List.of(eventWithAmount("3")));
            awaitLatch(entered);

            // When the hold is recovered while the matcher is inside its only attempt on the third event
            actionFails.set(false);
            hold.recover();
            release.countDown();
            Awaitility.await().atMost(5, SECONDS).until(() -> subscription.hold().map(h -> h.event().getId().equals("3")).orElse(false));
            InMemorySubscription.Hold holdOnThirdEvent = subscription.hold().orElseThrow();

            // Then
            assertAll(
                    () -> assertThat(invocations).containsExactly("1", "1", "2"),
                    () -> assertThat(holdPresentAtInvocation).containsExactly(false, false, false),
                    () -> assertThat(holdOnThirdEvent).isNotSameAs(hold),
                    () -> assertThat(holdOnThirdEvent.stage()).isEqualTo(InMemorySubscription.Stage.MATCHING),
                    // The attempt under way at the recovery holds nothing, and the fresh round makes its one attempt
                    () -> assertThat(Collections.frequency(reads, "3")).isEqualTo(2)
            );
        }

        private void awaitLatch(CountDownLatch latch) {
            try {
                assertThat(latch.await(5, SECONDS)).isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }

        @Test
        void cancelling_during_a_recovered_invocation_leaves_nothing_to_a_new_subscription_with_the_same_id() throws Exception {
            // Given an old subscription that was held, recovered, and is now inside its action again
            ObservableWorkerThreads workerThreads = new ObservableWorkerThreads();
            model = new InMemorySubscriptionModel(RetryStrategy.none(), DataFieldReader.refusing(), workerThreads);
            List<String> handledByOld = new CopyOnWriteArrayList<>();
            CountDownLatch oldInAction = new CountDownLatch(1);
            CountDownLatch releaseOld = new CountDownLatch(1);
            CountDownLatch releaseNew = new CountDownLatch(1);
            InMemorySubscription old = (InMemorySubscription) model.subscribe("reused", cloudEvent -> {
                handledByOld.add(cloudEvent.getId());
                if (handledByOld.size() == 1) {
                    throw new IllegalStateException("boom");
                }
                oldInAction.countDown();
                awaitRelease(releaseOld);
            });
            model.accept(List.of(cloudEvent("1")));
            InMemorySubscription.Hold oldHold = awaitHold(old);
            oldHold.recover();
            try {
                assertThat(oldInAction.await(5, SECONDS)).as("the event is in the action again").isTrue();
                model.accept(List.of(cloudEvent("2")));
                FutureTask<Void> wait = new FutureTask<>(() -> model.waitUntilAllEventsProcessed(Duration.ofSeconds(10)), null);
                Thread waiter = new Thread(wait, "waiter");
                waiter.start();
                Awaitility.await().atMost(5, SECONDS).until(() -> waiter.getState() == Thread.State.TIMED_WAITING);

                // When
                model.cancelSubscription("reused");
                Throwable waitFailure = catchThrowable(() -> wait.get(5, SECONDS));
                List<String> handledByNew = new CopyOnWriteArrayList<>();
                InMemorySubscription replacement = (InMemorySubscription) model.subscribe("reused", cloudEvent -> {
                    awaitRelease(releaseNew);
                    handledByNew.add(cloudEvent.getId());
                });
                model.accept(List.of(cloudEvent("3")));
                releaseOld.countDown();
                Thread oldWorker = workerThreads.workers.get(0);
                oldWorker.join(SECONDS.toMillis(5));
                Throwable waitWhileNewIsBusy = catchThrowable(() -> model.waitUntilAllEventsProcessed(Duration.ofMillis(200)));
                releaseNew.countDown();
                model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));
                InMemorySubscription.Recovery lateRecovery = oldHold.recover();

                // Then
                assertAll(
                        () -> assertThat(waitFailure).cause().isInstanceOf(IllegalStateException.class),
                        () -> assertThat(oldWorker.isAlive()).as("the old worker is still running").isFalse(),
                        () -> assertThat(waitWhileNewIsBusy).isInstanceOf(IllegalStateException.class).hasMessageContaining("reused"),
                        () -> assertThat(handledByOld).containsExactly("1", "1"),
                        () -> assertThat(handledByNew).containsExactly("3"),
                        () -> assertThat(lateRecovery).isEqualTo(InMemorySubscription.Recovery.CANCELLED),
                        () -> assertThat(old.hold()).isEmpty(),
                        () -> assertThat(replacement.hold()).isEmpty(),
                        () -> assertThat(model.isRunning("reused")).isTrue()
                );
            } finally {
                releaseOld.countDown();
                releaseNew.countDown();
            }
        }
    }

    @Nested
    @DisplayName("when a dynamic start at is resolved")
    class When_a_dynamic_start_at_is_resolved {

        @Test
        @Timeout(value = 20, unit = SECONDS)
        void it_can_wait_for_a_write_made_by_another_thread() throws InterruptedException {
            // Given
            CountDownLatch written = new CountDownLatch(1);
            Thread writer = new Thread(() -> {
                inMemorySubscriptionModel.accept(List.of(cloudEvent("1")));
                written.countDown();
            });
            AtomicBoolean writeCompletedWhileResolving = new AtomicBoolean();
            StartAt startAt = StartAt.dynamic(() -> {
                writer.start();
                try {
                    writeCompletedWhileResolving.set(written.await(5, SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return StartAt.now();
            });

            // When
            inMemorySubscriptionModel.subscribe("dynamic", null, startAt, cloudEvent -> {
            });
            writer.join(5_000);

            // Then
            assertThat(writeCompletedWhileResolving).as("the write returned while the start at was being resolved").isTrue();
        }
    }

    @Test
    void a_backlog_of_ten_thousand_events_admitted_while_the_action_is_busy_is_handled_in_order() throws InterruptedException {
        // Given
        ConcurrentLinkedQueue<String> handled = new ConcurrentLinkedQueue<>();
        CountDownLatch busy = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        inMemorySubscriptionModel.subscribe("backlog", cloudEvent -> {
            busy.countDown();
            awaitRelease(release);
            handled.add(cloudEvent.getId());
        });
        List<String> ids = IntStream.range(0, 10_000).mapToObj(Integer::toString).toList();
        inMemorySubscriptionModel.accept(List.of(cloudEvent(ids.get(0))));
        assertThat(busy.await(5, SECONDS)).as("the first event is in the action").isTrue();

        // When
        ids.stream().skip(1).forEach(id -> inMemorySubscriptionModel.accept(List.of(cloudEvent(id))));
        release.countDown();
        inMemorySubscriptionModel.waitUntilAllEventsProcessed(Duration.ofSeconds(10));

        // Then
        assertThat(handled).containsExactlyElementsOf(ids);
    }

    @Test
    @Timeout(value = 20, unit = SECONDS)
    void a_write_committed_while_the_filter_is_matching_the_previous_one_is_handled_after_it() throws InterruptedException {
        // Given
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        InMemorySubscriptionModel model = new InMemorySubscriptionModel(RetryStrategy.none(), parkingOn("e1", parked, release));
        InMemoryEventStore eventStore = new InMemoryEventStore(model);
        List<String> handled = new CopyOnWriteArrayList<>();
        try {
            model.subscribe("parking", StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> handled.add(cloudEvent.getId())).waitUntilStarted();
            Thread writerOfE1 = new Thread(() -> eventStore.write("stream", List.of(eventWithAmount("e1"))));
            writerOfE1.start();
            assertThat(parked.await(5, SECONDS)).as("the filter is matching e1").isTrue();

            // When
            Thread writerOfE2 = new Thread(() -> eventStore.write("stream", List.of(eventWithAmount("e2"))));
            writerOfE2.start();
            writerOfE2.join(5_000);
            boolean e2WrittenWhileE1Parked = !writerOfE2.isAlive();
            release.countDown();
            writerOfE1.join(5_000);
            model.waitUntilAllEventsProcessed(Duration.ofSeconds(5));

            // Then
            assertAll(
                    () -> assertThat(e2WrittenWhileE1Parked).as("the write of e2 returns while the filter is matching e1").isTrue(),
                    () -> assertThat(handled).containsExactly("e1", "e2")
            );
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    @Test
    @Timeout(value = 20, unit = SECONDS)
    void a_filter_that_hangs_holds_up_only_its_own_subscription() throws InterruptedException {
        // Given
        CountDownLatch parked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        InMemorySubscriptionModel model = new InMemorySubscriptionModel(RetryStrategy.none(), parkingOn("e1", parked, release));
        InMemoryEventStore eventStore = new InMemoryEventStore(model);
        List<String> handledByX = new CopyOnWriteArrayList<>();
        List<String> handledByY = new CopyOnWriteArrayList<>();
        try {
            model.subscribe("x", StreamSubscriptionFilter.filter(Filter.data("amount", eq(42))), cloudEvent -> handledByX.add(cloudEvent.getId())).waitUntilStarted();
            model.subscribe("y", cloudEvent -> handledByY.add(cloudEvent.getId())).waitUntilStarted();

            // When
            new Thread(() -> eventStore.write("stream", List.of(eventWithAmount("e1")))).start();
            assertThat(parked.await(5, SECONDS)).as("x's filter is matching e1").isTrue();
            new Thread(() -> eventStore.write("stream", List.of(eventWithAmount("e2")))).start();

            // Then
            Awaitility.await().atMost(5, SECONDS).untilAsserted(() -> assertThat(handledByY).containsExactly("e1", "e2"));
            assertAll(
                    () -> assertThat(release.getCount()).as("x's filter still hangs on e1").isEqualTo(1),
                    () -> assertThat(handledByX).isEmpty()
            );
        } finally {
            release.countDown();
            model.shutdown();
        }
    }

    @Test
    @Timeout(value = 20, unit = SECONDS)
    void an_action_that_hangs_holds_up_no_later_commit_to_another_subscription() throws InterruptedException {
        // Given
        CountDownLatch stuck = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch yGotE2 = new CountDownLatch(1);
        List<String> handledByY = new CopyOnWriteArrayList<>();
        try {
            inMemorySubscriptionModel.subscribe("x", cloudEvent -> {
                stuck.countDown();
                awaitRelease(release);
            }).waitUntilStarted();
            inMemorySubscriptionModel.subscribe("y", cloudEvent -> {
                handledByY.add(cloudEvent.getId());
                if (cloudEvent.getId().equals("e2")) {
                    yGotE2.countDown();
                }
            }).waitUntilStarted();
            inMemoryEventStore.write("a", List.of(cloudEvent("e1")));
            assertThat(stuck.await(2, SECONDS)).as("x's action hangs on e1").isTrue();

            // When
            inMemoryEventStore.write("b", List.of(cloudEvent("e2")));

            // Then
            assertAll(
                    () -> assertThat(yGotE2.await(2, SECONDS)).as("y gets e2 while x's action hangs on e1").isTrue(),
                    () -> assertThat(release.getCount()).as("x's action still hangs on e1").isEqualTo(1),
                    () -> assertThat(handledByY).containsExactly("e1", "e2")
            );
        } finally {
            release.countDown();
        }
    }

    @Test
    @Timeout(value = 20, unit = SECONDS)
    void a_worker_factory_that_writes_to_the_store_does_not_deadlock_subscribe_with_a_concurrent_write() throws InterruptedException {
        // Given
        AtomicReference<InMemoryEventStore> storeRef = new AtomicReference<>();
        AtomicReference<Thread> concurrentWriterRef = new AtomicReference<>();
        CountDownLatch inNewWorker = new CountDownLatch(1);
        CountDownLatch concurrentWriterStarted = new CountDownLatch(1);
        WorkerThreads writingWorkerThreads = (subscriptionId, worker) -> {
            inNewWorker.countDown();
            awaitRelease(concurrentWriterStarted);
            awaitEndedOrBlockedOnALockOfTheCurrentThread(concurrentWriterRef.get());
            storeRef.get().write("from-new-worker", List.of(cloudEvent("e2")));
            Thread thread = new Thread(worker);
            thread.setDaemon(true);
            return thread;
        };
        InMemorySubscriptionModel model = new InMemorySubscriptionModel(RetryStrategy.none(), DataFieldReader.refusing(), writingWorkerThreads);
        storeRef.set(new InMemoryEventStore(model));
        Thread subscriber = new Thread(() -> model.subscribe("s", cloudEvent -> {
        }));
        subscriber.setDaemon(true);
        Thread concurrentWriter = new Thread(() -> storeRef.get().write("concurrent", List.of(cloudEvent("e1"))));
        concurrentWriter.setDaemon(true);
        concurrentWriterRef.set(concurrentWriter);

        // When
        subscriber.start();
        assertThat(inNewWorker.await(2, SECONDS)).as("subscribe asks for its worker").isTrue();
        concurrentWriter.start();
        concurrentWriterStarted.countDown();
        subscriber.join(2_000);
        concurrentWriter.join(2_000);

        // Then
        boolean subscribed = !subscriber.isAlive();
        boolean written = !concurrentWriter.isAlive();
        if (subscribed && written) {
            model.shutdown();
        }
        assertAll(
                () -> assertThat(subscribed).as("subscribe returns").isTrue(),
                () -> assertThat(written).as("the concurrent write returns").isTrue()
        );
    }

    // Waits until the thread has ended, or is blocked on a lock the calling thread holds, whichever comes first
    private static void awaitEndedOrBlockedOnALockOfTheCurrentThread(Thread thread) {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        long current = Thread.currentThread().threadId();
        long deadline = System.nanoTime() + SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (thread.getState() == Thread.State.TERMINATED) {
                return;
            }
            ThreadInfo info = threads.getThreadInfo(thread.threadId());
            if (info != null && info.getThreadState() == Thread.State.BLOCKED && info.getLockOwnerId() == current) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new IllegalStateException(thread.getName() + " neither ended nor blocked on a lock of " + Thread.currentThread().getName() + " within 2 seconds");
    }

    // Reads data fields with Jackson, but parks the read of the event with the given id until release
    private static DataFieldReader parkingOn(String id, CountDownLatch parked, CountDownLatch release) {
        DataFieldReader jackson = new JacksonDataFieldReader();
        return (cloudEvent, path) -> {
            if (cloudEvent.getId().equals(id)) {
                parked.countDown();
                awaitRelease(release);
            }
            return jackson.read(cloudEvent, path);
        };
    }

    // Records what each worker it runs throws, and when one ends
    private static final class ObservableWorkerThreads implements WorkerThreads {
        final CopyOnWriteArrayList<Thread> workers = new CopyOnWriteArrayList<>();
        final CopyOnWriteArrayList<Throwable> thrownByAWorker = new CopyOnWriteArrayList<>();
        final CountDownLatch workerEnded = new CountDownLatch(1);

        @Override
        public Thread newWorker(String subscriptionId, Runnable worker) {
            Thread thread = new Thread(() -> {
                try {
                    worker.run();
                } catch (Throwable thrown) {
                    thrownByAWorker.add(thrown);
                } finally {
                    workerEnded.countDown();
                }
            });
            workers.add(thread);
            return thread;
        }
    }

    private static InMemorySubscription.Hold awaitHold(InMemorySubscription subscription) {
        Awaitility.await().atMost(5, SECONDS).until(() -> subscription.hold().isPresent());
        return subscription.hold().orElseThrow();
    }

    private static void awaitRelease(CountDownLatch latch) {
        try {
            if (!latch.await(10, SECONDS)) {
                throw new IllegalStateException("Latch was never released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static CloudEvent cloudEvent(String id) {
        return io.cloudevents.core.builder.CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Test")
                .build();
    }

    private static CloudEvent eventOfOtherType(String id) {
        return io.cloudevents.core.builder.CloudEventBuilder.v1(cloudEvent(id))
                .withType("Other")
                .build();
    }

    private static CloudEvent eventWithAmount(String id) {
        return io.cloudevents.core.builder.CloudEventBuilder.v1(cloudEvent(id))
                .withDataContentType("application/json")
                .withData("{\"amount\":42}".getBytes(StandardCharsets.UTF_8))
                .build();
    }

    private List<CloudEvent> serialize(DomainEvent e) {
        return List.of(io.cloudevents.core.builder.CloudEventBuilder.v1()
                .withId(e.eventId())
                .withSource(URI.create("http://name"))
                .withType(e.getClass().getName())
                .withTime(TimeConversion.toLocalDateTime(e.timestamp()).atOffset(UTC))
                .withSubject(e.name())
                .withDataContentType("application/json")
                .withData(CheckedFunction.unchecked(objectMapper::writeValueAsBytes).apply(e))
                .build());
    }
}