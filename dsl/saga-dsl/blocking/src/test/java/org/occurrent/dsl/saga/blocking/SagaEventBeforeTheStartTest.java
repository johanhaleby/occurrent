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

package org.occurrent.dsl.saga.blocking;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.saga.*;
import org.occurrent.dsl.saga.blocking.SagaSubscription.ReleaseResult;
import org.occurrent.dsl.saga.codec.SagaStateCodec;
import org.occurrent.dsl.saga.codec.StoredSaga;
import org.occurrent.dsl.saga.internal.SagaEnvelopes;
import org.occurrent.dsl.saga.internal.SkippedInputKey;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * An event that reaches a saga instance before its start event is held, not dropped. Once the start event applies, each
 * held event applies once, the events of each stream in stream version order, and no held record is left behind.
 */
@DisplayName("An event that arrives before the start event of its saga instance")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaEventBeforeTheStartTest {

    private static final String ORDER = "o1";
    private static final String LINES = "lines-o1";
    private static final String EXTRAS = "extras-o1";
    private static final Duration BUDGET = Duration.ofMinutes(1);
    private static final SagaRunnerConfig CONFIG = SagaRunnerConfig.defaults().withQuarantineAfter(BUDGET)
            .withRedeliveryDetection(RedeliveryDetection.BEST_EFFORT);

    sealed interface OrderEvent permits OrderPlaced, ItemAdded {
        String eventId();

        String orderId();
    }

    record OrderPlaced(String eventId, String orderId) implements OrderEvent {
    }

    record ItemAdded(String eventId, String orderId, String item) implements OrderEvent {
    }

    record Open(String orderId) {
    }

    record Pack(String orderId, String item) {
    }

    record Order(String orderId, List<String> items) {
        Order with(String item) {
            List<String> added = new ArrayList<>(items);
            added.add(item);
            return new Order(orderId, List.copyOf(added));
        }
    }

    private boolean startFailsOnce = false;
    private boolean itemFails = false;
    // The held record with this key is still listed by key but its payload no longer decodes
    private @Nullable String unreadableHeldKey;
    // The same for a record of an input that reached the quarantined instance
    private @Nullable String unreadableRecordedKey;
    private boolean crashOnNextHeldFold = false;
    private boolean crashOnNextHeldRead = false;
    private boolean stopBeforeTheNextFold = false;
    private boolean loseNextFailureRecord = false;
    private String failingItem = "";
    private boolean stateUnreadable = false;
    // Reads without the state still work
    private boolean stateUndecodable = false;
    private boolean writesAreNotAtomic = false;
    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-01T00:00:00Z"));
    private final InMemoryEventStore eventStore = new InMemoryEventStore();
    private final CloudEventConverter<OrderEvent> converter = new JacksonCloudEventConverter.Builder<OrderEvent>(new ObjectMapper(), URI.create("urn:orders"))
            .idMapper(OrderEvent::eventId).build();
    private final List<Object> dispatched = new CopyOnWriteArrayList<>();
    private final AtomicInteger eventIds = new AtomicInteger();
    private final InMemorySagaStateStore<Order> inMemory = new InMemorySagaStateStore<>();
    private final SagaEnvelopes<Order> envelopes = SagaEnvelopes.of(inMemory, null);

    private Saga<OrderEvent, Order, Object> saga() {
        return Saga.<OrderEvent, Order, Object>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderPlaced.class, (state, e) -> new Order(e.orderId(), List.of()))
                .react(OrderPlaced.class, (state, e) -> {
                    if (startFailsOnce) {
                        startFailsOnce = false;
                        throw new IllegalStateException("cannot open " + e.orderId());
                    }
                    return List.of(SagaEffect.issue(new Open(e.orderId())));
                })
                .evolve(ItemAdded.class, (state, e) -> state.with(e.item()))
                .react(ItemAdded.class, (state, e) -> {
                    if (itemFails || e.item().equals(failingItem)) {
                        throw new IllegalStateException("cannot pack " + e.item());
                    }
                    return List.of(SagaEffect.issue(new Pack(e.orderId(), e.item())));
                })
                .build();
    }

    @Test
    void events_of_one_stream_that_arrive_reordered_apply_in_stream_version_order_after_the_start() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent second = append(ORDER, added("a"));
        CloudEvent third = append(ORDER, added("b"));

        execution.onCloudEvent(third);
        execution.onCloudEvent(second);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactlyInAnyOrder(keyOf(third), keyOf(second)),
                () -> assertThat(items()).containsExactly("a", "b"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void events_of_two_streams_apply_in_version_order_within_each_stream() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent line1 = append(LINES, added("line1"));
        CloudEvent line2 = append(LINES, added("line2"));
        CloudEvent extra1 = append(EXTRAS, added("extra1"));
        CloudEvent extra2 = append(EXTRAS, added("extra2"));

        // Admitted as extras, lines, extras, lines, with the lines in reverse version order
        execution.onCloudEvent(extra1);
        execution.onCloudEvent(line2);
        execution.onCloudEvent(extra2);
        execution.onCloudEvent(line1);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        // The order is computed again over the records still held after each fold, so a crash and retry give the same one
        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactlyInAnyOrder(keyOf(extra1), keyOf(line2), keyOf(extra2), keyOf(line1)),
                () -> assertThat(items()).containsExactly("extra1", "line1", "line2", "extra2"),
                () -> assertThat(dispatched).containsExactly(open(), pack("extra1"), pack("line1"), pack("line2"), pack("extra2")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_that_overtakes_a_failed_start_applies_once_when_the_start_is_delivered_again() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        startFailsOnce = true;

        Throwable firstStart = catchThrowable(() -> execution.onCloudEvent(placed));
        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(firstStart).hasStackTraceContaining("cannot open o1"),
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(item)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_without_stream_id_and_version_is_held_under_its_cloud_event_key_and_applies_after_the_start() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = withoutStream(append(ORDER, added("a")));

        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(item)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_with_a_lower_stream_version_than_the_start_event_still_applies_once() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent item = append(ORDER, added("a"));
        CloudEvent placed = append(ORDER, placed());

        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(item)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_delivered_twice_before_the_start_is_held_once_and_applies_once() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));

        execution.onCloudEvent(item);
        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(item)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_start_event_delivered_again_after_the_held_events_applied_applies_nothing_twice() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        execution.onCloudEvent(item);
        execution.onCloudEvent(placed);

        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_crash_between_the_start_and_the_fold_is_recovered_by_delivering_the_start_again() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent first = append(ORDER, added("a"));
        CloudEvent second = append(ORDER, added("b"));
        execution.onCloudEvent(first);
        execution.onCloudEvent(second);
        crashOnNextHeldFold = true;

        Throwable crash = catchThrowable(() -> execution.onCloudEvent(placed));
        List<String> heldAfterTheCrash = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(crash).hasMessage("crashed before the fold was saved"),
                () -> assertThat(heldAfterTheCrash).containsExactlyInAnyOrder(keyOf(first), keyOf(second)),
                () -> assertThat(items()).containsExactly("a", "b"),
                // Commands are dispatched before the save, so the fold whose save crashed dispatches again
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_applied_by_a_redelivery_is_not_folded_again_after_it_leaves_the_reorder_window() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), CONFIG.withReorderWindow(1));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent held = append(ORDER, added("a"));
        execution.onCloudEvent(held);
        crashOnNextHeldRead = true;

        Throwable crash = catchThrowable(() -> execution.onCloudEvent(placed));
        List<String> heldAfterTheCrash = heldKeys();
        execution.onCloudEvent(held);
        execution.onCloudEvent(append(ORDER, added("b")));
        execution.onCloudEvent(append(ORDER, added("c")));
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(crash).hasMessage("crashed before the held event was read"),
                () -> assertThat(heldAfterTheCrash).containsExactly(keyOf(held)),
                () -> assertThat(items()).containsExactly("a", "b", "c"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b"), pack("c")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_applied_by_a_redelivery_after_the_process_stopped_before_the_fold_is_not_folded_again() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), CONFIG.withReorderWindow(1));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent held = append(ORDER, added("a"));
        execution.onCloudEvent(held);
        stopBeforeTheNextFold = true;

        Throwable stop = catchThrowable(() -> execution.onCloudEvent(placed));
        List<String> heldAfterTheStop = heldKeys();
        boolean startedAfterTheStop = instance().started();
        boolean failureRecordedAfterTheStop = instance().failure() != null;
        execution.onCloudEvent(held);
        execution.onCloudEvent(append(ORDER, added("b")));
        execution.onCloudEvent(append(ORDER, added("c")));
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(stop).hasMessage("stopped before the fold"),
                () -> assertThat(startedAfterTheStop).isTrue(),
                () -> assertThat(heldAfterTheStop).containsExactly(keyOf(held)),
                () -> assertThat(failureRecordedAfterTheStop).isFalse(),
                () -> assertThat(items()).containsExactly("a", "b", "c"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b"), pack("c")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_whose_reaction_keeps_failing_quarantines_the_instance_and_lets_the_subscription_past_it() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        execution.onCloudEvent(item);
        itemFails = true;

        Throwable withinTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        Throwable pastTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));
        SagaEnvelope<Order> quarantined = instance();
        List<String> heldWhenQuarantined = heldKeys();
        execution.onCloudEvent(append("o2", new OrderPlaced(nextEventId(), "o2")));
        Optional<SagaEnvelope<Order>> otherInstance = envelopes.find("o2");
        itemFails = false;
        ReleaseResult released = execution.release(ORDER);

        assertAll(
                () -> assertThat(withinTheBudget).hasStackTraceContaining("cannot pack a"),
                () -> assertThat(pastTheBudget).isNull(),
                () -> assertThat(quarantined.isQuarantined()).isTrue(),
                () -> assertThat(quarantined.failure()).isNotNull(),
                () -> assertThat(heldWhenQuarantined).containsExactly(keyOf(item)),
                () -> assertThat(otherInstance).isPresent(),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(instance().isQuarantined()).isFalse(),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), new Open("o2"), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_release_whose_held_event_keeps_failing_quarantines_the_instance_again_once_the_release_budget_is_used_up() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        execution.onCloudEvent(item);
        itemFails = true;
        catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(placed);

        AtomicReference<ReleaseResult> insideTheBudget = new AtomicReference<>();
        Throwable firstRelease = catchThrowable(() -> insideTheBudget.set(execution.release(ORDER)));
        boolean releasingInsideTheBudget = instance().isReleasing();
        now.set(now.get().plus(BUDGET));
        AtomicReference<ReleaseResult> pastTheBudget = new AtomicReference<>();
        Throwable secondRelease = catchThrowable(() -> pastTheBudget.set(execution.release(ORDER)));

        assertAll(
                () -> assertThat(firstRelease).isNull(),
                () -> assertThat(insideTheBudget).hasValue(ReleaseResult.STILL_RELEASING),
                () -> assertThat(releasingInsideTheBudget).isTrue(),
                () -> assertThat(secondRelease).isNull(),
                () -> assertThat(pastTheBudget).hasValue(ReleaseResult.QUARANTINED_AGAIN),
                () -> assertThat(instance().isQuarantined()).isTrue(),
                () -> assertThat(instance().isReleasing()).isFalse(),
                () -> assertThat(heldKeys()).containsExactly(keyOf(item)),
                () -> assertThat(dispatched).containsExactly(open()));
    }

    @Test
    void a_held_event_that_cannot_be_read_quarantines_the_instance_after_the_readable_event_ahead_of_it_has_applied() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent readable = append(ORDER, added("a"));
        CloudEvent unreadable = append(ORDER, added("b"));
        execution.onCloudEvent(unreadable);
        execution.onCloudEvent(readable);
        unreadableHeldKey = keyOf(unreadable);

        Throwable withinTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        Throwable pastTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));

        assertAll(
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(withinTheBudget).hasStackTraceContaining("cannot decode the held event"),
                () -> assertThat(pastTheBudget).isNull(),
                () -> assertThat(instance().isQuarantined()).isTrue(),
                () -> assertThat(instance().failure().input()).isEqualTo(keyOf(unreadable)),
                () -> assertThat(heldKeys()).containsExactly(keyOf(unreadable)));
    }

    @Test
    void a_release_that_cannot_read_a_held_event_quarantines_the_instance_again_after_the_readable_event_ahead_of_it_has_applied() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent readable = append(ORDER, added("a"));
        CloudEvent unreadable = append(ORDER, added("b"));
        execution.onCloudEvent(unreadable);
        execution.onCloudEvent(readable);
        itemFails = true;
        catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(placed);
        List<String> heldWhenQuarantined = heldKeys();
        itemFails = false;
        unreadableHeldKey = keyOf(unreadable);

        AtomicReference<ReleaseResult> insideTheBudget = new AtomicReference<>();
        Throwable firstRelease = catchThrowable(() -> insideTheBudget.set(execution.release(ORDER)));
        now.set(now.get().plus(BUDGET));
        AtomicReference<ReleaseResult> pastTheBudget = new AtomicReference<>();
        Throwable secondRelease = catchThrowable(() -> pastTheBudget.set(execution.release(ORDER)));

        assertAll(
                () -> assertThat(heldWhenQuarantined).containsExactlyInAnyOrder(keyOf(readable), keyOf(unreadable)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(firstRelease).isNull(),
                () -> assertThat(insideTheBudget).hasValue(ReleaseResult.STILL_RELEASING),
                () -> assertThat(secondRelease).isNull(),
                () -> assertThat(pastTheBudget).hasValue(ReleaseResult.QUARANTINED_AGAIN),
                () -> assertThat(instance().isQuarantined()).isTrue(),
                () -> assertThat(instance().failure().input()).isEqualTo(keyOf(unreadable)),
                () -> assertThat(heldKeys()).containsExactly(keyOf(unreadable)));
    }

    @Test
    void a_failing_held_event_left_behind_the_reorder_window_by_later_events_still_quarantines_the_instance() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), CONFIG.withReorderWindow(1));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent held = append(ORDER, added("a"));
        execution.onCloudEvent(held);
        // The process dies before the fold is saved, so no failure of the held event is recorded either
        crashOnNextHeldFold = true;
        loseNextFailureRecord = true;
        Throwable crash = catchThrowable(() -> execution.onCloudEvent(placed));
        SagaEnvelope<Order> afterTheCrash = instance();
        failingItem = "a";
        // Each later event applies, and its delivery then fails on the held event it folds
        List<Throwable> laterDeliveries = Stream.of("b", "c", "d")
                .map(item -> catchThrowable(() -> execution.onCloudEvent(append(ORDER, added(item)))))
                .toList();

        Throwable withinTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        Throwable pastTheBudget = catchThrowable(() -> execution.onCloudEvent(placed));

        assertAll(
                () -> assertThat(crash).hasMessage("crashed before the fold was saved"),
                () -> assertThat(afterTheCrash.failure()).isNull(),
                () -> assertThat(laterDeliveries).hasSize(3).allSatisfy(thrown -> assertThat(thrown).hasStackTraceContaining("cannot pack a")),
                () -> assertThat(withinTheBudget).hasStackTraceContaining("cannot pack a"),
                () -> assertThat(pastTheBudget).isNull(),
                () -> assertThat(instance().isQuarantined()).isTrue(),
                () -> assertThat(instance().failure()).isNotNull().extracting(SagaFailure::input).isEqualTo(ORDER + "@2"),
                () -> assertThat(items()).containsExactly("b", "c", "d"),
                () -> assertThat(heldKeys()).containsExactly(keyOf(held)));
    }

    @Test
    void an_event_reaching_an_unstarted_instance_whose_state_cannot_be_loaded_is_held_and_applies_after_the_start() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent first = append(ORDER, added("a"));
        CloudEvent second = append(ORDER, added("b"));
        execution.onCloudEvent(first);
        stateUnreadable = true;

        Throwable delivery = catchThrowable(() -> execution.onCloudEvent(second));
        List<String> heldBeforeTheStart = heldKeys();
        stateUnreadable = false;
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(delivery).isNull(),
                () -> assertThat(heldBeforeTheStart).containsExactlyInAnyOrder(keyOf(first), keyOf(second)),
                () -> assertThat(items()).containsExactly("a", "b"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_store_that_cannot_write_atomically_fails_every_delivery_of_an_early_event_and_holds_nothing() {
        // The fake stands for a store that cannot write transitions atomically. A runner refuses such a store at startup
        // unless quarantine is off
        writesAreNotAtomic = true;
        SagaExecution<OrderEvent, Order, Object> execution = new SagaExecution<>("orders", saga(), new FaultyStore(), dispatched::add,
                converter, CONFIG.disableQuarantine(), now::get);
        CloudEvent item = append(ORDER, added("a"));

        Throwable first = catchThrowable(() -> execution.onCloudEvent(item));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        Throwable pastTheBudget = catchThrowable(() -> execution.onCloudEvent(item));

        assertAll(
                () -> assertThat(first).isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot hold the event"),
                () -> assertThat(pastTheBudget).isInstanceOf(IllegalStateException.class).hasMessageContaining("cannot hold the event"),
                // A stored instance is allowed, since a failed delivery is recorded on one
                () -> assertThat(envelopes.find(ORDER).filter(stored -> stored.started() || stored.isQuarantined())).isEmpty(),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(dispatched).isEmpty());
    }

    @Test
    void an_early_event_is_held_and_applies_after_the_start_with_quarantine_disabled() {
        SagaExecution<OrderEvent, Order, Object> execution = new SagaExecution<>("orders", saga(), inMemory, dispatched::add,
                converter, CONFIG.disableQuarantine(), now::get);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));

        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(item)),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_early_event_is_dropped_and_never_applies_when_events_before_the_start_are_dropped() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory, CONFIG.dropEventsBeforeTheStart());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));

        execution.onCloudEvent(item);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).isEmpty(),
                () -> assertThat(instance().started()).isTrue(),
                () -> assertThat(items()).isEmpty(),
                () -> assertThat(dispatched).containsExactly(open()),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_reaching_an_unstarted_instance_whose_state_cannot_be_loaded_is_dropped_and_recorded_nowhere_when_events_before_the_start_are_dropped() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), CONFIG.dropEventsBeforeTheStart());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        // A start that fails once leaves a stored instance that has not started
        startFailsOnce = true;
        catchThrowable(() -> execution.onCloudEvent(placed));
        boolean startedBeforeTheEvent = instance().started();
        stateUnreadable = true;

        Throwable delivery = catchThrowable(() -> execution.onCloudEvent(item));
        List<String> heldBeforeTheStart = heldKeys();
        stateUnreadable = false;
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(startedBeforeTheEvent).isFalse(),
                () -> assertThat(delivery).isNull(),
                () -> assertThat(heldBeforeTheStart).isEmpty(),
                () -> assertThat(instance().started()).isTrue(),
                () -> assertThat(items()).isEmpty(),
                () -> assertThat(dispatched).containsExactly(open()),
                () -> assertThat(heldKeys()).isEmpty());
    }

    private SagaExecution<OrderEvent, Order, Object> execution(SagaStateStore<Order> store) {
        return execution(store, CONFIG);
    }

    private SagaExecution<OrderEvent, Order, Object> execution(SagaStateStore<Order> store, SagaRunnerConfig config) {
        return new SagaExecution<>("orders", saga(), store, dispatched::add, converter, config, now::get);
    }

    private OrderPlaced placed() {
        return new OrderPlaced(nextEventId(), ORDER);
    }

    private ItemAdded added(String item) {
        return new ItemAdded(nextEventId(), ORDER, item);
    }

    private static Open open() {
        return new Open(ORDER);
    }

    private static Pack pack(String item) {
        return new Pack(ORDER, item);
    }

    private CloudEvent append(String streamId, OrderEvent event) {
        eventStore.write(streamId, converter.toCloudEvents(List.of(event)));
        return eventStore.read(streamId).eventList().getLast();
    }

    private String nextEventId() {
        return "e" + eventIds.incrementAndGet();
    }

    private static CloudEvent withoutStream(CloudEvent event) {
        return CloudEventBuilder.v1(event)
                .withoutExtension(OccurrentCloudEventExtension.STREAM_ID)
                .withoutExtension(OccurrentCloudEventExtension.STREAM_VERSION)
                .build();
    }

    private SagaEnvelope<Order> instance() {
        return envelopes.find(ORDER).orElseThrow();
    }

    private List<String> items() {
        return instance().state().items();
    }

    private List<String> heldKeys() {
        return inMemory.findSkippedInputs(ORDER, SagaStateStoreSkippedInputs.HOLD_ID, Integer.MAX_VALUE).stream()
                .map(SkippedInput::key)
                .toList();
    }

    // A held record is keyed by the stream key, and by the CloudEvent key only when the event has no stream
    private static String keyOf(CloudEvent event) {
        Object streamId = event.getExtension(OccurrentCloudEventExtension.STREAM_ID);
        Object streamVersion = event.getExtension(OccurrentCloudEventExtension.STREAM_VERSION);
        return streamId != null && streamVersion != null
                ? streamId + "@" + streamVersion
                : SkippedInputKey.cloudEventKey(event.getId(), event.getSource().toString());
    }

    @Test
    void a_held_event_already_applied_has_its_record_deleted_when_the_record_no_longer_reads() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent held = append(ORDER, added("a"));
        execution.onCloudEvent(held);
        stopBeforeTheNextFold = true;
        Throwable stopAfterTheStart = catchThrowable(() -> execution.onCloudEvent(placed));
        // Stops again, so the redelivery applies the event and leaves its record behind
        stopBeforeTheNextFold = true;
        Throwable stopAfterTheRedelivery = catchThrowable(() -> execution.onCloudEvent(held));
        List<String> itemsAfterTheRedelivery = items();
        List<String> heldAfterTheRedelivery = heldKeys();
        unreadableHeldKey = keyOf(held);

        Throwable failure = catchThrowable(() -> execution.onCloudEvent(placed));

        assertAll(
                () -> assertThat(stopAfterTheStart).hasMessage("stopped before the fold"),
                () -> assertThat(stopAfterTheRedelivery).hasMessage("stopped before the fold"),
                () -> assertThat(itemsAfterTheRedelivery).containsExactly("a"),
                () -> assertThat(heldAfterTheRedelivery).containsExactly(keyOf(held)),
                () -> assertThat(failure).isNull(),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(instance().isQuarantined()).isFalse(),
                () -> assertThat(instance().isCompleted()).isFalse(),
                () -> assertThat(instance().failure()).isNull());
    }

    @Test
    void a_later_event_applies_a_held_event_left_behind_by_a_start_event_the_broker_parked() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent held = append(ORDER, added("a"));
        execution.onCloudEvent(held);
        itemFails = true;
        // The start event is not delivered again, as when the broker parks it
        Throwable parked = catchThrowable(() -> execution.onCloudEvent(placed));
        List<String> heldAfterTheFailure = heldKeys();
        itemFails = false;

        execution.onCloudEvent(append(ORDER, added("b")));

        assertAll(
                () -> assertThat(parked).hasStackTraceContaining("cannot pack a"),
                () -> assertThat(heldAfterTheFailure).containsExactly(keyOf(held)),
                () -> assertThat(items()).containsExactlyInAnyOrder("a", "b"),
                () -> assertThat(dispatched).containsExactlyInAnyOrder(open(), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(instance().isQuarantined()).isFalse());
    }

    @Test
    void a_release_that_cannot_decode_the_state_keeps_the_instance_quarantined_until_the_held_event_has_applied() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        execution.onCloudEvent(item);
        itemFails = true;
        catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(placed);
        // A release of a quarantined instance whose state does not decode is refused before it starts, so the state
        // stops decoding only once the instance is releasing
        ReleaseResult beforeTheStateStoppedDecoding = execution.release(ORDER);
        stateUndecodable = true;

        ReleaseResult whileUndecodable = execution.release(ORDER);
        SagaEnvelope<Order> afterTheUndecodableRelease = instance();
        List<String> heldAfterTheUndecodableRelease = heldKeys();
        List<Object> dispatchedAfterTheUndecodableRelease = List.copyOf(dispatched);
        stateUndecodable = false;
        itemFails = false;
        ReleaseResult onceItDecodes = execution.release(ORDER);

        assertAll(
                () -> assertThat(beforeTheStateStoppedDecoding).isEqualTo(ReleaseResult.STILL_RELEASING),
                () -> assertThat(whileUndecodable).isEqualTo(ReleaseResult.STILL_RELEASING),
                () -> assertThat(afterTheUndecodableRelease.isQuarantined()).isTrue(),
                () -> assertThat(heldAfterTheUndecodableRelease).containsExactly(keyOf(item)),
                () -> assertThat(dispatchedAfterTheUndecodableRelease).containsExactly(open()),
                () -> assertThat(onceItDecodes).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(instance().isQuarantined()).isFalse());
    }

    @Test
    void a_release_whose_first_quarantine_record_cannot_be_read_applies_the_held_event_and_charges_the_read_failure_to_that_record() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        CloudEvent later = append(ORDER, added("b"));
        execution.onCloudEvent(item);
        itemFails = true;
        catchThrowable(() -> execution.onCloudEvent(placed));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(placed);
        execution.onCloudEvent(later);
        // The recorded event stops reading only after the first release, which fails on the held event and leaves the instance releasing
        ReleaseResult beforeTheRecordStoppedReading = execution.release(ORDER);
        String chargedBefore = instance().failure().input();
        unreadableRecordedKey = keyOf(later);
        itemFails = false;

        ReleaseResult whileUnreadable = execution.release(ORDER);
        SagaEnvelope<Order> after = instance();
        List<String> recordedKeys = inMemory.findSkippedInputs(ORDER, after.quarantineId(), Integer.MAX_VALUE).stream()
                .map(SkippedInput::key)
                .toList();

        assertAll(
                () -> assertThat(beforeTheRecordStoppedReading).isEqualTo(ReleaseResult.STILL_RELEASING),
                () -> assertThat(chargedBefore).isEqualTo(keyOf(item)),
                () -> assertThat(whileUnreadable).isEqualTo(ReleaseResult.STILL_RELEASING),
                () -> assertThat(after.state().items()).as("the held event applied").containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(after.failure().input()).as("the read failure is charged to the recorded event").isEqualTo(keyOf(later)),
                () -> assertThat(recordedKeys).containsExactly(keyOf(later)));
    }

    // The in-memory store with the faults a test switches on
    private class FaultyStore implements SagaStateStore<Order>, SagaStateStoreSkippedInputs {
        @Override
        public boolean fits(StoredSaga candidate) {
            return inMemory.fits(candidate);
        }

        @Override
        public boolean fitsWithoutState(StoredSaga saga, long expectedVersion) {
            return inMemory.fitsWithoutState(saga, expectedVersion);
        }

        @Override
        public void requireAtomicTransitions() {
            if (writesAreNotAtomic) {
                throw new IllegalStateException("no transactions");
            }
            inMemory.requireAtomicTransitions();
        }

        @Override
        public boolean holdsEventsBeforeTheStart() {
            return inMemory.holdsEventsBeforeTheStart();
        }

        @Override
        public SagaStateCodec<Order> stateCodec() {
            SagaStateCodec<Order> codec = inMemory.stateCodec();
            return new SagaStateCodec<>() {
                @Override
                public Object encode(Order state) {
                    return codec.encode(state);
                }

                @Override
                public Order decode(Object encoded) {
                    if (stateUndecodable) {
                        throw new IllegalStateException("the state can no longer be decoded");
                    }
                    return codec.decode(encoded);
                }
            };
        }

        @Override
        public Optional<StoredSaga> find(String sagaId) {
            if (stateUnreadable) {
                throw new IllegalStateException("cannot decode the state of " + sagaId);
            }
            return inMemory.find(sagaId);
        }

        @Override
        public Optional<StoredSaga> findWithoutState(String sagaId) {
            return inMemory.findWithoutState(sagaId);
        }

        @Override
        public boolean compareAndSave(StoredSaga saga, long expectedVersion) {
            return inMemory.compareAndSave(saga, expectedVersion);
        }

        @Override
        public boolean compareAndSaveWithoutState(StoredSaga saga, long expectedVersion) {
            if (loseNextFailureRecord) {
                loseNextFailureRecord = false;
                throw new IllegalStateException("crashed before the failure was recorded");
            }
            return inMemory.compareAndSaveWithoutState(saga, expectedVersion);
        }

        @Override
        public List<StoredSaga> findWithDueTimers(Instant now, int limit) {
            return inMemory.findWithDueTimers(now, limit);
        }

        @Override
        public List<String> findReleasingSagaIds(@Nullable String after, int limit) {
            return inMemory.findReleasingSagaIds(after, limit);
        }

        @Override
        public boolean compareAndSaveSkipped(StoredSaga saga, long expectedVersion, String quarantineId, SkippedInput input) {
            // A store without atomic transitions cannot write an instance and a record together either
            if (writesAreNotAtomic) {
                throw new IllegalStateException("no transactions");
            }
            return inMemory.compareAndSaveSkipped(saga, expectedVersion, quarantineId, input);
        }

        @Override
        public boolean compareAndSaveReplayed(StoredSaga saga, long expectedVersion, String quarantineId, StoredSagaWithFirstSkippedInputKey.RecordKey replayed) {
            if (crashOnNextHeldFold && SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                crashOnNextHeldFold = false;
                throw new IllegalStateException("crashed before the fold was saved");
            }
            return inMemory.compareAndSaveReplayed(saga, expectedVersion, quarantineId, replayed);
        }

        @Override
        public boolean compareAndSaveQuarantineEnded(StoredSaga saga, long expectedVersion, String quarantineId) {
            return inMemory.compareAndSaveQuarantineEnded(saga, expectedVersion, quarantineId);
        }

        @Override
        public List<SkippedInput> findSkippedInputs(String sagaId, String quarantineId, int limit) {
            List<SkippedInput> found = inMemory.findSkippedInputs(sagaId, quarantineId, limit);
            if (SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                found.forEach(input -> requireReadable(input.key()));
            }
            found.forEach(input -> requireReadableRecord(input.key()));
            return found;
        }

        private void requireReadable(String key) {
            if (key.equals(unreadableHeldKey)) {
                throw new IllegalStateException("cannot decode the held event " + key);
            }
        }

        private void requireReadableRecord(String key) {
            if (key.equals(unreadableRecordedKey)) {
                throw new IllegalStateException("cannot decode the recorded event " + key);
            }
        }

        @Override
        public List<StoredSagaWithFirstSkippedInputKey.RecordKey> findSkippedInputKeys(String sagaId, String quarantineId, int limit) {
            // Looking up the next held record is outside the fold's error handling, so no failure is recorded
            if (stopBeforeTheNextFold && SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                stopBeforeTheNextFold = false;
                throw new IllegalStateException("stopped before the fold");
            }
            return inMemory.findSkippedInputKeys(sagaId, quarantineId, limit);
        }

        @Override
        public Optional<SkippedInput> findSkippedInput(String sagaId, String quarantineId, String key) {
            if (crashOnNextHeldRead && SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                crashOnNextHeldRead = false;
                throw new IllegalStateException("crashed before the held event was read");
            }
            if (SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                requireReadable(key);
            }
            requireReadableRecord(key);
            return inMemory.findSkippedInput(sagaId, quarantineId, key);
        }

        @Override
        public Optional<StoredSagaWithFirstSkippedInput> findWithFirstSkippedInput(String sagaId) {
            Optional<StoredSagaWithFirstSkippedInput> found = inMemory.findWithFirstSkippedInput(sagaId);
            found.map(StoredSagaWithFirstSkippedInput::firstSkippedInput).ifPresent(input -> requireReadableRecord(input.key()));
            return found;
        }

        @Override
        public Optional<StoredSagaWithFirstSkippedInputKey> findWithFirstSkippedInputKey(String sagaId) {
            return inMemory.findWithFirstSkippedInputKey(sagaId);
        }

        @Override
        public void delete(String sagaId) {
            inMemory.delete(sagaId);
        }
    }
}
