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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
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
import org.slf4j.LoggerFactory;

import java.lang.reflect.Proxy;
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
            .withRedeliveryDetection(RedeliveryDetection.BEST_EFFORT).withKeepEventsBeforeTheStart(true);
    private static final SagaRunnerConfig NOT_KEEPING = CONFIG.withKeepEventsBeforeTheStart(false);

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
    private boolean holdFails = false;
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
    void a_held_event_older_than_the_start_event_of_the_same_stream_is_removed_without_being_applied() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent older = append(ORDER, added("old"));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent newer = append(ORDER, added("new"));

        execution.onCloudEvent(older);
        execution.onCloudEvent(newer);
        List<String> heldBeforeTheStart = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactlyInAnyOrder(keyOf(older), keyOf(newer)),
                () -> assertThat(items()).containsExactly("new"),
                () -> assertThat(dispatched).containsExactly(open(), pack("new")),
                () -> assertThat(pendingVersions()).isEmpty(),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_of_another_stream_applies_after_the_start_whatever_its_stream_version() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        append(ORDER, added("never delivered"));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent line = append(LINES, added("line"));

        execution.onCloudEvent(line);
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(items()).containsExactly("line"),
                () -> assertThat(dispatched).containsExactly(open(), pack("line")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_older_than_the_start_is_removed_unapplied_after_a_crash_before_the_fold_and_later_events() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), CONFIG.withReorderWindow(1));
        CloudEvent older = append(ORDER, added("old"));
        CloudEvent placed = append(ORDER, placed());
        execution.onCloudEvent(older);
        stopBeforeTheNextFold = true;
        Throwable stop = catchThrowable(() -> execution.onCloudEvent(placed));
        List<String> heldAfterTheStop = heldKeys();
        // Each of these moves the watermark of the stream before its delivery gets to the fold, which stops again
        stopBeforeTheNextFold = true;
        catchThrowable(() -> execution.onCloudEvent(append(ORDER, added("b"))));
        stopBeforeTheNextFold = true;
        catchThrowable(() -> execution.onCloudEvent(append(ORDER, added("c"))));
        List<String> heldAfterTheLaterEvents = heldKeys();

        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(stop).hasMessage("stopped before the fold"),
                () -> assertThat(heldAfterTheStop).containsExactly(keyOf(older)),
                () -> assertThat(heldAfterTheLaterEvents).containsExactly(keyOf(older)),
                () -> assertThat(items()).containsExactly("b", "c"),
                () -> assertThat(dispatched).containsExactly(open(), pack("b"), pack("c")),
                () -> assertThat(pendingVersions()).isEmpty(),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_held_event_older_than_the_start_is_removed_unapplied_by_a_release() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent older = append(ORDER, added("old"));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent newer = append(ORDER, added("new"));
        execution.onCloudEvent(older);
        quarantineOn(execution, placed);
        execution.onCloudEvent(newer);
        List<String> heldWhenQuarantined = heldKeys();

        ReleaseResult released = execution.release(ORDER);

        assertAll(
                () -> assertThat(heldWhenQuarantined).containsExactly(keyOf(older)),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("new"),
                () -> assertThat(dispatched).containsExactly(open(), pack("new")),
                () -> assertThat(pendingVersions()).isEmpty(),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_older_than_the_start_that_arrives_after_it_is_not_applied_whether_or_not_early_events_are_kept() {
        for (SagaRunnerConfig config : List.of(NOT_KEEPING, CONFIG)) {
            dispatched.clear();
            inMemory.delete(ORDER);
            SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory, config);
            CloudEvent older = append(ORDER, added("old"));
            CloudEvent neverDeliveredBefore = append(ORDER, added("late"));
            CloudEvent placed = append(ORDER, placed());

            // A subscription that resumes from an older position delivers the event again, and a feed that reorders
            // delivers the other one for the first time
            execution.onCloudEvent(older);
            execution.onCloudEvent(placed);
            execution.onCloudEvent(older);
            execution.onCloudEvent(neverDeliveredBefore);

            assertAll(
                    () -> assertThat(items()).isEmpty(),
                    () -> assertThat(dispatched).containsExactly(open()),
                    () -> assertThat(heldKeys()).isEmpty());
        }
    }

    @Test
    void an_event_older_than_the_start_whose_state_cannot_be_loaded_is_acknowledged_without_being_applied() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent older = append(ORDER, added("old"));
        execution.onCloudEvent(append(ORDER, placed()));
        stateUnreadable = true;

        Throwable delivery = catchThrowable(() -> execution.onCloudEvent(older));

        assertAll(
                () -> assertThat(delivery).isNull(),
                () -> assertThat(items()).isEmpty(),
                () -> assertThat(instance().failure()).isNull());
    }

    @Test
    void an_event_older_than_the_start_that_reaches_a_quarantined_instance_is_not_applied_by_the_release() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent older = append(ORDER, added("old"));
        execution.onCloudEvent(append(ORDER, placed()));
        CloudEvent failing = append(ORDER, added("new"));
        itemFails = true;
        catchThrowable(() -> execution.onCloudEvent(failing));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(failing);
        boolean quarantined = instance().isQuarantined();
        execution.onCloudEvent(older);
        itemFails = false;

        ReleaseResult released = execution.release(ORDER);

        assertAll(
                () -> assertThat(quarantined).isTrue(),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("new"),
                () -> assertThat(dispatched).containsExactly(open(), pack("new")));
    }

    @Test
    void a_start_event_older_than_the_one_that_started_the_instance_still_applies_when_it_arrives_late() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent first = append(ORDER, placed());
        CloudEvent second = append(ORDER, placed());

        execution.onCloudEvent(second);
        execution.onCloudEvent(first);

        assertThat(dispatched).containsExactly(open(), open());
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
        // unless quarantine and keeping are off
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
    void an_early_event_is_skipped_for_good_when_events_before_the_start_are_not_kept() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory, NOT_KEEPING);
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
    void an_event_reaching_an_unstarted_instance_whose_state_cannot_be_loaded_is_skipped_and_recorded_nowhere_when_events_before_the_start_are_not_kept() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), NOT_KEEPING);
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

    @Test
    void an_event_that_reaches_an_instance_quarantined_on_its_start_event_applies_after_the_start_in_the_release_when_events_before_the_start_are_not_kept() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory, NOT_KEEPING);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        quarantineOn(execution, placed);

        execution.onCloudEvent(item);
        List<String> recordedWhenQuarantined = recordedKeys();
        ReleaseResult released = execution.release(ORDER);

        assertAll(
                () -> assertThat(recordedWhenQuarantined).containsExactly(keyOf(placed), keyOf(item)),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_that_reaches_an_instance_quarantined_on_its_start_event_whose_state_cannot_be_loaded_applies_in_the_release_when_events_before_the_start_are_not_kept() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore(), NOT_KEEPING);
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));
        quarantineOn(execution, placed);
        stateUnreadable = true;

        Throwable delivery = catchThrowable(() -> execution.onCloudEvent(item));
        List<String> recordedWhenQuarantined = recordedKeys();
        stateUnreadable = false;
        ReleaseResult released = execution.release(ORDER);

        assertAll(
                () -> assertThat(delivery).isNull(),
                () -> assertThat(recordedWhenQuarantined).containsExactly(keyOf(placed), keyOf(item)),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")));
    }

    @Test
    void events_recorded_in_a_quarantine_before_and_after_keeping_is_turned_on_apply_in_the_order_they_arrived() {
        for (boolean stateCannotBeLoaded : List.of(false, true)) {
            dispatched.clear();
            inMemory.delete(ORDER);
            FaultyStore store = new FaultyStore();
            CloudEvent placed = append(ORDER, placed());
            CloudEvent first = append(ORDER, added("a"));
            CloudEvent second = append(ORDER, added("b"));
            SagaExecution<OrderEvent, Order, Object> notKeeping = execution(store, NOT_KEEPING);
            quarantineOn(notKeeping, placed);
            notKeeping.onCloudEvent(first);

            // The process restarts with keeping on
            SagaExecution<OrderEvent, Order, Object> keeping = execution(store, CONFIG);
            stateUnreadable = stateCannotBeLoaded;
            keeping.onCloudEvent(second);
            stateUnreadable = false;
            ReleaseResult released = keeping.release(ORDER);

            assertAll("state cannot be loaded: " + stateCannotBeLoaded,
                    () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                    () -> assertThat(items()).containsExactly("a", "b"),
                    () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b")),
                    () -> assertThat(heldKeys()).isEmpty());
        }
    }

    @Test
    void an_event_held_before_the_quarantine_applies_ahead_of_one_recorded_in_it_after_keeping_is_turned_off() {
        CloudEvent placed = append(ORDER, placed());
        CloudEvent first = append(ORDER, added("a"));
        CloudEvent second = append(ORDER, added("b"));
        SagaExecution<OrderEvent, Order, Object> keeping = execution(inMemory);
        keeping.onCloudEvent(first);
        quarantineOn(keeping, placed);

        // The process restarts with keeping off
        SagaExecution<OrderEvent, Order, Object> notKeeping = execution(inMemory, NOT_KEEPING);
        notKeeping.onCloudEvent(second);
        ReleaseResult released = notKeeping.release(ORDER);

        assertAll(
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(items()).containsExactly("a", "b"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_release_of_an_instance_quarantined_on_an_early_event_keeps_its_recorded_events_until_the_start_event_comes() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(new FaultyStore());
        CloudEvent placed = append(ORDER, placed());
        CloudEvent first = append(ORDER, added("a"));
        CloudEvent second = append(ORDER, added("b"));
        holdFails = true;
        catchThrowable(() -> execution.onCloudEvent(first));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        execution.onCloudEvent(first);
        holdFails = false;
        execution.onCloudEvent(second);
        List<String> recordedWhenQuarantined = recordedKeys();

        ReleaseResult released = execution.release(ORDER);
        List<String> heldAfterTheRelease = heldKeys();
        execution.onCloudEvent(placed);

        assertAll(
                () -> assertThat(recordedWhenQuarantined).containsExactly(keyOf(first), keyOf(second)),
                () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                () -> assertThat(heldAfterTheRelease).containsExactlyInAnyOrder(keyOf(first), keyOf(second)),
                () -> assertThat(items()).containsExactly("a", "b"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a"), pack("b")),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void an_event_without_a_stream_held_before_the_quarantine_and_delivered_again_in_it_applies_once() {
        for (SagaRunnerConfig config : List.of(CONFIG, NOT_KEEPING)) {
            dispatched.clear();
            inMemory.delete(ORDER);
            CloudEvent placed = append(ORDER, placed());
            CloudEvent item = withoutStream(append(ORDER, added("a")));
            SagaExecution<OrderEvent, Order, Object> keeping = execution(inMemory);
            keeping.onCloudEvent(item);
            quarantineOn(keeping, placed);

            SagaExecution<OrderEvent, Order, Object> restarted = execution(inMemory, config);
            restarted.onCloudEvent(item);
            ReleaseResult released = restarted.release(ORDER);

            assertAll(
                    () -> assertThat(released).isEqualTo(ReleaseResult.RELEASED),
                    () -> assertThat(items()).containsExactly("a"),
                    () -> assertThat(dispatched).containsExactly(open(), pack("a")),
                    () -> assertThat(heldKeys()).isEmpty());
        }
    }

    @Test
    void a_kept_event_is_removed_unapplied_with_a_warning_when_a_later_start_event_of_its_stream_starts_the_instance() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent parked = append(ORDER, placed());
        CloudEvent kept = append(ORDER, added("a"));
        CloudEvent laterStart = append(ORDER, placed());
        // The source parks the start event and goes on
        startFailsOnce = true;
        catchThrowable(() -> execution.onCloudEvent(parked));
        execution.onCloudEvent(kept);

        List<String> warnings = warningsDuring(() -> execution.onCloudEvent(laterStart));

        assertAll(
                () -> assertThat(items()).isEmpty(),
                () -> assertThat(dispatched).containsExactly(open()),
                () -> assertThat(heldKeys()).isEmpty(),
                () -> assertThat(warnings).singleElement().asString().contains(ORDER, keyOf(kept), "without applying it"));
    }

    @Test
    void an_event_recorded_in_a_quarantine_is_removed_unapplied_with_a_warning_when_the_start_event_is_a_later_one_of_its_stream() {
        for (SagaRunnerConfig config : List.of(CONFIG, NOT_KEEPING)) {
            dispatched.clear();
            inMemory.delete(ORDER);
            CloudEvent older = append(ORDER, added("old"));
            CloudEvent placed = append(ORDER, placed());
            SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory, config);
            quarantineOn(execution, placed);
            execution.onCloudEvent(older);

            List<String> warnings = warningsDuring(() -> execution.release(ORDER));

            assertAll(
                    () -> assertThat(instance().isQuarantined()).isFalse(),
                    () -> assertThat(items()).isEmpty(),
                    () -> assertThat(warnings).singleElement().asString().contains(ORDER, keyOf(older), "without applying it"));
        }
    }

    @Test
    void a_kept_event_that_applies_logs_no_warning() {
        SagaExecution<OrderEvent, Order, Object> execution = execution(inMemory);
        CloudEvent placed = append(ORDER, placed());
        execution.onCloudEvent(append(ORDER, added("a")));

        List<String> warnings = warningsDuring(() -> execution.onCloudEvent(placed));

        assertAll(
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(warnings).isEmpty());
    }

    @Test
    void an_event_kept_before_keeping_was_turned_off_still_applies_after_the_start_and_a_later_one_is_skipped() {
        CloudEvent placed = append(ORDER, placed());
        CloudEvent kept = append(ORDER, added("kept"));
        CloudEvent skipped = append(ORDER, added("skipped"));
        execution(inMemory).onCloudEvent(kept);

        // The process restarts with keeping off
        SagaExecution<OrderEvent, Order, Object> restarted = execution(inMemory, NOT_KEEPING);
        restarted.onCloudEvent(skipped);
        List<String> heldBeforeTheStart = heldKeys();
        restarted.onCloudEvent(placed);

        assertAll(
                () -> assertThat(heldBeforeTheStart).containsExactly(keyOf(kept)),
                () -> assertThat(items()).containsExactly("kept"),
                () -> assertThat(dispatched).containsExactly(open(), pack("kept")),
                () -> assertThat(pendingVersions()).isEmpty(),
                () -> assertThat(heldKeys()).isEmpty());
    }

    @Test
    void a_store_that_cannot_hold_events_runs_the_saga_and_skips_an_early_event_when_quarantine_is_off_and_early_events_are_not_kept() {
        @SuppressWarnings("unchecked")
        SagaStateStore<Order> withoutSkippedInputs = (SagaStateStore<Order>) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{SagaStateStore.class},
                (proxy, method, args) -> method.invoke(inMemory, args));
        SagaExecution<OrderEvent, Order, Object> execution = execution(withoutSkippedInputs, NOT_KEEPING.disableQuarantine());
        CloudEvent early = append(EXTRAS, added("early"));
        CloudEvent placed = append(ORDER, placed());
        CloudEvent item = append(ORDER, added("a"));

        execution.onCloudEvent(early);
        execution.onCloudEvent(placed);
        itemFails = true;
        Throwable failed = catchThrowable(() -> execution.onCloudEvent(item));
        itemFails = false;
        execution.onCloudEvent(item);

        assertAll(
                () -> assertThat(withoutSkippedInputs).isNotInstanceOf(SagaStateStoreSkippedInputs.class),
                () -> assertThat(failed).hasMessageContaining("cannot pack a"),
                () -> assertThat(items()).containsExactly("a"),
                () -> assertThat(dispatched).containsExactly(open(), pack("a")));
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

    private List<Long> pendingVersions() {
        return instance().streamMarks().values().stream()
                .flatMap(marks -> marks.pending().values().stream())
                .flatMap(List::stream)
                .toList();
    }

    // Delivers the start event until its failures have used up the budget, and lets it work from then on
    private void quarantineOn(SagaExecution<OrderEvent, Order, Object> execution, CloudEvent start) {
        startFailsOnce = true;
        catchThrowable(() -> execution.onCloudEvent(start));
        now.set(now.get().plus(BUDGET.multipliedBy(2)));
        startFailsOnce = true;
        execution.onCloudEvent(start);
        assertThat(instance().isQuarantined()).isTrue();
    }

    private List<String> items() {
        return instance().state().items();
    }

    private static List<String> warningsDuring(Runnable action) {
        Logger executionLog = (Logger) LoggerFactory.getLogger(SagaExecution.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        executionLog.addAppender(appender);
        try {
            action.run();
        } finally {
            executionLog.detachAppender(appender);
        }
        return appender.list.stream().filter(e -> e.getLevel() == Level.WARN).map(ILoggingEvent::getFormattedMessage).toList();
    }

    private List<String> recordedKeys() {
        return inMemory.findSkippedInputs(ORDER, instance().quarantineId(), Integer.MAX_VALUE).stream()
                .map(SkippedInput::key)
                .toList();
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
            if (holdFails && SagaStateStoreSkippedInputs.HOLD_ID.equals(quarantineId)) {
                throw new IllegalStateException("cannot hold " + input.key());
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
