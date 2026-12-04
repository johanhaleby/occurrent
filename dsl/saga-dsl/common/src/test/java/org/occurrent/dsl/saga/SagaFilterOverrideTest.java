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

package org.occurrent.dsl.saga;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.dsl.saga.flow.Continuation;
import org.occurrent.dsl.saga.flow.FlowSaga;
import org.occurrent.dsl.saga.flow.FlowState;
import org.occurrent.filter.Filter;

import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("A saga given an explicit filter")
@DisplayNameGeneration(ReplaceUnderscores.class)
class SagaFilterOverrideTest {

    sealed interface OrderEvent permits OrderPlaced, PaymentReserved {
        String orderId();
    }

    record OrderPlaced(String orderId) implements OrderEvent {
    }

    record PaymentReserved(String orderId) implements OrderEvent {
    }

    /** Not sealed, so its concrete types cannot be enumerated and a derived filter would miss them. */
    interface OpenEvent {
        String orderId();
    }

    record OpenOrderPlaced(String orderId) implements OpenEvent {
    }

    sealed interface OrderCommand permits ShipOrder {
    }

    record ShipOrder(String orderId) implements OrderCommand {
    }

    private static final Filter SUBJECT_FILTER = Filter.subject("order-1");

    @Test
    void is_reported_by_the_core_builder() {
        Saga<OrderEvent, String, OrderCommand> saga = Saga.<OrderEvent, String, OrderCommand>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .replacementFilter(SUBJECT_FILTER)
                .build();

        assertThat(saga.replacementFilter()).isSameAs(SUBJECT_FILTER);
    }

    @Test
    void is_reported_by_the_flow_builder() {
        Saga<OrderEvent, FlowState<OrderEvent>, OrderCommand> saga = FlowSaga.<OrderEvent, OrderCommand>builder()
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .replacementFilter(SUBJECT_FILTER)
                .step("wait", step -> step.on(PaymentReserved.class, Continuation.end()))
                .build();

        assertThat(saga.replacementFilter()).isSameAs(SUBJECT_FILTER);
    }

    @Test
    void is_reported_by_the_create_factory() {
        Saga<OrderEvent, String, OrderCommand> saga = Saga.create(null, OrderEvent::orderId, Set.of(OrderPlaced.class),
                Set.of(OrderPlaced.class), (state, input) -> state, (state, input) -> List.of(), SUBJECT_FILTER);

        assertThat(saga.replacementFilter()).isSameAs(SUBJECT_FILTER);
    }

    @Test
    void is_absent_when_none_was_given() {
        Saga<OrderEvent, String, OrderCommand> built = Saga.<OrderEvent, String, OrderCommand>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .build();
        Saga<OrderEvent, String, OrderCommand> created = Saga.create(null, OrderEvent::orderId,
                Set.of(OrderPlaced.class), Set.of(OrderPlaced.class), (state, input) -> state, (state, input) -> List.of());

        assertThat(built.replacementFilter()).isNull();
        assertThat(created.replacementFilter()).isNull();
    }

    @Test
    void builds_on_a_supertype_the_core_builder_would_otherwise_refuse() {
        Saga<OpenEvent, String, OrderCommand> saga = Saga.<OpenEvent, String, OrderCommand>builder(null)
                .correlateAll(OpenEvent::orderId)
                .startsOn(OpenEvent.class)
                .evolve(OpenEvent.class, (state, e) -> e.orderId())
                .replacementFilter(Filter.type("open-order-event"))
                .build();

        assertThat(saga.eventTypes()).containsExactly(OpenEvent.class);
    }

    @Test
    void builds_on_a_supertype_the_flow_builder_would_otherwise_refuse() {
        Saga<OpenEvent, FlowState<OpenEvent>, OrderCommand> saga = FlowSaga.<OpenEvent, OrderCommand>builder()
                .correlateAll(OpenEvent::orderId)
                .startsOn(OpenOrderPlaced.class)
                .replacementFilter(Filter.type("open-order-event"))
                .step("wait", step -> step.on(OpenEvent.class, Continuation.end()))
                .build();

        assertThat(saga.eventTypes()).contains(OpenEvent.class);
    }

    @Test
    void builds_on_a_supertype_the_create_factory_would_otherwise_refuse() {
        Saga<OpenEvent, String, OrderCommand> saga = Saga.create(null, OpenEvent::orderId, Set.of(OpenOrderPlaced.class),
                Set.of(OpenEvent.class), (state, input) -> state, (state, input) -> List.of(), Filter.type("open-order-event"));

        assertThat(saga.eventTypes()).contains(OpenEvent.class);
    }

    @Test
    void leaves_the_reported_event_types_exactly_as_they_are_without_one() {
        Saga<OrderEvent, String, OrderCommand> withFilter = sealedSaga(SUBJECT_FILTER);
        Saga<OrderEvent, String, OrderCommand> withoutFilter = sealedSaga(null);

        // A filter changes which events arrive, never which event types the saga says it handles.
        assertThat(withFilter.eventTypes()).isEqualTo(withoutFilter.eventTypes());
        assertThat(withFilter.eventTypes()).containsExactly(OrderEvent.class, OrderPlaced.class, PaymentReserved.class);
    }

    @Test
    void reports_a_declared_sealed_type_next_to_its_concrete_types_from_the_flow_builder_with_and_without_one() {
        Saga<OrderEvent, FlowState<OrderEvent>, OrderCommand> withFilter = sealedFlowSaga(SUBJECT_FILTER);
        Saga<OrderEvent, FlowState<OrderEvent>, OrderCommand> withoutFilter = sealedFlowSaga(null);

        assertThat(withFilter.eventTypes()).containsExactlyInAnyOrder(OrderEvent.class, OrderPlaced.class, PaymentReserved.class);
        assertThat(withoutFilter.eventTypes()).containsExactlyInAnyOrder(OrderEvent.class, OrderPlaced.class, PaymentReserved.class);
    }

    @Test
    void a_flow_builder_with_correlators_only_on_the_concrete_types_of_a_declared_sealed_type_is_refused_for_the_sealed_type() {
        FlowSaga.Builder<OrderEvent, OrderCommand> builder = FlowSaga.<OrderEvent, OrderCommand>builder()
                .correlate(OrderPlaced.class, OrderPlaced::orderId)
                .correlate(PaymentReserved.class, PaymentReserved::orderId)
                .startsOn(OrderPlaced.class)
                .step("wait", step -> step.on(OrderEvent.class, Continuation.end()));

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(OrderEvent.class.getName())
                .hasMessageContaining("no correlation");
    }

    @Test
    void reports_a_declared_sealed_type_next_to_its_concrete_types_from_the_create_factory() {
        Saga<OrderEvent, String, OrderCommand> saga = Saga.create(null, OrderEvent::orderId, Set.of(OrderPlaced.class),
                Set.of(OrderEvent.class), (state, input) -> state, (state, input) -> List.of(), SUBJECT_FILTER);

        assertThat(saga.eventTypes()).containsExactlyInAnyOrder(OrderEvent.class, OrderPlaced.class, PaymentReserved.class);
    }

    @Test
    void reports_the_concrete_types_it_can_find_when_the_hierarchy_cannot_be_enumerated() {
        Saga<Object, String, OrderCommand> saga = Saga.<Object, String, OrderCommand>builder(null)
                .correlateAll(e -> "order-1")
                .startsOn(OrderPlaced.class)
                .evolve(OpenEvent.class, (state, e) -> state)
                .replacementFilter(SUBJECT_FILTER)
                .build();

        assertThat(saga.eventTypes()).contains(OpenEvent.class, OrderPlaced.class);
    }

    @Test
    void reports_event_types_in_declaration_order_and_unmodifiable() {
        Saga<OrderEvent, String, OrderCommand> saga = sealedSaga(SUBJECT_FILTER);
        Set<Class<? extends OrderEvent>> eventTypes = saga.eventTypes();

        assertThat(eventTypes).containsExactly(OrderEvent.class, OrderPlaced.class, PaymentReserved.class);
        assertThatThrownBy(() -> eventTypes.add(OrderPlaced.class)).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void leaves_the_start_event_types_alone() {
        Saga<OrderEvent, String, OrderCommand> withFilter = sealedSaga(SUBJECT_FILTER);
        Saga<OrderEvent, String, OrderCommand> withoutFilter = sealedSaga(null);

        assertThat(withFilter.startEventTypes()).isEqualTo(withoutFilter.startEventTypes());
        assertThat(withFilter.startEventTypes()).containsExactly(OrderPlaced.class);
    }

    @Test
    void survives_being_widened_by_adapt() {
        Saga<OrderEvent, String, OrderCommand> saga = sealedSaga(SUBJECT_FILTER);

        Saga<Object, String, OrderCommand> widened = Saga.adapt(saga, OrderEvent.class);

        assertThat(widened.replacementFilter()).isSameAs(SUBJECT_FILTER);
    }

    @Test
    void cannot_be_set_twice_on_the_core_builder() {
        Saga.Builder<OrderEvent, String, OrderCommand> builder = Saga.<OrderEvent, String, OrderCommand>builder(null)
                .replacementFilter(SUBJECT_FILTER);

        assertThatThrownBy(() -> builder.replacementFilter(Filter.subject("order-2")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("replacementFilter(...) has already been set");
    }

    @Test
    void cannot_be_set_twice_on_the_flow_builder() {
        FlowSaga.Builder<OrderEvent, OrderCommand> builder = FlowSaga.<OrderEvent, OrderCommand>builder()
                .replacementFilter(SUBJECT_FILTER);

        assertThatThrownBy(() -> builder.replacementFilter(Filter.subject("order-2")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("replacementFilter(...) has already been set");
    }

    @Test
    void cannot_be_null() {
        assertThatThrownBy(() -> Saga.<OrderEvent, String, OrderCommand>builder(null).replacementFilter(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> FlowSaga.<OrderEvent, OrderCommand>builder().replacementFilter(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void does_not_excuse_a_declared_event_type_that_has_no_correlation() {
        assertThatThrownBy(() -> uncorrelatedSaga(SUBJECT_FILTER))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no correlation");
    }

    @Test
    void names_the_same_uncorrelated_event_type_a_saga_without_one_names() {
        // Which type the coverage exception names is a determinism property (ADR 124), so the two branches have to agree
        // rather than merely both failing.
        Throwable withFilter = catchIt(() -> uncorrelatedSaga(SUBJECT_FILTER));
        Throwable withoutFilter = catchIt(() -> uncorrelatedSaga(null));

        assertThat(withFilter).hasMessage(withoutFilter.getMessage());
    }

    @Test
    void is_offered_as_a_remedy_by_the_refusal_it_is_the_way_out_of() {
        assertThatThrownBy(() -> Saga.<OpenEvent, String, OrderCommand>builder(null)
                .correlateAll(OpenEvent::orderId)
                .startsOn(OpenEvent.class)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Declare the concrete event types instead")
                .hasMessageContaining("set a replacementFilter(...)");
    }

    @Test
    void does_not_excuse_a_start_type_nothing_can_be_an_instance_of_on_the_empty_selector_factory_path() {
        // An empty eventTypes narrows nothing, so no filter is derived and no hierarchy is walked. That branch never
        // checked the start types, so this saga built and could never create an instance. It is the same with and
        // without a filter, because the filter was never what skipped the check.
        for (Filter filter : new Filter[]{SUBJECT_FILTER, null}) {
            assertThatThrownBy(() -> Saga.create(null, e -> "order-1", Set.of(int.class), Set.of(),
                    (state, input) -> state, (state, input) -> List.of(), filter))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("no event is ever an instance of a primitive type");

            assertThatThrownBy(() -> Saga.create(null, e -> "order-1", Set.of(OrderPlaced[].class), Set.of(),
                    (state, input) -> state, (state, input) -> List.of(), filter))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("does not support an array");
        }
    }

    @Test
    void still_reports_no_event_types_for_a_usable_start_type_on_the_empty_selector_factory_path() {
        // Refusing an unmatchable start type must not turn the empty branch into a walk. An empty eventTypes still
        // means "no type narrowing".
        Saga<OrderEvent, String, OrderCommand> saga = Saga.create(null, OrderEvent::orderId, Set.of(OrderPlaced.class),
                Set.of(), (state, input) -> state, (state, input) -> List.of(), SUBJECT_FILTER);

        assertThat(saga.eventTypes()).isEmpty();
        assertThat(saga.startEventTypes()).containsExactly(OrderPlaced.class);
    }

    @Test
    void does_not_excuse_a_primitive_event_type_either() {
        // int.class.isInstance(..) is false for every object, so a saga declaring one could never match anything. It is
        // refused with or without a filter, and its message does not offer a filter, since the caller already set one.
        assertThatThrownBy(() -> Saga.<Object, String, OrderCommand>builder(null)
                .correlateAll(e -> "order-1")
                .startsOn(int.class)
                .replacementFilter(SUBJECT_FILTER)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no event is ever an instance of a primitive type")
                .hasMessageNotContaining("set a replacementFilter(...)");

        assertThatThrownBy(() -> Saga.<Object, String, OrderCommand>builder(null)
                .correlateAll(e -> "order-1")
                .startsOn(int.class)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no event is ever an instance of a primitive type");
    }

    @Test
    void does_not_excuse_an_array_event_type_either() {
        // An array is not an event type at all rather than a hierarchy that cannot be enumerated, so it stays refused
        // whether or not a filter is set. Without this the filter would silently turn off a diagnostic for a
        // declaration that is always a mistake, which is what the message above declines to point anyone at.
        assertThatThrownBy(() -> Saga.<Object, String, OrderCommand>builder(null)
                .correlateAll(e -> "order-1")
                .startsOn(OrderPlaced[].class)
                .replacementFilter(SUBJECT_FILTER)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not support an array");
    }

    @Test
    void does_not_excuse_an_array_event_type_on_the_flow_builder_either() {
        assertThatThrownBy(() -> FlowSaga.<Object, OrderCommand>builder()
                .correlateAll(e -> "order-1")
                .startsOn(OrderPlaced[].class)
                .replacementFilter(SUBJECT_FILTER)
                .step("wait", step -> step.on(OrderPlaced.class, Continuation.end()))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not support an array");
    }

    @Test
    void is_not_offered_as_a_remedy_for_an_array_event_type() {
        // An array is a mistake rather than a hierarchy that cannot be enumerated, so pointing at a filter would be
        // advice to keep the mistake.
        assertThatThrownBy(() -> Saga.<Object, String, OrderCommand>builder(null)
                .correlateAll(e -> "order-1")
                .startsOn(OrderPlaced[].class)
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not support an array")
                .hasMessageNotContaining("filter");
    }

    private static Saga<OrderEvent, String, OrderCommand> sealedSaga(Filter filter) {
        Saga.Builder<OrderEvent, String, OrderCommand> builder = Saga.<OrderEvent, String, OrderCommand>builder(null)
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderEvent.class, (state, e) -> e.orderId());
        if (filter != null) {
            builder.replacementFilter(filter);
        }
        return builder.build();
    }

    private static Saga<OrderEvent, FlowState<OrderEvent>, OrderCommand> sealedFlowSaga(Filter filter) {
        FlowSaga.Builder<OrderEvent, OrderCommand> builder = FlowSaga.<OrderEvent, OrderCommand>builder()
                .correlateAll(OrderEvent::orderId)
                .startsOn(OrderPlaced.class);
        if (filter != null) {
            builder.replacementFilter(filter);
        }
        return builder.step("wait", step -> step.on(OrderEvent.class, Continuation.end())).build();
    }

    private static Saga<OrderEvent, String, OrderCommand> uncorrelatedSaga(Filter filter) {
        Saga.Builder<OrderEvent, String, OrderCommand> builder = Saga.<OrderEvent, String, OrderCommand>builder(null)
                .correlate(OrderPlaced.class, OrderPlaced::orderId)
                .startsOn(OrderPlaced.class)
                .evolve(OrderEvent.class, (state, e) -> e.orderId());
        if (filter != null) {
            builder.replacementFilter(filter);
        }
        return builder.build();
    }

    private static Throwable catchIt(Runnable runnable) {
        try {
            runnable.run();
            throw new AssertionError("expected the saga to be refused");
        } catch (RuntimeException e) {
            return e;
        }
    }
}
