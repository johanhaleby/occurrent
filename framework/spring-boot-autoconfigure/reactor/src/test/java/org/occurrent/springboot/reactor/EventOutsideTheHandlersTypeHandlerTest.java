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

package org.occurrent.springboot.reactor;

import kotlin.jvm.functions.Function2;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.dsl.dcb.reactor.DcbSubscriptions;
import org.occurrent.dsl.subscription.reactor.Subscriptions;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.DcbStartAt;
import org.occurrent.subscription.StartAt;
import org.springframework.context.ApplicationContext;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Only a sibling that the type mapper gave the handler's CloudEvent type is skipped. A null the converter decoded and an
 * event of a class outside the subscription go to the handler and fail the delivery, so a durable subscription does not
 * move past an event the handler never handled. Reactive counterpart of the blocking test of the same name, which wires
 * the registrar container-free and drives the consumer it hands to the subscription, for a {@code @Subscription} and a
 * {@code @DcbSubscription} handler.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class EventOutsideTheHandlersTypeHandlerTest {

    enum Path {
        SUBSCRIPTION, DCB
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void a_null_decode_result_reaches_the_handler_as_null_and_the_handlers_rejection_fails_the_delivery(Path path) throws Exception {
        Wiring wiring = wire(path);

        Throwable failure = wiring.deliver(null);

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasRootCauseInstanceOf(NullPointerException.class);
        assertThat(wiring.handler.received()).as("[events the handler received]").hasSize(1).containsOnlyNulls();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void an_event_of_a_class_whose_cloudevent_type_is_not_subscribed_is_not_skipped_and_fails_the_delivery(Path path) throws Exception {
        Wiring wiring = wire(path);
        assertThat(wiring.converter.getCloudEventType(Unrelated.class))
                .as("[the CloudEvent type of the unrelated class]")
                .isNotEqualTo(wiring.converter.getCloudEventType(X.class));

        Throwable failure = wiring.deliver(new Unrelated("unrelated"));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void an_event_of_a_class_the_converter_has_no_cloudevent_type_for_is_not_skipped_and_fails_the_delivery(Path path) throws Exception {
        Wiring wiring = wire(path);
        assertThatThrownBy(() -> wiring.converter.getCloudEventType(WithoutCloudEventType.class))
                .as("[the converter for the class with no CloudEvent type]")
                .isInstanceOf(RuntimeException.class);

        Throwable failure = wiring.deliver(new WithoutCloudEventType("unmapped"));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void a_sibling_the_mapper_gave_the_subscribed_type_is_skipped_without_failing_the_delivery(Path path) throws Exception {
        Wiring wiring = wire(path);

        Throwable failure = wiring.deliver(new Y("sibling"));

        assertThat(failure).as("[failure reaching the subscription]").isNull();
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    private static CloudEventConverter<Object> converter() {
        return new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(new TypeMapper())
                .build();
    }

    @SuppressWarnings("unchecked")
    private static Wiring wire(Path path) throws Exception {
        CloudEventConverter<Object> converter = converter();
        ApplicationContext context = mock(ApplicationContext.class);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        DcbSubscriptions<Object> dcbSubscriptions = mock(DcbSubscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        when(context.getBean(DcbSubscriptions.class)).thenReturn(dcbSubscriptions);
        StartPositionSupport startPositionSupport = mock(StartPositionSupport.class);
        when(startPositionSupport.generateAgnosticStartAt(any(), any(), anyLong(), any())).thenReturn(StartAt.subscriptionModelDefault());
        when(startPositionSupport.generateDcbStartAt(any(), any(), anyLong(), any())).thenReturn(DcbStartAt.subscriptionModelDefault());
        when(startPositionSupport.withResumePoint(any(), any(DcbStartAt.class))).thenReturn(DcbStartAt.subscriptionModelDefault());
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, startPositionSupport);
        Handler handler = path == Path.DCB ? new DcbHandler() : new SubscriptionHandler();

        registrar.registerSubscriptions(handler, List.of(new HandlerMethod(handler.getClass().getDeclaredMethod("on", X.class), handler.getClass())), () -> handler, false,
                release -> (registration, startIsFixed, attempt) -> attempt.run(),
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        if (path == Path.DCB) {
            ArgumentCaptor<BiFunction<DcbEventMetadata, Object, Mono<Void>>> consumer = ArgumentCaptor.forClass(BiFunction.class);
            verify(dcbSubscriptions).subscribeWithMetadata(eq("dcb-handler"), any(DcbCriteria.class), any(), consumer.capture());
            return new Wiring(handler, converter, event -> consumer.getValue().apply(DcbEventMetadata.from(new EventMetadata(Map.of())), event).block());
        }
        ArgumentCaptor<Function2<EventMetadata, Object, Mono<Void>>> consumer = ArgumentCaptor.forClass(Function2.class);
        verify(subscriptions).subscribe(eq("subscription-handler"), any(AgnosticSubscriptionFilter.class), any(), consumer.capture());
        return new Wiring(handler, converter, event -> consumer.getValue().invoke(null, event).block());
    }

    private record Wiring(Handler handler, CloudEventConverter<Object> converter, Delivery delivery) {

        // The failure the consumer throws to the subscription, or null when it returns normally and acknowledges the event.
        Throwable deliver(Object event) {
            try {
                delivery.deliver(event);
                return null;
            } catch (Throwable failure) {
                return failure;
            }
        }
    }

    @FunctionalInterface
    private interface Delivery {
        void deliver(Object event);
    }

    sealed interface Root permits X, Y {
    }

    record X(String id) implements Root {
    }

    record Y(String id) implements Root {
    }

    record Unrelated(String id) {
    }

    record WithoutCloudEventType(String id) {
    }

    interface Handler {
        List<Object> received();
    }

    static class SubscriptionHandler implements Handler {
        private final List<Object> received = new ArrayList<>();

        @Subscription(id = "subscription-handler")
        void on(X event) {
            received.add(event);
            Objects.requireNonNull(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    static class DcbHandler implements Handler {
        private final List<Object> received = new ArrayList<>();

        @DcbSubscription(id = "dcb-handler")
        void on(X event) {
            received.add(event);
            Objects.requireNonNull(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    // X and Y share one CloudEvent type, the unrelated class has another, and one class has none.
    static class TypeMapper implements CloudEventTypeMapper<Object> {
        @Override
        public String getCloudEventType(Class<?> type) {
            if (type == WithoutCloudEventType.class) {
                throw new IllegalStateException("No CloudEvent type for " + type.getName());
            }
            return type == Unrelated.class ? "Unrelated" : Root.class.getSimpleName();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <E> Class<E> getDomainEventType(String cloudEventType) {
            if (Root.class.getSimpleName().equals(cloudEventType)) {
                return (Class<E>) X.class;
            }
            throw new UnsupportedOperationException("Not needed by these tests");
        }
    }
}
