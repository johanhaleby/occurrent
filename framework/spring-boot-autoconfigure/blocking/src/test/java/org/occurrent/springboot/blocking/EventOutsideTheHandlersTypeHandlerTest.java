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

package org.occurrent.springboot.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import kotlin.Unit;
import kotlin.jvm.functions.Function2;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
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
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.springframework.context.ApplicationContext;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Method;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Only a sibling in the sealed hierarchy of the handler's type that the type mapper gave the handler's CloudEvent type
 * is skipped. A null the converter decoded goes to the handler, and an event of any other class the handler does not
 * take fails the delivery without the handler being called, so a durable subscription does not move past an event the
 * handler never handled. Like its neighbour this wires the registrar container-free and drives the consumer it hands to
 * the subscription, for a {@code @Subscription} and a {@code @DcbSubscription} handler.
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
    void an_unrelated_class_with_the_handlers_simple_name_that_the_mapper_gave_the_subscribed_type_is_not_skipped_and_fails_the_delivery(Path path) throws Exception {
        Wiring wiring = wire(path);
        assertThat(wiring.converter.getCloudEventType(OtherHolder.X.class))
                .as("[the CloudEvent type of the unrelated class with the handler's simple name]")
                .isEqualTo(wiring.converter.getCloudEventType(X.class));

        Throwable failure = wiring.deliver(new OtherHolder.X("unrelated"));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(failure.getCause()).as("[message of the cause]").hasMessageContaining(OtherHolder.X.class.getName()).hasMessageContaining(X.class.getName());
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void an_inherited_generic_handler_is_not_called_with_another_subtype_of_its_bound_and_the_delivery_fails(Path path) throws Exception {
        Wiring wiring = wireGeneric(path);
        assertThat(wiring.converter.getCloudEventType(Z.class))
                .as("[the CloudEvent type of the other subtype]")
                .isNotEqualTo(wiring.converter.getCloudEventType(X.class));

        Throwable failure = wiring.deliver(new Z("other subtype"));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(failure.getCause()).as("[message of the cause]").hasMessageContaining(Z.class.getName()).hasMessageContaining(X.class.getName());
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

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void a_sibling_delivered_under_another_subscribed_type_than_the_mapper_gives_it_is_not_skipped_and_fails_the_delivery(Path path) throws Exception {
        Wiring wiring = wireCitrus(path);
        assertThat(wiring.converter.getCloudEventType(Lemon.class))
                .as("[the CloudEvent type of the second subscribed type]")
                .isNotEqualTo(wiring.converter.getCloudEventType(Apple.class));

        // The event was stored under Lemon's type and the decoder read it as an Apple, which the mapper gives the other
        // subscribed type
        Throwable failure = wiring.deliver(new Apple("decoded as the wrong sibling"), wiring.converter.getCloudEventType(Lemon.class));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(failure.getCause()).as("[message of the cause]").hasMessageContaining(Apple.class.getName()).hasMessageContaining(Citrus.class.getName());
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Path.class)
    void a_sibling_delivered_under_the_subscribed_type_the_mapper_gives_it_is_skipped_for_a_handler_of_two_types(Path path) throws Exception {
        Wiring wiring = wireCitrus(path);

        Throwable failure = wiring.deliver(new Apple("sibling"), wiring.converter.getCloudEventType(Apple.class));

        assertThat(failure).as("[failure reaching the subscription]").isNull();
        assertThat(wiring.handler.received()).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_json_null_payload_decodes_to_null_through_the_jackson_converter() {
        CloudEvent cloudEvent = CloudEventBuilder.v1()
                .withId("1")
                .withSource(URI.create("urn:occurrent:test"))
                .withType(converter().getCloudEventType(X.class))
                .withData("application/json", "null".getBytes(UTF_8))
                .build();

        assertThat(converter().toDomainEvent(cloudEvent)).isNull();
    }

    private static CloudEventConverter<Object> converter() {
        return converter(new TypeMapper(Root.class));
    }

    private static CloudEventConverter<Object> converter(TypeMapper typeMapper) {
        return new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(typeMapper)
                .build();
    }

    private static Wiring wire(Path path) throws Exception {
        Handler handler = path == Path.DCB ? new DcbHandler() : new SubscriptionHandler();
        return wire(path, handler, handler.getClass().getDeclaredMethod("on", X.class), Root.class);
    }

    // The handler method is declared on a generic base whose type variable the bean's class binds to X, so it erases to Root.
    private static Wiring wireGeneric(Path path) throws Exception {
        if (path == Path.DCB) {
            return wire(path, new GenericDcbHandler(), GenericDcbBase.class.getDeclaredMethod("on", Root.class), Root.class);
        }
        return wire(path, new GenericSubscriptionHandler(), GenericSubscriptionBase.class.getDeclaredMethod("on", Root.class), Root.class);
    }

    // The handler takes Citrus, so it subscribes to the CloudEvent types of Citrus and Orange and of Lemon. Apple is a
    // sibling in the sealed hierarchy that has the type of Orange.
    private static Wiring wireCitrus(Path path) throws Exception {
        Handler handler = path == Path.DCB ? new CitrusDcbHandler() : new CitrusSubscriptionHandler();
        return wire(path, handler, handler.getClass().getDeclaredMethod("on", Citrus.class), Fruit.class);
    }

    @SuppressWarnings("unchecked")
    private static Wiring wire(Path path, Handler handler, Method handlerMethod, Class<?> sharedTypeReadBack) throws Exception {
        TypeMapper typeMapper = new TypeMapper(sharedTypeReadBack);
        CloudEventConverter<Object> converter = converter(typeMapper);
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, typeMapper);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        DcbSubscriptions<Object> dcbSubscriptions = mock(DcbSubscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        when(context.getBean(DcbSubscriptions.class)).thenReturn(dcbSubscriptions);
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        startupSubscribes.start();
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, mock(StartPositionSupport.class), startupSubscribes);

        registrar.registerSubscriptions(handler, List.of(new HandlerMethod(handlerMethod, handler.getClass())), () -> handler, false,
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        if (path == Path.DCB) {
            ArgumentCaptor<BiConsumer<DcbEventMetadata, Object>> consumer = ArgumentCaptor.forClass(BiConsumer.class);
            verify(dcbSubscriptions).subscribeWithMetadata(eq("dcb-handler"), any(DcbCriteria.class), any(), consumer.capture());
            return new Wiring(handler, converter, (event, cloudEventType) -> consumer.getValue().accept(DcbEventMetadata.from(deliveredAs(cloudEventType)), event));
        }
        ArgumentCaptor<Function2<EventMetadata, Object, Unit>> consumer = ArgumentCaptor.forClass(Function2.class);
        verify(subscriptions).subscribe(eq("subscription-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), consumer.capture());
        return new Wiring(handler, converter, (event, cloudEventType) -> consumer.getValue().invoke(deliveredAs(cloudEventType), event));
    }

    private static EventMetadata deliveredAs(String cloudEventType) {
        return EventMetadata.from(CloudEventBuilder.v1().withId("1").withSource(URI.create("urn:occurrent:test")).withType(cloudEventType).build());
    }

    private record Wiring(Handler handler, CloudEventConverter<Object> converter, Delivery delivery) {

        // Delivers the event under the CloudEvent type the converter gives its class, or the handler's type for a null and
        // for a class the converter has no type for.
        Throwable deliver(Object event) {
            return deliver(event, cloudEventTypeOf(event));
        }

        // The failure the consumer throws to the subscription, or null when it returns normally and acknowledges the event.
        Throwable deliver(Object event, String deliveredCloudEventType) {
            try {
                delivery.deliver(event, deliveredCloudEventType);
                return null;
            } catch (Throwable failure) {
                return failure;
            }
        }

        private String cloudEventTypeOf(Object event) {
            try {
                return converter.getCloudEventType(event == null ? X.class : event.getClass());
            } catch (RuntimeException noCloudEventType) {
                return converter.getCloudEventType(X.class);
            }
        }
    }

    @FunctionalInterface
    private interface Delivery {
        void deliver(Object event, String deliveredCloudEventType);
    }

    sealed interface Root permits X, Y, Z {
    }

    record X(String id) implements Root {
    }

    record Y(String id) implements Root {
    }

    record Z(String id) implements Root {
    }

    sealed interface Fruit permits Citrus, Apple {
    }

    sealed interface Citrus extends Fruit permits Orange, Lemon {
    }

    record Orange(String id) implements Citrus {
    }

    record Lemon(String id) implements Citrus {
    }

    record Apple(String id) implements Fruit {
    }

    // Not a Root, but it has the simple name of the handler's type.
    static class OtherHolder {
        record X(String id) {
        }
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

    static class CitrusSubscriptionHandler implements Handler {
        private final List<Object> received = new ArrayList<>();

        @Subscription(id = "subscription-handler")
        void on(Citrus event) {
            received.add(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    static class CitrusDcbHandler implements Handler {
        private final List<Object> received = new ArrayList<>();

        @DcbSubscription(id = "dcb-handler")
        void on(Citrus event) {
            received.add(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    abstract static class GenericSubscriptionBase<E extends Root> implements Handler {
        private final List<Object> received = new ArrayList<>();

        @Subscription(id = "subscription-handler")
        void on(E event) {
            received.add(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    static class GenericSubscriptionHandler extends GenericSubscriptionBase<X> {
    }

    abstract static class GenericDcbBase<E extends Root> implements Handler {
        private final List<Object> received = new ArrayList<>();

        @DcbSubscription(id = "dcb-handler")
        void on(E event) {
            received.add(event);
        }

        @Override
        public List<Object> received() {
            return received;
        }
    }

    static class GenericDcbHandler extends GenericDcbBase<X> {
    }

    // X, Y, Orange, Apple and the class with X's simple name outside Root share one CloudEvent type, Z, Lemon and the
    // unrelated class have one of their own, and one class has none.
    // The shared type is read back as the sealed supertype the test gives it.
    static class TypeMapper implements CloudEventTypeMapper<Object> {
        private final Class<?> sharedTypeReadBack;

        TypeMapper(Class<?> sharedTypeReadBack) {
            this.sharedTypeReadBack = sharedTypeReadBack;
        }

        @Override
        public String getCloudEventType(Class<?> type) {
            if (type == WithoutCloudEventType.class) {
                throw new IllegalStateException("No CloudEvent type for " + type.getName());
            }
            if (type == Unrelated.class || type == Z.class || type == Lemon.class) {
                return type.getSimpleName();
            }
            return Root.class.getSimpleName();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <E> Class<E> getDomainEventType(String cloudEventType) {
            if (Root.class.getSimpleName().equals(cloudEventType)) {
                return (Class<E>) sharedTypeReadBack;
            }
            throw new UnsupportedOperationException("Not needed by these tests");
        }
    }
}
