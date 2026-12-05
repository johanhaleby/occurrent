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

import io.cloudevents.core.builder.CloudEventBuilder;
import kotlin.jvm.functions.Function2;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.subscription.reactor.Subscriptions;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.StartAt;
import org.springframework.context.ApplicationContext;
import reactor.core.publisher.Mono;
import tools.jackson.databind.ObjectMapper;

import java.lang.reflect.Method;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Reactive counterpart of the blocking {@code ConcreteSealedBaseHandlerTest}. A handler of a subtype whose sealed base
 * is a concrete class is not called with an instance of that base, even when the mapper gives the base the handler's
 * CloudEvent type, and the delivery fails instead of being skipped. A sibling of the handler's type is still skipped.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ConcreteSealedBaseHandlerTest {

    @Test
    void an_instance_of_a_concrete_sealed_base_of_the_handlers_type_that_the_mapper_gave_the_subscribed_type_is_not_skipped_and_fails_the_delivery() throws Exception {
        HandlerOfSub handler = new HandlerOfSub();
        Wiring wiring = wire(handler, HandlerOfSub.class.getDeclaredMethod("on", Sub.class), "handler-of-sub");
        assertThat(wiring.converter().getCloudEventType(Base.class))
                .as("[the CloudEvent type of the concrete base]")
                .isEqualTo(wiring.converter().getCloudEventType(Sub.class));

        Throwable failure = wiring.deliver(new Base("base"));

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(failure.getCause()).as("[message of the cause]").hasMessageContaining(Base.class.getName()).hasMessageContaining(Sub.class.getName()).hasMessageContaining("a supertype of").hasMessageContaining("is also mapped to").hasMessageContaining("the converter decoded the event as").hasMessageNotContaining("shares its CloudEvent type").hasMessageNotContaining("abstract or a sealed interface");
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_sibling_of_the_handlers_type_is_skipped_when_their_sealed_base_is_a_concrete_class() throws Exception {
        HandlerOfSub handler = new HandlerOfSub();
        Wiring wiring = wire(handler, HandlerOfSub.class.getDeclaredMethod("on", Sub.class), "handler-of-sub");

        Throwable failure = wiring.deliver(new Sibling("sibling"));

        assertThat(failure).as("[failure reaching the subscription]").isNull();
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @SuppressWarnings("unchecked")
    private static Wiring wire(Object handler, Method handlerMethod, String subscriptionId) throws Exception {
        OneTypeMapper typeMapper = new OneTypeMapper();
        CloudEventConverter<Object> converter = new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(typeMapper)
                .build();
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, typeMapper);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        StartPositionSupport startPositionSupport = mock(StartPositionSupport.class);
        when(startPositionSupport.generateAgnosticStartAt(any(), any(), anyLong(), any())).thenReturn(StartAt.subscriptionModelDefault());
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, startPositionSupport);

        registrar.registerSubscriptions(handler, List.of(new HandlerMethod(handlerMethod, handler.getClass())), () -> handler, false,
                release -> (registration, startIsFixed, attempt) -> attempt.run(),
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        ArgumentCaptor<Function2<EventMetadata, Object, Mono<Void>>> consumer = ArgumentCaptor.forClass(Function2.class);
        verify(subscriptions).subscribe(eq(subscriptionId), any(AgnosticSubscriptionFilter.class), any(), consumer.capture());
        return new Wiring(converter, consumer.getValue());
    }

    private record Wiring(CloudEventConverter<Object> converter, Function2<EventMetadata, Object, Mono<Void>> consumer) {

        // The failure the consumer's Mono ends with, or null when it completes and acknowledges the event.
        Throwable deliver(Object event) {
            EventMetadata metadata = EventMetadata.from(CloudEventBuilder.v1()
                    .withId("1").withSource(URI.create("urn:occurrent:test")).withType(Base.class.getSimpleName()).build());
            try {
                consumer.invoke(metadata, event).block();
                return null;
            } catch (Throwable failure) {
                return failure;
            }
        }
    }

    static sealed class Base permits Sub, Sibling {
        final String id;

        Base(String id) {
            this.id = id;
        }
    }

    static final class Sub extends Base {
        Sub(String id) {
            super(id);
        }
    }

    static final class Sibling extends Base {
        Sibling(String id) {
            super(id);
        }
    }

    static class HandlerOfSub {
        final List<Sub> received = new ArrayList<>();

        @Subscription(id = "handler-of-sub")
        void on(Sub event) {
            received.add(event);
        }
    }

    static class OneTypeMapper implements CloudEventTypeMapper<Object> {
        @Override
        public String getCloudEventType(Class<?> type) {
            return Base.class.getSimpleName();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <E> Class<E> getDomainEventType(String cloudEventType) {
            return (Class<E>) Base.class;
        }
    }
}
