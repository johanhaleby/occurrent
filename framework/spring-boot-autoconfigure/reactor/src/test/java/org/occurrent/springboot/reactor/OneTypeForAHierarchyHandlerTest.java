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
 * Reactive counterpart of the blocking {@code OneTypeForAHierarchyHandlerTest}. A type mapper may map a whole sealed
 * hierarchy onto one CloudEvent type, so the type filter of a handler for one subtype lets its siblings through.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class OneTypeForAHierarchyHandlerTest {

    @Test
    @SuppressWarnings("unchecked")
    void a_handler_for_one_subtype_skips_a_sibling_the_mapper_gives_the_same_type_and_the_subscription_moves_on_to_the_next_matching_event() throws Exception {
        OneTypeForTheHierarchyMapper typeMapper = new OneTypeForTheHierarchyMapper();
        CloudEventConverter<Object> converter = new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(typeMapper)
                .build();
        assertThat(converter.getCloudEventType(Y.class))
                .as("[the CloudEvent type of the sibling]")
                .isEqualTo(converter.getCloudEventType(X.class));
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, typeMapper);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        StartPositionSupport startPositionSupport = mock(StartPositionSupport.class);
        when(startPositionSupport.generateAgnosticStartAt(any(), any(), anyLong(), any())).thenReturn(StartAt.subscriptionModelDefault());
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, startPositionSupport);
        HandlerOfX bean = new HandlerOfX();

        registrar.registerSubscriptions(bean, List.of(new HandlerMethod(HandlerOfX.class.getDeclaredMethod("on", X.class), HandlerOfX.class)), () -> bean, false,
                release -> (registration, startIsFixed, attempt) -> attempt.run(),
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        ArgumentCaptor<Function2<EventMetadata, Object, Mono<Void>>> consumer = ArgumentCaptor.forClass(Function2.class);
        verify(subscriptions).subscribe(eq("handler-of-x"), any(AgnosticSubscriptionFilter.class), any(), consumer.capture());

        Y sibling = new Y("sibling");
        X matching = new X("matching");
        EventMetadata deliveredUnderTheHierarchysType = EventMetadata.from(CloudEventBuilder.v1()
                .withId("1").withSource(URI.create("urn:occurrent:test")).withType(converter.getCloudEventType(X.class)).build());
        // A durable subscription does not reach the next event while the handler keeps failing the one before it.
        Throwable failureOnTheSibling = deliver(consumer.getValue(), deliveredUnderTheHierarchysType, sibling);
        if (failureOnTheSibling == null) {
            deliver(consumer.getValue(), deliveredUnderTheHierarchysType, matching);
        }

        assertThat(bean.received).as("[events the handler received]").containsExactly(matching);
        assertThat(failureOnTheSibling).as("[failure of the sibling reaching the subscription]").isNull();
    }

    private static Throwable deliver(Function2<EventMetadata, Object, Mono<Void>> consumer, EventMetadata metadata, Object event) {
        try {
            consumer.invoke(metadata, event).block();
            return null;
        } catch (Throwable failure) {
            return failure;
        }
    }

    sealed interface Root permits X, Y {
    }

    record X(String id) implements Root {
    }

    record Y(String id) implements Root {
    }

    static class HandlerOfX {
        final List<X> received = new ArrayList<>();

        @Subscription(id = "handler-of-x")
        void on(X event) {
            received.add(event);
        }
    }

    static class OneTypeForTheHierarchyMapper implements CloudEventTypeMapper<Object> {
        @Override
        public String getCloudEventType(Class<?> type) {
            return Root.class.getSimpleName();
        }

        @Override
        @SuppressWarnings("unchecked")
        public <E> Class<E> getDomainEventType(String cloudEventType) {
            return (Class<E>) Root.class;
        }
    }
}
