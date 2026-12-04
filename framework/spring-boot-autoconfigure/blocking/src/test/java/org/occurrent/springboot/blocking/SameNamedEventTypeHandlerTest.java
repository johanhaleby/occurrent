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
import kotlin.Unit;
import kotlin.jvm.functions.Function2;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.springboot.blocking.samename.first.SameNamedEvent;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.springframework.context.ApplicationContext;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Two classes in different packages share a simple name, so the simple-name type mapper gives them one CloudEvent type
 * and the type filter lets an unrelated event through to a handler. Like its neighbours this wires the registrar
 * container-free and drives the consumer it hands to the subscription, as a durable subscription would.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SameNamedEventTypeHandlerTest {

    @Test
    @SuppressWarnings("unchecked")
    void a_handler_skips_an_event_of_a_same_named_class_in_another_package_and_the_subscription_moves_on_to_the_next_matching_event() throws Exception {
        SimpleNameCloudEventConverter converter = new SimpleNameCloudEventConverter();
        assertThat(converter.getCloudEventType(org.occurrent.springboot.blocking.samename.second.SameNamedEvent.class))
                .as("[the CloudEvent type of the unrelated class]")
                .isEqualTo(converter.getCloudEventType(SameNamedEvent.class));
        ApplicationContext context = mock(ApplicationContext.class);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        startupSubscribes.start();
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, mock(StartPositionSupport.class), startupSubscribes);
        SameNamedEventHandler bean = new SameNamedEventHandler();

        registrar.registerSubscriptions(bean, List.of(new HandlerMethod(SameNamedEventHandler.class.getDeclaredMethod("on", SameNamedEvent.class), SameNamedEventHandler.class)), () -> bean, false,
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        ArgumentCaptor<Function2<EventMetadata, Object, Unit>> consumer = ArgumentCaptor.forClass(Function2.class);
        verify(subscriptions).subscribe(eq("same-named-event-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), consumer.capture());

        org.occurrent.springboot.blocking.samename.second.SameNamedEvent unrelated = new org.occurrent.springboot.blocking.samename.second.SameNamedEvent("unrelated");
        SameNamedEvent matching = new SameNamedEvent("matching");
        // A durable subscription does not reach the next event while the handler keeps failing the one before it.
        Throwable failureOnTheUnrelatedEvent = deliver(consumer.getValue(), unrelated);
        if (failureOnTheUnrelatedEvent == null) {
            deliver(consumer.getValue(), matching);
        }

        assertThat(bean.received).as("[events the handler received]").containsExactly(matching);
        assertThat(failureOnTheUnrelatedEvent).as("[failure of the unrelated event reaching the subscription]").isNull();
    }

    private static Throwable deliver(Function2<EventMetadata, Object, Unit> consumer, Object event) {
        try {
            consumer.invoke(null, event);
            return null;
        } catch (Throwable failure) {
            return failure;
        }
    }

    static class SameNamedEventHandler {
        final List<SameNamedEvent> received = new ArrayList<>();

        @Subscription(id = "same-named-event-handler")
        void on(SameNamedEvent event) {
            received.add(event);
        }
    }

    static class SimpleNameCloudEventConverter implements CloudEventConverter<Object> {
        @Override
        public CloudEvent toCloudEvent(Object domainEvent) {
            return null;
        }

        @Override
        public Object toDomainEvent(CloudEvent cloudEvent) {
            return null;
        }

        @Override
        public String getCloudEventType(Class<? extends Object> type) {
            return type.getSimpleName();
        }
    }
}
