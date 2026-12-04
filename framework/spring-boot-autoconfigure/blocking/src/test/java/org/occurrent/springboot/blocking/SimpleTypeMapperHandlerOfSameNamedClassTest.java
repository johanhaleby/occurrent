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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson3.JacksonCloudEventConverter;
import org.occurrent.application.converter.typemapper.ClassName;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.springboot.blocking.samename.second.SameNamedEvent;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.springframework.context.ApplicationContext;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * A simple type mapper maps a simple name back to a class in one package, so it refuses to give a class from another
 * package its type. A handler for such a class then fails registration at startup, instead of subscribing to the type of
 * an unrelated class. The refusal comes from the type mapper, which the real {@link JacksonCloudEventConverter} calls.
 * The reactive registrar builds its handler's type filter with the same {@code SubscriptionAnnotations.resolveTypeFilter}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SimpleTypeMapperHandlerOfSameNamedClassTest {

    @Test
    @SuppressWarnings("unchecked")
    void a_handler_for_a_same_named_class_in_another_package_than_the_simple_mapper_maps_to_fails_registration_with_the_mappers_message_and_never_subscribes() throws Exception {
        CloudEventConverter<Object> converter = new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(ReflectionCloudEventTypeMapper.fromClassName(ClassName.simple(org.occurrent.springboot.blocking.samename.first.SameNamedEvent.class)))
                .build();
        ApplicationContext context = mock(ApplicationContext.class);
        Subscriptions<Object> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(converter);
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        startupSubscribes.start();
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, mock(StartPositionSupport.class), startupSubscribes);
        HandlerInOtherPackage bean = new HandlerInOtherPackage();

        assertThatThrownBy(() -> registrar.registerSubscriptions(bean, List.of(new HandlerMethod(HandlerInOtherPackage.class.getDeclaredMethod("on", SameNamedEvent.class), HandlerInOtherPackage.class)), () -> bean, false,
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("cannot give " + SameNamedEvent.class.getName() + " the CloudEvent type \"SameNamedEvent\"")
                .hasMessageContaining("maps back to " + org.occurrent.springboot.blocking.samename.first.SameNamedEvent.class.getName())
                .hasMessageContaining("ReflectionCloudEventTypeMapper.qualified()");
        assertThat(bean.received).as("[events the handler received]").isEmpty();
        verifyNoInteractions(subscriptions);
    }

    static class HandlerInOtherPackage {
        final List<SameNamedEvent> received = new java.util.ArrayList<>();

        @Subscription(id = "handler-in-other-package")
        void on(SameNamedEvent event) {
            received.add(event);
        }
    }
}
