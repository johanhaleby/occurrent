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
 * Reactive counterpart of the blocking {@code ASubclassCouldBeTheHandlersTypeSiblingHandlerTest}. A handler for an
 * interface is skipped on a sibling under a shared sealed supertype only when no subclass of that sibling can be an
 * instance of the interface. Otherwise the event could be a stored instance of the handler's type that decoded as the
 * sibling, so the delivery fails and the handler is not called.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class ASubclassCouldBeTheHandlersTypeSiblingHandlerTest {

    private static final String CLOUD_EVENT_TYPE = "OneType";

    @Test
    void a_sealed_class_sibling_whose_permitted_leaf_implements_the_handlers_interface_is_not_skipped_and_fails_the_delivery() throws Exception {
        DiamondHandler handler = new DiamondHandler();
        Wiring wiring = wire(handler, DiamondHandler.class.getDeclaredMethod("on", Diamond.Wanted.class), "diamond-handler");

        Throwable failure = wiring.deliver(new Diamond.Base());

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_non_sealed_class_sibling_is_not_skipped_for_an_interface_handler_and_fails_the_delivery() throws Exception {
        OpenDiamondHandler handler = new OpenDiamondHandler();
        Wiring wiring = wire(handler, OpenDiamondHandler.class.getDeclaredMethod("on", OpenDiamond.Wanted.class), "open-diamond-handler");

        Throwable failure = wiring.deliver(new OpenDiamond.Base());

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_final_class_sibling_that_does_not_implement_the_handlers_interface_is_skipped() throws Exception {
        DisjointHandler handler = new DisjointHandler();
        Wiring wiring = wire(handler, DisjointHandler.class.getDeclaredMethod("on", Disjoint.Wanted.class), "disjoint-handler");

        Throwable failure = wiring.deliver(new Disjoint.Sibling());

        assertThat(failure).as("[failure reaching the subscription]").isNull();
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_sealed_class_sibling_whose_permitted_leaves_are_all_disjoint_from_the_handlers_interface_is_skipped() throws Exception {
        SealedDisjointHandler handler = new SealedDisjointHandler();
        Wiring wiring = wire(handler, SealedDisjointHandler.class.getDeclaredMethod("on", SealedDisjoint.Wanted.class), "sealed-disjoint-handler");

        Throwable failure = wiring.deliver(new SealedDisjoint.Sibling());

        assertThat(failure).as("[failure reaching the subscription]").isNull();
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @Test
    void a_sealed_class_sibling_with_a_non_sealed_descendant_is_not_skipped_for_an_interface_handler_and_fails_the_delivery() throws Exception {
        SealedOpenHandler handler = new SealedOpenHandler();
        Wiring wiring = wire(handler, SealedOpenHandler.class.getDeclaredMethod("on", SealedOpen.Wanted.class), "sealed-open-handler");

        Throwable failure = wiring.deliver(new SealedOpen.Sibling());

        assertThat(failure).as("[failure reaching the subscription]").isInstanceOf(RuntimeException.class).hasCauseInstanceOf(IllegalArgumentException.class);
        assertThat(handler.received).as("[events the handler received]").isEmpty();
    }

    @SuppressWarnings("unchecked")
    private static Wiring wire(Object handler, Method handlerMethod, String subscriptionId) throws Exception {
        CloudEventConverter<Object> converter = new JacksonCloudEventConverter.Builder<Object>(new ObjectMapper(), URI.create("urn:occurrent:test"))
                .typeMapper(new OneTypeMapper())
                .build();
        ApplicationContext context = mock(ApplicationContext.class);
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
        return new Wiring(consumer.getValue());
    }

    private record Wiring(Function2<EventMetadata, Object, Mono<Void>> consumer) {

        // The failure the consumer's Mono ends with, or null when it completes and acknowledges the event.
        Throwable deliver(Object event) {
            EventMetadata metadata = EventMetadata.from(CloudEventBuilder.v1()
                    .withId("1").withSource(URI.create("urn:occurrent:test")).withType(CLOUD_EVENT_TYPE).build());
            try {
                consumer.invoke(metadata, event).block();
                return null;
            } catch (Throwable failure) {
                return failure;
            }
        }
    }

    // A Leaf is both a Base and a Wanted, so a stored Leaf that decoded as Base reaches a handler for Wanted as a Base
    static final class Diamond {
        sealed interface Root permits Wanted, Base {
        }

        sealed interface Wanted extends Root permits Leaf {
        }

        static sealed class Base implements Root permits Leaf {
        }

        static final class Leaf extends Base implements Wanted {
        }
    }

    static final class OpenDiamond {
        sealed interface Root permits Wanted, Base {
        }

        sealed interface Wanted extends Root permits Leaf {
        }

        static non-sealed class Base implements Root {
        }

        static final class Leaf extends Base implements Wanted {
        }
    }

    static final class Disjoint {
        sealed interface Root permits Wanted, Sibling {
        }

        sealed interface Wanted extends Root permits Impl {
        }

        static final class Impl implements Wanted {
        }

        static final class Sibling implements Root {
        }
    }

    static final class SealedDisjoint {
        sealed interface Root permits Wanted, Sibling {
        }

        sealed interface Wanted extends Root permits Impl {
        }

        static final class Impl implements Wanted {
        }

        static sealed class Sibling implements Root permits LeafA, LeafB {
        }

        static final class LeafA extends Sibling {
        }

        static final class LeafB extends Sibling {
        }
    }

    static final class SealedOpen {
        sealed interface Root permits Wanted, Sibling {
        }

        sealed interface Wanted extends Root permits Impl {
        }

        static final class Impl implements Wanted {
        }

        static sealed class Sibling implements Root permits Open, Closed {
        }

        static non-sealed class Open extends Sibling {
        }

        static final class Closed extends Sibling {
        }
    }

    static class DiamondHandler {
        final List<Diamond.Wanted> received = new ArrayList<>();

        @Subscription(id = "diamond-handler")
        void on(Diamond.Wanted event) {
            received.add(event);
        }
    }

    static class OpenDiamondHandler {
        final List<OpenDiamond.Wanted> received = new ArrayList<>();

        @Subscription(id = "open-diamond-handler")
        void on(OpenDiamond.Wanted event) {
            received.add(event);
        }
    }

    static class DisjointHandler {
        final List<Disjoint.Wanted> received = new ArrayList<>();

        @Subscription(id = "disjoint-handler")
        void on(Disjoint.Wanted event) {
            received.add(event);
        }
    }

    static class SealedDisjointHandler {
        final List<SealedDisjoint.Wanted> received = new ArrayList<>();

        @Subscription(id = "sealed-disjoint-handler")
        void on(SealedDisjoint.Wanted event) {
            received.add(event);
        }
    }

    static class SealedOpenHandler {
        final List<SealedOpen.Wanted> received = new ArrayList<>();

        @Subscription(id = "sealed-open-handler")
        void on(SealedOpen.Wanted event) {
            received.add(event);
        }
    }

    static class OneTypeMapper implements CloudEventTypeMapper<Object> {
        @Override
        public String getCloudEventType(Class<?> type) {
            return CLOUD_EVENT_TYPE;
        }

        @Override
        public <E> Class<E> getDomainEventType(String cloudEventType) {
            throw new UnsupportedOperationException("Not needed to register a handler");
        }
    }
}
