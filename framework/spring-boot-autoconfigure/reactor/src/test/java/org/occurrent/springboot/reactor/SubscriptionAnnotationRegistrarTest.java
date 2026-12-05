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

import io.cloudevents.CloudEvent;
import kotlin.jvm.functions.Function2;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.Subscription;
import org.occurrent.annotation.SynchronousSubscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.subscription.reactor.Subscriptions;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt;
import org.springframework.context.ApplicationContext;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * A bean built after startup registers its handlers all or none. The handlers are handed to the registrar in a fixed
 * order here, the valid one first, because the order {@code getDeclaredMethods} returns them in varies between JVM
 * runs, and a refused handler that happens to come first proves nothing about the ones after it. Reactive counterpart
 * of the blocking {@code SubscriptionAnnotationRegistrarTest}.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class SubscriptionAnnotationRegistrarTest {

    @Test
    @SuppressWarnings("unchecked")
    void a_handler_asking_for_two_start_positions_leaves_the_valid_handler_before_it_unsubscribed_and_unreserved() throws Exception {
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, null);
        Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(new NoopCloudEventConverter());
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, startPositionSupport());

        TwoStartPositionsSubscriber bean = new TwoStartPositionsSubscriber();
        List<HandlerMethod> validFirst = List.of(
                handlerOf(TwoStartPositionsSubscriber.class, "valid"),
                handlerOf(TwoStartPositionsSubscriber.class, "twoStartPositions"));
        Set<HandlerMethod> reservedHandlers = ConcurrentHashMap.newKeySet();
        Set<String> claimedIds = ConcurrentHashMap.newKeySet();

        assertThatThrownBy(() -> registrar.registerSubscriptions(bean, validFirst, () -> bean, false, release -> LateSubscriber.INLINE,
                reservedHandlers::add,
                id -> {
                    if (!claimedIds.add(id)) {
                        throw new DuplicateSubscriptionIdException(id);
                    }
                },
                reservedHandlers::remove, claimedIds::remove))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not both");

        verify(subscriptions, never()).subscribe(any(String.class), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
        assertThat(reservedHandlers).isEmpty();
        assertThat(claimedIds).isEmpty();
    }

    // The subscribe call can fail before any handler subscribes, a scheduler refusing the task for example, and every
    // handler and id the bean claimed is given back then too.
    @Test
    @SuppressWarnings("unchecked")
    void a_subscribe_call_that_fails_before_any_handler_subscribes_gives_back_every_handler_and_id() throws Exception {
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, null);
        Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
        when(context.getBean(CloudEventConverter.class)).thenReturn(new NoopCloudEventConverter());
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        SubscriptionAnnotationRegistrar registrar = new SubscriptionAnnotationRegistrar(context, startPositionSupport());

        TwoValidSubscriber bean = new TwoValidSubscriber();
        List<HandlerMethod> methods = List.of(
                handlerOf(TwoValidSubscriber.class, "first"),
                handlerOf(TwoValidSubscriber.class, "second"));
        Set<HandlerMethod> reservedHandlers = ConcurrentHashMap.newKeySet();
        Set<String> claimedIds = ConcurrentHashMap.newKeySet();

        assertThatThrownBy(() -> registrar.registerSubscriptions(bean, methods, () -> bean, false,
                release -> (registration, startIsFixed, attempt) -> {
                    throw new RejectedExecutionException("the scheduler is disposed");
                },
                reservedHandlers::add, claimedIds::add, reservedHandlers::remove, claimedIds::remove))
                .isInstanceOf(RejectedExecutionException.class);

        verify(subscriptions, never()).subscribe(any(String.class), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
        assertThat(reservedHandlers).isEmpty();
        assertThat(claimedIds).isEmpty();
    }

    @Test
    @SuppressWarnings("unchecked")
    void a_synchronous_subscription_subscribes_at_once_while_the_subscribe_call_holds_back_the_asynchronous_one() throws Exception {
        Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
        Subscriptions<TestEvent> synchronousSubscriptions = mock(Subscriptions.class);
        SubscriptionAnnotationRegistrar registrar = registrarOver(subscriptions, synchronousSubscriptions);
        List<Runnable> heldBack = new ArrayList<>();

        register(registrar, release -> (registration, startIsFixed, attempt) -> heldBack.add(attempt));

        verify(synchronousSubscriptions, times(1)).subscribe(eq("synchronous-at-once"), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
        verify(subscriptions, never()).subscribe(any(String.class), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
        assertThat(heldBack).as("[asynchronous subscribes handed to the subscribe call]").hasSize(1);

        heldBack.forEach(Runnable::run);

        verify(subscriptions, times(1)).subscribe(eq("asynchronous-after-the-scan"), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
    }

    @Test
    @SuppressWarnings("unchecked")
    void behind_the_startup_subscribes_the_asynchronous_subscription_waits_for_their_start_and_a_later_one_subscribes_at_once() throws Exception {
        Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
        Subscriptions<TestEvent> synchronousSubscriptions = mock(Subscriptions.class);
        SubscriptionAnnotationRegistrar registrar = registrarOver(subscriptions, synchronousSubscriptions);
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        LateSubscriber.SubscribeCall behindTheStartupSubscribes = (registration, startIsFixed, attempt) -> startupSubscribes.run(attempt);

        register(registrar, release -> behindTheStartupSubscribes);

        verify(synchronousSubscriptions, times(1)).subscribe(eq("synchronous-at-once"), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
        verify(subscriptions, never()).subscribe(any(String.class), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));

        startupSubscribes.start();

        verify(subscriptions, times(1)).subscribe(eq("asynchronous-after-the-scan"), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));

        registrar.registerSubscriptions(new LaterSubscriber(), List.of(handlerOf(LaterSubscriber.class, "later")), LaterSubscriber::new, false, release -> behindTheStartupSubscribes,
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });

        verify(subscriptions, times(1)).subscribe(eq("later-than-the-scan"), any(AgnosticSubscriptionFilter.class), any(), any(Function2.class));
    }

    @SuppressWarnings("unchecked")
    private static SubscriptionAnnotationRegistrar registrarOver(Subscriptions<TestEvent> subscriptions, Subscriptions<TestEvent> synchronousSubscriptions) {
        ApplicationContext context = mock(ApplicationContext.class);
        TypeMapperBean.on(context, null);
        when(context.getBean(CloudEventConverter.class)).thenReturn(new NoopCloudEventConverter());
        when(context.getBean(Subscriptions.class)).thenReturn(subscriptions);
        when(context.getBean(OccurrentReactorBeanNames.SYNCHRONOUS_SUBSCRIPTION_DSL_BEAN_NAME, Subscriptions.class)).thenReturn(synchronousSubscriptions);
        return new SubscriptionAnnotationRegistrar(context, startPositionSupport());
    }

    private static void register(SubscriptionAnnotationRegistrar registrar, Function<Runnable, LateSubscriber.SubscribeCall> subscribeCall) throws Exception {
        AsynchronousAndSynchronousSubscriber bean = new AsynchronousAndSynchronousSubscriber();
        registrar.registerSubscriptions(bean, List.of(handlerOf(AsynchronousAndSynchronousSubscriber.class, "asynchronous"), handlerOf(AsynchronousAndSynchronousSubscriber.class, "synchronous")),
                () -> bean, false, subscribeCall,
                ConcurrentHashMap.<HandlerMethod>newKeySet()::add, ConcurrentHashMap.<String>newKeySet()::add, ignored -> {
                }, ignored -> {
                });
    }

    static class AsynchronousAndSynchronousSubscriber {
        @Subscription(id = "asynchronous-after-the-scan")
        void asynchronous(TestEvent event) {
        }

        @SynchronousSubscription(id = "synchronous-at-once")
        void synchronous(TestEvent event) {
        }
    }

    static class LaterSubscriber {
        @Subscription(id = "later-than-the-scan")
        void later(TestEvent event) {
        }
    }

    private static StartPositionSupport startPositionSupport() {
        StartPositionSupport startPositionSupport = mock(StartPositionSupport.class);
        when(startPositionSupport.generateAgnosticStartAt(any(), any(), anyLong(), any())).thenReturn(StartAt.subscriptionModelDefault());
        return startPositionSupport;
    }

    private static HandlerMethod handlerOf(Class<?> scanned, String name) throws Exception {
        Method method = scanned.getDeclaredMethod(name, TestEvent.class);
        return new HandlerMethod(method, scanned);
    }

    static class TwoValidSubscriber {
        @Subscription(id = "first-of-two")
        void first(TestEvent event) {
        }

        @Subscription(id = "second-of-two")
        void second(TestEvent event) {
        }
    }

    static class TwoStartPositionsSubscriber {
        @Subscription(id = "valid-beside-two-start-positions")
        void valid(TestEvent event) {
        }

        @Subscription(id = "two-start-positions", startAt = StartPosition.BEGINNING, startAtGlobalPosition = 0)
        void twoStartPositions(TestEvent event) {
        }
    }

    record TestEvent() {
    }

    static class NoopCloudEventConverter implements CloudEventConverter<TestEvent> {
        @Override
        public CloudEvent toCloudEvent(TestEvent domainEvent) {
            return null;
        }

        @Override
        public TestEvent toDomainEvent(CloudEvent cloudEvent) {
            return null;
        }

        @Override
        public String getCloudEventType(Class<? extends TestEvent> type) {
            return type.getSimpleName();
        }
    }
}
