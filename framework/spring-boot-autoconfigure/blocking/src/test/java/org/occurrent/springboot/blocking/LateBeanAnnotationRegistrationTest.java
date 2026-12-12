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
import kotlin.jvm.functions.Function2;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.awaitility.core.ConditionTimeoutException;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.Subscription;
import org.occurrent.annotation.SynchronousSubscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.PushCatchupStatus;
import org.occurrent.springboot.common.internal.PushCatchupStatusImpl;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.beans.factory.SmartFactoryBean;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Lazy;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Scope;
import org.springframework.core.NestedExceptionUtils;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * A bean the container has not built when the startup scan runs is read through a prediction rather than through its
 * class, because building it there would defeat {@code @Lazy} and {@code spring.main.lazy-initialization} alike, and
 * that prediction is the factory method's declared return type. An annotation only the concrete class declares is
 * invisible to it. These tests cover what happens instead. The container builds the bean later, building it is what
 * makes its class knowable, and the annotation registers then.
 * <p>
 * Container-free, like {@link SubscriptionAnnotationGuardTest} next to it. A mocked {@link Subscriptions} is all a
 * {@code @Subscription} needs to register, so nothing here needs Docker.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class LateBeanAnnotationRegistrationTest {

    private static final AtomicInteger INSTANTIATIONS = new AtomicInteger();
    private static final AtomicInteger PROJECTION_FACTORY_INVOCATIONS = new AtomicInteger();
    private static final AtomicInteger INTERFACE_PROJECTION_FACTORY_INVOCATIONS = new AtomicInteger();
    private static final AtomicInteger FAILING_PROJECTION_FACTORY_CALLS = new AtomicInteger();
    private static final AtomicBoolean DRAIN_TRIGGERED = new AtomicBoolean();
    // Run on the startup replay right after it built the lazy projection
    private static final AtomicReference<Runnable> AFTER_DRAIN_BUILT_HOOK = new AtomicReference<>(() -> {
    });
    private static final AtomicInteger LATE_FEED_READS = new AtomicInteger();
    private static final AtomicReference<CountDownLatch> LATE_REPLAY_FAILED = new AtomicReference<>(new CountDownLatch(0));
    private static final AtomicBoolean LIVE_FOLD_TRIGGERED = new AtomicBoolean();
    private static final AtomicReference<CountDownLatch[]> LIVE_FOLD_LATCHES = new AtomicReference<>();
    private static final AtomicReference<Runnable> LATE_READ_HOOK = new AtomicReference<>(() -> {
    });
    private static final AtomicReference<Runnable> DEEPEST_READ_HOOK = new AtomicReference<>(() -> {
    });
    private static final AtomicReference<CountDownLatch> STOPPED_AFTER_MANUAL_START = new AtomicReference<>(new CountDownLatch(0));
    // Told the bean name of each TwoEagerFeedsConfiguration feed a replay reads
    private static final AtomicReference<Consumer<String>> TWO_EAGER_FEEDS_READ_HOOK = new AtomicReference<>(feed -> {
    });
    // Run in the @Projection method of the outer lazy bean of NestedLazyProjectionsConfiguration
    private static final AtomicReference<Consumer<ApplicationContext>> NESTED_OUTER_DESCRIPTOR_HOOK = new AtomicReference<>(context -> {
    });
    private static final AtomicInteger NESTED_INNER_FOLDS = new AtomicInteger();
    // Feed of the first descriptor of LeftoverCatchUpHolder to run, whichever method reflection lists first
    private static final AtomicReference<String> LEFTOVER_REGISTERED_FEED = new AtomicReference<>();
    private static final AtomicReference<CountDownLatch> LEFTOVER_FOLDED = new AtomicReference<>(new CountDownLatch(0));
    private static final AtomicBoolean NESTED_INNER_REPLAY_FAILS = new AtomicBoolean();

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);

    @BeforeEach
    void resetInstantiations() {
        INSTANTIATIONS.set(0);
    }

    // The case #981 describes, @Bean declared to return an interface, @Lazy so the bean does not exist when the
    // scan runs, and the handler on the concrete class the interface does not declare. The scan sees Marker and
    // nothing else, so nothing registers at startup, and the bean is left uncreated, which is what @Lazy asked for.
    // Asking for the bean is what builds it, and that is when the subscription registers.
    @Test
    void a_subscription_only_the_concrete_class_declares_registers_when_the_lazy_bean_is_created() {
        runner.withUserConfiguration(LazyInterfaceReturningConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            Subscriptions<?> subscriptions = context.getBean(Subscriptions.class);
            assertThat(INSTANTIATIONS).describedAs("@Lazy is still honored by the scan").hasValue(0);
            verify(subscriptions, never()).subscribe(eq("lazy-hidden-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));

            context.getBean("hiddenSubscriber");

            verify(subscriptions).subscribe(eq("lazy-hidden-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // Building the bean a second time cannot register the subscription a second time. The id is the durable
    // checkpoint key, so a duplicate registration is never a harmless repeat.
    @Test
    void a_lazy_beans_subscription_registers_once_however_often_the_bean_is_asked_for() {
        runner.withUserConfiguration(LazyInterfaceReturningConfiguration.class).run(context -> {
            context.getBean("hiddenSubscriber");
            context.getBean("hiddenSubscriber");

            verify(context.getBean(Subscriptions.class), times(1))
                    .subscribe(eq("lazy-hidden-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // A SmartFactoryBean whose product is not eager exists at scan time while its product does not, and
    // getObjectType() answers with the interface for the same reason a factory method's return type does. The
    // product's own creation is what reveals the handler.
    @Test
    void a_subscription_only_a_factory_bean_product_declares_registers_when_the_product_is_created() {
        runner.withUserConfiguration(LazyFactoryBeanConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            Subscriptions<?> subscriptions = context.getBean(Subscriptions.class);
            assertThat(INSTANTIATIONS).describedAs("the scan does not force the product") .hasValue(0);
            verify(subscriptions, never()).subscribe(eq("factory-product-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));

            context.getBean("hiddenProductFactory");

            verify(subscriptions).subscribe(eq("factory-product-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // A prediction that is a JDK proxy class listing two interfaces that declare one signature under different
    // handler annotations is refused by SubscriptionAnnotations with an IllegalArgumentException. A refusal read
    // from a prediction counts as an annotation, so the factory's product is built and its own class decides, the
    // same as for the IllegalStateException refusals. The product here is an ordinary class with one handler.
    @Test
    void a_predicted_jdk_proxy_class_with_conflicting_handler_annotations_leaves_the_decision_to_the_built_product() {
        runner.withUserConfiguration(ProxyPredictingFactoryBeanConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            verify(context.getBean(Subscriptions.class)).subscribe(eq("factory-product-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // Registering a handler the prediction did see builds the bean, and building it records its class, so the scan
    // runs a second time over what it can now read. Without that second pass the handler the interface declares
    // would register and the one only the class declares would not, which is the worse half of the same defect. An
    // application would see one of its two subscriptions running and have no reason to suspect the other.
    @Test
    void a_handler_the_predicted_interface_hides_registers_alongside_one_it_declares() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, PartiallyVisibleConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            Subscriptions<?> subscriptions = context.getBean(Subscriptions.class);
            verify(subscriptions).subscribe(eq("declared-on-the-interface"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            verify(subscriptions).subscribe(eq("declared-on-the-class"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // Reserving a handler is one atomic add rather than a check followed by an add. A second instance that finds
    // the handler free would go on to claim the id, which the first instance already holds, and fail its own
    // bean's creation as a duplicate of itself. Sequential requests hand back both instances and register once, so
    // asking again must not turn into a failure.
    @Test
    void asking_for_a_second_prototype_instance_does_not_fail_as_a_duplicate() {
        runner.withUserConfiguration(PrototypeConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            context.getBean("hiddenPrototypeSubscriber");

            assertThatCode(() -> context.getBean("hiddenPrototypeSubscriber")).doesNotThrowAnyException();
        });
    }

    // A prototype passes through the same creation callback once per instance, and a subscription id is the durable
    // checkpoint key, so the second instance must not register it again. The one instance that did register stays
    // the handler's target too, because resolving a prototype by name per delivery would build a fresh bean for
    // every event, which is neither what the startup scan does for a prototype it can see nor anything a handler
    // could rely on.
    @Test
    void a_prototypes_hidden_subscription_registers_once_and_keeps_the_instance_that_registered_it() {
        runner.withUserConfiguration(PrototypeConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            context.getBean("hiddenPrototypeSubscriber");
            context.getBean("hiddenPrototypeSubscriber");

            verify(context.getBean(Subscriptions.class), times(1))
                    .subscribe(eq("prototype-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());
            assertThat(INSTANTIATIONS).hasValue(2);

            handler.getValue().invoke(null, new TestEvent());

            assertThat(INSTANTIATIONS).describedAs("a delivery builds no further instance").hasValue(2);
        });
    }

    // The bean a late handler is invoked on is resolved by name, per delivery, rather than held on to while the bean
    // is still being created. A BeanPostProcessor registered after the Occurrent one wraps the instance the creation
    // callback hands over, so holding on to that instance would invoke the handler on an inner layer and lose the
    // outer layer's advice, which is exactly the loss that moved registration to afterSingletonsInstantiated.
    @Test
    void a_late_handler_is_invoked_through_the_bean_the_context_publishes() {
        runner.withUserConfiguration(LateWrappingProxyConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            context.getBean("wrappedSubscriber");
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("late-wrapped-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());

            LateWrappingProxyConfiguration.ADVICE_CALLS.clear();
            handler.getValue().invoke(null, new TestEvent());

            assertThat(LateWrappingProxyConfiguration.ADVICE_CALLS).containsExactly("on");
        });
    }

    // A handler registered from the creation callback can be delivered to before that callback returns, because
    // startupMode = WAIT_UNTIL_STARTED replays history inside subscribe. The singleton is not published yet at that
    // point, so a handler target that always asks the context by name would throw BeanCurrentlyInCreationException
    // and the bean could never finish being built.
    @Test
    void a_late_handler_replaying_history_inside_its_own_registration_is_delivered_to() {
        runner.withUserConfiguration(ReplayDuringRegistrationConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            context.getBean("replayingSubscriber");

            assertThat(ReplayingSubscriber.DELIVERED).containsExactly("replayed");
        });
    }

    // The startup ordering used to make this impossible, since every subscription id was collected before the first
    // projection checked one out. A subscription registering after startup arrives after all of them, so it has to
    // refuse an id one of them already holds rather than write to the same durable checkpoint key.
    @Test
    void a_late_subscription_reusing_a_projections_id_is_refused() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, LateIdClashConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            assertThatThrownBy(() -> context.getBean("clashingSubscriber"))
                    .rootCause()
                    .isInstanceOf(DuplicateSubscriptionIdException.class)
                    .hasMessageContaining("clashing-id");
        });
    }

    // The startup path binds a handler to the instance it resolved, so a prototype whose declared type already
    // exposes the annotation keeps the single instance it registered with. Asking the context by name per delivery
    // would build a fresh prototype for every event instead.
    @Test
    void a_prototype_registered_at_startup_keeps_the_instance_it_registered_with() {
        runner.withUserConfiguration(VisiblePrototypeConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("visible-prototype-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());
            int afterStartup = INSTANTIATIONS.get();

            handler.getValue().invoke(null, new TestEvent());

            assertThat(INSTANTIATIONS).describedAs("a delivery builds no further instance").hasValue(afterStartup);
        });
    }

    // Registering a handler builds its bean, and building it, or invoking the descriptor factory it declares, can
    // build another bean whose class the scan has never read. Each pass therefore reveals the next, so the scan
    // has to repeat until a pass registers nothing rather than run a fixed number of times. This chain needs three
    // passes. The first registers chainHead, whose construction reveals chainSecond, and the second registers
    // chainSecond's projection, whose factory reveals chainThird.
    @Test
    void a_handler_revealed_by_a_bean_that_a_later_pass_built_registers_too() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, ChainedDiscoveryConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            Subscriptions<?> subscriptions = context.getBean(Subscriptions.class);
            verify(subscriptions).subscribe(eq("chain-visible"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            verify(subscriptions).subscribe(eq("chain-third"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // A registration that throws fails the bean's creation, and Spring caches nothing for a creation that failed,
    // so the next request builds the bean again. The handler has to be registered on that second attempt, which it
    // is not if the first attempt recorded it as registered before doing the work.
    @Test
    void a_late_handler_whose_first_registration_threw_registers_on_the_retry() {
        runner.withUserConfiguration(FailingFirstRegistrationConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThatThrownBy(() -> context.getBean("retriedSubscriber")).isNotNull();

            context.getBean("retriedSubscriber");

            verify(context.getBean(Subscriptions.class), times(2))
                    .subscribe(eq("retried-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // The register step reads the bean's class again, and by then the bean exists, so that class can declare a
    // handler the collecting pass never saw. Registering such a handler straight away would take its id without
    // ever checking it, which is how a second method could quietly share a durable checkpoint key with the first.
    @Test
    void a_second_handler_on_the_concrete_class_reusing_the_interfaces_id_is_refused() {
        runner.withUserConfiguration(SameIdAcrossMethodsConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(DuplicateSubscriptionIdException.class)
                    .hasMessageContaining("shared-across-methods");
        });
    }

    // The id that gets claimed is the one the registrar read from the method it registered, not one resolved
    // earlier against a predicted type. An overriding method may declare a different id than the method it
    // overrides, and claiming the wrong one lets something else take the real id.
    @Test
    void an_overriding_methods_own_id_is_the_one_that_gets_claimed() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, OverriddenIdConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(DuplicateSubscriptionIdException.class)
                    .hasMessageContaining("class-declared-id");
        });
    }

    // A descriptor registrar claims its id before the rest of its work, so a failure part way through would leave
    // the id held by a registration that never happened and the bean's next creation attempt would be refused as a
    // duplicate of itself.
    @Test
    void a_late_projection_whose_first_registration_threw_registers_on_the_retry() {
        FAILING_PROJECTION_FACTORY_CALLS.set(0);
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, FailingFirstProjectionConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThatThrownBy(() -> context.getBean("failingProjectionHolder")).isNotNull();

            context.getBean("failingProjectionHolder");

            assertThat(FAILING_PROJECTION_FACTORY_CALLS).hasValue(2);
        });
    }

    // Waiting for a replay inside the creation callback would hold creation open until the replay finished. A late
    // registration therefore never waits, whatever startupMode says, so creation finishes alongside the replay
    // rather than behind it. The replay runs on its own thread and can deliver before creation finishes, so what
    // this asserts is the flag the subscription was created with, not when anything was delivered.
    @Test
    void a_late_registration_does_not_wait_for_its_replay() {
        runner.withUserConfiguration(ReplayingStartupModeConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            context.getBean("waitingSubscriber");

            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("late-waiting-handler"), any(AgnosticSubscriptionFilter.class), any(), eq(false), any(Function2.class));
        });
    }

    // A CGLIB proxy added by a later BeanPostProcessor cannot override a final handler, so selecting the
    // method succeeds while invoking it reaches the inherited method directly and every layer's advice is skipped.
    // Registration cannot see that proxy, because it does not exist yet, so the guard runs again on the object the
    // handler is actually invoked on.
    @Test
    void a_final_late_handler_wrapped_in_a_cglib_proxy_afterwards_is_refused_on_delivery() {
        runner.withUserConfiguration(LateFinalHandlerConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            context.getBean("finalHandlerSubscriber");
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("late-final-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());

            assertThatThrownBy(() -> handler.getValue().invoke(null, new TestEvent()))
                    .isInstanceOf(SubscriptionHandlerNotInvocableException.class)
                    .hasMessageContaining("is final");
        });
    }

    // A handler that overrides a generic interface method has the concrete parameter type, on(TestEvent) for on(E),
    // so no interface of a JDK proxy declares the signature the scan read. The delivery goes through the interface
    // method the handler implements instead of failing the selection on the proxy's class.
    @Test
    void a_late_generic_interface_handler_wrapped_in_a_jdk_proxy_afterwards_is_delivered_through_the_proxy() {
        LATE_GENERIC_HANDLER_CALLS.set(0);
        LATE_GENERIC_ADVICE_CALLS.set(0);
        runner.withUserConfiguration(LateGenericInterfaceHandlerConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            context.getBean("genericHandlerSubscriber");
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("late-generic-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());

            assertThatCode(() -> handler.getValue().invoke(null, new TestEvent())).describedAs("delivery through the proxy").doesNotThrowAnyException();

            assertThat(LATE_GENERIC_HANDLER_CALLS).describedAs("the handler ran").hasValue(1);
            assertThat(LATE_GENERIC_ADVICE_CALLS).describedAs("the advice of the proxy ran").hasValue(1);
        });
    }

    // A bean can declare several handlers, and the second one failing must not leave the first subscribed. The
    // bean's creation fails either way, so a handler registered before the failure would be delivering to an
    // instance nobody can reach, and the context stays up because a lazily built bean failing does not close it.
    @Test
    void a_bean_whose_second_handler_cannot_register_leaves_the_first_one_unsubscribed() {
        runner.withUserConfiguration(SecondHandlerFailsConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            assertThatThrownBy(() -> context.getBean("twoHandlerSubscriber")).isNotNull();

            verify(context.getBean(Subscriptions.class), never())
                    .subscribe(eq("first-of-two"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
        });
    }

    // A BeanPostProcessor after Occurrent's can publish an object of another class than the one the handler was
    // registered against. A late handler is invoked on the published bean, so the check that it runs the handler's
    // own implementation happens again there, on the first delivery.
    @Test
    void a_late_handler_whose_bean_is_replaced_by_another_implementation_is_refused_on_delivery() {
        runner.withUserConfiguration(LateReplacedHandlerConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Function2<EventMetadata, TestEvent, ?>> handler = ArgumentCaptor.forClass(Function2.class);
            context.getBean("replacedHandlerSubscriber");
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("late-replaced-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), handler.capture());

            assertThatThrownBy(() -> handler.getValue().invoke(null, new TestEvent()))
                    .isInstanceOf(SubscriptionHandlerNotInvocableException.class)
                    .hasMessageContaining(ReplacementHandler.class.getName());
        });
    }

    // Claiming an id is one atomic add rather than a check under a lock, so two threads building two lazy beans
    // that declare the same id cannot both win. The lock this replaced was held across the registrar's own
    // collaborator lookups, which is what could deadlock against a thread building one of those collaborators.
    @Test
    @Timeout(60)
    void two_threads_claiming_the_same_id_at_once_leave_exactly_one_winner() throws Exception {
        runner.withUserConfiguration(SameIdOnTwoBeansConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            CyclicBarrier bothReady = new CyclicBarrier(2);
            ExecutorService threads = Executors.newFixedThreadPool(2);
            try {
                List<Future<Throwable>> attempts = new ArrayList<>();
                for (String beanName : List.of("firstClaimant", "secondClaimant")) {
                    attempts.add(threads.submit(() -> {
                        bothReady.await(30, TimeUnit.SECONDS);
                        try {
                            context.getBean(beanName);
                            return null;
                        } catch (Throwable e) {
                            return e;
                        }
                    }));
                }
                List<Throwable> outcomes = new ArrayList<>();
                for (Future<Throwable> attempt : attempts) {
                    outcomes.add(attempt.get(60, TimeUnit.SECONDS));
                }

                assertThat(outcomes).describedAs("exactly one claimant wins").filteredOn(java.util.Objects::isNull).hasSize(1);
                assertThat(outcomes).filteredOn(java.util.Objects::nonNull).allSatisfy(failure ->
                        assertThat(NestedExceptionUtils.getMostSpecificCause(failure)).isInstanceOf(DuplicateSubscriptionIdException.class));
                verify(context.getBean(Subscriptions.class), times(1))
                        .subscribe(eq("contended-id"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            } finally {
                threads.shutdownNow();
            }
        });
    }

    // A bean built while another late registration is in flight registers the same way one built on its own does.
    // Nothing is deferred to another thread and nothing waits on a lock, so the two are independent.
    @Test
    @Timeout(60)
    void two_late_beans_built_at_once_both_register() throws Exception {
        runner.withUserConfiguration(TwoLateBeansConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            CyclicBarrier bothReady = new CyclicBarrier(2);
            ExecutorService threads = Executors.newFixedThreadPool(2);
            try {
                List<Future<?>> builds = new ArrayList<>();
                for (String beanName : List.of("concurrentOne", "concurrentTwo")) {
                    builds.add(threads.submit(() -> {
                        bothReady.await(30, TimeUnit.SECONDS);
                        return context.getBean(beanName);
                    }));
                }
                for (Future<?> build : builds) {
                    build.get(60, TimeUnit.SECONDS);
                }

                Subscriptions<?> subscriptions = context.getBean(Subscriptions.class);
                verify(subscriptions).subscribe(eq("concurrent-one"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
                verify(subscriptions).subscribe(eq("concurrent-two"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            } finally {
                threads.shutdownNow();
            }
        });
    }

    // The catch-up drain polls until the queue is empty rather than iterating it and clearing, so a feed added
    // while the drain is running is still caught up. Iterating and then clearing drops such an entry, and a
    // dropped entry there is a projection that never replays its history. The added feed's catch-up is asked from
    // inside the first feed's replay, and the projection counts as live and the startup as done only once that
    // replay has run.
    @Test
    @Timeout(60)
    void a_feed_registered_while_the_catch_up_drain_runs_is_still_caught_up() {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicInteger lateReadsWhenReplayReturned = new AtomicInteger(-1);
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        doAnswer(invocation -> {
            lateReadsWhenReplayReturned.compareAndSet(-1, LATE_FEED_READS.get());
            return invocation.callRealMethod();
        }).when(status).recordNotStarted("drain-added-projection");
        runner.withUserConfiguration(DrainDuringCatchUpConfiguration.class)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .run(context -> {
                    assertThat(context).hasNotFailed();

                    assertThat(DRAIN_TRIGGERED).describedAs("the first feed's catch-up built the lazy projection").isTrue();
                    assertThat(lateReadsWhenReplayReturned).describedAs("reads of the late feed when the starter's replay of its projection returned").hasValueGreaterThan(0);
                    DomainEventFeed<?> lateFeed = context.getBean("lateFeed", DomainEventFeed.class);
                    assertThat(LATE_FEED_READS).describedAs("the feed added during the drain was caught up when the context started").hasValueGreaterThan(0);
                    assertThat(lateFeed.isReadyForLiveDelivery()).describedAs("the feed added during the drain is live when the context started").isTrue();
                    assertThat(status.of("drain-added-projection")).describedAs("status of the projection added during the drain when the context started").isEqualTo(new PushCatchupStatus.Live("drain-added-projection"));
                });
    }

    // A replay asked from inside another feed's replay that fails leaves its projection failed, never live, so the
    // startup does not report it as caught up.
    @Test
    @Timeout(60)
    void a_feed_registered_while_the_catch_up_drain_runs_whose_replay_fails_is_not_reported_live() throws Exception {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        LATE_REPLAY_FAILED.set(new CountDownLatch(1));
        PushCatchupStatusImpl status = new PushCatchupStatusImpl();
        runner.withUserConfiguration(FailingLateFeedDuringCatchUpConfiguration.class)
                .withBean(PushCatchupStatusImpl.class, () -> status)
                .run(context -> {
                    assertThat(DRAIN_TRIGGERED).describedAs("the first feed's catch-up built the lazy projection").isTrue();
                    assertThat(LATE_REPLAY_FAILED.get().await(20, TimeUnit.SECONDS)).describedAs("the late feed's replay ran and failed").isTrue();

                    assertThat(status.of("drain-added-projection")).describedAs("status of the projection whose replay failed").isNotInstanceOf(PushCatchupStatus.Live.class);
                });
    }

    // A catch-up started from inside a fold that is still running reads the store only before close() returns.
    @Test
    @Timeout(60)
    void a_late_catch_up_queued_inside_a_fold_does_not_read_after_the_context_closed() throws Exception {
        LIVE_FOLD_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        CountDownLatch foldBuiltTheLateProjection = new CountDownLatch(1);
        CountDownLatch foldMayReturn = new CountDownLatch(1);
        CountDownLatch lateReadAfterClose = new CountDownLatch(1);
        AtomicBoolean closed = new AtomicBoolean();
        LIVE_FOLD_LATCHES.set(new CountDownLatch[]{foldBuiltTheLateProjection, foldMayReturn});
        AtomicReference<String> readAfterCloseOn = new AtomicReference<>();
        LATE_READ_HOOK.set(() -> {
            if (closed.get()) {
                readAfterCloseOn.compareAndSet(null, Thread.currentThread().getName());
                lateReadAfterClose.countDown();
            }
        });
        runner.withUserConfiguration(LiveFoldBuildsLateProjectionConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            @SuppressWarnings("unchecked")
            DomainEventFeed<TestEvent> triggerFeed = context.getBean("triggerFeed", DomainEventFeed.class);
            ExecutorService folding = Executors.newSingleThreadExecutor();
            try {
                Future<?> fold = folding.submit(() -> triggerFeed.acceptAndWait(new TestEvent()));
                assertThat(foldBuiltTheLateProjection.await(20, TimeUnit.SECONDS)).describedAs("the live fold built the lazy projection").isTrue();

                context.close();
                closed.set(true);
                foldMayReturn.countDown();
                try {
                    fold.get(20, TimeUnit.SECONDS);
                } catch (ExecutionException ignored) {
                    // A fold refused because the context closed is fine here
                }

                boolean readAfterClose = lateReadAfterClose.await(5, TimeUnit.SECONDS);
                assertThat(readAfterClose).describedAs("the late feed's reader was read after close() returned, on %s", readAfterCloseOn.get()).isFalse();
            } finally {
                foldMayReturn.countDown();
                folding.shutdownNow();
                LATE_READ_HOOK.set(() -> {
                });
            }
        });
    }

    // Under manual mode a start(id) made from inside another feed's fold counts the projection as live only once its
    // replay has run. The replay runs on a background thread, so the test waits for it to return.
    @Test
    @Timeout(60)
    void a_manual_start_from_inside_a_fold_reports_the_projection_live_only_after_its_replay() throws Exception {
        LIVE_FOLD_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicInteger lateReadsWhenReplayReturned = new AtomicInteger(-1);
        CountDownLatch replayReturned = new CountDownLatch(1);
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        doAnswer(invocation -> {
            lateReadsWhenReplayReturned.compareAndSet(-1, LATE_FEED_READS.get());
            replayReturned.countDown();
            return invocation.callRealMethod();
        }).when(status).recordNotStarted("drain-added-projection");
        runner.withBean(PushCatchupStatusImpl.class, () -> status)
                .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                .withPropertyValues("occurrent.subscription.mode=manual")
                .withUserConfiguration(ManualStartFromLiveFoldConfiguration.class)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    context.getBean(ManualStartPushSources.class).start("drain-trigger-projection");
                    @SuppressWarnings("unchecked")
                    DomainEventFeed<TestEvent> triggerFeed = context.getBean("triggerFeed", DomainEventFeed.class);

                    triggerFeed.acceptAndWait(new TestEvent());

                    assertThat(LIVE_FOLD_TRIGGERED).describedAs("the live fold started the late projection").isTrue();
                    assertThat(replayReturned.await(20, TimeUnit.SECONDS)).describedAs("the starter's replay of the late projection returned within 20 seconds").isTrue();
                    assertThat(lateReadsWhenReplayReturned).describedAs("reads of the late feed when the starter's replay of its projection returned").hasValueGreaterThan(0);
                    await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> assertThat(status.of("drain-added-projection"))
                            .describedAs("status of the late projection once its replay ran").isEqualTo(new PushCatchupStatus.Live("drain-added-projection")));
                });
    }

    @Test
    @Timeout(60)
    void the_startup_returns_only_after_a_waiting_replay_asked_two_replays_deep_has_run() throws Exception {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        AtomicBoolean deepestBuilt = new AtomicBoolean();
        CountDownLatch inDeepestReplay = new CountDownLatch(1);
        CountDownLatch releaseDeepestReplay = new CountDownLatch(1);
        CountDownLatch startupReturned = new CountDownLatch(1);
        LATE_READ_HOOK.set(() -> {
            if (deepestBuilt.compareAndSet(false, true)) {
                starting.get().getBean("deepestProjectionHolder");
            }
        });
        DEEPEST_READ_HOOK.set(() -> {
            inDeepestReplay.countDown();
            try {
                releaseDeepestReplay.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        ExecutorService startingUp = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = startingUp.submit(() -> runner.withUserConfiguration(ThreeDeepCatchUpConfiguration.class)
                    .withInitializer(starting::set)
                    .run(context -> {
                        startupReturned.countDown();
                        assertThat(context).hasNotFailed();
                    }));
            assertThat(inDeepestReplay.await(20, TimeUnit.SECONDS)).describedAs("the deepest feed's replay started").isTrue();

            // Long enough for a startup that does not wait for the held replay to return
            boolean returnedWhileHeld = startupReturned.await(2, TimeUnit.SECONDS);
            releaseDeepestReplay.countDown();

            assertThat(returnedWhileHeld).describedAs("the startup returned while the deepest replay was held").isFalse();
            startup.get(20, TimeUnit.SECONDS);
            assertThat(startupReturned.getCount()).describedAs("startups not returned after the deepest replay was released").isZero();
        } finally {
            releaseDeepestReplay.countDown();
            startingUp.shutdownNow();
            LATE_READ_HOOK.set(() -> {
            });
            DEEPEST_READ_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void a_failing_waiting_replay_asked_two_replays_deep_fails_the_startup() {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        AtomicBoolean deepestBuilt = new AtomicBoolean();
        LATE_READ_HOOK.set(() -> {
            if (deepestBuilt.compareAndSet(false, true)) {
                starting.get().getBean("deepestProjectionHolder");
            }
        });
        DEEPEST_READ_HOOK.set(() -> {
            throw new IllegalStateException("deepest feed replay failed");
        });
        try {
            runner.withUserConfiguration(ThreeDeepCatchUpConfiguration.class)
                    .withInitializer(starting::set)
                    .run(context -> {
                        assertThat(deepestBuilt).describedAs("the late feed's replay built the deepest projection").isTrue();
                        assertThat(context).hasFailed();
                        assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure())).hasMessage("deepest feed replay failed");
                    });
        } finally {
            LATE_READ_HOOK.set(() -> {
            });
            DEEPEST_READ_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void a_projection_whose_feed_is_stopped_during_a_replay_asked_from_the_startup_replay_is_not_reported_live() throws Exception {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        CountDownLatch inLateReplay = new CountDownLatch(1);
        CountDownLatch releaseLateReplay = new CountDownLatch(1);
        AtomicReference<PushCatchupStatus.CatchupStatus> stateAtStartup = new AtomicReference<>();
        AtomicBoolean lateFeedLiveAtStartup = new AtomicBoolean(true);
        PushCatchupStatusImpl status = new PushCatchupStatusImpl();
        LATE_READ_HOOK.set(() -> {
            inLateReplay.countDown();
            try {
                releaseLateReplay.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        ExecutorService startingUp = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = startingUp.submit(() -> runner.withUserConfiguration(DrainDuringCatchUpConfiguration.class)
                    .withBean(PushCatchupStatusImpl.class, () -> status)
                    .withInitializer(starting::set)
                    .run(context -> {
                        stateAtStartup.set(status.of("drain-added-projection"));
                        lateFeedLiveAtStartup.set(context.getBean("lateFeed", DomainEventFeed.class).isReadyForLiveDelivery());
                    }));
            assertThat(inLateReplay.await(20, TimeUnit.SECONDS)).describedAs("the late feed's replay started").isTrue();

            starting.get().getBean("lateFeed", DomainEventFeed.class).stopCatchUp();
            releaseLateReplay.countDown();
            startup.get(20, TimeUnit.SECONDS);

            assertThat(stateAtStartup.get()).describedAs("status of the projection whose feed was stopped during its replay").isNotInstanceOf(PushCatchupStatus.Live.class);
            assertThat(lateFeedLiveAtStartup).describedAs("the stopped late feed takes live events").isFalse();
        } finally {
            releaseLateReplay.countDown();
            startingUp.shutdownNow();
            LATE_READ_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void the_startup_waits_for_a_replay_its_own_replay_asked_for_while_another_thread_registers_a_late_projection() throws Exception {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        CountDownLatch lateProjectionBuilt = new CountDownLatch(1);
        CountDownLatch releaseStartupReplay = new CountDownLatch(1);
        AtomicBoolean startupReplayReleased = new AtomicBoolean();
        CountDownLatch inHeldLateReplay = new CountDownLatch(1);
        CountDownLatch releaseLateReplay = new CountDownLatch(1);
        CountDownLatch deepestReplayed = new CountDownLatch(1);
        CountDownLatch startupReturned = new CountDownLatch(1);
        AtomicReference<Throwable> startupFailure = new AtomicReference<>();
        AFTER_DRAIN_BUILT_HOOK.set(() -> {
            lateProjectionBuilt.countDown();
            holdUntil(releaseStartupReplay);
        });
        // Held only once the startup replay is released, so a late replay another thread runs before that returns
        LATE_READ_HOOK.set(() -> {
            if (startupReplayReleased.get()) {
                inHeldLateReplay.countDown();
                holdUntil(releaseLateReplay);
            }
        });
        DEEPEST_READ_HOOK.set(deepestReplayed::countDown);
        ExecutorService startingUp = Executors.newSingleThreadExecutor();
        ExecutorService buildingElsewhere = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = startingUp.submit(() -> runner.withUserConfiguration(ThreeDeepCatchUpConfiguration.class)
                    .withInitializer(starting::set)
                    .run(context -> {
                        startupFailure.set(context.getStartupFailure());
                        startupReturned.countDown();
                    }));
            assertThat(lateProjectionBuilt.await(20, TimeUnit.SECONDS)).describedAs("the startup replay built the late projection").isTrue();
            buildingElsewhere.submit(() -> starting.get().getBean("deepestProjectionHolder")).get(20, TimeUnit.SECONDS);
            assertThat(deepestReplayed.await(20, TimeUnit.SECONDS)).describedAs("the other thread's late registration replayed the projection it built").isTrue();

            startupReplayReleased.set(true);
            releaseStartupReplay.countDown();
            // Long enough for a startup that does not wait for the late replay to return
            boolean returnedWhileLateReplayHeld = startupReturned.await(2, TimeUnit.SECONDS);
            boolean lateReplayHeld = inHeldLateReplay.getCount() == 0;
            releaseLateReplay.countDown();

            assertThat(returnedWhileLateReplayHeld).describedAs("the startup returned while the late replay was held").isFalse();
            assertThat(lateReplayHeld).describedAs("the late replay ran after the startup replay was released").isTrue();
            startup.get(20, TimeUnit.SECONDS);
            assertThat(startupFailure.get()).describedAs("startup failure once the late replay was released").isNull();
        } finally {
            releaseStartupReplay.countDown();
            releaseLateReplay.countDown();
            startingUp.shutdownNow();
            buildingElsewhere.shutdownNow();
            AFTER_DRAIN_BUILT_HOOK.set(() -> {
            });
            LATE_READ_HOOK.set(() -> {
            });
            DEEPEST_READ_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void a_failing_replay_the_startup_replay_asked_for_fails_the_startup_while_another_thread_registers_a_late_projection() throws Exception {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        CountDownLatch lateProjectionBuilt = new CountDownLatch(1);
        CountDownLatch releaseStartupReplay = new CountDownLatch(1);
        AtomicBoolean startupReplayReleased = new AtomicBoolean();
        CountDownLatch deepestReplayed = new CountDownLatch(1);
        AtomicReference<Throwable> startupFailure = new AtomicReference<>();
        AFTER_DRAIN_BUILT_HOOK.set(() -> {
            lateProjectionBuilt.countDown();
            holdUntil(releaseStartupReplay);
        });
        // Fails only once the startup replay is released, so a late replay another thread runs before that succeeds
        LATE_READ_HOOK.set(() -> {
            if (startupReplayReleased.get()) {
                throw new IllegalStateException("late feed replay failed");
            }
        });
        DEEPEST_READ_HOOK.set(deepestReplayed::countDown);
        ExecutorService startingUp = Executors.newSingleThreadExecutor();
        ExecutorService buildingElsewhere = Executors.newSingleThreadExecutor();
        try {
            Future<?> startup = startingUp.submit(() -> runner.withUserConfiguration(ThreeDeepCatchUpConfiguration.class)
                    .withInitializer(starting::set)
                    .run(context -> startupFailure.set(context.getStartupFailure())));
            assertThat(lateProjectionBuilt.await(20, TimeUnit.SECONDS)).describedAs("the startup replay built the late projection").isTrue();
            buildingElsewhere.submit(() -> starting.get().getBean("deepestProjectionHolder")).get(20, TimeUnit.SECONDS);
            assertThat(deepestReplayed.await(20, TimeUnit.SECONDS)).describedAs("the other thread's late registration replayed the projection it built").isTrue();

            startupReplayReleased.set(true);
            releaseStartupReplay.countDown();
            startup.get(20, TimeUnit.SECONDS);

            assertThat(startupFailure.get()).describedAs("startup failure once the late replay failed").isNotNull();
            assertThat(NestedExceptionUtils.getMostSpecificCause(startupFailure.get())).describedAs("cause of the startup failure").hasMessage("late feed replay failed");
        } finally {
            releaseStartupReplay.countDown();
            startingUp.shutdownNow();
            buildingElsewhere.shutdownNow();
            AFTER_DRAIN_BUILT_HOOK.set(() -> {
            });
            LATE_READ_HOOK.set(() -> {
            });
            DEEPEST_READ_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void the_startup_runs_its_second_eager_replay_itself_while_another_thread_registers_a_late_projection() throws Exception {
        TwoEagerFeedsStartup started = startTwoEagerFeedsWhileALateBeanIsBuiltElsewhere(false);

        assertThat(started.secondReplayThread()).describedAs("thread that replayed the second eager feed").isEqualTo(started.startupThread());
        assertThat(started.startupFailure()).describedAs("startup failure").isNull();
        assertThat(started.lateBeanFailure()).describedAs("what building the late bean threw").isNull();
        assertThat(started.lateReplayedWhileHeld()).describedAs("the late bean's own replay ran while the startup replay was held").isTrue();
    }

    @Test
    @Timeout(60)
    void a_failing_second_eager_replay_fails_the_startup_and_not_a_late_bean_another_thread_builds() throws Exception {
        TwoEagerFeedsStartup started = startTwoEagerFeedsWhileALateBeanIsBuiltElsewhere(true);

        assertThat(started.startupFailure()).describedAs("startup failure once the second eager replay failed").isNotNull();
        assertThat(NestedExceptionUtils.getMostSpecificCause(started.startupFailure())).describedAs("cause of the startup failure").hasMessage("second eager feed replay failed");
        assertThat(started.lateBeanFailure()).describedAs("what building the late bean threw").isNull();
    }

    @Test
    @Timeout(60)
    void a_lazy_projection_a_descriptor_builds_has_replayed_by_the_time_getBean_returns_it() {
        AtomicInteger foldsWhenInnerReturned = new AtomicInteger(-1);
        resetNestedLazyProjections();
        NESTED_OUTER_DESCRIPTOR_HOOK.set(context -> {
            context.getBean("nestedInnerHolder");
            foldsWhenInnerReturned.set(NESTED_INNER_FOLDS.get());
        });
        try {
            runner.withUserConfiguration(NestedLazyProjectionsConfiguration.class).run(context -> {
                assertThat(context).hasNotFailed();

                context.getBean("nestedOuterHolder");

                assertThat(foldsWhenInnerReturned.get()).describedAs("events the inner projection had folded when getBean of it returned inside the outer descriptor").isEqualTo(1);
            });
        } finally {
            resetNestedLazyProjections();
        }
    }

    @Test
    @Timeout(60)
    void a_failing_replay_of_a_lazy_projection_a_descriptor_builds_fails_that_getBean_and_not_the_one_of_the_descriptor() {
        AtomicReference<Throwable> innerFailure = new AtomicReference<>();
        resetNestedLazyProjections();
        NESTED_INNER_REPLAY_FAILS.set(true);
        NESTED_OUTER_DESCRIPTOR_HOOK.set(context -> {
            try {
                context.getBean("nestedInnerHolder");
            } catch (RuntimeException e) {
                innerFailure.set(e);
            }
        });
        try {
            runner.withUserConfiguration(NestedLazyProjectionsConfiguration.class).run(context -> {
                assertThat(context).hasNotFailed();

                Throwable outerFailure = null;
                try {
                    context.getBean("nestedOuterHolder");
                } catch (RuntimeException e) {
                    outerFailure = e;
                }

                assertThat(innerFailure.get()).describedAs("what getBean of the inner holder threw inside the outer descriptor").isNotNull();
                assertThat(NestedExceptionUtils.getMostSpecificCause(innerFailure.get())).describedAs("cause of the inner failure").hasMessage("nested inner replay failed");
                assertThat(outerFailure).describedAs("what getBean of the outer holder threw").isNull();
            });
        } finally {
            resetNestedLazyProjections();
        }
    }

    @Test
    @Timeout(60)
    void a_lazy_projection_a_descriptor_built_goes_live_when_that_descriptor_then_throws() {
        resetNestedLazyProjections();
        NESTED_OUTER_DESCRIPTOR_HOOK.set(context -> {
            context.getBean("nestedInnerHolder");
            throw new IllegalStateException("outer descriptor failed");
        });
        try {
            runner.withUserConfiguration(NestedLazyProjectionsConfiguration.class).run(context -> {
                assertThat(context).hasNotFailed();

                Throwable outerFailure = null;
                try {
                    context.getBean("nestedOuterHolder");
                } catch (RuntimeException e) {
                    outerFailure = e;
                }

                assertThat(outerFailure).describedAs("what getBean of the outer holder threw").isNotNull();
                assertThat(NestedExceptionUtils.getMostSpecificCause(outerFailure)).describedAs("cause of the outer failure").hasMessage("outer descriptor failed");
                DomainEventFeed<?> innerFeed = context.getBean("nestedInnerFeed", DomainEventFeed.class);
                assertThat(innerFeed.isReadyForLiveDelivery()).describedAs("inner projection's feed went live").isTrue();
                assertThat(NESTED_INNER_FOLDS.get()).describedAs("events the inner projection folded").isEqualTo(1);
            });
        } finally {
            resetNestedLazyProjections();
        }
    }

    @Test
    @Timeout(60)
    void a_projection_a_throwing_scan_registered_before_it_threw_replays_and_goes_live() throws Exception {
        CountDownLatch folded = new CountDownLatch(1);
        LEFTOVER_REGISTERED_FEED.set(null);
        LEFTOVER_FOLDED.set(folded);
        try {
            runner.withUserConfiguration(LeftoverCatchUpConfiguration.class).run(context -> {
                assertThat(context).hasNotFailed();

                Throwable failure = null;
                try {
                    context.getBean("leftoverHolder");
                } catch (RuntimeException e) {
                    failure = e;
                }

                assertThat(failure).describedAs("what getBean of the holder threw").isNotNull();
                assertThat(NestedExceptionUtils.getMostSpecificCause(failure)).describedAs("cause of the failure").hasMessage("second descriptor failed");
                String registeredFeed = LEFTOVER_REGISTERED_FEED.get();
                assertThat(registeredFeed).describedAs("feed of the projection whose descriptor returned").isNotNull();
                assertThat(folded.await(10, TimeUnit.SECONDS)).describedAs("registered projection folded its stored event").isTrue();
                // No latch observes the feed going live, which happens after the replay applied its last event
                assertThat(awaitsLive(context.getBean(registeredFeed, DomainEventFeed.class))).describedAs("registered projection's feed went live").isTrue();
            });
        } finally {
            LEFTOVER_REGISTERED_FEED.set(null);
            LEFTOVER_FOLDED.set(new CountDownLatch(0));
        }
    }

    private static boolean awaitsLive(DomainEventFeed<?> feed) {
        try {
            await().atMost(10, TimeUnit.SECONDS).until(feed::isReadyForLiveDelivery);
            return true;
        } catch (ConditionTimeoutException e) {
            return false;
        }
    }

    private static void resetNestedLazyProjections() {
        NESTED_INNER_FOLDS.set(0);
        NESTED_INNER_REPLAY_FAILS.set(false);
        NESTED_OUTER_DESCRIPTOR_HOOK.set(context -> {
        });
    }

    private record TwoEagerFeedsStartup(String startupThread, String secondReplayThread, Throwable startupFailure,
                                        Throwable lateBeanFailure, boolean lateReplayedWhileHeld) {
    }

    // Holds whichever eager replay startup runs first, builds the lazy bean on another thread until its getBean returns
    // or throws, then releases the held replay and waits for startup
    private TwoEagerFeedsStartup startTwoEagerFeedsWhileALateBeanIsBuiltElsewhere(boolean failSecondReplay) throws Exception {
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        AtomicReference<String> startupThread = new AtomicReference<>();
        AtomicReference<String> heldFeed = new AtomicReference<>();
        AtomicReference<String> secondReplayThread = new AtomicReference<>();
        CountDownLatch inFirstReplay = new CountDownLatch(1);
        CountDownLatch releaseFirstReplay = new CountDownLatch(1);
        CountDownLatch lateReplayed = new CountDownLatch(1);
        AtomicReference<Throwable> startupFailure = new AtomicReference<>();
        TWO_EAGER_FEEDS_READ_HOOK.set(feed -> {
            if (feed.equals("lazyOwnFeed")) {
                lateReplayed.countDown();
            } else if (heldFeed.compareAndSet(null, feed)) {
                inFirstReplay.countDown();
                holdUntil(releaseFirstReplay);
            } else if (!feed.equals(heldFeed.get())) {
                secondReplayThread.compareAndSet(null, Thread.currentThread().getName());
                if (failSecondReplay) {
                    throw new IllegalStateException("second eager feed replay failed");
                }
            }
        });
        ExecutorService startingUp = Executors.newSingleThreadExecutor(task -> new Thread(task, "starting-up"));
        ExecutorService buildingElsewhere = Executors.newSingleThreadExecutor(task -> new Thread(task, "building-late-bean"));
        try {
            Future<?> startup = startingUp.submit(() -> {
                startupThread.set(Thread.currentThread().getName());
                runner.withUserConfiguration(TwoEagerFeedsConfiguration.class)
                        .withInitializer(starting::set)
                        .run(context -> startupFailure.set(context.getStartupFailure()));
            });
            assertThat(inFirstReplay.await(20, TimeUnit.SECONDS)).describedAs("startup entered its first eager replay").isTrue();
            Throwable lateBeanFailure = null;
            try {
                buildingElsewhere.submit(() -> starting.get().getBean("lazyOwnProjectionHolder")).get(20, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                lateBeanFailure = e.getCause();
            }
            boolean lateReplayedWhileHeld = lateReplayed.getCount() == 0;

            releaseFirstReplay.countDown();
            startup.get(20, TimeUnit.SECONDS);
            return new TwoEagerFeedsStartup(startupThread.get(), secondReplayThread.get(), startupFailure.get(), lateBeanFailure, lateReplayedWhileHeld);
        } finally {
            releaseFirstReplay.countDown();
            startingUp.shutdownNow();
            buildingElsewhere.shutdownNow();
            TWO_EAGER_FEEDS_READ_HOOK.set(feed -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void a_projection_whose_feed_is_stopped_right_after_the_startup_replay_built_it_is_not_replayed() {
        DRAIN_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        AtomicReference<ConfigurableApplicationContext> starting = new AtomicReference<>();
        PushCatchupStatusImpl status = new PushCatchupStatusImpl();
        AFTER_DRAIN_BUILT_HOOK.set(() -> starting.get().getBean("lateFeed", DomainEventFeed.class).stopCatchUp());
        try {
            runner.withUserConfiguration(DrainDuringCatchUpConfiguration.class)
                    .withBean(PushCatchupStatusImpl.class, () -> status)
                    .withInitializer(starting::set)
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        assertThat(DRAIN_TRIGGERED).describedAs("the startup replay built the late projection").isTrue();

                        assertThat(LATE_FEED_READS).describedAs("reads of the late feed stopped before its replay started").hasValue(0);
                        assertThat(status.of("drain-added-projection")).describedAs("status of the projection whose feed was stopped before its replay").isNotInstanceOf(PushCatchupStatus.Live.class);
                        assertThat(context.getBean("lateFeed", DomainEventFeed.class).isReadyForLiveDelivery()).describedAs("the stopped late feed takes live events").isFalse();
                    });
        } finally {
            AFTER_DRAIN_BUILT_HOOK.set(() -> {
            });
        }
    }

    @Test
    @Timeout(60)
    void a_stop_made_right_after_a_manual_start_from_inside_a_fold_refuses_that_starts_replay() throws Exception {
        LIVE_FOLD_TRIGGERED.set(false);
        LATE_FEED_READS.set(0);
        CountDownLatch stoppedAfterStart = new CountDownLatch(1);
        CountDownLatch replayThreadPastTheHold = new CountDownLatch(1);
        CountDownLatch lateRead = new CountDownLatch(1);
        STOPPED_AFTER_MANUAL_START.set(stoppedAfterStart);
        LATE_READ_HOOK.set(lateRead::countDown);
        PushCatchupStatusImpl status = Mockito.spy(new PushCatchupStatusImpl());
        doAnswer(invocation -> {
            // Holds the replay thread before it reaches the feed until the fold has stopped the feed
            stoppedAfterStart.await(20, TimeUnit.SECONDS);
            try {
                return invocation.callRealMethod();
            } finally {
                replayThreadPastTheHold.countDown();
            }
        }).when(status).recordCatchingUp("drain-added-projection");
        try {
            runner.withBean(PushCatchupStatusImpl.class, () -> status)
                    .withBean(ManualStartPushSources.class, ManualStartPushSources::new)
                    .withPropertyValues("occurrent.subscription.mode=manual")
                    .withUserConfiguration(ManualStartThenStopFromLiveFoldConfiguration.class)
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        context.getBean(ManualStartPushSources.class).start("drain-trigger-projection");
                        @SuppressWarnings("unchecked")
                        DomainEventFeed<TestEvent> triggerFeed = context.getBean("triggerFeed", DomainEventFeed.class);

                        triggerFeed.acceptAndWait(new TestEvent());

                        assertThat(LIVE_FOLD_TRIGGERED).describedAs("the live fold started and stopped the late projection").isTrue();
                        assertThat(replayThreadPastTheHold.await(20, TimeUnit.SECONDS)).describedAs("the replay thread got past the hold").isTrue();
                        // Long enough for a replay thread that ignored the stop to read the late feed
                        assertThat(lateRead.await(2, TimeUnit.SECONDS)).describedAs("the late feed was replayed after a stop made once start returned").isFalse();
                        assertThat(context.getBean("lateFeed", DomainEventFeed.class).isReadyForLiveDelivery()).describedAs("the stopped late feed takes live events").isFalse();
                        assertThat(status.of("drain-added-projection")).describedAs("status of the projection stopped after its start").isNotInstanceOf(PushCatchupStatus.Live.class);
                    });
        } finally {
            stoppedAfterStart.countDown();
            LATE_READ_HOOK.set(() -> {
            });
        }
    }

    // A registration refused because its id belongs to something else must not hand that id away on its way out.
    // It reserved a handler and acquired no id, so releasing the id would free the owner's claim and let the next
    // bean register alongside it on the same durable checkpoint key.
    @Test
    void a_refused_late_subscription_does_not_release_the_id_it_was_refused() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, TwoClashingLateBeansConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            assertThatThrownBy(() -> context.getBean("firstClashingSubscriber"))
                    .rootCause().isInstanceOf(DuplicateSubscriptionIdException.class);

            // The projection still owns the id, so the second bean is refused for the same reason rather than
            // finding it free.
            assertThatThrownBy(() -> context.getBean("secondClashingSubscriber"))
                    .rootCause().isInstanceOf(DuplicateSubscriptionIdException.class);
        });
    }

    // A refused late descriptor must not release the id either, and which claim is whose cannot be read off the
    // exception type. A descriptor registrar claims the id itself and then calls the subscription model, which
    // raises the same exception for a programmatic subscription already using that id, so the coordinator reads
    // who holds the id before the attempt runs rather than inferring it afterwards.
    @Test
    void a_refused_late_projection_does_not_release_the_id_it_was_refused() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, TwoClashingLateProjectionsConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();

            assertThatThrownBy(() -> context.getBean("firstClashingProjection"))
                    .rootCause().isInstanceOf(DuplicateSubscriptionIdException.class);

            // The subscription still owns the id, so the second is refused for the same reason rather than
            // finding it free.
            assertThatThrownBy(() -> context.getBean("secondClashingProjection"))
                    .rootCause().isInstanceOf(DuplicateSubscriptionIdException.class);
        });
    }

    // Registration is keyed by the method, so a method declaring two descriptor annotations would have the second
    // one skipped in silence once the first marked the key. It was always a mistake, and it used to be caught by
    // the second registrar rejecting the return type, so it is refused here rather than dropped.
    @Test
    void a_method_with_two_descriptor_annotations_is_refused_rather_than_half_registered() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, MixedDescriptorConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("more than one of @Projection, @Snapshot and @Saga");
        });
    }

    // The two families share the key a handler registers under, so without this the subscription registers first
    // and the projection is dropped in silence. It used to be the second registrar refusing the return type.
    @Test
    void a_method_with_both_a_subscription_and_a_descriptor_annotation_is_refused_rather_than_half_registered() {
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, MixedFamilyConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("@Subscription and @Projection");
        });
    }

    interface Marker {
    }

    static class HiddenSubscriber implements Marker {
        HiddenSubscriber() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Subscription(id = "lazy-hidden-handler")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LazyInterfaceReturningConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        // Declared to return Marker, so applicationContext.getType predicts Marker however the body is written.
        @Bean
        @Lazy
        Marker hiddenSubscriber() {
            return new HiddenSubscriber();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LazyFactoryBeanConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        HiddenProductFactory hiddenProductFactory() {
            return new HiddenProductFactory();
        }
    }

    // isEagerInit() is false by SmartFactoryBean's default, so the container does not build the product during
    // startup and neither may the scan.
    static class HiddenProductFactory implements SmartFactoryBean<Marker> {
        @Override
        public Marker getObject() {
            return new FactoryProductSubscriber();
        }

        @Override
        public Class<?> getObjectType() {
            return Marker.class;
        }
    }

    static class FactoryProductSubscriber implements Marker {
        FactoryProductSubscriber() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Subscription(id = "factory-product-handler")
        void on(TestEvent event) {
        }
    }

    interface ConflictingAsynchronousOn {
        @Subscription(id = "conflicting-a")
        void on(TestEvent event);
    }

    interface ConflictingSynchronousOn {
        @SynchronousSubscription(id = "conflicting-b")
        void on(TestEvent event);
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ProxyPredictingFactoryBeanConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        ProxyPredictingProductFactory proxyPredictingProductFactory() {
            return new ProxyPredictingProductFactory();
        }
    }

    // Predicts a JDK proxy class over the two conflicting interfaces and builds an ordinary object instead, which is
    // all getObjectType() is allowed to be, a prediction.
    static class ProxyPredictingProductFactory implements SmartFactoryBean<Marker> {
        private static final Class<?> PREDICTED = Proxy.newProxyInstance(
                ProxyPredictingProductFactory.class.getClassLoader(),
                new Class<?>[]{ConflictingAsynchronousOn.class, ConflictingSynchronousOn.class},
                (proxy, method, args) -> null).getClass();

        @Override
        public Marker getObject() {
            return new FactoryProductSubscriber();
        }

        @Override
        public Class<?> getObjectType() {
            return PREDICTED;
        }
    }

    interface DeclaringMarker {
        @Subscription(id = "declared-on-the-interface")
        void onTheInterface(TestEvent event);
    }

    static class PartiallyVisibleSubscriber implements DeclaringMarker {
        @Override
        public void onTheInterface(TestEvent event) {
        }

        @Subscription(id = "declared-on-the-class")
        void onTheClass(TestEvent event) {
        }

        @Projection(id = "declared-on-the-class-projection", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> hiddenProjection() {
            PROJECTION_FACTORY_INVOCATIONS.incrementAndGet();
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    // The collaborators a source = PUSH projection needs, shared by the two configurations below. Each of them runs
    // in a context of its own, so each gets its own DomainEventFeed, which matters because a feed feeds exactly one
    // projection.
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ProjectionCollaboratorsConfiguration {
        // Returns a CloudEvent rather than null, unlike the stub the subscription-only fixtures use, because the
        // @Projection registration path converts events rather than only deriving a type filter from them.
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return CloudEventBuilder.v1().withId("id").withSource(URI.create("urn:test")).withType("TestEvent").build();
                }

                @Override
                public TestEvent toDomainEvent(CloudEvent cloudEvent) {
                    return new TestEvent();
                }

                @Override
                public String getCloudEventType(Class<? extends TestEvent> type) {
                    return type.getSimpleName();
                }
            };
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        // An empty domain-feed reader is all a source = PUSH projection needs to register without Docker.
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(CloudEventConverter<TestEvent> converter) {
            PositionOrderedReader emptyReader = new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    return Stream.empty();
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(emptyReader, converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

    }

    @Configuration(proxyBeanMethods = false)
    static class PartiallyVisibleConfiguration {
        @Bean
        @Lazy
        DeclaringMarker partiallyVisibleSubscriber() {
            return new PartiallyVisibleSubscriber();
        }
    }

    interface OverridingMarker {
        @Projection(id = "overridden-projection", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> interfaceProjection();
    }

    static class OverridingSubscriber implements OverridingMarker {
        // Overrides a @Projection the interface declares, so the startup scan sees the interface's Method for it and
        // the rescan sees the overriding one. Registering it twice would refuse the id as a duplicate.
        @Override
        public org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> interfaceProjection() {
            INTERFACE_PROJECTION_FACTORY_INVOCATIONS.incrementAndGet();
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class OverriddenProjectionConfiguration {
        @Bean
        @Lazy
        OverridingMarker overridingSubscriber() {
            return new OverridingSubscriber();
        }
    }

    static class PrototypeSubscriber implements Marker {
        PrototypeSubscriber() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Subscription(id = "prototype-handler")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class PrototypeConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        // Declared to return Marker for the same reason the @Lazy fixtures are, so the handler is one only the
        // concrete class declares and the startup scan cannot see it.
        @Bean
        @Scope("prototype")
        Marker hiddenPrototypeSubscriber() {
            return new PrototypeSubscriber();
        }
    }

    public static class WrappedSubscriber implements Marker {
        @Subscription(id = "late-wrapped-handler")
        public void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LateWrappingProxyConfiguration {
        static final List<String> ADVICE_CALLS = new ArrayList<>();

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker wrappedSubscriber() {
            return new WrappedSubscriber();
        }

        // Declared in a user configuration, so it is registered after the post processor the runner contributes and
        // therefore wraps the bean after the post processor's own creation callback has already seen it.
        @Bean
        static BeanPostProcessor lateWrappingPostProcessor() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if (!(bean instanceof WrappedSubscriber)) {
                        return bean;
                    }
                    ProxyFactory proxyFactory = new ProxyFactory();
                    proxyFactory.setTarget(bean);
                    proxyFactory.setProxyTargetClass(true);
                    proxyFactory.addAdvice((MethodInterceptor) invocation -> {
                        ADVICE_CALLS.add(invocation.getMethod().getName());
                        return invocation.proceed();
                    });
                    return proxyFactory.getProxy();
                }
            };
        }
    }

    // The second scan pass, and the case only it reaches. A @Projection is collected as a (bean, method, annotation)
    // triple during the pass that reads the bean's type and registered afterwards, so unlike a subscription, whose
    // registration re-reads the type after the bean exists, it never revisits the type. Registering the handler the
    // interface does declare is what builds the bean, and only a second pass reads the class that build revealed.
    // Without it an application would see one of its two annotations working and have no reason to suspect the other.
    @Test
    void a_projection_only_the_concrete_class_declares_registers_alongside_a_subscription_the_interface_declares() {
        PROJECTION_FACTORY_INVOCATIONS.set(0);
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, PartiallyVisibleConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            verify(context.getBean(Subscriptions.class))
                    .subscribe(eq("declared-on-the-interface"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            assertThat(PROJECTION_FACTORY_INVOCATIONS).describedAs("the @Projection only the class declares").hasValue(1);
        });
    }

    // A @Projection the interface declares and the class overrides is a different Method on each pass, so a handler
    // key that included the declaring class would let the rescan register the same id a second time.
    @Test
    void a_projection_the_class_overrides_from_its_interface_registers_once() {
        INTERFACE_PROJECTION_FACTORY_INVOCATIONS.set(0);
        runner.withUserConfiguration(ProjectionCollaboratorsConfiguration.class, OverriddenProjectionConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(INTERFACE_PROJECTION_FACTORY_INVOCATIONS).hasValue(1);
        });
    }

    public static class ReplayingSubscriber implements Marker {
        static final List<String> DELIVERED = new ArrayList<>();

        @Subscription(id = "replay-during-registration")
        public void on(TestEvent event) {
            DELIVERED.add("replayed");
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ReplayDuringRegistrationConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        // Delivers to the handler from inside subscribe, the way a WAIT_UNTIL_STARTED history replay does, so the
        // delivery arrives while the bean this handler belongs to is still being built.
        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
            doAnswer(invocation -> {
                Function2<EventMetadata, TestEvent, ?> handler = invocation.getArgument(4);
                handler.invoke(null, new TestEvent());
                return null;
            }).when(subscriptions).subscribe(eq("replay-during-registration"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            return subscriptions;
        }

        @Bean
        @Lazy
        Marker replayingSubscriber() {
            ReplayingSubscriber.DELIVERED.clear();
            return new ReplayingSubscriber();
        }
    }

    static class ClashingSubscriber implements Marker {
        @Subscription(id = "clashing-id")
        void on(TestEvent event) {
        }
    }

    static class ClashingProjectionHolder {
        @Projection(id = "clashing-id", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class LateIdClashConfiguration {
        @Bean
        ClashingProjectionHolder clashingProjectionHolder() {
            return new ClashingProjectionHolder();
        }

        @Bean
        @Lazy
        Marker clashingSubscriber() {
            return new ClashingSubscriber();
        }
    }

    // Declared as the concrete class, so the startup scan sees the handler and registers it there rather than from
    // the creation callback.
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class VisiblePrototypeConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Scope("prototype")
        VisiblePrototypeSubscriber visiblePrototypeSubscriber() {
            return new VisiblePrototypeSubscriber();
        }
    }

    static class VisiblePrototypeSubscriber {
        VisiblePrototypeSubscriber() {
            INSTANTIATIONS.incrementAndGet();
        }

        @Subscription(id = "visible-prototype-handler")
        void on(TestEvent event) {
        }
    }

    interface ChainMarker {
    }

    // Declared as the concrete class, so the first pass sees this handler. Building it builds the second bean,
    // whose class the first pass had no way to read.
    static class ChainHead {
        ChainHead(ObjectProvider<ChainMarker> second) {
            second.getObject();
        }

        @Subscription(id = "chain-visible")
        void on(TestEvent event) {
        }
    }

    // Found by the second pass, and its @Projection factory is what builds the third bean. Building it from the
    // factory rather than from this constructor is the point, because the third bean's class is recorded after the
    // second pass has already collected, so only a third pass can read it.
    static class ChainSecond implements ChainMarker {
        private final ObjectProvider<ChainTailMarker> third;

        ChainSecond(ObjectProvider<ChainTailMarker> third) {
            this.third = third;
        }

        @Projection(id = "chain-second-projection", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            third.getObject();
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    interface ChainTailMarker {
    }

    static class ChainThird implements ChainTailMarker {
        @Subscription(id = "chain-third")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class ChainedDiscoveryConfiguration {
        @Bean
        @Lazy
        ChainHead chainHead(ObjectProvider<ChainMarker> second) {
            return new ChainHead(second);
        }

        @Bean
        @Lazy
        ChainMarker chainSecond(ObjectProvider<ChainTailMarker> third) {
            return new ChainSecond(third);
        }

        @Bean
        @Lazy
        ChainTailMarker chainThird() {
            return new ChainThird();
        }
    }

    static class RetriedSubscriber implements Marker {
        @Subscription(id = "retried-handler")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class FailingFirstRegistrationConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        // Refuses the first registration and accepts the second, so the retry Spring performs after a failed bean
        // creation is what this fixture exercises.
        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            Subscriptions<TestEvent> subscriptions = mock(Subscriptions.class);
            doThrow(new IllegalStateException("refused once"))
                    .doAnswer(invocation -> null)
                    .when(subscriptions).subscribe(eq("retried-handler"), any(AgnosticSubscriptionFilter.class), any(), anyBoolean(), any(Function2.class));
            return subscriptions;
        }

        @Bean
        @Lazy
        Marker retriedSubscriber() {
            return new RetriedSubscriber();
        }
    }

    interface SameIdMarker {
        @Subscription(id = "shared-across-methods")
        void onTheInterface(TestEvent event);
    }

    static class SameIdSubscriber implements SameIdMarker {
        @Override
        public void onTheInterface(TestEvent event) {
        }

        // Only the concrete class declares the second handler, so the collecting pass sees it a pass later than
        // the first, and has to refuse the id it reuses.
        @Subscription(id = "shared-across-methods")
        void onTheClass(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SameIdAcrossMethodsConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        SameIdMarker sameIdSubscriber() {
            return new SameIdSubscriber();
        }
    }

    interface DifferentIdMarker {
        @Subscription(id = "interface-declared-id")
        void handler(TestEvent event);
    }

    static class DifferentIdSubscriber implements DifferentIdMarker {
        @Override
        @Subscription(id = "class-declared-id")
        public void handler(TestEvent event) {
        }
    }

    static class ClassIdProjectionHolder {
        @Projection(id = "class-declared-id", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class OverriddenIdConfiguration {
        @Bean
        @Lazy
        DifferentIdMarker differentIdSubscriber() {
            return new DifferentIdSubscriber();
        }

        @Bean
        ClassIdProjectionHolder classIdProjectionHolder() {
            return new ClassIdProjectionHolder();
        }
    }

    static class FailingFirstProjectionHolder implements Marker {
        // Throws the first time and succeeds the second, so the retry Spring performs after a failed bean creation
        // is what this fixture exercises.
        @Projection(id = "failing-first-projection", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            if (FAILING_PROJECTION_FACTORY_CALLS.incrementAndGet() == 1) {
                throw new IllegalStateException("refused once");
            }
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class FailingFirstProjectionConfiguration {
        @Bean
        @Lazy
        Marker failingProjectionHolder() {
            return new FailingFirstProjectionHolder();
        }
    }

    static class WaitingSubscriber implements Marker {
        @Subscription(id = "late-waiting-handler", startAt = org.occurrent.annotation.StartPosition.BEGINNING,
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ReplayingStartupModeConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker waitingSubscriber() {
            return new WaitingSubscriber();
        }
    }

    public static class LateFinalHandlerSubscriber implements Marker {
        @Subscription(id = "late-final-handler")
        public final void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LateFinalHandlerConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker finalHandlerSubscriber() {
            return new LateFinalHandlerSubscriber();
        }

        // Wraps the bean only after this post processor's own callback has registered the handler, so the CGLIB
        // proxy does not exist when the registration guards run.
        @Bean
        static BeanPostProcessor lateCglibPostProcessor() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if (!(bean instanceof LateFinalHandlerSubscriber)) {
                        return bean;
                    }
                    ProxyFactory proxyFactory = new ProxyFactory();
                    proxyFactory.setTarget(bean);
                    proxyFactory.setProxyTargetClass(true);
                    proxyFactory.addAdvice((MethodInterceptor) MethodInvocation::proceed);
                    return proxyFactory.getProxy();
                }
            };
        }
    }

    private static final AtomicInteger LATE_GENERIC_HANDLER_CALLS = new AtomicInteger();
    private static final AtomicInteger LATE_GENERIC_ADVICE_CALLS = new AtomicInteger();

    interface LateGenericHandler<E> {
        void on(E event);
    }

    public static class LateGenericHandlerSubscriber implements Marker, LateGenericHandler<TestEvent> {
        @Override
        @Subscription(id = "late-generic-handler")
        public void on(TestEvent event) {
            LATE_GENERIC_HANDLER_CALLS.incrementAndGet();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LateGenericInterfaceHandlerConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker genericHandlerSubscriber() {
            return new LateGenericHandlerSubscriber();
        }

        // Wraps the bean only after this post processor's own callback has registered the handler, so the JDK proxy
        // does not exist when the handler is registered.
        @Bean
        static BeanPostProcessor lateJdkProxyPostProcessor() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    if (!(bean instanceof LateGenericHandlerSubscriber)) {
                        return bean;
                    }
                    ProxyFactory proxyFactory = new ProxyFactory();
                    proxyFactory.setTarget(bean);
                    proxyFactory.setInterfaces(Marker.class, LateGenericHandler.class);
                    proxyFactory.addAdvice((MethodInterceptor) invocation -> {
                        LATE_GENERIC_ADVICE_CALLS.incrementAndGet();
                        return invocation.proceed();
                    });
                    return proxyFactory.getProxy();
                }
            };
        }
    }

    static class TwoHandlerSubscriber implements Marker {
        @Subscription(id = "first-of-two")
        void first(TestEvent event) {
        }

        // Static, so resolveHandlerInvocation refuses it. The refusal has to happen before the handler above
        // subscribes, not after.
        @Subscription(id = "second-of-two")
        static void second(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SecondHandlerFailsConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker twoHandlerSubscriber() {
            return new TwoHandlerSubscriber();
        }
    }

    interface ReplaceableHandler extends Marker {
        void on(TestEvent event);
    }

    static class LateReplacedHandlerSubscriber implements ReplaceableHandler {
        @Override
        @Subscription(id = "late-replaced-handler")
        public void on(TestEvent event) {
        }
    }

    static class ReplacementHandler implements ReplaceableHandler {
        @Override
        public void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LateReplacedHandlerConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker replacedHandlerSubscriber() {
            return new LateReplacedHandlerSubscriber();
        }

        // Replaces the bean only after this post processor's own callback has registered the handler, so the
        // registration checks see the original class and only the delivery sees the replacement.
        @Bean
        static BeanPostProcessor replacingPostProcessor() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String beanName) {
                    return bean instanceof LateReplacedHandlerSubscriber ? new ReplacementHandler() : bean;
                }
            };
        }
    }

    static class FirstClaimant implements Marker {
        @Subscription(id = "contended-id")
        void on(TestEvent event) {
        }
    }

    static class SecondClaimant implements Marker {
        @Subscription(id = "contended-id")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class SameIdOnTwoBeansConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker firstClaimant() {
            return new FirstClaimant();
        }

        @Bean
        @Lazy
        Marker secondClaimant() {
            return new SecondClaimant();
        }
    }

    static class ConcurrentOne implements Marker {
        @Subscription(id = "concurrent-one")
        void on(TestEvent event) {
        }
    }

    static class ConcurrentTwo implements Marker {
        @Subscription(id = "concurrent-two")
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class TwoLateBeansConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new NoopCloudEventConverter();
        }

        @Bean
        @SuppressWarnings("unchecked")
        Subscriptions<TestEvent> subscriptions() {
            return mock(Subscriptions.class);
        }

        @Bean
        @Lazy
        Marker concurrentOne() {
            return new ConcurrentOne();
        }

        @Bean
        @Lazy
        Marker concurrentTwo() {
            return new ConcurrentTwo();
        }
    }

    static class DrainTriggeringProjectionHolder {
        @Projection(id = "drain-trigger-projection", source = Source.PUSH, subscriptionModelName = "triggerFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> fold(state))
                    .build();
        }

        Integer fold(Integer state) {
            return state + 1;
        }
    }

    // Builds the lazy projection from inside a live fold, then holds the fold until the test lets it return
    static class LiveFoldTriggeringProjectionHolder extends DrainTriggeringProjectionHolder {
        private final ApplicationContext context;

        LiveFoldTriggeringProjectionHolder(ApplicationContext context) {
            this.context = context;
        }

        @Override
        Integer fold(Integer state) {
            if (LIVE_FOLD_TRIGGERED.compareAndSet(false, true)) {
                CountDownLatch[] latches = LIVE_FOLD_LATCHES.get();
                context.getBean("drainAddedProjectionHolder");
                latches[0].countDown();
                try {
                    latches[1].await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return state + 1;
        }
    }

    static class DrainAddedProjectionHolder implements Marker {
        @Projection(id = "drain-added-projection", source = Source.PUSH, subscriptionModelName = "lateFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class DrainDuringCatchUpConfiguration {
        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return new CloudEventConverter<>() {
                @Override
                public CloudEvent toCloudEvent(TestEvent domainEvent) {
                    return CloudEventBuilder.v1().withId("id").withSource(URI.create("urn:test")).withType("TestEvent").build();
                }

                @Override
                public TestEvent toDomainEvent(CloudEvent cloudEvent) {
                    return new TestEvent();
                }

                @Override
                public String getCloudEventType(Class<? extends TestEvent> type) {
                    return type.getSimpleName();
                }
            };
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            Map<String, Integer> store = new ConcurrentHashMap<>();
            return ViewStateRepository.create(store::get, store::put);
        }

        // Reading this feed is what the catch-up drain does, and it builds the lazy projection holder from inside
        // that read, so a second feed is queued while the drain is still running.
        @Bean
        DomainEventFeed<TestEvent> triggerFeed(CloudEventConverter<TestEvent> converter, ApplicationContext context) {
            PositionOrderedReader reader = new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    if (DRAIN_TRIGGERED.compareAndSet(false, true)) {
                        context.getBean("drainAddedProjectionHolder");
                        AFTER_DRAIN_BUILT_HOOK.get().run();
                    }
                    return Stream.empty();
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        DomainEventFeed<TestEvent> lateFeed(CloudEventConverter<TestEvent> converter) {
            PositionOrderedReader reader = new PositionOrderedReader() {
                @Override
                public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                    LATE_FEED_READS.incrementAndGet();
                    LATE_READ_HOOK.get().run();
                    return Stream.empty();
                }

                @Override
                public long currentPosition() {
                    return 0;
                }

                @Override
                public boolean writesPosition() {
                    return true;
                }
            };
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(reader, converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        DrainTriggeringProjectionHolder drainTriggeringProjectionHolder(ApplicationContext context) {
            return new DrainTriggeringProjectionHolder();
        }

        @Bean
        @Lazy
        Marker drainAddedProjectionHolder() {
            return new DrainAddedProjectionHolder();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class FailingLateFeedDuringCatchUpConfiguration extends DrainDuringCatchUpConfiguration {
        @Override
        @Bean
        DomainEventFeed<TestEvent> lateFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(() -> {
                LATE_FEED_READS.incrementAndGet();
                LATE_REPLAY_FAILED.get().countDown();
                throw new IllegalStateException("late feed replay failed");
            }), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }
    }

    // The trigger feed's replay reads nothing, and its live fold is what builds the lazy projection
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LiveFoldBuildsLateProjectionConfiguration extends DrainDuringCatchUpConfiguration {
        @Override
        @Bean
        DomainEventFeed<TestEvent> triggerFeed(CloudEventConverter<TestEvent> converter, ApplicationContext context) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(Stream::empty), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Override
        @Bean
        DrainTriggeringProjectionHolder drainTriggeringProjectionHolder(ApplicationContext context) {
            return new LiveFoldTriggeringProjectionHolder(context);
        }
    }

    // Starts the late projection by id from inside a live fold
    static class LiveFoldStartsLateProjectionHolder extends DrainTriggeringProjectionHolder {
        private final ApplicationContext context;

        LiveFoldStartsLateProjectionHolder(ApplicationContext context) {
            this.context = context;
        }

        @Override
        Integer fold(Integer state) {
            if (LIVE_FOLD_TRIGGERED.compareAndSet(false, true)) {
                context.getBean(ManualStartPushSources.class).start("drain-added-projection");
            }
            return state + 1;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ManualStartFromLiveFoldConfiguration extends DrainDuringCatchUpConfiguration {
        @Override
        @Bean
        DomainEventFeed<TestEvent> triggerFeed(CloudEventConverter<TestEvent> converter, ApplicationContext context) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(Stream::empty), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Override
        @Bean
        DrainTriggeringProjectionHolder drainTriggeringProjectionHolder(ApplicationContext context) {
            return new LiveFoldStartsLateProjectionHolder(context);
        }

        @Override
        @Bean
        Marker drainAddedProjectionHolder() {
            return new DrainAddedProjectionHolder();
        }
    }

    // Starts the late projection by id from inside a live fold, then stops its feed right after the start returns
    static class LiveFoldStartsThenStopsLateProjectionHolder extends DrainTriggeringProjectionHolder {
        private final ApplicationContext context;

        LiveFoldStartsThenStopsLateProjectionHolder(ApplicationContext context) {
            this.context = context;
        }

        @Override
        Integer fold(Integer state) {
            if (LIVE_FOLD_TRIGGERED.compareAndSet(false, true)) {
                context.getBean(ManualStartPushSources.class).start("drain-added-projection");
                context.getBean("lateFeed", DomainEventFeed.class).stopCatchUp();
                STOPPED_AFTER_MANUAL_START.get().countDown();
            }
            return state + 1;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ManualStartThenStopFromLiveFoldConfiguration extends ManualStartFromLiveFoldConfiguration {
        @Override
        @Bean
        DrainTriggeringProjectionHolder drainTriggeringProjectionHolder(ApplicationContext context) {
            return new LiveFoldStartsThenStopsLateProjectionHolder(context);
        }
    }

    static class DeepestProjectionHolder implements Marker {
        @Projection(id = "deepest-projection", source = Source.PUSH, subscriptionModelName = "deepestFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    // The trigger feed's replay builds the late projection, and the test makes the late feed's replay build the
    // deepest one
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class ThreeDeepCatchUpConfiguration extends DrainDuringCatchUpConfiguration {
        @Bean
        DomainEventFeed<TestEvent> deepestFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(() -> {
                DEEPEST_READ_HOOK.get().run();
                return Stream.empty();
            }), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        @Lazy
        Marker deepestProjectionHolder() {
            return new DeepestProjectionHolder();
        }
    }

    static class TwoEagerProjectionsHolder {
        @Projection(id = "first-eager-projection", source = Source.PUSH, subscriptionModelName = "firstEagerFeed",
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> first() {
            return countingProjection();
        }

        @Projection(id = "second-eager-projection", source = Source.PUSH, subscriptionModelName = "secondEagerFeed",
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> second() {
            return countingProjection();
        }
    }

    static class LazyOwnProjectionHolder implements Marker {
        @Projection(id = "lazy-own-projection", source = Source.PUSH, subscriptionModelName = "lazyOwnFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingProjection();
        }
    }

    private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> countingProjection() {
        return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                .id(event -> "k")
                .on(TestEvent.class, (state, event) -> state + 1)
                .build();
    }

    // Two eager feeds the startup scan registers, and a lazy bean whose projection reads a feed of its own
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class TwoEagerFeedsConfiguration {
        private final DrainDuringCatchUpConfiguration shared = new DrainDuringCatchUpConfiguration();

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return shared.testEventCloudEventConverter();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            return shared.viewStateRepository();
        }

        @Bean
        DomainEventFeed<TestEvent> firstEagerFeed(CloudEventConverter<TestEvent> converter) {
            return feedTellingTheReadHook("firstEagerFeed", converter);
        }

        @Bean
        DomainEventFeed<TestEvent> secondEagerFeed(CloudEventConverter<TestEvent> converter) {
            return feedTellingTheReadHook("secondEagerFeed", converter);
        }

        @Bean
        DomainEventFeed<TestEvent> lazyOwnFeed(CloudEventConverter<TestEvent> converter) {
            return feedTellingTheReadHook("lazyOwnFeed", converter);
        }

        @Bean
        TwoEagerProjectionsHolder twoEagerProjectionsHolder() {
            return new TwoEagerProjectionsHolder();
        }

        @Bean
        @Lazy
        Marker lazyOwnProjectionHolder() {
            return new LazyOwnProjectionHolder();
        }

        private static DomainEventFeed<TestEvent> feedTellingTheReadHook(String name, CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(() -> {
                TWO_EAGER_FEEDS_READ_HOOK.get().accept(name);
                return Stream.empty();
            }), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }
    }

    private static void holdUntil(CountDownLatch release) {
        try {
            release.await(30, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static PositionOrderedReader readerOf(Supplier<Stream<CloudEvent>> read) {
        return new PositionOrderedReader() {
            @Override
            public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
                return read.get();
            }

            @Override
            public long currentPosition() {
                return 0;
            }

            @Override
            public boolean writesPosition() {
                return true;
            }
        };
    }

    static class FirstClashingSubscriber implements Marker {
        @Subscription(id = "owned-by-the-projection")
        void on(TestEvent event) {
        }
    }

    static class SecondClashingSubscriber implements Marker {
        @Subscription(id = "owned-by-the-projection")
        void on(TestEvent event) {
        }
    }

    static class OwningProjectionHolder {
        @Projection(id = "owned-by-the-projection", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoClashingLateBeansConfiguration {
        @Bean
        OwningProjectionHolder owningProjectionHolder() {
            return new OwningProjectionHolder();
        }

        @Bean
        @Lazy
        Marker firstClashingSubscriber() {
            return new FirstClashingSubscriber();
        }

        @Bean
        @Lazy
        Marker secondClashingSubscriber() {
            return new SecondClashingSubscriber();
        }
    }

    static class OwningSubscriber {
        @Subscription(id = "owned-by-the-subscription")
        void on(TestEvent event) {
        }
    }

    static class FirstClashingProjection implements Marker {
        @Projection(id = "owned-by-the-subscription", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    static class SecondClashingProjection implements Marker {
        @Projection(id = "owned-by-the-subscription", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class TwoClashingLateProjectionsConfiguration {
        @Bean
        OwningSubscriber owningSubscriber() {
            return new OwningSubscriber();
        }

        @Bean
        @Lazy
        Marker firstClashingProjection() {
            return new FirstClashingProjection();
        }

        @Bean
        @Lazy
        Marker secondClashingProjection() {
            return new SecondClashingProjection();
        }
    }

    // A valid subscription handler, so the subscription registers and nothing rejects the method. That is the only
    // shape where the projection goes missing in silence, since any other one fails a signature check first.
    static class MixedFamilyHolder {
        @Subscription(id = "mixed-family-subscription")
        @Projection(id = "mixed-family-projection", source = Source.PUSH)
        void on(TestEvent event) {
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MixedFamilyConfiguration {
        @Bean
        MixedFamilyHolder mixedFamilyHolder() {
            return new MixedFamilyHolder();
        }
    }

    static class MixedDescriptorHolder {
        @Projection(id = "mixed-descriptor-projection", source = Source.PUSH)
        @org.occurrent.annotation.Snapshot(id = "mixed-descriptor-snapshot")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> descriptor() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> state + 1)
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MixedDescriptorConfiguration {
        @Bean
        MixedDescriptorHolder mixedDescriptorHolder() {
            return new MixedDescriptorHolder();
        }
    }

    // The outer lazy bean's @Projection method builds the inner lazy bean, whose projection reads a stored event from a
    // ready feed and waits for it at startup
    static class NestedOuterProjectionHolder implements Marker {
        private final ApplicationContext context;

        NestedOuterProjectionHolder(ApplicationContext context) {
            this.context = context;
        }

        @Projection(id = "nested-outer-projection", source = Source.PUSH, subscriptionModelName = "nestedOuterFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            NESTED_OUTER_DESCRIPTOR_HOOK.get().accept(context);
            return countingProjection();
        }
    }

    static class NestedInnerProjectionHolder implements Marker {
        @Projection(id = "nested-inner-projection", source = Source.PUSH, subscriptionModelName = "nestedInnerFeed",
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> {
                        NESTED_INNER_FOLDS.incrementAndGet();
                        return state + 1;
                    })
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class NestedLazyProjectionsConfiguration {
        private final DrainDuringCatchUpConfiguration shared = new DrainDuringCatchUpConfiguration();

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return shared.testEventCloudEventConverter();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            return shared.viewStateRepository();
        }

        @Bean
        DomainEventFeed<TestEvent> nestedOuterFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(Stream::empty), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        DomainEventFeed<TestEvent> nestedInnerFeed(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(() -> {
                if (NESTED_INNER_REPLAY_FAILS.get()) {
                    throw new IllegalStateException("nested inner replay failed");
                }
                return Stream.of(converter.toCloudEvent(new TestEvent()));
            }), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
        }

        @Bean
        @Lazy
        Marker nestedOuterHolder(ApplicationContext context) {
            return new NestedOuterProjectionHolder(context);
        }

        @Bean
        @Lazy
        Marker nestedInnerHolder() {
            return new NestedInnerProjectionHolder();
        }
    }

    // Two projections on two ready feeds, the second descriptor to run throws after the first registered its catch-up
    static class LeftoverCatchUpHolder implements Marker {
        @Projection(id = "leftover-projection-one", source = Source.PUSH, subscriptionModelName = "leftoverFeedOne",
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> one() {
            return descriptor("leftoverFeedOne");
        }

        @Projection(id = "leftover-projection-two", source = Source.PUSH, subscriptionModelName = "leftoverFeedTwo",
                startupMode = org.occurrent.annotation.StartupMode.WAIT_UNTIL_STARTED)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> two() {
            return descriptor("leftoverFeedTwo");
        }

        private static org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> descriptor(String feed) {
            if (!LEFTOVER_REGISTERED_FEED.compareAndSet(null, feed)) {
                throw new IllegalStateException("second descriptor failed");
            }
            return org.occurrent.dsl.projection.Projection.<Integer, TestEvent, String>builder(0)
                    .id(event -> "k")
                    .on(TestEvent.class, (state, event) -> {
                        LEFTOVER_FOLDED.get().countDown();
                        return state + 1;
                    })
                    .build();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class LeftoverCatchUpConfiguration {
        private final DrainDuringCatchUpConfiguration shared = new DrainDuringCatchUpConfiguration();

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter() {
            return shared.testEventCloudEventConverter();
        }

        @Bean
        ViewStateRepository<Integer, String> viewStateRepository() {
            return shared.viewStateRepository();
        }

        @Bean
        DomainEventFeed<TestEvent> leftoverFeedOne(CloudEventConverter<TestEvent> converter) {
            return feedHoldingOneStoredEvent(converter);
        }

        @Bean
        DomainEventFeed<TestEvent> leftoverFeedTwo(CloudEventConverter<TestEvent> converter) {
            return feedHoldingOneStoredEvent(converter);
        }

        @Bean
        @Lazy
        Marker leftoverHolder() {
            return new LeftoverCatchUpHolder();
        }

        private static DomainEventFeed<TestEvent> feedHoldingOneStoredEvent(CloudEventConverter<TestEvent> converter) {
            DomainEventFeed<TestEvent> feed = new DomainEventFeed<>(readerOf(() -> Stream.of(converter.toCloudEvent(new TestEvent()))), converter, event -> "k");
            feed.liveFeedReady();
            return feed;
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
