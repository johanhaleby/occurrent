/*
 *
 *  Copyright 2024 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.springboot.blocking;

import kotlin.Unit;
import kotlin.jvm.functions.Function2;
import org.jspecify.annotations.Nullable;
import org.occurrent.annotation.*;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.dsl.dcb.blocking.DcbSubscriptions;
import org.occurrent.dsl.subscription.blocking.StreamSubscriptions;
import org.occurrent.dsl.subscription.blocking.Subscriptions;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.springboot.common.internal.SubscriptionAnnotations;
import org.occurrent.springboot.common.internal.HandlerMethod;
import org.occurrent.springboot.common.internal.HandlerScan;
import org.occurrent.springboot.common.internal.SubscriptionAnnotations.StreamSubscriptionDefinition;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.DcbStartAt;
import org.occurrent.subscription.StartAt;
import org.springframework.context.ApplicationContext;
import org.springframework.core.annotation.AnnotationUtils;
import org.springframework.util.ClassUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.occurrent.subscription.StreamSubscriptionFilter.filter;

/**
 * Wires the {@link Subscription}, {@link StreamSubscription}, {@link DcbSubscription} and {@link SynchronousSubscription}
 * handler methods of a single bean. Invoked once per bean from the coordinator's {@code afterSingletonsInstantiated},
 * after every singleton exists, the same point {@code @Projection} is already registered from.
 */
class SubscriptionAnnotationRegistrar {

    private final ApplicationContext applicationContext;
    private final StartPositionSupport startPositionSupport;
    private final StartupSubscribes startupSubscribes;

    SubscriptionAnnotationRegistrar(ApplicationContext applicationContext, StartPositionSupport startPositionSupport, StartupSubscribes startupSubscribes) {
        this.startupSubscribes = startupSubscribes;
        this.applicationContext = applicationContext;
        this.startPositionSupport = startPositionSupport;
    }

    // Resolves the bean to invoke the handler on, and the Method to invoke on it, once, when the bean has already
    // left creation, so the result can be cached for the life of the subscription instead of re-resolved on every
    // delivery. Called only from afterSingletonsInstantiated, so bean is always the fully proxied singleton already,
    // never the raw target: unlike the @Projection registration this mirrors, this class used to run early from
    // postProcessBeforeInitialization and fall back to the still-being-created raw bean, and that fallback is what
    // moving here removes, not narrows.
    //
    // A JDK interface proxy (spring.aop.proxy-target-class=false) may not implement the handler method at all, when
    // the method was declared on the concrete class rather than an interface. A final handler method is never
    // overridden by a CGLIB proxy either, and neither is a package-private one a superclass in another package
    // declares, but that is only a problem once a CGLIB proxy is actually somewhere in the chain. Such a method on a
    // bean nothing proxies runs directly, with no advice to lose. Both proxy cases leave no way to invoke the method
    // through the proxy at all, so both are refused rather than silently invoked on the raw bean with no advice applied.
    //
    // Checking bean itself for a CGLIB proxy is not enough: a JDK interface proxy forwards reflectively using the
    // interface's Method, so Java's own virtual dispatch resolves it against whatever bean wraps, a nested CGLIB
    // proxy included, and that inner layer's advice is what silently goes missing. SubscriptionAnnotations.
    // anyProxyLayerIsCglib walks the whole chain instead of only the outer layer, and checks the original method's
    // own modifiers rather than invocableMethod's, since selectInvocableMethod resolves to the interface's method
    // when the JDK-proxy branch is taken, which is never final regardless of what the concrete method is.
    //
    // A static method is refused unconditionally, proxied or not. Method.invoke ignores its target argument for a
    // static method and dispatches on the declaring class alone, so it always runs the same way a direct static call
    // would, with no proxy in the invocation at all for any advice to apply through.
    //
    // The method comes from the class the scan read, and bean can be another class, a prototype whose factory
    // returned a different implementation. selectInvocableMethod falls back to a shared interface's method, so bean
    // would then run its own body under this method's id. Refused unless bean runs this exact implementation.
    private HandlerInvocation resolveHandlerInvocation(Object bean, Supplier<Object> handlerTarget, Method method) {
        if (Modifier.isStatic(method.getModifiers())) {
            throw new SubscriptionHandlerNotInvocableException(method,
                    "The method is static, so invoking it never goes through the bean's proxy. Make the method an instance method.");
        }
        requireImplementationOf(method, bean);
        Method invocableMethod;
        try {
            invocableMethod = HandlerScan.invocableMethodOn(bean, method);
        } catch (IllegalStateException e) {
            throw new SubscriptionHandlerNotInvocableException(method,
                    "The proxy does not implement it. Either the method is private, so a CGLIB proxy cannot override it, or the bean is a JDK interface proxy implementing none of the interfaces the method is declared on. Make the method non-private, expose it on an interface, or set spring.aop.proxy-target-class=true so a CGLIB proxy is used instead.");
        }
        refuseWhatACglibProxyCannotOverride(method, bean);
        return new HandlerInvocation(handlerTarget, method, invocableMethod, bean.getClass());
    }

    // A CGLIB proxy cannot override a final method, or a package-private one declared outside the package of the class
    // it subclasses, so invoking either on the proxy runs the method's own body on the proxy instance with no advice.
    // For a package-private method that a public or protected method of another package shadows without overriding
    // it, the proxy overrides the shadowing method, and invoking the package-private one runs that method's body
    private static void refuseWhatACglibProxyCannotOverride(Method method, Object bean) {
        if (!SubscriptionAnnotations.anyProxyLayerIsCglib(bean)) {
            return;
        }
        if (Modifier.isFinal(method.getModifiers())) {
            throw new SubscriptionHandlerNotInvocableException(method,
                    "The method is final, so a CGLIB proxy in the chain cannot override it. Remove final from the method.");
        }
        Class<?> implementation = HandlerScan.implementationClassOf(bean);
        if (HandlerScan.isPackagePrivateOutsidePackageOf(method, implementation)) {
            throw new SubscriptionHandlerNotInvocableException(method,
                    "The method is package-private and declared in package %s, so a CGLIB proxy in the chain, which subclasses %s in package %s, cannot override it. Make the method public or protected.".formatted(
                            method.getDeclaringClass().getPackageName(), implementation.getName(), implementation.getPackageName()));
        }
        Method runInstead = HandlerScan.methodACglibProxyRunsInsteadOf(method, implementation);
        if (runInstead != null) {
            throw new SubscriptionHandlerNotInvocableException(method,
                    "The method is package-private and %s declares %s of the same name and parameter types without overriding it, so a CGLIB proxy in the chain, which subclasses %s, runs that method instead. Rename one of the two methods.".formatted(
                            runInstead.getDeclaringClass().getName(), Modifier.isPublic(runInstead.getModifiers()) ? "a public method" : "a protected method", implementation.getName()));
        }
    }

    private static void requireImplementationOf(Method method, Object bean) {
        if (!SubscriptionAnnotations.runsImplementationOf(bean, method)) {
            throw SubscriptionHandlerNotInvocableException.notTheImplementationOf(method, ClassUtils.getUserClass(SubscriptionAnnotations.ultimateTarget(bean).getClass()));
        }
    }

    // Both the object to invoke on and the method to invoke depend on when the delivery happens. A handler
    // registered after startup runs on the instance its creation callback received while its bean is still being
    // created, and on the published singleton afterwards, and a BeanPostProcessor after that callback can make
    // those two different classes. A concrete method resolved against one is not invocable on the other, so the
    // method is resolved from the object actually being invoked and the last answer is kept. A handler that always
    // runs on the same class therefore resolves once, which is every handler registered at startup.
    private static final class HandlerInvocation {
        private final Supplier<Object> target;
        private final Method declaredMethod;
        // The class and the method resolved for it are one value, so a delivery can never read the class from one
        // resolution and the method from the next. Two separate fields allow exactly that, and the method that
        // comes back then belongs to a class the target is not, which fails the reflective call.
        private volatile Resolution resolution;

        HandlerInvocation(Supplier<Object> target, Method declaredMethod, Method resolved, Class<?> resolvedFor) {
            this.target = target;
            this.declaredMethod = declaredMethod;
            this.resolution = new Resolution(resolvedFor, resolved);
        }

        Object target() {
            return target.get();
        }

        Method methodFor(Object target) {
            Class<?> targetClass = target.getClass();
            Resolution current = resolution;
            if (targetClass == current.forClass()) {
                return current.method();
            }
            requireImplementationOf(declaredMethod, target);
            Method method;
            try {
                method = HandlerScan.invocableMethodOn(target, declaredMethod);
            } catch (IllegalStateException e) {
                throw new SubscriptionHandlerNotInvocableException(declaredMethod,
                        "The proxy does not implement it. Either the method is private, so a CGLIB proxy cannot override it, or the bean is a JDK interface proxy implementing none of the interfaces the method is declared on. Make the method non-private, expose it on an interface, or set spring.aop.proxy-target-class=true so a CGLIB proxy is used instead.");
            }
            // The same checks registration ran, against the object actually in hand. A CGLIB proxy added after
            // registration cannot override a final method, or a package-private one from another package, so
            // selecting one succeeds while invoking it reaches the inherited method directly and every layer's
            // advice is skipped. Refusing here is the only place left to catch that, since the proxy did not exist
            // when the checks first ran.
            refuseWhatACglibProxyCannotOverride(declaredMethod, target);
            resolution = new Resolution(targetClass, method);
            return method;
        }

        private record Resolution(Class<?> forClass, Method method) {
        }
    }

    // The methods are the ones the caller read the annotations from and validated, handed over rather than read
    // again here. The object the caller resolved may be of another class than the one it read them from, so
    // scanning that object would take in a method that went through no duplicate check and no refusal.
    //
    // reserveHandler decides per method, so a bean scanned a second time (its real class revealing a handler the
    // first scan's predicted type did not declare) registers only what is new.
    // mayBlockForReplay is false for a bean the container is still building. Waiting there would run the whole
    // history replay inside that bean's creation callback, delivering to a handler on an object the context has not
    // published yet, so advice a later BeanPostProcessor adds is not on it. Not waiting lets creation finish
    // alongside the replay rather than behind it, and every delivery after publication resolves the published bean.
    // A replay on its own thread can still deliver before creation finishes, which is the race the coordinator and
    // ADR 127 both describe. It also matches what WAIT_UNTIL_STARTED means, which is finishing before the
    // application is up, and the application is already up by the time a lazily built bean is asked for.
    void registerSubscriptions(Object bean, List<HandlerMethod> handlers, Supplier<Object> handlerTarget, boolean mayBlockForReplay,
                               Predicate<HandlerMethod> reserveHandler, Consumer<String> claimId,
                               Consumer<HandlerMethod> releaseHandler, Consumer<String> releaseId) {
        // Tracked apart, because a call can hold a handler reservation without holding the id. claimId throws when
        // the id belongs to another registration, and at that moment this call has reserved the handler and
        // acquired nothing else, so releasing the id here would hand away what that other registration owns and
        // let a third one claim the same durable checkpoint key.
        List<PendingRegistration> reservedHandlers = new ArrayList<>();
        List<PendingRegistration> claimedIds = new ArrayList<>();
        List<ResolvedRegistration> resolved = new ArrayList<>();
        try {
            claimAndResolve(bean, handlers, handlerTarget, mayBlockForReplay, reserveHandler, claimId, resolved, reservedHandlers, claimedIds);
        } catch (RuntimeException | Error e) {
            claimedIds.forEach(h -> releaseId.accept(h.id()));
            reservedHandlers.forEach(h -> releaseHandler.accept(h.handler()));
            throw e;
        }
        for (ResolvedRegistration registration : resolved) {
            try {
                registration.subscribe().run();
            } catch (RuntimeException | Error e) {
                claimedIds.forEach(h -> releaseId.accept(h.id()));
                reservedHandlers.forEach(h -> releaseHandler.accept(h.handler()));
                throw e;
            }
            claimedIds.remove(registration.claim());
            reservedHandlers.remove(registration.claim());
        }
    }

    // Every handler on the bean is claimed and resolved into what it subscribes with before any of them
    // subscribes, so a second handler that cannot be registered means the first one never subscribes, rather than
    // being live against a bean whose creation is about to fail. Resolving covers every check a handler's
    // annotation can fail, its event types, its start position and the combinations of settings it refuses. What
    // stays outside this is a failure from subscribe itself, a store refusing for example. Undoing that would mean
    // cancelling the subscriptions already started, and cancelling one deletes its stored checkpoint, so a
    // subscription that had resumed from an existing checkpoint would lose it.
    private void claimAndResolve(Object bean, List<HandlerMethod> handlers, Supplier<Object> handlerTarget, boolean mayBlockForReplay,
                                 Predicate<HandlerMethod> reserveHandler, Consumer<String> claimId, List<ResolvedRegistration> resolved,
                                 List<PendingRegistration> reservedHandlers, List<PendingRegistration> claimedIds) {
        for (HandlerMethod handler : handlers) {
            Method method = handler.method();
            StreamSubscription streamSubscription = AnnotationUtils.findAnnotation(method, StreamSubscription.class);
            Subscription subscription = AnnotationUtils.findAnnotation(method, Subscription.class);
            DcbSubscription dcbSubscription = AnnotationUtils.findAnnotation(method, DcbSubscription.class);
            SynchronousSubscription synchronousSubscription = AnnotationUtils.findAnnotation(method, SynchronousSubscription.class);
            long annotationCount = Stream.of(streamSubscription, subscription, dcbSubscription, synchronousSubscription).filter(Objects::nonNull).count();
            if (annotationCount > 1) {
                throw new IllegalArgumentException("Method %s#%s is annotated with more than one of @Subscription, @StreamSubscription, @DcbSubscription and @SynchronousSubscription, use only one.".formatted(method.getDeclaringClass().getName(), method.getName()));
            }
            // Reserving is a single atomic add rather than a check followed by an add, so two threads building
            // the same prototype cannot both find the handler free. The one that loses the reservation skips it
            // instead of going on to the id claim and failing its bean's creation as a duplicate.
            if (annotationCount == 0 || !reserveHandler.test(handler)) {
                continue;
            }
            // The id comes from the annotation this loop actually read, never from one a caller resolved earlier
            // against a predicted type, because an overriding method may declare a different id than the one it
            // overrides.
            String id = streamSubscription != null ? streamSubscription.id()
                    : subscription != null ? subscription.id()
                    : dcbSubscription != null ? dcbSubscription.id()
                    : synchronousSubscription.id();
            PendingRegistration reserved = new PendingRegistration(handler, id);
            reservedHandlers.add(reserved);
            claimId.accept(id);
            claimedIds.add(reserved);
            Runnable subscribe;
            if (streamSubscription != null) {
                subscribe = resolveSubscribeAnnotation(bean, method, handlerTarget, mayBlockForReplay, StreamSubscriptionDefinition.from(streamSubscription));
            } else if (subscription != null) {
                subscribe = resolveAgnosticSubscribeAnnotation(bean, method, handlerTarget, mayBlockForReplay, subscription);
            } else if (dcbSubscription != null) {
                subscribe = resolveDcbSubscribeAnnotation(bean, method, handlerTarget, mayBlockForReplay, dcbSubscription);
            } else {
                subscribe = resolveSynchronousSubscribeAnnotation(bean, method, handlerTarget, synchronousSubscription);
            }
            resolved.add(new ResolvedRegistration(reserved, subscribe));
        }
    }

    private record PendingRegistration(HandlerMethod handler, String id) {
    }

    private record ResolvedRegistration(PendingRegistration claim, Runnable subscribe) {
    }

    // Each resolve method checks and computes everything the handler subscribes with and returns only the subscribe
    // call, which is all that runs once every handler on the bean has resolved. That includes looking up the beans it
    // subscribes through, so a missing one fails the bean before any of its handlers subscribes.
    @SuppressWarnings("unchecked")
    private <E> Runnable resolveSubscribeAnnotation(Object bean, Method method, Supplier<Object> handlerTarget, boolean mayBlockForReplay, StreamSubscriptionDefinition subscription) {
        String id = subscription.id();
        HandlerInvocation invocation = resolveHandlerInvocation(bean, handlerTarget, method);
        CloudEventConverter<E> cloudEventConverter = applicationContext.getBean(CloudEventConverter.class);
        SubscriptionAnnotations.ResolvedTypeFilter resolved = SubscriptionAnnotations.<E>resolveTypeFilter(id, bean, method, subscription.eventTypes(), subscription.annotationName(), cloudEventConverter);
        List<SubscriptionAnnotations.HandlerParameter> parameters = resolved.parameters();
        BiPredicate<Object, EventMetadata> skipsSibling = SubscriptionAnnotations.siblingSkip(parameters, resolved.cloudEventTypes(), cloudEventConverter, this.<E>cloudEventTypeMapper());
        Filter filter = resolved.filter();

        Function2<EventMetadata, E, Unit> consumer = (metadata, event) -> {
            invoke(invocation, skipsSibling, parameters, event, metadata, metadata);
            return Unit.INSTANCE;
        };

        var startPositionToUse = StartPositionSupport.findStartPositionToUseOrThrow(subscription.id(), subscription.startAtISO8601(), subscription.startAtTimeEpochMillis(), subscription.startAt());
        ResumeBehavior resumeBehavior = subscription.resumeBehavior();
        StartAt startAt = startPositionSupport.generateStartAt(subscription.id(), startPositionToUse, resumeBehavior);

        boolean shouldWaitUntilStarted = mayBlockForReplay && StartPositionSupport.shouldWaitUntilStarted(startPositionToUse, subscription.startupMode()) && SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext);

        StreamSubscriptions<E> subscribable = applicationContext.getBean(StreamSubscriptions.class);
        startPositionSupport.applyStartupWorkarounds();

        return () -> BackgroundStartup.subscribe(startupSubscribes, subscription.startupMode(), () -> subscribable.subscribe(id, filter(filter), startAt,
                shouldWaitUntilStarted && BackgroundStartup.waitsForCatchUp(subscription.annotationName(), id, subscribable.getSubscriptionModel()), consumer));
    }

    @SuppressWarnings("unchecked")
    private <E> Runnable resolveAgnosticSubscribeAnnotation(Object bean, Method method, Supplier<Object> handlerTarget, boolean mayBlockForReplay, Subscription annotation) {
        String id = annotation.id();
        HandlerInvocation invocation = resolveHandlerInvocation(bean, handlerTarget, method);
        CloudEventConverter<E> cloudEventConverter = applicationContext.getBean(CloudEventConverter.class);
        SubscriptionAnnotations.ResolvedTypeFilter resolved = SubscriptionAnnotations.<E>resolveTypeFilter(id, bean, method, annotation.eventTypes(), "@Subscription", cloudEventConverter);
        List<SubscriptionAnnotations.HandlerParameter> parameters = resolved.parameters();
        BiPredicate<Object, EventMetadata> skipsSibling = SubscriptionAnnotations.siblingSkip(parameters, resolved.cloudEventTypes(), cloudEventConverter, this.<E>cloudEventTypeMapper());
        Filter filter = resolved.filter();

        Function2<EventMetadata, E, Unit> consumer = (metadata, event) -> {
            invoke(invocation, skipsSibling, parameters, event, metadata, metadata);
            return Unit.INSTANCE;
        };

        long startAtGlobalPosition = annotation.startAtGlobalPosition();
        if (startAtGlobalPosition >= 0 && annotation.startAt() != org.occurrent.annotation.StartPosition.DEFAULT) {
            throw new IllegalArgumentException("Specify either startAt or startAtGlobalPosition for @Subscription '%s', not both.".formatted(id));
        }
        StartAt startAt = startPositionSupport.generateAgnosticStartAt(id, annotation.startAt(), startAtGlobalPosition, annotation.resumeBehavior());
        boolean replaysHistory = startAtGlobalPosition >= 0 || annotation.startAt() == org.occurrent.annotation.StartPosition.BEGINNING;
        boolean shouldWaitUntilStarted = mayBlockForReplay && SubscriptionAnnotations.shouldWaitUntilStarted(replaysHistory, annotation.startupMode()) && SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext);

        Subscriptions<E> subscribable = applicationContext.getBean(Subscriptions.class);
        startPositionSupport.applyStartupWorkarounds();

        return () -> BackgroundStartup.subscribe(startupSubscribes, annotation.startupMode(), () -> subscribable.subscribe(id, AgnosticSubscriptionFilter.filter(filter), startAt,
                shouldWaitUntilStarted && BackgroundStartup.waitsForCatchUp("@Subscription", id, subscribable.getSubscriptionModel()), consumer));
    }

    @SuppressWarnings("unchecked")
    private <E> Runnable resolveSynchronousSubscribeAnnotation(Object bean, Method method, Supplier<Object> handlerTarget, SynchronousSubscription annotation) {
        String id = annotation.id();
        HandlerInvocation invocation = resolveHandlerInvocation(bean, handlerTarget, method);
        CloudEventConverter<E> cloudEventConverter = applicationContext.getBean(CloudEventConverter.class);
        SubscriptionAnnotations.ResolvedTypeFilter resolved = SubscriptionAnnotations.<E>resolveTypeFilter(id, bean, method, annotation.eventTypes(), "@SynchronousSubscription", cloudEventConverter);
        List<SubscriptionAnnotations.HandlerParameter> parameters = resolved.parameters();
        BiPredicate<Object, EventMetadata> skipsSibling = SubscriptionAnnotations.siblingSkip(parameters, resolved.cloudEventTypes(), cloudEventConverter, this.<E>cloudEventTypeMapper());
        Filter filter = resolved.filter();

        Function2<EventMetadata, E, Unit> consumer = (metadata, event) -> {
            invoke(invocation, skipsSibling, parameters, event, metadata, metadata);
            return Unit.INSTANCE;
        };

        Subscriptions<E> synchronousSubscriptions = applicationContext.getBean(OccurrentBlockingBeanNames.SYNCHRONOUS_SUBSCRIPTION_DSL_BEAN_NAME, Subscriptions.class);
        return () -> {
            // The synchronous subscription model has no start position or background thread, so there is no start
            // position to resolve and nothing to wait for. Pass the default StartAt (the model ignores it) rather than
            // null to honor the Subscribable contract.
            synchronousSubscriptions.subscribe(id, AgnosticSubscriptionFilter.filter(filter), StartAt.subscriptionModelDefault(), false, consumer);
        };
    }

    @SuppressWarnings("unchecked")
    private <E> Runnable resolveDcbSubscribeAnnotation(Object bean, Method method, Supplier<Object> handlerTarget, boolean mayBlockForReplay, DcbSubscription annotation) {
        String id = annotation.id();
        HandlerInvocation invocation = resolveHandlerInvocation(bean, handlerTarget, method);
        final DcbCriteria criteria;
        final List<SubscriptionAnnotations.HandlerParameter> parameters;
        final BiPredicate<Object, EventMetadata> skipsSibling;
        if (method.getParameterCount() >= 1) {
            CloudEventConverter<E> cloudEventConverter = applicationContext.getBean(CloudEventConverter.class);
            parameters = HandlerScan.analyzeParameters(method, HandlerScan.implementationClassOf(bean), SubscriptionAnnotations::isDcbMetadataParameter, false);
            Class<E> specifiedEventType = (Class<E>) SubscriptionAnnotations.eventTypeOf(parameters);
            List<Class<E>> domainEventTypesToSubscribeTo = SubscriptionAnnotations.resolveDomainEventTypes(id, bean, method, specifiedEventType, annotation.eventTypes(), "@DcbSubscription");
            List<String> cloudEventTypes = SubscriptionAnnotations.cloudEventTypesOf(domainEventTypesToSubscribeTo, cloudEventConverter);
            List<Tag> tags = new ArrayList<>();
            for (String tag : annotation.tags()) {
                try {
                    tags.add(Tag.parse(tag));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("@DcbSubscription(id=\"%s\") has a malformed tag \"%s\": %s".formatted(id, tag, e.getMessage()), e);
                }
            }
            criteria = SubscriptionAnnotations.buildDcbCriteria(cloudEventTypes, tags);
            skipsSibling = SubscriptionAnnotations.siblingSkip(parameters, cloudEventTypes, cloudEventConverter, this.<E>cloudEventTypeMapper());
        } else {
            throw new IllegalArgumentException("A @DcbSubscription method must declare an event parameter, but %s#%s has none.".formatted(bean.getClass().getName(), method.getName()));
        }

        BiConsumer<DcbEventMetadata, E> consumer = (dcbMetadata, event) -> {
            boolean hasDcbEventMetadataParam = parameters.stream().anyMatch(p -> p.type() == DcbEventMetadata.class);
            Object metadataArgument = hasDcbEventMetadataParam ? dcbMetadata : dcbMetadata.eventMetadata();
            invoke(invocation, skipsSibling, parameters, event, metadataArgument, dcbMetadata.eventMetadata());
        };

        long startAtDcbPosition = annotation.startAtDcbPosition();
        if (startAtDcbPosition >= 0 && annotation.startAt() != org.occurrent.annotation.StartPosition.DEFAULT) {
            throw new IllegalArgumentException("Specify either startAt or startAtDcbPosition for @DcbSubscription '%s', not both.".formatted(id));
        }
        DcbStartAt startAt = startPositionSupport.generateDcbStartAt(id, annotation.startAt(), startAtDcbPosition, annotation.resumeBehavior());
        boolean replaysHistory = startAtDcbPosition >= 0 || annotation.startAt() == org.occurrent.annotation.StartPosition.BEGINNING;
        boolean shouldWaitUntilStarted = mayBlockForReplay && SubscriptionAnnotations.shouldWaitUntilStarted(replaysHistory, annotation.startupMode()) && SubscriptionAnnotations.subscriptionsStartOnTheirOwn(applicationContext);

        DcbSubscriptions<E> dcbSubscriptions = applicationContext.getBean(DcbSubscriptions.class);
        BackgroundStartup.refuseDcbUnderCatchupThenPush("@DcbSubscription", id, dcbSubscriptions.subscriptionModel());
        startPositionSupport.applyStartupWorkarounds();

        return () -> BackgroundStartup.subscribe(startupSubscribes, annotation.startupMode(), () -> {
            var subscription = dcbSubscriptions.subscribeWithMetadata(id, criteria, startAt, consumer);
            if (shouldWaitUntilStarted) {
                subscription.waitUntilStarted();
            }
        });
    }

    // getIfUnique rather than getBean, since the CloudEventTypeMapper bean is optional and the starter's converter
    // falls back to ReflectionCloudEventTypeMapper.qualified() without one. With no unique bean no sibling is skipped.
    @SuppressWarnings("unchecked")
    private <E> @Nullable CloudEventTypeMapper<E> cloudEventTypeMapper() {
        return applicationContext.getBeanProvider(CloudEventTypeMapper.class).getIfUnique();
    }

    // Resolves the object first, then the method against that object, so the two always agree even when a late
    // handler's target changes class once its bean is published.
    // A record, enum or final sibling in the sealed hierarchy of the handler's type is skipped only when the
    // CloudEventTypeMapper bean reads the CloudEvent type it was delivered under back as a sealed supertype of its
    // class, and its class maps to exactly that subscribed type. Returning normally acknowledges it like a handled
    // event. Any other event of a class the handler doesn't take fails the call without calling the handler, a sealed
    // or non-sealed sibling included, and a null goes to the handler, so neither is acknowledged unless the handler
    // returns normally. Arguments are bound inside the try so such a failure is wrapped like the argument mismatch of
    // a reflective call.
    private static void invoke(HandlerInvocation invocation, BiPredicate<Object, EventMetadata> skipsSibling, List<SubscriptionAnnotations.HandlerParameter> parameters, Object event, Object metadataArgument, EventMetadata eventMetadata) {
        if (skipsSibling.test(event, eventMetadata)) {
            return;
        }
        Object target = invocation.target();
        Method method = invocation.methodFor(target);
        try {
            Object[] arguments = SubscriptionAnnotations.bindArguments(parameters, event, metadataArgument, eventMetadata);
            method.setAccessible(true);
            method.invoke(target, arguments);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
