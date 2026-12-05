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

package org.occurrent.springboot.common.internal;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.occurrent.annotation.*;
import org.occurrent.annotation.StreamSubscription.StartPosition;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.dcb.DcbEventMetadata;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.filter.Filter;
import org.occurrent.filter.internal.EventTypeExpansion;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.springboot.common.SubscriptionMode;
import org.springframework.aop.framework.AopProxyUtils;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.BeansException;
import org.springframework.context.ApplicationContext;
import org.springframework.core.BridgeMethodResolver;
import org.springframework.util.ClassUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.*;
import java.util.function.BiPredicate;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.occurrent.filter.Filter.CompositionOperator.OR;

/**
 * Stack-neutral helpers for processing the {@link StreamSubscription}, {@link DcbSubscription} and the
 * capability-agnostic {@link Subscription} annotations. Shared by the blocking and reactive annotation
 * {@code BeanPostProcessor}s so the reflection and event-type resolution logic lives in one place and cannot drift. The
 * stack-specific parts (how the consumer is invoked, how the start position is resolved, and which subscription DSL is
 * used) stay in each processor.
 */
public final class SubscriptionAnnotations {

    private SubscriptionAnnotations() {
    }

    /**
     * What a subscription handler parameter binds to. An {@code EVENT} parameter receives the domain event, a
     * {@code METADATA} parameter receives the {@link EventMetadata} (or {@link DcbEventMetadata} on the DCB path), and
     * a {@code STREAM_ID}/{@code STREAM_VERSION} parameter receives the stream id/version pulled from the metadata
     * (declared with the {@link StreamId}/{@link StreamVersion} annotations).
     */
    public enum HandlerParameterKind {
        EVENT, METADATA, STREAM_ID, STREAM_VERSION
    }

    /**
     * A classified subscription handler parameter, with its type and what it binds to. {@link #analyzeParameters} gives
     * each parameter the type the method declares, so a parameter declared with a type variable, such as {@code E} in
     * {@code on(E event)} on {@code Base<E>}, has the bound of {@code E}. {@link #resolveTypeFilter} reads the types as
     * the class of the bean the handler runs on sees them, so there the parameter has the type that class gives
     * {@code E}.
     */
    public record HandlerParameter(Class<?> type, HandlerParameterKind kind) {
    }

    /**
     * The normalized form of a stream subscription declaration, built from the {@link StreamSubscription} annotation.
     */
    public record StreamSubscriptionDefinition(String id, Class<?>[] eventTypes, String startAtISO8601,
                                               long startAtTimeEpochMillis, StartPosition startAt,
                                               ResumeBehavior resumeBehavior, StartupMode startupMode, String annotationName) {

        public static StreamSubscriptionDefinition from(StreamSubscription subscription) {
            return new StreamSubscriptionDefinition(subscription.id(), subscription.eventTypes(), subscription.startAtISO8601(),
                    subscription.startAtTimeEpochMillis(), subscription.startAt(), subscription.resumeBehavior(), subscription.startupMode(), "@StreamSubscription");
        }
    }

    public static boolean isStreamMetadataParameter(Class<?> parameterType) {
        return EventMetadata.class.isAssignableFrom(parameterType);
    }

    public static boolean isDcbMetadataParameter(Class<?> parameterType) {
        return EventMetadata.class.isAssignableFrom(parameterType) || DcbEventMetadata.class.isAssignableFrom(parameterType);
    }

    /**
     * Classify each parameter of a subscription handler by declared type and by the {@link StreamId}/{@link StreamVersion}
     * annotations. A parameter is an event parameter unless it is a metadata parameter (per {@code isMetadataParameter})
     * or carries {@code @StreamId}/{@code @StreamVersion}. At most one of each kind is allowed. When
     * {@code supportsStreamAccessors} is {@code false} (the DCB path) a {@code @StreamId}/{@code @StreamVersion}
     * parameter is rejected, because a DCB handler's stream id/version are internal partition values, not domain ones.
     */
    public static List<HandlerParameter> analyzeParameters(Method method, Predicate<Class<?>> isMetadataParameter, boolean supportsStreamAccessors) {
        return HandlerScan.analyzeDeclaredParameters(method, isMetadataParameter, supportsStreamAccessors);
    }

    public static Class<?> eventTypeOf(List<HandlerParameter> parameters) {
        return parameters.stream().filter(p -> p.kind() == HandlerParameterKind.EVENT).map(HandlerParameter::type).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("You need to declare an event type"));
    }

    @SuppressWarnings("unchecked")
    public static <E> List<Class<E>> resolveDomainEventTypes(String id, Object bean, Method method, Class<E> specifiedEventType, Class<?>[] eventTypesSpecifiedInAnnotation, String annotationName) {
        if (eventTypesSpecifiedInAnnotation.length == 0) {
            return typesToSubscribeOn(id, List.of(specifiedEventType));
        }
        List<Class<E>> declaredTypes = Arrays.stream(eventTypesSpecifiedInAnnotation).map(e -> (Class<E>) e).toList();
        // The handler takes one parameter, so every type it is asked to receive has to fit it. Checked over the concrete
        // types rather than over what the filter names, because a declared supertype does not fit a narrower parameter
        // that its own concrete types do.
        for (Class<E> declaredType : declaredTypes) {
            for (Class<E> concreteType : getConcreteEventTypes(id, declaredType)) {
                if (!specifiedEventType.isAssignableFrom(concreteType)) {
                    throw new IllegalStateException("Event type %s specified in the %s annotation with id %s is not assignable from the event type specified in %s#%s(..).".formatted(concreteType.getName(), annotationName, id, bean.getClass().getName(), method.getName()));
                }
            }
        }
        return typesToSubscribeOn(id, declaredTypes);
    }

    /**
     * The parameters of a subscription handler plus the {@link Filter} that selects the events it subscribes to and
     * the CloudEvent types that filter names, resolved together from the annotated method.
     */
    public record ResolvedTypeFilter(List<HandlerParameter> parameters, Filter filter, List<String> cloudEventTypes) {
    }

    /**
     * Resolve a type-based subscription handler: validate it declares an event parameter, resolve the domain event
     * types it subscribes to (expanding a sealed type, or using the annotation's explicit {@code eventTypes}), and build
     * the {@link Filter} that matches those types. Shared by the stream, capability-agnostic, and synchronous
     * annotation paths so the resolution and filter construction live in one place. The DCB path uses
     * {@link #buildDcbCriteria(List, List)} instead.
     *
     * @param id                            the subscription id
     * @param bean                          the bean the handler runs on, whose class the event parameter's type is read against
     * @param method                        the handler method
     * @param eventTypesSpecifiedInAnnotation the annotation's {@code eventTypes} (empty to derive from the parameter)
     * @param annotationName                the annotation name, for error messages
     * @param cloudEventConverter           resolves domain event types to cloud event types
     * @param <E>                           the domain event type
     * @return the handler's parameters and the type filter
     */
    public static <E> ResolvedTypeFilter resolveTypeFilter(String id, Object bean, Method method, Class<?>[] eventTypesSpecifiedInAnnotation, String annotationName, CloudEventConverter<E> cloudEventConverter) {
        if (method.getParameterCount() < 1) {
            throw new IllegalArgumentException("A subscription method must declare an event parameter, but %s#%s has none.".formatted(bean.getClass().getName(), method.getName()));
        }
        List<HandlerParameter> parameters = HandlerScan.analyzeParameters(method, HandlerScan.implementationClassOf(bean), SubscriptionAnnotations::isStreamMetadataParameter, true);
        @SuppressWarnings("unchecked")
        Class<E> specifiedEventType = (Class<E>) eventTypeOf(parameters);
        List<Class<E>> domainEventTypes = resolveDomainEventTypes(id, bean, method, specifiedEventType, eventTypesSpecifiedInAnnotation, annotationName);

        List<String> cloudEventTypes = cloudEventTypesOf(domainEventTypes, cloudEventConverter);
        Filter filter;
        if (cloudEventTypes.size() == 1) {
            filter = Filter.type(cloudEventTypes.get(0));
        } else {
            List<Filter> typeFilters = cloudEventTypes.stream()
                    .map(Filter::type)
                    .toList();
            filter = new Filter.CompositionFilter(OR, typeFilters);
        }
        return new ResolvedTypeFilter(parameters, filter, cloudEventTypes);
    }

    /**
     * The CloudEvent types of what {@link #resolveDomainEventTypes} returned, through
     * {@link EventTypeExpansion#cloudEventTypesOf}.
     */
    @SuppressWarnings("unchecked")
    public static <E> List<String> cloudEventTypesOf(List<Class<E>> domainEventTypes, CloudEventConverter<E> cloudEventConverter) {
        return EventTypeExpansion.cloudEventTypesOf(domainEventTypes, type -> cloudEventConverter.getCloudEventType((Class<E>) type));
    }

    public static DcbCriteria buildDcbCriteria(List<String> cloudEventTypes, List<Tag> tags) {
        boolean hasTypes = !cloudEventTypes.isEmpty();
        boolean hasTags = !tags.isEmpty();
        if (!hasTypes && !hasTags) {
            return DcbCriteria.all();
        } else if (hasTypes && hasTags) {
            return DcbCriteria.types(cloudEventTypes.get(0), cloudEventTypes.stream().skip(1).toArray(String[]::new)).tags(tags);
        } else if (hasTypes) {
            return DcbCriteria.types(cloudEventTypes.get(0), cloudEventTypes.stream().skip(1).toArray(String[]::new));
        } else {
            return DcbCriteria.tags(tags);
        }
    }

    /**
     * Returns the test a registrar runs on each event and the metadata it was delivered with before it calls the
     * handler, true for an event to skip. The skip needs a {@code cloudEventTypeMapper} that reads the
     * {@link EventMetadata#getCloudEventType()} the event was delivered under back as a sealed supertype of the event's
     * class, the way a mapper that gives a whole sealed hierarchy one CloudEvent type reads that type back as the sealed
     * root. On top of that, an event is skipped only when its class is a record, an enum or a final class, it is not an
     * instance of the type the handler's event parameter has, its class is not a supertype of that type, its class is a
     * subtype of a sealed supertype of that type, and its class maps to exactly the delivered CloudEvent type, a type
     * that {@code subscribedCloudEventTypes} contains. No subclass of a record, an enum or a final class can be an
     * instance of the handler's type, so such an event isn't one stored as that type that a decoder read back as a
     * supertype.
     * <p>
     * Nothing is skipped when {@code cloudEventTypeMapper} is {@code null}, as with a converter of your own and no
     * {@code CloudEventTypeMapper} bean, or when the mapper reads the delivered type back as the event's own class, as
     * a type that isn't a sealed supertype of it, or throws for it. A converter that decodes into the class the mapper
     * reads back decodes every event stored under that type as that class, so such an event could be one stored as the
     * handler's type.
     * <p>
     * The skip trusts the class the converter decoded. A decoder mistake the check can't see, such as a wrong Jackson
     * subtype setting or subtype names changed between versions, isn't caught, and the event is skipped like a sibling.
     * <p>
     * A sibling of any other class isn't skipped, a sealed or {@code non-sealed} one included, even when no subclass of
     * it can be an instance of the handler's type.
     * <p>
     * A {@code null} event, {@code null} metadata, metadata with no CloudEvent type, and an event of any other class
     * are not skipped. That includes an instance of a supertype of the handler's type, since a decoder that reads no
     * subtype returns one for an event stored as the handler's type. It also includes a class outside the hierarchy
     * that the mapper gave a subscribed type, such as a class with the same simple name in another package, and a
     * sibling that maps to another type than the one delivered, as when a decoder disagrees with the mapper. A
     * handler for a subclass therefore fails on an event that decodes as its concrete parent, whether the mapper gave
     * the parent the subscribed CloudEvent type or the converter decoded the event as the parent, since nothing here
     * tells those apart. {@link #bindArguments} then fails the call for any such class, so a durable subscription does
     * not move past an event the handler never handled.
     */
    @SuppressWarnings("unchecked")
    public static <E> BiPredicate<Object, EventMetadata> siblingSkip(List<HandlerParameter> parameters, List<String> subscribedCloudEventTypes, CloudEventConverter<E> cloudEventConverter, @Nullable CloudEventTypeMapper<E> cloudEventTypeMapper) {
        if (cloudEventTypeMapper == null) {
            return (event, eventMetadata) -> false;
        }
        Class<?> parameterType = eventTypeOf(parameters);
        List<Class<?>> sealedSupertypes = sealedSupertypesOf(parameterType);
        Set<String> subscribed = Set.copyOf(subscribedCloudEventTypes);
        return (event, eventMetadata) -> {
            String deliveredCloudEventType = eventMetadata == null ? null : eventMetadata.getCloudEventType();
            if (event == null || deliveredCloudEventType == null || !subscribed.contains(deliveredCloudEventType)
                    || !(Modifier.isFinal(event.getClass().getModifiers()) || event.getClass().isRecord() || event.getClass().isEnum())
                    || parameterType.isInstance(event) || event.getClass().isAssignableFrom(parameterType) || sealedSupertypes.stream().noneMatch(sealed -> sealed.isInstance(event))) {
                return false;
            }
            try {
                Class<?> readBack = cloudEventTypeMapper.getDomainEventType(deliveredCloudEventType);
                return readBack != null && readBack != event.getClass() && readBack.isSealed() && readBack.isInstance(event)
                        && deliveredCloudEventType.equals(cloudEventConverter.getCloudEventType((Class<E>) event.getClass()));
            } catch (RuntimeException typeWithNoClassOrClassWithNoCloudEventType) {
                return false;
            }
        };
    }

    private static List<Class<?>> sealedSupertypesOf(Class<?> type) {
        Set<Class<?>> supertypes = new LinkedHashSet<>();
        Deque<Class<?>> toVisit = new ArrayDeque<>();
        toVisit.add(type);
        while (!toVisit.isEmpty()) {
            Class<?> visiting = toVisit.poll();
            Class<?> superclass = visiting.getSuperclass();
            if (superclass != null && supertypes.add(superclass)) {
                toVisit.add(superclass);
            }
            for (Class<?> implemented : visiting.getInterfaces()) {
                if (supertypes.add(implemented)) {
                    toVisit.add(implemented);
                }
            }
        }
        return supertypes.stream().filter(Class::isSealed).toList();
    }

    /**
     * Build the argument array for a subscription handler, one slot per {@link HandlerParameter} in declaration order.
     * An event slot gets {@code event}, a metadata slot gets {@code metadataArgument} (an {@link EventMetadata} on the
     * stream path, an {@link EventMetadata} or {@link DcbEventMetadata} on the DCB path), and a stream-id/version slot
     * gets the value read from {@code eventMetadata}. A {@code long} stream-version slot binds the boxed {@code Long}
     * through reflective unboxing.
     *
     * @throws IllegalArgumentException when {@code event} is not null and not an instance of the event slot's type, or
     *                                  of its wrapper class when that type is primitive. That type is the one
     *                                  {@link #resolveTypeFilter} resolved, so for {@code on(E event)} on
     *                                  {@code Base<E>} it is the type the bean's class gives {@code E}, which a
     *                                  reflective call doesn't check, since the method takes the bound of {@code E}
     */
    public static Object[] bindArguments(List<HandlerParameter> parameters, @Nullable Object event, Object metadataArgument, EventMetadata eventMetadata) {
        Object[] arguments = new Object[parameters.size()];
        for (int i = 0; i < parameters.size(); i++) {
            HandlerParameter parameter = parameters.get(i);
            arguments[i] = switch (parameter.kind()) {
                case EVENT -> requireInstanceOf(parameter.type(), event);
                case METADATA -> metadataArgument;
                case STREAM_ID -> eventMetadata.getStreamId();
                case STREAM_VERSION -> eventMetadata.getStreamVersion();
            };
        }
        return arguments;
    }

    // A reflective call unboxes a wrapper into a primitive parameter, so an int parameter takes an Integer
    private static @Nullable Object requireInstanceOf(Class<?> eventType, @Nullable Object event) {
        if (event != null && !ClassUtils.resolvePrimitiveIfNecessary(eventType).isInstance(event)) {
            String message = "The handler takes a %s, and an event of %s is not one, so the handler is not called."
                    .formatted(eventType.getName(), event.getClass().getName());
            if (event.getClass().isAssignableFrom(eventType)) {
                message += " The event decoded as %s, a supertype of %s. Either the subscribed CloudEvent type is also mapped to %s, or the converter decoded the event as %s. Check the CloudEvent type mapping and the converter's decoding."
                        .formatted(event.getClass().getName(), eventType.getName(), event.getClass().getName(), event.getClass().getName());
            }
            throw new IllegalArgumentException(message);
        }
        return event;
    }

    /**
     * Validate the mode and catch-up start knobs of a moded read-model annotation ({@link org.occurrent.annotation.Projection}
     * or {@link org.occurrent.annotation.Snapshot}). The synchronous mode is read-your-writes on the write path and has
     * no catch-up phase, so it cannot carry any catch-up start knob, and startAt and startAtGlobalPosition are two ways to
     * express the same start point so at most one may be set. Shared by the blocking and reactive processors for both
     * annotations so this rule and its message live in one tested place and cannot drift.
     *
     * @param annotationName           the annotation name for error messages, for example {@code "@Projection"}
     * @param id                       the annotation id for error messages
     * @param synchronous              whether the annotation declares the synchronous mode
     * @param startAtSet               whether startAt is set to something other than its default
     * @param startAtGlobalPositionSet whether startAtGlobalPosition is set
     * @param resumeBehaviorSet        whether resumeBehavior is set to something other than its default
     * @param startupModeSet           whether startupMode is set to something other than its default
     */
    public static void validateModeStartKnobs(String annotationName, String id, boolean synchronous,
                                              boolean startAtSet, boolean startAtGlobalPositionSet, boolean resumeBehaviorSet, boolean startupModeSet) {
        if (synchronous && (startAtSet || startAtGlobalPositionSet || resumeBehaviorSet || startupModeSet)) {
            String noun = annotationName.replace("@", "").toLowerCase(Locale.ROOT);
            throw new IllegalArgumentException("%s '%s' uses mode = SYNCHRONOUS, which cannot be combined with startAt, startAtGlobalPosition, resumeBehavior, or startupMode (those configure catch-up for an async %s).".formatted(annotationName, id, noun));
        }
        if (startAtSet && startAtGlobalPositionSet) {
            throw new IllegalArgumentException("%s '%s' sets both startAt and startAtGlobalPosition, which are two ways to express the same start point, so set only one.".formatted(annotationName, id));
        }
    }

    /**
     * Invoke a descriptor factory method ({@code @Projection}, {@code @Snapshot} or {@code @Saga}), unwrapping
     * {@code bean} to its ultimate AOP target first. Shared by every registrar that invokes one of these factories, on
     * both stacks, so the unwrap only has to be right in one place.
     * <p>
     * A descriptor factory runs exactly once at startup to build a value, so there is no request for advice to
     * usefully observe, and invoking it through a proxy is a hazard rather than a feature. The scan reads
     * {@code method} from the bean's class, its superclasses and its interfaces, so the factory runs when the
     * unwrapped target's own user class, {@link ClassUtils#getUserClass}, declares {@code method} or inherits it
     * unchanged. Otherwise the factory refuses instead of guessing which method to run. That happens for a factory
     * bean that built a different implementation than the one the scan recorded, such as a subclass overriding
     * {@code method}, which would run code the scan never read.
     * <p>
     * Two proxies are left proxied by {@link #ultimateTarget}, because their target source is not a fixed singleton.
     * A JDK interface proxy runs the factory through the proxy, by the method of one of the proxy's interfaces that
     * the factory the scan read is or implements, and refuses a factory no interface of the proxy declares, since the
     * proxy does not implement it. When the proxy is the bean, the scan reads the proxy's own class, so the factory it reads
     * comes from one of the proxy's interfaces. When a post-processor wrapped the bean, the scan reads the class the
     * bean had before, so a factory only that class declares is refused. A CGLIB proxy passes the check above, since
     * {@code getUserClass} of the proxy's own
     * class is the class it subclasses, so a factory invoked through it still runs its advice. It refuses an inherited
     * instance {@code method} the proxy cannot override, one that is private, final, or package-private and declared in
     * another package than that class, since invoking it would run the method's body on the proxy instance instead of
     * on a target. A private or final factory that class declares runs on the proxy instance, as it did before
     * inherited factories were found, and a static factory runs, since it reads no instance.
     *
     * @param annotationName the annotation name for error messages, for example {@code "@Projection"}
     * @param bean           the (possibly proxied) bean the factory method was found on
     * @param method         the no-argument factory method the scan found for {@code bean}
     * @return the descriptor the factory method returned, never {@code null}
     */
    public static Object invokeDescriptorFactory(String annotationName, Object bean, Method method) {
        Object target = ultimateTarget(bean);
        Class<?> declaringClass = method.getDeclaringClass();
        Method invoked = method;
        if (java.lang.reflect.Proxy.isProxyClass(target.getClass())) {
            try {
                invoked = HandlerScan.invocableMethodOn(target, method);
            } catch (IllegalStateException e) {
                throw new IllegalStateException("%s factory %s#%s cannot run because the bean is a JDK interface proxy whose target is not a fixed singleton, so it cannot be unwrapped safely, and the proxy does not implement %s, which declares the factory. Set spring.aop.proxy-target-class=true so this bean is proxied by subclassing instead of by interface, or move the factory method off the advised bean.".formatted(annotationName, bean.getClass().getName(), method.getName(), declaringClass.getName()));
            }
        } else {
            Class<?> targetUserClass = ClassUtils.getUserClass(target.getClass());
            if (!runsUnchanged(targetUserClass, method)) {
                throw new IllegalStateException("%s factory %s#%s cannot run because %s does not run the factory the scan read from %s, it either overrides it or does not inherit it. This happens when the factory bean built a different implementation than the one the scan recorded, so return the same implementation on every call.".formatted(annotationName, bean.getClass().getName(), method.getName(), targetUserClass.getName(), declaringClass.getName()));
            }
            int modifiers = method.getModifiers();
            if (AopUtils.isCglibProxy(target) && !Modifier.isStatic(modifiers) && !declaringClass.equals(targetUserClass)) {
                if (Modifier.isPrivate(modifiers) || Modifier.isFinal(modifiers)) {
                    throw new IllegalStateException("%s factory %s#%s cannot run because it is inherited from %s and %s, so the CGLIB proxy around the bean cannot override it and would run it on the proxy instead of on the bean. Make the method public or protected and not final, or declare the factory on %s.".formatted(annotationName, bean.getClass().getName(), method.getName(), declaringClass.getName(), Modifier.isPrivate(modifiers) ? "private" : "final", targetUserClass.getName()));
                }
                if (HandlerScan.isPackagePrivateOutsidePackageOf(method, targetUserClass)) {
                    throw new IllegalStateException("%s factory %s#%s cannot run because it is package-private and declared in %s, outside the package of %s, so the CGLIB proxy around the bean cannot override it and would run it on the proxy instead of on the bean. Make the method public or protected.".formatted(annotationName, bean.getClass().getName(), method.getName(), declaringClass.getName(), targetUserClass.getName()));
                }
                Method runInstead = HandlerScan.methodACglibProxyRunsInsteadOf(method, targetUserClass);
                if (runInstead != null) {
                    throw new IllegalStateException("%s factory %s#%s cannot run because it is package-private and declared in %s, and %s declares a method of the same name and parameter types without overriding it, so the CGLIB proxy around the bean runs that method instead. Rename one of the two methods.".formatted(annotationName, bean.getClass().getName(), method.getName(), declaringClass.getName(), runInstead.getDeclaringClass().getName()));
                }
            }
        }
        try {
            invoked.setAccessible(true);
            Object result = invoked.invoke(target);
            if (result == null) {
                throw new IllegalStateException("%s factory %s#%s returned null.".formatted(annotationName, target.getClass().getName(), method.getName()));
            }
            return result;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to invoke %s factory %s#%s.".formatted(annotationName, target.getClass().getName(), method.getName()), e);
        }
    }

    /**
     * Unwraps through any number of nested AOP proxies to the innermost fixed target
     * ({@link AopProxyUtils#getSingletonTarget} stops at one layer, hence the loop). Returns {@code bean} itself
     * when it is not a proxy, or when a proxy's {@code TargetSource} is not a fixed singleton, a prototype- or
     * pool-backed source is left proxied rather than risking a side-effecting {@code getTarget()} call, or
     * unwrapping to a different target instance than the one a caller registered a descriptor or handler against.
     *
     * @param bean the (possibly proxied, possibly nested-proxied) bean to unwrap
     * @return the innermost fixed target, or {@code bean} itself when there is none to unwrap to
     */
    public static Object ultimateTarget(Object bean) {
        Object current = bean;
        Object next;
        while ((next = AopProxyUtils.getSingletonTarget(current)) != null) {
            current = next;
        }
        return current;
    }

    /**
     * Walks the same nested-proxy chain {@link #ultimateTarget} unwraps, checking every layer for a CGLIB proxy
     * instead of returning the innermost target. A JDK interface proxy forwards a call reflectively using the
     * interface's {@link Method}, so Java's own virtual dispatch resolves it against whatever the wrapped target
     * actually is, a nested CGLIB proxy included. Checking only {@code bean} itself misses exactly that case, since
     * an outer JDK proxy is never itself a CGLIB proxy.
     *
     * @param bean the (possibly proxied, possibly nested-proxied) bean to check
     * @return {@code true} if {@code bean} or any proxy layer it unwraps to is CGLIB-backed
     */
    public static boolean anyProxyLayerIsCglib(Object bean) {
        Object current = bean;
        while (true) {
            if (AopUtils.isCglibProxy(current)) {
                return true;
            }
            Object next = AopProxyUtils.getSingletonTarget(current);
            if (next == null) {
                return false;
            }
            current = next;
        }
    }

    /**
     * Answers whether invoking {@code method} on {@code bean} runs the implementation the scan read the method from.
     * The scan reads a handler from one class and the object it is invoked on can be another, a prototype whose
     * factory returns a different implementation on a later call for example. Reflective invocation dispatches
     * virtually, so an unrelated class sharing an interface with the scanned one, or a subclass overriding the
     * method, would run its own code under the scanned method's subscription id.
     * <p>
     * The bean is unwrapped with {@link #ultimateTarget} first, so a proxy around the right implementation passes. A
     * subclass that inherits the method unchanged passes too, since it runs the same code. A proxy whose target
     * source is not a fixed singleton, a scoped proxy for example, is not unwrapped, since that would mean asking it
     * for a target. A JDK interface proxy like that passes, and a CGLIB one is checked by the class it subclasses, so
     * neither checks the objects its target source hands out. The handler keeps running through that proxy.
     *
     * @param bean   the (possibly proxied) object the handler is about to be invoked on
     * @param method the handler method the scan read
     * @return {@code true} if the unwrapped object's class inherits {@code method} without overriding it
     */
    public static boolean runsImplementationOf(Object bean, Method method) {
        Object target = ultimateTarget(bean);
        if (java.lang.reflect.Proxy.isProxyClass(target.getClass())) {
            return true;
        }
        return runsUnchanged(ClassUtils.getUserClass(target.getClass()), method);
    }

    // methodTheJvmRuns answers with the method a bridge stands for, so the method is compared the same way. A public
    // class that inherits a public method from a package-private superclass gets a bridge method from javac, and the
    // scan reads the handler from that bridge
    private static boolean runsUnchanged(Class<?> implementation, Method method) {
        return method.getDeclaringClass().isAssignableFrom(implementation)
                && HandlerScan.methodTheJvmRuns(method, implementation).equals(HandlerScan.bridgedMethod(method));
    }

    /**
     * Resolve the push feed bean of a {@code source = PUSH} projection, selected by {@code subscriptionModelType}
     * (the annotation's {@code subscriptionModel}) or {@code subscriptionModelName}, or the unique bean of one of
     * {@code candidateTypes} when neither is set. Shared by the blocking and reactive processors so the resolution rules
     * and error messages live in one place and cannot drift. The caller branches on the returned bean's runtime type.
     *
     * @param applicationContext    the Spring context to resolve beans from
     * @param annotationName        the annotation the message should name, for example {@code "@Projection"}
     * @param subscriptionModelType the annotation's {@code subscriptionModel} type, or {@code Void.class} if unset
     * @param subscriptionModelName the annotation's {@code subscriptionModelName}, or blank if unset
     * @param id                    the projection or saga id, for error messages
     * @param candidateTypes        the allowed feed bean types, which the messages are worded from, so an annotation
     *                              accepting one kind of feed does not offer the reader a second one it will reject
     * @return the resolved feed bean
     */
    public static Object resolveFeedBean(ApplicationContext applicationContext, String annotationName, Class<?> subscriptionModelType,
                                         String subscriptionModelName, String id, Class<?>... candidateTypes) {
        boolean byType = subscriptionModelType != Void.class;
        boolean byName = !subscriptionModelName.isBlank();
        // Two forms, because "found no a PushSubscriptionModel bean" is not a sentence.
        String acceptedTypes = Arrays.stream(candidateTypes).map(Class::getSimpleName).collect(Collectors.joining(" or "));
        String acceptedWithArticles = Arrays.stream(candidateTypes).map(Class::getSimpleName).collect(Collectors.joining(" or a ", "a ", ""));
        if (byType && Arrays.stream(candidateTypes).noneMatch(candidate -> candidate.isAssignableFrom(subscriptionModelType))) {
            throw new IllegalArgumentException("%s '%s' subscriptionModel type %s must be %s for source=PUSH.".formatted(annotationName, id, subscriptionModelType.getName(), acceptedWithArticles));
        }
        try {
            if (byName) {
                return byType ? applicationContext.getBean(subscriptionModelName, subscriptionModelType) : applicationContext.getBean(subscriptionModelName);
            }
            if (byType) {
                return applicationContext.getBean(subscriptionModelType);
            }
            List<String> names = candidateBeanNames(applicationContext, true, candidateTypes);
            if (names.isEmpty()) {
                throw new IllegalStateException("%s '%s' with source=PUSH found no %s bean. Declare one, or name it with subscriptionModelName.".formatted(annotationName, id, acceptedTypes));
            }
            if (names.size() > 1) {
                throw new IllegalStateException("%s '%s' with source=PUSH found several push feed beans (%s). Pick one with subscriptionModel or subscriptionModelName.".formatted(annotationName, id, String.join(", ", names)));
            }
            return applicationContext.getBean(names.get(0));
        } catch (BeansException e) {
            throw new IllegalArgumentException("%s '%s' with source=PUSH could not resolve a push feed bean (subscriptionModel=%s, subscriptionModelName='%s'): %s".formatted(annotationName, id, byType ? subscriptionModelType.getName() : "unset", subscriptionModelName, e.getMessage()), e);
        }
    }

    // The bean names matching one of candidateTypes, shared by resolveFeedBean's own unique-bean fallback and by
    // resolveFeedBeanType's read-only mirror of it, so the two cannot silently drift on what counts as a candidate.
    // resolveFeedBean passes allowEagerInit = true, since it is about to call getBean on the result anyway.
    // resolveFeedBeanType passes false, so a FactoryBean-backed candidate is not asked to build its product just to
    // be counted.
    private static List<String> candidateBeanNames(ApplicationContext applicationContext, boolean allowEagerInit, Class<?>... candidateTypes) {
        List<String> names = new ArrayList<>();
        for (Class<?> candidateType : candidateTypes) {
            Collections.addAll(names, applicationContext.getBeanNamesForType(candidateType, true, allowEagerInit));
        }
        return names;
    }

    /**
     * The push feed bean's type, resolved by the same rule {@link #resolveFeedBean} uses to pick the bean itself
     * (an explicit {@code subscriptionModelType}, {@code subscriptionModelName}, or the unique bean of one of
     * {@code candidateTypes}), but never creating the feed bean itself. An explicit type is read straight off the
     * annotation attribute, and a name or unique-type lookup goes through the {@code allowFactoryBeanInit = false}
     * overloads of {@link ApplicationContext#getType(String, boolean)} and
     * {@link ApplicationContext#getBeanNamesForType(Class, boolean, boolean)}, so answering the type question never
     * builds a {@code FactoryBean}'s product and never creates a plain {@code @Lazy} feed bean, safe to call once
     * every singleton already exists, which is the only time a caller needing this asks.
     * <p>
     * Returns {@code null} when the type cannot be determined this way, an unnamed bean with zero or several
     * candidates, or a name or type Spring cannot resolve without creating it. A caller getting {@code null} back
     * should treat the feed's flavor as unknown rather than guess one, since {@link #resolveFeedBean} is what
     * raises the real, detailed error once the bean is actually resolved, at registration.
     *
     * @param applicationContext    the Spring context to read bean metadata from
     * @param subscriptionModelType the annotation's {@code subscriptionModel} type, or {@code Void.class} if unset
     * @param subscriptionModelName the annotation's {@code subscriptionModelName}, or blank if unset
     * @param candidateTypes        the allowed feed bean types, matching what {@link #resolveFeedBean} was called
     *                              with for the same annotation
     * @return the feed bean's type, or {@code null} when it cannot be determined this way
     */
    public static @Nullable Class<?> resolveFeedBeanType(ApplicationContext applicationContext, Class<?> subscriptionModelType,
                                                          String subscriptionModelName, Class<?>... candidateTypes) {
        if (subscriptionModelType != Void.class) {
            return subscriptionModelType;
        }
        if (!subscriptionModelName.isBlank()) {
            try {
                return applicationContext.getType(subscriptionModelName, false);
            } catch (BeansException e) {
                return null;
            }
        }
        try {
            List<String> names = candidateBeanNames(applicationContext, false, candidateTypes);
            if (names.size() != 1) {
                return null;
            }
            return applicationContext.getType(names.get(0), false);
        } catch (BeansException e) {
            return null;
        }
    }

    /**
     * A bean a catching-up push subscription needs, or a failure that names the way out. Shared by {@code @Saga} and
     * {@code @Projection} so the message is the same on both. An application whose push feed carries another
     * application's events has no event store to replay and so has neither a reader nor a checkpoint marker bean,
     * which is the application most likely to reach this, since catching up is the default. A bare
     * {@code NoSuchBeanDefinitionException} would send it looking for a missing store rather than at
     * {@code catchup = NONE}.
     */
    public static <T> T resolveCatchupBean(ApplicationContext applicationContext, String annotationName, Class<T> type, String id) {
        T bean = applicationContext.getBeanProvider(type).getIfAvailable();
        if (bean == null) {
            throw new IllegalStateException(("%s '%s' with source=PUSH catches up from the event store before going live, which needs a %s bean, and there is none. " +
                    "Set catchup = NONE if the feed carries events this application's event store does not hold, which is the case when another application writes them.").formatted(annotationName, id, type.getSimpleName()));
        }
        return bean;
    }

    /**
     * The concrete event types {@code specifiedEventType} covers, which is the type itself unless it is sealed or an
     * enum. Leaves
     * the declared type out, because a caller checks these against the handler's own parameter type, and a declared
     * supertype is not assignable to a narrower parameter its concrete types are. {@link #typesToSubscribeOn} is what
     * the filter is built from.
     */
    @SuppressWarnings("unchecked")
    private static <E> @NonNull List<Class<E>> getConcreteEventTypes(String subscriptionId, Class<E> specifiedEventType) {
        return (List<Class<E>>) (List<?>) EventTypeExpansion.concreteTypesOf(specifiedEventType,
                type -> cannotSubscribeOn(subscriptionId, type));
    }

    /**
     * The types a subscription's filter names, the declared types plus the concrete types each covers. The declared type
     * stays in, so an event stored under its own CloudEvent type still matches, which is the case for a
     * {@code CloudEventTypeMapper} that maps a hierarchy onto the type string of the type it was declared with. An extra
     * type in the filter can only widen what matches.
     */
    @SuppressWarnings("unchecked")
    private static <E> @NonNull List<Class<E>> typesToSubscribeOn(String subscriptionId, List<Class<E>> declaredTypes) {
        Set<Class<? extends E>> declared = new LinkedHashSet<>(declaredTypes);
        return (List<Class<E>>) (List<?>) List.copyOf(
                EventTypeExpansion.expand(declared, type -> cannotSubscribeOn(subscriptionId, type)));
    }

    private static IllegalArgumentException cannotSubscribeOn(String subscriptionId, Class<?> eventType) {
        if (eventType.isArray()) {
            String msg = "%s cannot be a declared event type for subscription '%s', since this expansion does not support an array. If it comes from the handler method's own event parameter, change that parameter to a concrete event type instead. If it comes from the annotation's eventTypes attribute, list concrete event types there instead.";
            return new IllegalArgumentException(msg.formatted(eventType.getTypeName(), subscriptionId));
        }
        String msg = "the concrete event types dispatch would accept for %s cannot all be enumerated, so a filter derived from it for subscription '%s' would miss some of them. Declare the concrete event types with the annotation's eventTypes attribute instead (for example eventTypes = {MyEvent1.class, MyEvent2.class}), or make %s and every level below it final or sealed.";
        return new IllegalArgumentException(msg.formatted(eventType.getName(), subscriptionId, eventType.getSimpleName()));
    }

    /**
     * Whether a registrar should wait for a subscription to start at all. Under {@link SubscriptionMode#MANUAL} nothing
     * starts until the application says so, so waiting would block until it times out no matter what
     * {@link StartupMode} the annotation asked for.
     *
     * @param applicationContext The context to read {@link OccurrentProperties} from.
     * @return {@code false} when subscriptions are not started for you.
     */
    public static boolean subscriptionsStartOnTheirOwn(ApplicationContext applicationContext) {
        return applicationContext.getBean(OccurrentProperties.class).getSubscription().resolveMode() == SubscriptionMode.AUTO;
    }

    /**
     * Decide whether a subscription should block until it has started, given whether it replays history and its
     * configured {@link StartupMode}. Shared verbatim by the blocking and reactive annotation processors, whose
     * start-position handling otherwise diverges.
     */
    public static boolean shouldWaitUntilStarted(boolean replaysHistory, StartupMode startupMode) {
        return switch (startupMode) {
            // A subscription that replays history may have a lot to read, so by default it starts in the background.
            case DEFAULT -> !replaysHistory;
            case WAIT_UNTIL_STARTED -> true;
            case BACKGROUND -> false;
        };
    }

    /**
     * The same decision for a {@code @Projection(source = PUSH)}, where only an explicit {@code BACKGROUND} keeps the
     * catch-up off the startup path.
     * <p>
     * Deliberately not {@link #shouldWaitUntilStarted(boolean, StartupMode)}, which maps {@code DEFAULT} to
     * "background if it replays history". A push catch-up replays from the beginning when no catch-up marker is
     * stored, and on the reactor stack every later start replays too, after the stored marker when it reads one, so
     * reusing that would move every
     * existing push projection off the startup path without anyone asking for it. Shared by all four push
     * registration paths (a {@code PushSubscriptionModel} or a {@code DomainEventFeed}, on either stack) so they
     * cannot drift apart on this.
     */
    public static boolean pushCatchUpShouldWaitUntilStarted(StartupMode startupMode) {
        return startupMode != StartupMode.BACKGROUND;
    }
}
