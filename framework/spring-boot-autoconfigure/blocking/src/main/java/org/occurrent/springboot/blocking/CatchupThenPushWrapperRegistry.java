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

import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.internal.SingleConsumerMessages;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.support.DefaultSingletonBeanRegistry;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Records which {@code @Projection} or {@code @Saga} is registered on each live {@link PushSubscriptionModel}, and
 * publishes the {@link CatchupThenPushSubscriptionModel} wrapping each feed as a single shared bean under
 * {@link #BEAN_NAME}, so a CloudEvent-level broker source wired in a separate starter module that never depends on
 * this module can find the wrapper for its own {@code model} argument. A wrapper's per-id bean name
 * ({@link CatchupThenPushSubscriptionModelPublisher#beanName(String)}) cannot give it that, because two wrapper
 * instances may subscribe under the same id (an application can declare its own wrapper beans), and a source asking
 * whether its feed is ready needs the wrapper built on the exact {@link PushSubscriptionModel} instance it was built
 * with.
 * <p>
 * A {@link PushSubscriptionModel} delivers to one subscription only, so a second {@code @Projection} or
 * {@code @Saga} on the same feed instance fails the refresh of the context registering it with an
 * {@link IllegalArgumentException} naming both, whether or not either one catches up first and whether subscriptions
 * start on their own or manually. Manual start defers the subscribe that would otherwise refuse it, so the check runs
 * here at registration. Registering the same wrapper on the same feed again in the same context is not a second
 * registration.
 * <p>
 * The registration is recorded in the context whose bean factory holds the feed as a singleton, the registering
 * context or one of its parents, so a context that inherits a feed bean is checked against registrations made in its
 * parents and in its siblings. A context gives back the registrations it recorded in a parent when it is closed, or
 * when its refresh fails, so its own earlier registrations don't make a refresh after a restart fail. A feed no
 * context in the hierarchy holds as a singleton, one a {@code FactoryBean} creates say, is recorded in the registering
 * context only. So is every registration when the registering context's bean factory is not a
 * {@link DefaultSingletonBeanRegistry}, and the bean factory of every Spring Boot context is one.
 * <p>
 * The wrapper itself is published in the registering context, so a broker source finds it only when it is declared
 * in that context or in a child of it.
 * <p>
 * Feeds are compared by identity, never with {@code equals}, both here and in the published map, since
 * {@link PushSubscriptionModel} is not final and a subclass may override {@code equals}.
 * <p>
 * Looked up by a fixed bean name rather than by type, mirroring
 * {@link CatchupThenPushSubscriptionModelPublisher#beanName(String)}'s own convention, since the starter modules
 * that read this bean have no compile-time dependency on this module to share a type or a constant through.
 */
final class CatchupThenPushWrapperRegistry {

    /**
     * The bean name a CloudEvent-level broker starter looks the wrapper map up by. Documented here as the one place
     * this convention is defined. Each starter's own {@code CatchupThenPushReadiness} duplicates the literal, since
     * neither depends on this module.
     */
    static final String BEAN_NAME = "occurrentCatchupThenPushSubscriptionModelsByLiveFeed";

    private static final String REGISTRATIONS_BEAN_NAME = "occurrentPushFeedRegistrations";

    private final Map<PushSubscriptionModel, Registration> registrationsByLiveFeed = new IdentityHashMap<>();
    // Registrations this context recorded in a parent's registry, given back when this context's singletons are destroyed
    private final List<HeldInParent> heldInParents = new ArrayList<>();
    // Read by the broker starters from their own threads, so every access goes through the synchronized wrapper.
    private final Map<PushSubscriptionModel, CatchupThenPushSubscriptionModel> wrappersByLiveFeed = Collections.synchronizedMap(new IdentityHashMap<>());

    private CatchupThenPushWrapperRegistry() {
    }

    /**
     * Records that the {@code annotationName} ({@code "@Projection"} or {@code "@Saga"}) registration {@code id} is
     * registered on {@code liveFeed}, and that {@code wrapper}, when not {@code null}, wraps it. A registration with
     * no catch-up in front of the feed passes {@code null}. Creates and publishes the shared beans the first time
     * this is called for a context, in the registering context and, when a parent holds {@code liveFeed}, in that
     * parent.
     * <p>
     * A no-op when {@code applicationContext} is not a {@link ConfigurableApplicationContext}, matching
     * {@link CatchupThenPushSubscriptionModelPublisher#publish}'s own fallback for the same exotic-harness case. A
     * second registration on the same feed is then refused when it subscribes instead, and a broker source's
     * readiness lookup finds no wrapper and answers ready.
     *
     * @throws IllegalArgumentException if a different registration, from this context or another one, is already
     *                                  recorded on {@code liveFeed}
     */
    static void register(ApplicationContext applicationContext, String annotationName, String id, PushSubscriptionModel liveFeed, @Nullable CatchupThenPushSubscriptionModel wrapper) {
        if (!(applicationContext instanceof ConfigurableApplicationContext configurableContext)) {
            return;
        }
        ConfigurableListableBeanFactory beanFactory = configurableContext.getBeanFactory();
        CatchupThenPushWrapperRegistry registry = registryFrom(beanFactory);
        Registration registration = new Registration(annotationName, id, wrapper, beanFactory, String.valueOf(configurableContext.getId()));
        ConfigurableListableBeanFactory owner = ownerOf(configurableContext, liveFeed);
        if (owner == beanFactory) {
            registry.record(owner, registration, liveFeed);
        } else {
            CatchupThenPushWrapperRegistry ownerRegistry = registryFrom(owner);
            if (ownerRegistry.record(owner, registration, liveFeed)) {
                registry.holdInParent(ownerRegistry, liveFeed, registration);
            }
        }
        if (wrapper != null) {
            registry.wrappersByLiveFeed.put(liveFeed, wrapper);
        }
    }

    // True when the registration is new, false when this same registration was already recorded
    private synchronized boolean record(ConfigurableListableBeanFactory ownerBeanFactory, Registration registration, PushSubscriptionModel liveFeed) {
        Registration existing = registrationsByLiveFeed.get(liveFeed);
        if (existing != null) {
            if (existing.registeredFrom() == registration.registeredFrom() && existing.annotationName().equals(registration.annotationName())
                && existing.id().equals(registration.id()) && existing.wrapper() == registration.wrapper()) {
                return false;
            }
            String feed = feedBeanName(ownerBeanFactory, liveFeed).map(name -> "push feed bean '" + name + "'").orElse("its push feed");
            String where = existing.registeredFrom() == registration.registeredFrom() ? ""
                    : " %s '%s' was registered in application context '%s'.".formatted(existing.annotationName(), existing.id(), existing.contextId());
            throw new IllegalArgumentException("Cannot register %s '%s' on %s. %s%s".formatted(registration.annotationName(), registration.id(), feed,
                    SingleConsumerMessages.singleConsumerOnly(PushSubscriptionModel.class.getSimpleName(), existing.annotationName(), existing.id(), registration.id()), where));
        }
        registrationsByLiveFeed.put(liveFeed, registration);
        return true;
    }

    private synchronized void holdInParent(CatchupThenPushWrapperRegistry ownerRegistry, PushSubscriptionModel liveFeed, Registration registration) {
        heldInParents.add(new HeldInParent(ownerRegistry, liveFeed, registration));
    }

    private synchronized void release(PushSubscriptionModel liveFeed, Registration registration) {
        if (registrationsByLiveFeed.get(liveFeed) == registration) {
            registrationsByLiveFeed.remove(liveFeed);
        }
    }

    private void releaseHeldInParents() {
        List<HeldInParent> held;
        synchronized (this) {
            held = new ArrayList<>(heldInParents);
            heldInParents.clear();
        }
        held.forEach(h -> h.ownerRegistry().release(h.liveFeed(), h.registration()));
    }

    // The registering context's bean factory when it holds liveFeed, or when it cannot give a registration back on
    // close. Otherwise the nearest active parent that holds liveFeed as a singleton, falling back to the registering
    // context when none does.
    private static ConfigurableListableBeanFactory ownerOf(ConfigurableApplicationContext registeringContext, PushSubscriptionModel liveFeed) {
        ConfigurableListableBeanFactory registering = registeringContext.getBeanFactory();
        if (!(registering instanceof DefaultSingletonBeanRegistry) || feedBeanName(registering, liveFeed).isPresent()) {
            return registering;
        }
        for (ApplicationContext parent = registeringContext.getParent(); parent != null; parent = parent.getParent()) {
            if (parent instanceof ConfigurableApplicationContext configurableParent && configurableParent.isActive()) {
                ConfigurableListableBeanFactory parentBeanFactory = configurableParent.getBeanFactory();
                if (feedBeanName(parentBeanFactory, liveFeed).isPresent()) {
                    return parentBeanFactory;
                }
            }
        }
        return registering;
    }

    // Asks the bean factory alone, never its parents
    private static Optional<String> feedBeanName(ConfigurableListableBeanFactory beanFactory, PushSubscriptionModel liveFeed) {
        return Arrays.stream(beanFactory.getBeanNamesForType(PushSubscriptionModel.class, true, false))
                .filter(name -> beanFactory.containsSingleton(name) && beanFactory.getSingleton(name) == liveFeed)
                .findFirst();
    }

    private static CatchupThenPushWrapperRegistry registryFrom(ConfigurableListableBeanFactory beanFactory) {
        // Spring's singleton registry does not serialize a check-then-register pair, so two registrars calling this
        // at once could otherwise each create a registry and fail on the second registerSingleton.
        synchronized (beanFactory) {
            if (!beanFactory.containsSingleton(REGISTRATIONS_BEAN_NAME)) {
                CatchupThenPushWrapperRegistry registry = new CatchupThenPushWrapperRegistry();
                beanFactory.registerSingleton(REGISTRATIONS_BEAN_NAME, registry);
                beanFactory.registerSingleton(BEAN_NAME, registry.wrappersByLiveFeed);
                if (beanFactory instanceof DefaultSingletonBeanRegistry singletons) {
                    // Destroyed on close and on a failed refresh alike, which a ContextClosedEvent listener would miss
                    singletons.registerDisposableBean(REGISTRATIONS_BEAN_NAME, registry::releaseHeldInParents);
                }
            }
            return (CatchupThenPushWrapperRegistry) beanFactory.getSingleton(REGISTRATIONS_BEAN_NAME);
        }
    }

    // registeredFrom is the registering context's bean factory, compared by identity
    private record Registration(String annotationName, String id, @Nullable CatchupThenPushSubscriptionModel wrapper, Object registeredFrom, String contextId) {
    }

    private record HeldInParent(CatchupThenPushWrapperRegistry ownerRegistry, PushSubscriptionModel liveFeed, Registration registration) {
    }
}
