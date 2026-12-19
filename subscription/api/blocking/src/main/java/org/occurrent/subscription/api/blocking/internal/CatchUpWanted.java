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

package org.occurrent.subscription.api.blocking.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.Collections;
import java.util.Set;
import java.util.WeakHashMap;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Lets the code that registers a projection on a blocking feed withdraw every
 * catch-up of that one registration for good. The code names the registration with a key of its own, and
 * {@link #registerAs(Object, Runnable)} hands the key to the {@code register(..)} call it runs. {@code DomainEventFeed}
 * takes the key with {@link #registrationKey()} when its {@code register(..)} starts and keeps it with the registration
 * it makes. Its catch-up asks about that key right after it has counted the stops made so far, and when the key is
 * withdrawn the catch-up returns without waiting for {@code liveFeedReady()}, reading the store or replaying, as a
 * stopped catch-up does. A stop made before that count doesn't stop the catch-up, so code that withdraws a key before it
 * stops the feed always ends the catch-up. Either the catch-up sees the withdrawal, or the stop is newer than the count.
 * The Spring Boot starter withdraws the key of each {@code register(..)} call it makes for a catching-up projection as
 * its context closes, and waits only for the catch-ups it ran itself.
 * <p>
 * A key is withdrawn before {@code register(..)} has run, or while it runs, and only the registration that call makes
 * holds it. A {@code register(..)} that throws, or never runs, makes no registration with the key, and a registration
 * made by any other call holds a key nobody withdraws, the same view on the same feed included. Asked of the
 * registration rather than the thread, so a catch-up of a withdrawn registration is refused whoever asks for it and on
 * whatever thread, a fold or callback of that feed included. Keys are compared by identity and held weakly.
 */
@NullMarked
public final class CatchUpWanted {

    // Locked on every add and read, so a withdrawal is seen by every read that comes after it
    private static final Set<Object> WITHDRAWN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));
    // Set only while registerAs runs register, and taken by the first registrationKey() on the thread, so a
    // register(..) that the application's code calls from inside that one gets a key of its own
    private static final ThreadLocal<@Nullable Object> REGISTERING = new ThreadLocal<>();

    private CatchUpWanted() {
    }

    /**
     * Runs {@code register} with {@code key} handed to the first {@link #registrationKey()} it calls on this thread.
     *
     * @param key      A key whose {@code equals} is identity, such as a new {@code Object}, used for no other call.
     * @param register Calls the feed's {@code register(..)}.
     */
    public static void registerAs(Object key, Runnable register) {
        requireNonNull(key, "key cannot be null");
        requireNonNull(register, "register cannot be null");
        REGISTERING.set(key);
        try {
            register.run();
        } finally {
            REGISTERING.remove();
        }
    }

    /**
     * @return The key {@link #registerAs(Object, Runnable)} hands to the {@code register(..)} call it runs on this
     * thread, at most once, otherwise a new key that is never withdrawn.
     */
    public static Object registrationKey() {
        Object key = REGISTERING.get();
        REGISTERING.remove();
        return key == null ? new Object() : key;
    }

    /**
     * A key that publishes the registration it names in the same step as it checks whether the context is closing. A
     * feed ignores a stop made while it has no registration, and a catch-up that is already running keeps going after
     * a withdrawal, so a registration that closing finds only after it is visible can start one first. A
     * {@code register(..)} whose key is one runs its publication through {@link #publish(Object, Runnable, Runnable)}.
     * If closing has begun, the key has the registration stopped and withdrawn before it is visible, so nobody sees one
     * that is not.
     */
    public interface PublicationGuard {
        /**
         * @param publish Installs the registration. It may throw, and then nothing was refused.
         * @param refuse  Stops and withdraws the registration {@code publish} is about to install. Run before
         *                {@code publish} if closing has begun.
         */
        void publish(Runnable publish, Runnable refuse);
    }

    /**
     * Runs {@code publish} through {@code key} when it is a {@link PublicationGuard}, otherwise directly.
     */
    public static void publish(Object key, Runnable publish, Runnable refuse) {
        requireNonNull(key, "key cannot be null");
        requireNonNull(publish, "publish cannot be null");
        requireNonNull(refuse, "refuse cannot be null");
        if (key instanceof PublicationGuard guard) {
            guard.publish(publish, refuse);
        } else {
            publish.run();
        }
    }

    /**
     * Withdraws every catch-up of the registration that holds {@code key} that asks after this call, whenever it was
     * asked for. Calling it again does nothing.
     */
    public static void withdraw(Object key) {
        WITHDRAWN.add(requireNonNull(key, "key cannot be null"));
    }

    /**
     * @return {@code false} once {@link #withdraw(Object)} has been called for {@code key}, {@code true} otherwise.
     */
    public static boolean stillWanted(Object key) {
        return !WITHDRAWN.contains(requireNonNull(key, "key cannot be null"));
    }
}
