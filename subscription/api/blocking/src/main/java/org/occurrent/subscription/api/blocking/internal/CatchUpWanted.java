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
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.function.LongSupplier;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. Lets the code that registers a projection on a blocking feed withdraw every
 * catch-up and go-live of that one registration for good. The code names the registration with a key of its own, and
 * {@link #registerAs(Object, Runnable)} hands the key to the {@code register(..)} call it runs. {@code DomainEventFeed}
 * takes the key with {@link #registrationKey()} when its {@code register(..)} starts and keeps it with the registration
 * it makes. Its catch-up and its go-live ask about that key right after they have counted the stops made so far, and
 * when the key is withdrawn they return without waiting for {@code liveFeedReady()}, reading the store, replaying or
 * delivering what the feed holds, as a stopped catch-up does. A stop made before that count doesn't stop them, so code
 * that withdraws a key before it stops the feed always ends them. Either they see the withdrawal, or the stop is newer
 * than the count. The Spring Boot starter withdraws the key of each {@code register(..)} call it makes as its context
 * closes, and waits only for the catch-ups and go-lives it ran itself.
 * <p>
 * A key is withdrawn before {@code register(..)} has run, or while it runs, and only the registration that call makes
 * holds it. A {@code register(..)} that throws, or never runs, makes no registration with the key, and a registration
 * made by any other call holds no key, the same view on the same feed included. Asked of the
 * registration rather than the thread, so a catch-up of a withdrawn registration is refused whoever asks for it and on
 * whatever thread, a fold or callback of that feed included. Keys are compared by identity and held weakly.
 * <p>
 * A caller that accepts a catch-up now and runs it later on another thread counts the stops when it accepts it, with
 * {@link #countingStopsNow(Object, Runnable)}, so a stop made in between stops that catch-up too, before it reads the
 * catch-up marker.
 * <p>
 * A caller that records what its catch-up or go-live did cannot read it off the feed, which can be live because
 * another call made it live while this call was refused. It runs the call with {@link #completing(Object, Runnable)}
 * instead, and the feed says with {@link #completed(Object)} when a call it ran for that registration went live.
 */
@NullMarked
public final class CatchUpWanted {

    // Locked on every add and read, so a withdrawal is seen by every read that comes after it
    private static final Set<Object> WITHDRAWN = Collections.synchronizedSet(Collections.newSetFromMap(new WeakHashMap<>()));
    // Set only while registerAs runs register, and taken by the first registrationKey() on the thread, so a
    // register(..) that the application's code calls from inside that one gets a key of its own
    private static final ThreadLocal<@Nullable Object> REGISTERING = new ThreadLocal<>();
    // How each registration counts the stops made on it, see countsStopsWith(..)
    private static final Map<Object, LongSupplier> STOPS = Collections.synchronizedMap(new WeakHashMap<>());
    // Set while a catch-up countingStopsNow(..) returned runs on this thread, until the first ask about its key
    private static final ThreadLocal<@Nullable CountedStops> COUNTED = new ThreadLocal<>();

    // Set while a call completing(..) was given runs on this thread
    private static final ThreadLocal<@Nullable Attempt> ATTEMPT = new ThreadLocal<>();

    private record CountedStops(Object key, long stops) {
    }

    private static final class Attempt {
        private final Object key;
        private boolean completed;

        private Attempt(Object key) {
            this.key = key;
        }
    }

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
     * thread, at most once, otherwise {@code null}, for a registration nothing withdraws.
     */
    public static @Nullable Object registrationKey() {
        Object key = REGISTERING.get();
        REGISTERING.remove();
        return key;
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

    /**
     * Lets {@link #countingStopsNow(Object, Runnable)} count the stops made so far on the registration that holds
     * {@code key}. {@code DomainEventFeed} calls it for the registration its {@code register(..)} makes.
     * <p>
     * {@code stops} is held strongly for as long as {@code key} is reachable, so it must not reach anything that
     * reaches {@code key}, such as the feed or its view. A supplier that does keeps the key, and so itself, in memory
     * for good.
     */
    public static void countsStopsWith(Object key, LongSupplier stops) {
        STOPS.put(requireNonNull(key, "key cannot be null"), requireNonNull(stops, "stops cannot be null"));
    }

    /**
     * Counts the stops made so far on the registration that holds {@code key}, for a catch-up a caller accepts now and
     * runs later on another thread. The catch-up returned compares against this count rather than the one it would
     * take when it runs, so a stop made after this call stops it, the way it stops one that ran on the calling thread.
     * Returns {@code catchUp} itself when nothing counts the stops of that registration.
     */
    public static Runnable countingStopsNow(Object key, Runnable catchUp) {
        requireNonNull(key, "key cannot be null");
        requireNonNull(catchUp, "catchUp cannot be null");
        LongSupplier stops = STOPS.get(key);
        if (stops == null) {
            return catchUp;
        }
        CountedStops counted = new CountedStops(key, stops.getAsLong());
        return () -> {
            COUNTED.set(counted);
            try {
                catchUp.run();
            } finally {
                COUNTED.remove();
            }
        };
    }

    /**
     * @return The count {@link #countingStopsNow(Object, Runnable)} took for {@code key}, the first time a catch-up of
     * that registration asks on the thread running the catch-up it returned, otherwise {@code null}.
     */
    public static @Nullable Long stopsCountedEarlier(Object key) {
        CountedStops counted = COUNTED.get();
        if (counted == null || counted.key() != key) {
            return null;
        }
        COUNTED.remove();
        return counted.stops();
    }

    /**
     * Runs {@code attempt}, a catch-up or go-live of the registration that holds {@code key} that the caller starts on
     * this thread, and answers whether the feed ran it to the end and went live, as it says with
     * {@link #completed(Object)}. {@code false} when a stop or the withdrawal refused or ended it, when it was only
     * asked for from code a feed is running, and when the call reached no feed, whatever else made the feed live. A
     * call another thread makes for the same registration is not counted.
     */
    public static boolean completing(Object key, Runnable attempt) {
        requireNonNull(key, "key cannot be null");
        requireNonNull(attempt, "attempt cannot be null");
        Attempt outer = ATTEMPT.get();
        Attempt own = new Attempt(key);
        ATTEMPT.set(own);
        try {
            attempt.run();
        } finally {
            if (outer == null) {
                ATTEMPT.remove();
            } else {
                ATTEMPT.set(outer);
            }
        }
        return own.completed;
    }

    /**
     * Tells the {@link #completing(Object, Runnable)} running on this thread for {@code key} that a catch-up or go-live
     * of that registration ran to the end and went live. Does nothing when none runs, or when it runs for another key,
     * the code a feed runs calling the go-live of another feed included.
     */
    public static void completed(Object key) {
        requireNonNull(key, "key cannot be null");
        Attempt attempt = ATTEMPT.get();
        if (attempt != null && attempt.key == key) {
            attempt.completed = true;
        }
    }
}
