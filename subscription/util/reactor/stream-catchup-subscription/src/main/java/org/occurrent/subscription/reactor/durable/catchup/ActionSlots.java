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

package org.occurrent.subscription.reactor.durable.catchup;

import org.jspecify.annotations.NullMarked;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * One action admission slot for each public subscription id, so at most one call of a subscription's action runs at a
 * time across its replays, its live delivery and a subscribe that replaces it, whichever route of the model runs it.
 * <p>
 * An admitted call holds the slot until its action throws or the {@code Mono} it returned terminates. The call is
 * subscribed apart from whoever waits for it, so a stop, a pause or a cancel that cancels the waiter leaves the call
 * running and the slot held. A call for an id whose slot is held waits for the holder to finish without blocking a
 * thread, then asks again. Ids never wait on each other.
 */
@NullMarked
final class ActionSlots {

    private final ConcurrentMap<String, Sinks.Empty<Void>> held = new ConcurrentHashMap<>();

    /**
     * Completes once no call for the id is running, so a replay that runs again reads nothing while the call a stop
     * interrupted still runs.
     */
    Mono<Void> drained(String subscriptionId) {
        return Mono.defer(() -> {
            Sinks.Empty<Void> holder = held.get(subscriptionId);
            return holder == null ? Mono.<Void>empty() : afterRelease(holder).then(drained(subscriptionId));
        });
    }

    // On another thread than the one that ended the holder's call, so a doFinally of that call, which Reactor runs only
    // once this release returns, isn't held up by a waiter that blocks
    private static Mono<Void> afterRelease(Sinks.Empty<Void> holder) {
        return holder.asMono().publishOn(Schedulers.boundedElastic());
    }

    /**
     * Runs the action once the slot of the id is free and {@code admissible} still answers {@code true}, and answers
     * {@code Mono.empty()} without running it otherwise. The returned {@code Mono} ends with the action's outcome, and
     * cancelling it doesn't cancel the action.
     */
    Mono<Void> admit(String subscriptionId, BooleanSupplier admissible, Supplier<Mono<Void>> action) {
        return Mono.deferContextual(context -> {
            Sinks.Empty<Void> mine = Sinks.empty();
            Sinks.Empty<Void> holder = held.putIfAbsent(subscriptionId, mine);
            if (holder != null) {
                return afterRelease(holder).then(admit(subscriptionId, admissible, action));
            }
            // Checked once the slot is ours, so a stop that the check misses finds the call admitted and its successor
            // waits for it
            if (!admissible.getAsBoolean()) {
                release(subscriptionId, mine);
                return Mono.<Void>empty();
            }
            Mono<Void> call;
            try {
                call = requireNonNull(action.get(), "The action returned null instead of a Mono");
            } catch (Throwable throwable) {
                release(subscriptionId, mine);
                return Mono.<Void>error(throwable);
            }
            Sinks.One<Void> outcome = Sinks.one();
            // Released before the outcome is told, so a retry or the next event the waiter sends finds the slot free
            call.contextWrite(context).subscribe(unused -> {
            }, throwable -> {
                release(subscriptionId, mine);
                outcome.tryEmitError(throwable);
            }, () -> {
                release(subscriptionId, mine);
                outcome.tryEmitEmpty();
            });
            return outcome.asMono();
        });
    }

    private void release(String subscriptionId, Sinks.Empty<Void> mine) {
        held.remove(subscriptionId, mine);
        mine.tryEmitEmpty();
    }
}
