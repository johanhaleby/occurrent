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

package org.occurrent.subscription.internal;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.CatchupListener;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;

/**
 * The catch-up listeners a subscription model holds, per subscription id.
 * <p>
 * A listener added for an id waits, and hears nothing until the id's next accepted subscribe or next catch-up start.
 * An accepted subscribe makes the waiting listeners the ones told, and drops those told before, since they were told
 * for a subscription of the id that's gone. A subscribe accepted with no listener waiting keeps the ones told before,
 * so a listener added once keeps hearing its id across a cancel and a new subscribe. A listener that isn't told and is
 * added while the id doesn't run, because it was never subscribed or is stopped, paused or cancelled, is told from the
 * id's next catch-up start instead of the ones told before, as in 0.34.0, and so is every listener waiting with it. A
 * listener already told that's added again replaces nothing and stays told. A listener added
 * while the id runs never replaces the ones told, and any catch-up start, of a start, a resume or a takeover, adds it
 * after them. Once removed, a listener is never told anything.
 * <p>
 * Thread-safe, and every method is atomic for its id.
 */
@NullMarked
public final class CatchupListeners {

    private final ConcurrentMap<String, Registered> byId = new ConcurrentHashMap<>();

    /**
     * Adds {@code listener} to wait for the next subscribe of {@code subscriptionId} the model accepts or the id's next
     * catch-up start. Pass {@code false} once a stop or a pause of the id has taken effect, also while a catch-up of the
     * id that started before it is still finishing, and otherwise whether the model runs the id, as its
     * {@code isRunning(subscriptionId)} answers. The listener waits after those already waiting, once, compared by identity. Added while the id doesn't run, the
     * waiting listeners are told from the id's next catch-up start instead of those told before, unless the listener is
     * one of those told before. A listener that's already told replaces nothing when it's added again, whatever state
     * the id is in, and stays told.
     */
    public void add(String subscriptionId, CatchupListener listener, boolean idRunning) {
        byId.compute(subscriptionId, (id, registered) -> {
            Registered current = registered == null ? Registered.NONE : registered;
            List<CatchupListener> waiting = contains(current.waiting, listener) ? current.waiting : with(current.waiting, listener);
            List<CatchupListener> replacing = idRunning || contains(current.told, listener) || contains(current.replacing, listener)
                    ? current.replacing : with(current.replacing, listener);
            return new Registered(waiting, replacing, current.told);
        });
    }

    /**
     * Removes {@code listener}, compared by identity, whether it waits or is told.
     */
    public void remove(String subscriptionId, CatchupListener listener) {
        byId.computeIfPresent(subscriptionId, (id, registered) -> new Registered(without(registered.waiting, listener),
                without(registered.replacing, listener), without(registered.told, listener)).orNull());
    }

    /**
     * Call where the model accepts a subscribe for {@code subscriptionId}, before its first catch-up starts. The
     * listeners waiting for it are told its catch-ups from now on instead of those told before, unless none is waiting.
     */
    public void subscriptionAccepted(String subscriptionId) {
        byId.computeIfPresent(subscriptionId, (id, registered) -> registered.waiting.isEmpty() ? registered : new Registered(List.of(), List.of(), registered.waiting));
    }

    /**
     * Call where the model starts a catch-up for {@code subscriptionId}, whether a subscribe, a start, a resume or a
     * takeover runs it, before it tells the catch-up's start. Call it too on the first resume of a subscription
     * registered paused that reads no history, and on a resume that replaces a history read with live delivery. The
     * listeners waiting for the id are told from now on.
     * When one of them was added while the id didn't run, they're told instead of those told before. Otherwise
     * they're told after those told before, and a listener already told is told once.
     */
    public void catchupStarting(String subscriptionId) {
        byId.computeIfPresent(subscriptionId, (id, registered) -> {
            if (!registered.replacing.isEmpty()) {
                return new Registered(List.of(), List.of(), registered.waiting);
            }
            List<CatchupListener> told = registered.told;
            for (CatchupListener waiting : registered.waiting) {
                told = contains(told, waiting) ? told : with(told, waiting);
            }
            return new Registered(List.of(), List.of(), told);
        });
    }

    /**
     * The listener to tell {@code subscriptionId}'s catch-up boundaries, or {@code null} when none is told. With
     * several, each is told in the order it was added, and a failure of one is thrown once the others have been told.
     */
    public @Nullable CatchupListener get(String subscriptionId) {
        Registered registered = byId.get(subscriptionId);
        return registered == null ? null : toldOf(registered.told);
    }

    /**
     * The listener to tell the end of an earlier catch-up of {@code subscriptionId} right before
     * {@link #catchupStarting(String)} for the next one, or {@code null} when none is told. When a listener added while
     * the id didn't run is waiting, it's only those of the listeners told so far that have been added again, because
     * {@code catchupStarting} stops telling the others, and {@code null} when none of them has. A catch-up that doesn't
     * call {@code catchupStarting} replaces no listener, so its caller uses {@link #get(String)} instead.
     */
    public @Nullable CatchupListener getUnlessReplaced(String subscriptionId) {
        return getReplacedAndKept(subscriptionId).kept();
    }

    /**
     * The listeners told so far for {@code subscriptionId}, split into those {@link #catchupStarting(String)} stops
     * telling and those it keeps telling, the ones {@link #getUnlessReplaced(String)} returns. Both come from one read
     * of the registry, so a listener added again while this runs is in one of them, never in both.
     */
    public ReplacedAndKept getReplacedAndKept(String subscriptionId) {
        Registered registered = byId.get(subscriptionId);
        if (registered == null) {
            return ReplacedAndKept.NONE;
        }
        if (registered.replacing.isEmpty()) {
            return new ReplacedAndKept(null, toldOf(registered.told));
        }
        return new ReplacedAndKept(toldOf(registered.told.stream().filter(told -> !contains(registered.waiting, told)).toList()),
                toldOf(registered.told.stream().filter(told -> contains(registered.waiting, told)).toList()));
    }

    /**
     * The told listeners of an id that {@link #catchupStarting(String)} stops telling, and those it keeps telling,
     * each {@code null} when there are none.
     */
    public record ReplacedAndKept(@Nullable CatchupListener replaced, @Nullable CatchupListener kept) {
        private static final ReplacedAndKept NONE = new ReplacedAndKept(null, null);
    }

    public void clear() {
        byId.clear();
    }

    private static @Nullable CatchupListener toldOf(List<CatchupListener> told) {
        if (told.isEmpty()) {
            return null;
        }
        return told.size() == 1 ? told.get(0) : new AllOf(told);
    }

    private static boolean contains(List<CatchupListener> listeners, CatchupListener listener) {
        return listeners.stream().anyMatch(registered -> registered == listener);
    }

    private static List<CatchupListener> with(List<CatchupListener> listeners, CatchupListener listener) {
        List<CatchupListener> added = new ArrayList<>(listeners);
        added.add(listener);
        return List.copyOf(added);
    }

    private static List<CatchupListener> without(List<CatchupListener> listeners, CatchupListener listener) {
        return listeners.stream().filter(registered -> registered != listener).toList();
    }

    // replacing holds the waiting listeners added while the id didn't run that weren't told then
    private record Registered(List<CatchupListener> waiting, List<CatchupListener> replacing, List<CatchupListener> told) {
        private static final Registered NONE = new Registered(List.of(), List.of(), List.of());

        private @Nullable Registered orNull() {
            return waiting.isEmpty() && told.isEmpty() ? null : this;
        }
    }

    private record AllOf(List<CatchupListener> listeners) implements CatchupListener {

        @Override
        public void catchupStarted(Object episode) {
            tellEach(listener -> listener.catchupStarted(episode));
        }

        @Override
        public void historyRead(Object episode) {
            tellEach(listener -> listener.historyRead(episode));
        }

        @Override
        public void startedLive() {
            tellEach(CatchupListener::startedLive);
        }

        @Override
        public void alreadyDeliveredByReplay(CloudEvent event) {
            tellEach(listener -> listener.alreadyDeliveredByReplay(event));
        }

        private void tellEach(Consumer<CatchupListener> call) {
            Throwable failure = null;
            for (CatchupListener listener : listeners) {
                try {
                    call.accept(listener);
                } catch (RuntimeException | Error e) {
                    if (failure == null) {
                        failure = e;
                    } else {
                        failure.addSuppressed(e);
                    }
                }
            }
            if (failure instanceof RuntimeException e) {
                throw e;
            }
            if (failure instanceof Error e) {
                throw e;
            }
        }
    }
}
