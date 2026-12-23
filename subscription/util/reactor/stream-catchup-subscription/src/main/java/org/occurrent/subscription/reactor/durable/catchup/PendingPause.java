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
import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.util.ArrayList;
import java.util.List;

// Whether a pause is asked for, with a count of the changes to it. A start(true) under way holds the pause it found
// until the wrapped start returned, see NamedCatchupSupport.holdPause. A held pause reads as resumed by that start, as it did when the
// start cleared it up front, but stays set, so a start that throws doesn't clear it. A pause or a resume during
// the start changes it, and then that start no longer holds it. Each start holds the pause at the change it found,
// so a start clears only the pause it held, never one set after it, which another start may hold. A handover waits
// while a start holds the pause set now, and is woken once none does, see takeWake.
@NullMarked
final class PendingPause {
    static final long NOT_PENDING = -1;
    private boolean pending;
    private long changes;
    private final List<Hold> holds = new ArrayList<>();
    // What the handovers waiting while the pause set now is held wait for, null when none waits
    private Sinks.@Nullable Empty<Void> waiters;
    // No start holds the pause set now any more, and the waiters are still to be woken
    private boolean wakeDue;
    // Completes once the pause is cleared, null when nothing waits for that
    private Sinks.@Nullable Empty<Void> cleared;

    // One start's hold, at the change of the pause it found, moved to the change a restore made of the pause it held
    static final class Hold {
        private long at;

        private Hold(long at) {
            this.at = at;
        }
    }

    // As a caller reads it, so false while a start holds it
    synchronized boolean get() {
        return pending && !held();
    }

    synchronized void set(boolean pending) {
        boolean wasHeld = held();
        this.pending = pending;
        changes++;
        noteHeldEnded(wasHeld);
        if (!pending && cleared != null) {
            cleared.tryEmitEmpty();
            cleared = null;
        }
    }

    // What completes once the pause is cleared, or null when none is set, held by a start or not. A waiter goes on
    // on boundedElastic, since the pause is cleared with this monitor and others held
    synchronized @Nullable Mono<Void> whileSet() {
        if (!pending) {
            return null;
        }
        if (cleared == null) {
            cleared = Sinks.empty();
        }
        return cleared.asMono().publishOn(Schedulers.boundedElastic());
    }

    // A pause of a held pause sets it again, so it holds once the start returned
    synchronized boolean getAndSet(boolean pending) {
        boolean was = get();
        if (was != pending) {
            set(pending);
        }
        return was;
    }

    // Set whether a start holds it or not
    synchronized boolean isSet() {
        return pending;
    }

    // Set, and held by a start
    synchronized boolean isHeld() {
        return held();
    }

    private boolean held() {
        return pending && holds.stream().anyMatch(hold -> hold.at == changes);
    }

    private boolean heldBy(Hold hold) {
        return pending && hold.at == changes && holds.contains(hold);
    }

    private void noteHeldEnded(boolean wasHeld) {
        if (wasHeld && !held() && waiters != null) {
            wakeDue = true;
        }
    }

    // Null when no pause is set, so there is nothing to hold
    synchronized @Nullable Hold hold() {
        if (!pending) {
            return null;
        }
        Hold hold = new Hold(changes);
        holds.add(hold);
        return hold;
    }

    // What completes once no start holds the pause set now, or null when none holds it. A handover that waited on
    // it asks again once it completed.
    synchronized @Nullable Mono<Void> whileHeld() {
        if (!held()) {
            return null;
        }
        if (waiters == null) {
            waiters = Sinks.empty();
        }
        return waiters.asMono();
    }

    // What to complete, with no lock held, once no start holds the pause the waiters waited on, null when nothing
    // is to be woken. A handover runs on the thread that completes it. A wait after this gets a new sink.
    synchronized Sinks.@Nullable Empty<Void> takeWake() {
        if (!wakeDue) {
            return null;
        }
        wakeDue = false;
        Sinks.Empty<Void> woken = waiters;
        waiters = null;
        return woken;
    }

    // Once a wrapped start returned, clears the pause it held unless a pause or a resume changed it since
    synchronized boolean clearIfHeld(Hold hold) {
        if (!heldBy(hold)) {
            return false;
        }
        set(false);
        return true;
    }

    // Once a start returned, whether it cleared the pause or not
    synchronized void release(Hold hold) {
        boolean wasHeld = held();
        holds.remove(hold);
        noteHeldEnded(wasHeld);
    }

    // Whether the pause stays set, with no start holding it, once hold is released
    synchronized boolean isSetOnceReleased(Hold hold) {
        return pending && holds.stream().noneMatch(other -> other != hold && other.at == changes);
    }

    // Answers the change that cleared the pause, or NOT_PENDING when none was set
    synchronized long clear() {
        if (!pending) {
            return NOT_PENDING;
        }
        set(false);
        return changes;
    }

    // Sets the pause cleared again unless it changed since, held again by the starts that held it as it was cleared
    synchronized void restore(long cleared) {
        if (changes == cleared) {
            set(true);
            for (Hold hold : holds) {
                if (hold.at == cleared - 1) {
                    hold.at = changes;
                }
            }
        }
    }
}
