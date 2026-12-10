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

package org.occurrent.dsl.projection;

import org.jspecify.annotations.NullMarked;
import org.occurrent.subscription.CatchupListener;

/**
 * The hooks a recording wrapper exposes to whoever drives its replay observation from outside
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>,
 * decision 7). Implemented by both {@code RecordingMaterializedView} (blocking) and {@code RecordingReactiveUpdate}
 * (reactor).
 * <p>
 * A recording wrapper is told when a catch-up begins and when its history has been read, by whoever owns that
 * catch-up. That is the subscription model for a projection fed by one, and the view-DSL replay lifecycle for a
 * projection fed by a pull feed.
 * <p>
 * {@link #pollForClear()} covers what those two signals leave open. The clear a catch-up start owes runs against a
 * store that can be momentarily unavailable, and the catch-up it belongs to can end without ever delivering anything
 * the wrapper could retry it on, since a replay filtered out server-side delivers nothing. A write that fails doesn't
 * fail the delivery either. The wrapper keeps that append and the ones applied after it, and only the poll writes
 * them. The Spring Boot registrars call it on a schedule for every recording projection, on a thread of their own,
 * because both recording wrappers block in it. A projection composed without the starter has to schedule it itself,
 * or a wait for an append kept after a failed write times out.
 */
@NullMarked
public interface AppliedAppendRecorder extends CatchupListener {

    /**
     * {@inheritDoc}
     * <p>
     * The projection clears what it recorded before, and records nothing until {@link #historyRead(Object)} for the
     * same {@code episode}.
     */
    @Override
    void catchupStarted(Object episode);

    /**
     * {@inheritDoc}
     * <p>
     * The projection records from here on, because for some of those events this catch-up is the only delivery they
     * get. Ignored for any episode other than the one currently held, which is what stops a catch-up that has lost
     * its subscription from moving its replacement past a history the replacement has not read.
     */
    @Override
    void historyRead(Object episode);

    /**
     * Retries a clear already marked as owed by an earlier {@link #catchupStarted(Object)}, doing
     * nothing if none is owed. Never marks a new clear itself, so calling this on a projection that has not caught up
     * is a no-op rather than a spurious clear. The default no-op is for a caller (a test double, typically) that
     * never needs the retry.
     * <p>
     * The default here does nothing and blocks on nothing. Both recording wrappers do block, on their own lock and
     * on {@link AppliedAppendStore#clear(String)}, and neither calls {@link AppliedAppendStore#recordApplied} here,
     * since this hook writes back nothing that was waiting for the clear.
     */
    default void retryPendingClear() {
    }

    /**
     * Retries an owed clear, writes the appends kept because the clear was owed or a write failed, and reports
     * whether a clear is still owed. What a poller calls on a schedule. It keeps a clear moving for a projection that
     * has gone quiet, since without it a clear that failed while a catch-up ran would only be retried by the next
     * delivery, and a projection that receives none would never record again. It's also the only call that retries a
     * failed write. The default no-op, returning {@code false}, is for a caller that never polls.
     * <p>
     * Reports {@code false} while kept appends wait only on a failed write, so a poller pacing on the answer retries a
     * store that keeps failing at its slowest interval rather than its fastest.
     * <p>
     * The default here does nothing and blocks on nothing, so what follows is about the two recording wrappers,
     * which are what a poller is normally given. Both block. Each waits for its own lock, which a delivery that is
     * recording holds across its store call, and then calls {@link AppliedAppendStore#clear(String)} for a clear
     * that is owed and {@link AppliedAppendStore#recordApplied} once for every kept append, in the order they were
     * applied, until one fails. It releases the lock between two store calls, so a delivery waits for at most one of
     * them. So schedule one on a thread reserved for blocking work. On the reactor stack that
     * means {@code Schedulers.boundedElastic()} or another such thread, and never an event loop.
     */
    default boolean pollForClear() {
        return false;
    }
}
