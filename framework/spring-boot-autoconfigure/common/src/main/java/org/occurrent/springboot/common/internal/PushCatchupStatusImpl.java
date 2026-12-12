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

package org.occurrent.springboot.common.internal;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.springboot.common.PushCatchupStatus;

import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The mutable {@link PushCatchupStatus} the framework populates as it registers and drives each {@code source = PUSH}
 * projection and saga.
 * <p>
 * This type is {@code public} only so that the annotation registrars, which live in the two starter packages, can
 * construct it and call {@link #register}, {@link #reserveFeed}, {@link #followFeed}, {@link #recordCatchingUp}, {@link #recordLive},
 * {@link #recordNotStarted} and {@link #recordFailure}.
 * It is not a user-facing API: an application injects {@link PushCatchupStatus}, whose read-only surface is the whole
 * point, the same split {@code SagaInstancesRegistryImpl} uses for {@code SagaInstancesRegistry}.
 */
@NullMarked
public final class PushCatchupStatusImpl implements PushCatchupStatus {

    private final Object lock = new Object();
    // Ids whose live state can be derived by asking a subscription model. Insertion-ordered so all() reports ids in
    // registration order.
    private final Map<String, Liveness> liveness = new LinkedHashMap<>();
    // Ids whose state has to be recorded instead: a failure, which no model reports, and the DomainEventFeed path,
    // which has no model to ask.
    private final Map<String, CatchupStatus> recorded = new LinkedHashMap<>();
    // Ids on a DomainEventFeed, which can say whether it is live and whether it refuses for good, but not whether it
    // replays
    private final Map<String, Followed> followed = new LinkedHashMap<>();
    private final Set<String> pendingFeeds = new HashSet<>();

    /** Reserve a manual projection's id without reporting a feed that hasn't registered yet. */
    public void reserveFeed(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        synchronized (lock) {
            if (liveness.containsKey(id) || followed.containsKey(id) || !pendingFeeds.add(id)) {
                throw alreadyRegistered(id);
            }
        }
    }

    /**
     * Track {@code id} by asking the model it runs on where it is. Public only because the annotation processors that
     * call it live in the two starter packages rather than this one. Application code reads {@link PushCatchupStatus},
     * it does not write to it.
     * <p>
     * Both answers are needed. {@code catchingUp} alone cannot tell a subscription that has handed over from one that
     * was never started, since neither is replaying, and reporting the second as {@link Live} would tell a readiness
     * probe that a projection withheld by {@code occurrent.subscription.mode = manual} is ready to serve.
     * <p>
     * The blocking and reactive registrars share this bean. An id can identify only one model or feed,
     * so {@link #of} can report its status even when both stacks run in the same context.
     *
     * @param id         The projection or saga id.
     * @param catchingUp Answers whether a replay for this id is in flight, normally a subscription model's
     *                   {@code isCatchingUp(id)}.
     * @param running    Answers whether this id's subscription is running at all, normally {@code isRunning(id)}.
     * @throws IllegalArgumentException if a model or feed has already claimed {@code id}
     */
    public void register(String id, BooleanSupplier catchingUp, BooleanSupplier running) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(catchingUp, "catchingUp cannot be null");
        Objects.requireNonNull(running, "running cannot be null");
        synchronized (lock) {
            if (liveness.containsKey(id) || followed.containsKey(id) || pendingFeeds.contains(id)) {
                throw alreadyRegistered(id);
            }
            liveness.put(id, new Liveness(catchingUp, running));
        }
    }

    private static IllegalArgumentException alreadyRegistered(String id) {
        return new IllegalArgumentException("A push projection or saga with id '%s' is already registered. Each id must be unique across the whole application, including when the blocking and reactive stacks share one context and this bean.".formatted(id));
    }

    private record Liveness(BooleanSupplier catchingUp, BooleanSupplier running) {
    }

    /**
     * Report {@code id} as {@link Live} exactly when {@code live} answers {@code true}, whatever is recorded for it. Use
     * it for a feed that can be asked whether it is live but not whether it replays. A catch-up or go-live the
     * application runs on that feed after a recorded stop or failure is reported as live once it is, and a feed that an
     * application catch-up or a withdrawal took off live is not reported live from a record. When {@code live} answers
     * {@code false}, {@link Failed} with the failure {@code permanentFailure} answers when it answers one, then a
     * recorded failure, then the state recorded for the id other than {@link Live}, and {@link NotStarted} when none is.
     * A second call for the same id replaces the feed's suppliers.
     *
     * @param id               The projection id.
     * @param live             Answers whether the feed takes live events for {@code id} now.
     * @param permanentFailure Answers the failure that makes the feed refuse every event for {@code id} for good, or
     *                         {@code null} while it doesn't.
     * @throws IllegalArgumentException if a model already uses {@code id}
     */
    public void followFeed(String id, BooleanSupplier live, Supplier<@Nullable Throwable> permanentFailure) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(live, "live cannot be null");
        Objects.requireNonNull(permanentFailure, "permanentFailure cannot be null");
        synchronized (lock) {
            if (liveness.containsKey(id)) {
                throw alreadyRegistered(id);
            }
            pendingFeeds.remove(id);
            followed.put(id, new Followed(live, permanentFailure));
        }
    }

    private record Followed(BooleanSupplier live, Supplier<@Nullable Throwable> permanentFailure) {
    }

    /**
     * Record that the catch-up of {@code id} has started, for a feed that cannot be asked. Processor-facing, see
     * {@link #register}.
     */
    public void recordCatchingUp(String id) {
        record(id, new CatchingUp(id));
    }

    /**
     * Record that the catch-up of {@code id} finished and it is taking live events, for a feed that cannot be asked.
     * Processor-facing, see {@link #register}.
     */
    public void recordLive(String id) {
        record(id, new Live(id));
    }

    /**
     * Record that the catch-up of {@code id} has returned, so nothing replays it until something starts it again, for a
     * feed that cannot be asked whether it replays. A followed feed that is live is reported {@link Live} whatever this
     * records, see {@link #followFeed}. Processor-facing, see {@link #register}.
     */
    public void recordNotStarted(String id) {
        record(id, new NotStarted(id));
    }

    /**
     * Record that the catch-up of {@code id} failed. Processor-facing, see {@link #register}. A second failure for the
     * same id replaces the first.
     */
    public void recordFailure(String id, Throwable cause) {
        Objects.requireNonNull(id, "id cannot be null");
        Objects.requireNonNull(cause, "cause cannot be null");
        record(id, new Failed(id, cause));
    }

    private void record(String id, CatchupStatus status) {
        Objects.requireNonNull(id, "id cannot be null");
        synchronized (lock) {
            recorded.put(id, status);
        }
    }

    @Override
    public CatchupStatus of(String id) {
        Objects.requireNonNull(id, "id cannot be null");
        final CatchupStatus recordedStatus;
        final Liveness asked;
        final Followed feed;
        synchronized (lock) {
            recordedStatus = recorded.get(id);
            asked = liveness.get(id);
            feed = followed.get(id);
        }
        // Asked outside the lock, since these read a subscription model or a feed and holding this lock across them
        // would tie every reader of this bean to whatever that model or feed synchronizes on.
        if (feed != null) {
            return ofFollowed(id, feed, recordedStatus);
        }
        // A failure wins over anything a model would say. It is terminal, and a model forgets a replay that failed, so
        // asking would report the id as Live.
        if (recordedStatus instanceof Failed) {
            return recordedStatus;
        }
        if (asked == null) {
            return recordedStatus == null ? new Unknown(id) : recordedStatus;
        }
        if (asked.catchingUp().getAsBoolean()) {
            return new CatchingUp(id);
        }
        // Checked after catching up, because a model reports a replay as running: asking this first would report a
        // replay in flight as live.
        return asked.running().getAsBoolean() ? new Live(id) : new NotStarted(id);
    }

    // Live only from the feed, asked now, never from a record an earlier call made. Asked before a failure, since a
    // feed that failed for good never goes live again, and one that is live again after a failure takes live events
    private static CatchupStatus ofFollowed(String id, Followed feed, @Nullable CatchupStatus recordedStatus) {
        if (feed.live().getAsBoolean()) {
            return new Live(id);
        }
        // Asked before a recorded failure, since the feed refuses for good before the call that failed records it
        Throwable permanentFailure = feed.permanentFailure().get();
        if (permanentFailure != null) {
            return new Failed(id, permanentFailure);
        }
        if (recordedStatus instanceof Failed) {
            return recordedStatus;
        }
        return recordedStatus == null || recordedStatus instanceof Live ? new NotStarted(id) : recordedStatus;
    }

    @Override
    public boolean isCaughtUp(String id) {
        return of(id) instanceof Live;
    }

    @Override
    public Map<String, CatchupStatus> all() {
        final LinkedHashSet<String> ids;
        synchronized (lock) {
            ids = new LinkedHashSet<>(liveness.keySet());
            ids.addAll(recorded.keySet());
            ids.addAll(followed.keySet());
        }
        // A LinkedHashMap rather than Map.copyOf, which would drop the registration order this promises.
        Map<String, CatchupStatus> statuses = new LinkedHashMap<>();
        // of(..) rather than a snapshot taken under the lock, so a derived state is read the same way here as it is
        // one id at a time.
        ids.forEach(id -> statuses.put(id, of(id)));
        return Collections.unmodifiableMap(statuses);
    }

    @Override
    public String toString() {
        return "PushCatchupStatus" + all().values();
    }
}
