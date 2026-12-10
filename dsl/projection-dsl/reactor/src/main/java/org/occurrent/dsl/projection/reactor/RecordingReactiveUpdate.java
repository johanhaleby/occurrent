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

package org.occurrent.dsl.projection.reactor;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.atomic.AtomicReference;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.projection.AppliedAppendRecorder;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.projection.internal.AppliedAppendRecording;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.function.BiFunction;

import static java.util.Objects.requireNonNull;

/**
 * The reactive update {@link Projections#recordingAppliedAppends(BiFunction, String, AppliedAppendStore)}
 * builds
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>).
 * Applies the wrapped update and then, once it completes, records the delivered event's append id, so the recorded
 * membership never claims state the delegate has not actually written yet. Nothing is recorded for a delegate that
 * reports skipping the event, {@link CoalescingMaterializedUpdate} when its id mapper resolves to no key, since such
 * an event never changed the read model this recording claims to describe.
 * <p>
 * {@link AppliedAppendStore} is a blocking-shaped interface, so recording an applied event hops to
 * {@link Schedulers#boundedElastic()}, the same precedent {@code RecordingReactiveUpdate} used for the withdrawn
 * position-based design (commit {@code 0f3980c20^}). The delegate this class wraps is caller-supplied and nothing
 * guarantees it completes off a non-blocking thread, so a delegate finishing on a Reactor Netty event loop would
 * otherwise make the blocking store call throw. {@link AppliedAppendRecording#cannotPossiblyRecord(EventMetadata)}
 * runs inline, on whatever thread that is, before the hop, since it never touches {@code store} and answers
 * {@code false} rather than waiting whenever it cannot decide safely from there.
 * <p>
 * Implements {@link ReactiveReplayAware} and forwards every lifecycle call to the delegate when it is one too.
 * {@link #replayStarted()} and {@link #replayAbandoned()} are plain bookkeeping, void signals the driving engine
 * never awaits, so neither touches {@code store} and neither needs a thread hop. {@link #replayCompleted()} does
 * touch {@code store}, retrying a clear the replay may have left owed, hopped to {@link Schedulers#boundedElastic()}
 * after the delegate's own completion, since it is the one lifecycle {@code Mono} this class's driving engine
 * actually awaits.
 * <p>
 * Three callbacks are the exception, and no hop is done for any of them here, because each returns {@code void} or
 * {@code boolean} rather than a {@code Mono} this class could hop inside. {@link #retryPendingClear()} and
 * {@link #pollForClear()} are the {@link AppliedAppendRecorder} hooks a poller drives, and
 * {@link #alreadyDeliveredByReplay(CloudEvent)} is the one a subscription model calls with the event its replay
 * already delivered. Each of the three can touch {@code store}, and none of them always does, since the two hooks
 * do nothing when no clear is owed and no append is kept, and the replay callback skips an event it has no append id
 * for. None of them, and no {@code Mono} this class returns, fails for a store call that failed, since a write that
 * fails keeps its append for {@link #pollForClear()} to write. All three run on
 * whichever thread invokes them, so that thread has to be {@link Schedulers#boundedElastic()} or another reserved
 * for blocking work, because the caller cannot tell in advance which invocation is the one that blocks. Occurrent's own
 * catch-up model already calls the third from one, and a composition of your own owns that choice for all three.
 */
@NullMarked
public final class RecordingReactiveUpdate<E> implements BiFunction<EventMetadata, E, Mono<Void>>, ReactiveReplayAware, AppliedAppendRecorder {

    private final BiFunction<EventMetadata, E, Mono<Void>> delegate;
    private final AppliedAppendRecording recording;
    // The replay a pull feed is currently driving. Taken rather than read when that replay ends, so a second
    // ending sends nothing and an ending that arrives with no replay in flight sends nothing either.
    private final AtomicReference<@Nullable Object> feedEpisode = new AtomicReference<>();

    RecordingReactiveUpdate(BiFunction<EventMetadata, E, Mono<Void>> delegate, String projectionId, AppliedAppendStore store) {
        this.delegate = requireNonNull(delegate, "delegate cannot be null");
        this.recording = new AppliedAppendRecording(projectionId, store);
    }

    @Override
    public Mono<Void> apply(EventMetadata metadata, E event) {
        return applyDelegate(metadata, event).flatMap(wasApplied -> {
            if (!wasApplied) {
                return Mono.empty();
            }
            recording.applied(metadata);
            return recordOnBoundedElastic(metadata);
        });
    }

    // The unchecked cast is safe: only a CoalescingMaterializedUpdate<?, E, ?> for this same E ever implements
    // SkippableUpdate<E>, since it is package-private and delegate's own generic parameter already fixes E.
    @SuppressWarnings("unchecked")
    private Mono<Boolean> applyDelegate(EventMetadata metadata, E event) {
        if (delegate instanceof SkippableUpdate<?> skippable) {
            return ((SkippableUpdate<E>) skippable).applyReportingWhetherApplied(metadata, event);
        }
        return delegate.apply(metadata, event).thenReturn(true);
    }

    // Checked here, off the hop, so the overwhelming majority of deliveries to a long-lived projection, applied
    // outside a catch-up with nothing owed to the store, never reach boundedElastic at all.
    private Mono<Void> recordOnBoundedElastic(EventMetadata metadata) {
        if (recording.cannotPossiblyRecord(metadata)) {
            return Mono.empty();
        }
        return Mono.<Void>fromRunnable(() -> recording.recordIfReady(metadata)).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public void catchupStarted(Object episode) {
        recording.catchupStarted(episode);
    }

    @Override
    public void historyRead(Object episode) {
        recording.historyRead(episode);
    }

    // The two overloads are the same fact reaching this update from the two compositions that can produce it. A
    // subscription model holds this as a CatchupListener and has a CloudEvent, a pull feed holds it as a
    // ReactiveReplayAware and has whatever metadata the live copy carried (ADR 137). Both record only an append the
    // replay applied an event of, since the replay delivering an event says nothing about whether it was applied.
    //
    // Only the pull-feed overload forwards. A delegate's replay lifecycle is driven by that feed and by nothing else,
    // so forwarding the subscription-model overload would hand a delegate a call from a lifecycle it never sees,
    // which is why catchupStarted and historyRead do not forward either.
    @Override
    public void alreadyDeliveredByReplay(CloudEvent event) {
        EventMetadata metadata = EventMetadata.from(event);
        if (recording.appliedByReplay(metadata)) {
            recording.recordIfReady(metadata);
        }
    }

    @Override
    public Mono<Void> alreadyDeliveredByReplay(EventMetadata metadata) {
        Mono<Void> delegateCall = delegate instanceof ReactiveReplayAware replayAware
                ? replayAware.alreadyDeliveredByReplay(metadata)
                : Mono.empty();
        return delegateCall.then(Mono.defer(() -> recording.appliedByReplay(metadata) ? recordOnBoundedElastic(metadata) : Mono.empty()));
    }

    @Override
    public void retryPendingClear() {
        recording.retryPendingClear();
    }

    @Override
    public boolean pollForClear() {
        return recording.pollForClear();
    }

    // The replay lifecycle a pull feed drives, mapped onto the two catch-up signals. The feed does not mint an
    // episode, so one is minted here, which is the same thing once per replay it starts. Both signals are I/O-free,
    // so neither needs a scheduler hop.
    @Override
    public void replayStarted() {
        if (delegate instanceof ReactiveReplayAware replayAware) {
            replayAware.replayStarted();
        }
        Object started = new Object();
        feedEpisode.set(started);
        recording.catchupStarted(started);
    }

    @Override
    public Mono<Void> replayCompleted() {
        Mono<Void> delegateCompletion = delegate instanceof ReactiveReplayAware replayAware ? replayAware.replayCompleted() : Mono.empty();
        return delegateCompletion.then(Mono.<Void>fromRunnable(() -> {
            Object started = feedEpisode.getAndSet(null);
            if (started != null) {
                recording.historyRead(started);
            }
            // A feed is not polled, so nothing else would retry a clear its replay left owed. This one call does
            // reach the store, which is why it keeps the hop the signals themselves no longer need.
            recording.retryPendingClear();
        }).subscribeOn(Schedulers.boundedElastic()));
    }

    @Override
    public void replayAbandoned() {
        if (delegate instanceof ReactiveReplayAware replayAware) {
            replayAware.replayAbandoned();
        }
        // The history read is over even though it was cut short, and a pull feed goes on delivering live events to
        // this same fold afterwards, which are applied and are recorded. The clear the replay owed stays owed.
        // A subscription model has no such call. It either lets the next catchupStarted of the id supersede the episode
        // or, as the reactor push model does, sends historyRead for it before the next catch-up replays.
        Object started = feedEpisode.getAndSet(null);
        if (started != null) {
            recording.historyAbandoned(started);
        }
    }
}
