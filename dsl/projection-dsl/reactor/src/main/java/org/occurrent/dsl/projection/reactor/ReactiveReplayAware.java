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

import org.occurrent.cloudevents.EventMetadata;
import reactor.core.publisher.Mono;

/**
 * The reactive twin of the blocking view DSL's {@code ReplayAware}
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0110-a-replay-tells-the-view-where-it-begins-and-ends.md">ADR 110</a>).
 * It cannot live beside the blocking capability in {@code dsl/view-dsl}, because that module carries no reactor
 * dependency.
 * <p>
 * A view that does not implement this interface is never told anything and keeps writing through per event. Whoever
 * drives a replay probes for it with an {@code instanceof} check at the point of need.
 * <p>
 * The callbacks run only for a replay from the beginning, which a catch-up does when no catch-up marker is stored. A
 * catch-up that resumes after a stored marker delivers its events the way live events are delivered, with none of
 * these callbacks, so a view that rebuilds itself between {@link #replayStarted()} and {@link #replayCompleted()} sees
 * a rebuild only when it gets one.
 * <p>
 * Only {@link #replayCompleted()} returns a {@link Mono}: it is the one call the driving engine actually awaits,
 * chained before the catch-up marker is recorded, so an implementation that buffers can make that write asynchronous.
 * {@link #replayStarted()} and {@link #replayAbandoned()} are plain signals the engine calls inline on its own worker
 * thread and never waits on, the same shape the blocking twin uses for all three methods.
 * <p>
 * {@link #replayCompleted()} must complete before the replay's driver stores its catch-up marker, so an implementation
 * that buffers must have written every buffered update by the time the returned {@link Mono} completes.
 * A {@link Mono} that errors here fails the whole catch-up, exactly as a failed write inside the per-event fold does
 * today.
 */
public interface ReactiveReplayAware {

    /** A catch-up replay is about to start delivering events to this view. */
    void replayStarted();

    /**
     * The replay finished delivering every event; anything buffered since {@link #replayStarted()} must be written
     * before the returned {@link Mono} completes, because the driver can store the catch-up marker afterwards. Before
     * it does, it folds the events this call, {@link #replayStarted()} and the replayed folds fed it. When one of those
     * fails or is refused, the catch-up fails and stores no marker, see
     * {@link CatchupProjectionFeed#catchUp()}.
     */
    Mono<Void> replayCompleted();

    /**
     * The replay was stopped before it finished. Anything buffered since {@link #replayStarted()} must be discarded
     * rather than written, since the replay that would have produced a complete batch never finished and stored no
     * catch-up marker. Must not throw, since a failure here must not mask whatever the replay was already
     * unwinding from.
     * <p>
     * Also called after a {@link #replayStarted()} that threw, which can have got part way, so this has to work
     * whatever that call left behind.
     */
    void replayAbandoned();

    /**
     * A live copy arrived of an event the replay already delivered to this view, so the feed did not deliver it a
     * second time, and nothing here should apply it again. This is the only chance a recording view gets to write
     * down the append the event came from
     * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md">ADR 137</a>).
     * The replay delivering the event does not mean the view applied it, since a projection can skip an event, so a
     * recording view writes the append down only when its replay applied an event of it.
     * <p>
     * Sent only after {@link #replayCompleted()}, and only for an event the replay itself delivered. An event an
     * earlier live delivery already handled is not sent here, because that delivery did all of it. It can be sent
     * again for a further copy the feed is offered, so an implementation records rather than counts.
     * <p>
     * For an event a listener fed, a {@link Mono} that errors here errors that event's own acknowledgement rather than
     * the catch-up, so the source offers the event again. While the catch-up folds an event fed from the fold of a
     * replayed event, or from {@link #replayStarted()} or {@link #replayCompleted()}, an error here for that event
     * fails the catch-up instead, and no marker is written. The default emits nothing.
     *
     * @param metadata What the feed knows about the event that was not delivered a second time. Empty when the live
     *                 copy arrived through {@code acceptAndWait(E)} or {@code acceptOrDefer(E)}, which carry no
     *                 metadata, and there is then no append to write down.
     */
    default Mono<Void> alreadyDeliveredByReplay(EventMetadata metadata) {
        return Mono.empty();
    }
}
