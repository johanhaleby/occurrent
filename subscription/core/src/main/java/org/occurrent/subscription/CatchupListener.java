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

package org.occurrent.subscription;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;

/**
 * What a subscription model tells a recording projection about its own catch-up
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0132-an-append-has-an-identity-and-read-your-writes-becomes-a-membership-question.md">ADR 132</a>,
 * decision 6).
 * <p>
 * Told rather than asked. A recorder that samples a model has to work out what happened between two of its own
 * readings, and a catch-up that started and finished in between looks like no catch-up at all. Every call here is made
 * by the model that owns the catch-up, at the moment it acts, so there is nothing to work out.
 * <p>
 * {@link #catchupStarted(Object)} and {@link #historyRead(Object)} must return promptly and must not throw. They are
 * made from the thread that registers or runs the catch-up, and an implementation that blocked one would hold up the
 * subscription itself. {@link #alreadyDeliveredByReplay(CloudEvent)} must return promptly too and says its own rule
 * about throwing.
 */
@NullMarked
public interface CatchupListener {

    /**
     * A catch-up has begun and has delivered nothing yet. The projection clears what it recorded before, and records
     * nothing until {@link #historyRead(Object)} for the same {@code episode}.
     * <p>
     * Sent before whatever produces the deliveries exists, so it always precedes the first one.
     *
     * @param episode Identifies this catch-up. Any object whose identity is unique to it, compared by identity and
     *                never interpreted, so it carries no ordering and means nothing beyond which catch-up it is.
     */
    void catchupStarted(Object episode);

    /**
     * The history this catch-up set out to read has been read, and what follows was written since it started. The
     * projection records from here on, because for some of those events this catch-up is the only delivery they get.
     * <p>
     * Ignored for any episode other than the one currently held, which is what stops a catch-up that has lost its
     * subscription from moving its replacement past a history the replacement has not read.
     * <p>
     * A history that a stop, a cancel or a failure cut short is not a history that was read. A model either sends
     * nothing for it, so the next {@link #catchupStarted(Object)} of the subscription supersedes the episode, or sends
     * this once for it before the next catch-up of the subscription replays, as the reactor {@code
     * CatchupThenPushSubscriptionModel} does. Sent that way it means stop waiting for that history and record from
     * here, and the next catch-up's {@code catchupStarted} can follow at once. A history a shutdown cuts short gets no
     * {@code historyRead} either way.
     *
     * @param episode The catch-up whose history has been read, as given to {@link #catchupStarted(Object)}.
     */
    void historyRead(Object episode);

    /**
     * The history read of {@code episode} is about to deliver the first event the model gave up, first in store
     * order. For a given-up event with no readable position, it's sent before the first event of the history read
     * instead. The model gives up the events it holds for a subscription when its buffer is full, or when one arrives
     * while a catch-up replays. Nothing feeds a given-up event again, so this history read is its only delivery.
     * <p>
     * A recording projection records each append it applies from this event on as it applies it, once the clear the
     * catch-up owes has succeeded. A write that fails doesn't fail the replay. The projection keeps that append and
     * the ones after it, its recording poll writes them, and the next catch-up drops them.
     * <p>
     * Only the blocking {@code CatchupThenPushSubscriptionModel} sends this. Must return promptly and must not throw,
     * like {@link #historyRead(Object)}. The default does nothing.
     *
     * @param episode The catch-up whose history read reached the event, as given to {@link #catchupStarted(Object)}.
     */
    default void givenUpEventReached(Object episode) {
    }

    /**
     * The history read of {@code episode} failed and the model reads it again from the beginning, as the same
     * catch-up. A recording projection records nothing in the new read until {@link #givenUpEventReached(Object)}
     * comes again, since the events before that one had a delivery of their own.
     * <p>
     * Only the blocking {@code CatchupThenPushSubscriptionModel} sends this, before it retries a history read that
     * failed on an interrupt. Must return promptly and must not throw, like {@link #historyRead(Object)}. The default
     * does nothing.
     *
     * @param episode The catch-up whose history read is retried, as given to {@link #catchupStarted(Object)}.
     */
    default void historyReadRetried(Object episode) {
    }

    /**
     * A live copy arrived of an event this catch-up's history read already delivered, so the model did not deliver it
     * a second time. This is not a delivery, and nothing here should apply the event again. Where it is sent at all,
     * it is the only chance the projection gets to write down the append that event came from, since the history read
     * wrote nothing down
     * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0137-a-live-payload-the-replay-already-delivered-still-reaches-its-source.md">ADR 137</a>).
     * The history read delivering the event does not mean the projection applied it, since a projection can skip an
     * event, so a recording projection writes the append down only when the history read applied an event of it.
     * <p>
     * Not every catch-up model sends this. ADR 137 covers the push handover, and only
     * {@code CatchupThenPushSubscriptionModel} (blocking and reactor) is that handover. It holds the live copy in a
     * cache the history read shares, finds it there, and calls this instead of delivering it again. The stream and DCB
     * catch-up models (blocking and reactor) run no such handover. They suppress the live copy against their own
     * cache and never call this at all, so a recording projection behind one of them does not learn of that append
     * through this call and, having nowhere else to learn of it either, never records it. Its
     * {@code waitUntilApplied} for such an append times out rather than returning.
     * <p>
     * Sent only after {@link #historyRead(Object)}, and only for an event the history read itself delivered. An event
     * an earlier live delivery already handled is not sent here, because that delivery wrote down what it owed. It
     * can be sent again for a further copy the source offers, so an implementation records rather than counts.
     * <p>
     * Where this is sent at all it is the only chance the append gets, so a failed write can't just be swallowed. A
     * recording projection doesn't throw for one. It keeps the append, and its recording poll writes it once the store
     * answers. Unlike the two calls above, an implementation of your own may throw here, and what a thrown exception
     * reaches is whatever the model does with a failed delivery at that moment, an
     * event's own failed acknowledgement or, on the reactor model, the catch-up itself, and never an acknowledgement
     * of the event. The blocking model is the exception for an event it held during its catch-up. An event store that
     * pushes its writes, such as the in-memory one, fed it that event and took it as handled when it was held, and
     * nothing offers it again, so a throw for it is logged as a warning and the catch-up goes on. It still
     * has to return promptly, since it runs on a thread the subscription needs back. The default does nothing, which
     * is what a listener that records nothing per event wants.
     *
     * @param event The event that was not delivered a second time.
     */
    default void alreadyDeliveredByReplay(CloudEvent event) {
    }
}
