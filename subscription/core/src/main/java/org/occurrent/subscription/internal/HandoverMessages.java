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

/**
 * The wording shared verbatim by every catch-up-then-live caller, kept in one place so the four call sites
 * (the blocking and reactor projection feeds, and the blocking and reactor push subscription models) cannot drift.
 */
public final class HandoverMessages {

    private HandoverMessages() {
    }

    /**
     * The guard message for a {@code PositionOrderedReader} that does not write positions, so the catch-up cannot
     * replay history in position order.
     */
    public static final String POSITIONED_READER_REQUIRED =
            "The reader does not write positions (writesPosition() returns false), so the catch-up cannot replay history in position order. Supply a reader from a positioned event store.";

    /**
     * The live-buffer overflow message, without the emit-result suffix. Used by the blocking handover engine.
     *
     * @param maxBufferedEvents The configured cap, echoed in the message.
     */
    public static String bufferOverflow(int maxBufferedEvents) {
        return "Live event buffer overflowed during catch-up replay (cap "
                + maxBufferedEvents + "). The history is too large to buffer the live feed across a full replay. "
                + "Rebuild offline from the event store instead of catching up over a live feed.";
    }

    /**
     * The live-buffer overflow message with the {@code Emit result: <result>} suffix, describing the
     * {@code Sinks.EmitResult} that failed the {@code tryEmitNext}. Used by the reactive handover engine, which
     * serves both reactor callers.
     *
     * @param maxBufferedEvents The configured cap, echoed in the message.
     * @param emitResult        The {@code Sinks.EmitResult} (or equivalent) to append.
     */
    public static String bufferOverflow(int maxBufferedEvents, Object emitResult) {
        return bufferOverflow(maxBufferedEvents) + " Emit result: " + emitResult;
    }

    /**
     * Rejects a live payload that could not be handed to the reactive engine's sink because another thread held
     * the sink's serialization claim for longer than the engine is willing to keep offering. Not an overflow, and
     * not a catch-up failure, so it says so rather than telling an operator to rebuild a read model offline.
     * <p>
     * Defence rather than a message anything produces today. The reactive engine takes every offer to the sink
     * from one queue, one thread at a time, so it is the sink's only producer and nothing else can hold that
     * claim.
     */
    public static String concurrentEmission() {
        return "Another thread held the live sink's serialization claim for longer than this engine retries, so "
                + "this event was not handed over. Nothing is broken and nothing overflowed. Offer the event "
                + "again.";
    }

    /**
     * The catch-up-failure message a caller shows once a prior catch-up has failed and it can no longer accept live
     * events, with the caller's own noun ("this projection feed" vs. "this subscription") substituted in.
     *
     * @param noun The noun describing what cannot accept live events, e.g. {@code "projection feed"} or
     *             {@code "subscription"}.
     */
    public static String catchUpFailed(String noun) {
        return "Catch-up failed for this " + noun + ", so it refuses live events rather than acknowledging events "
                + "that nothing folded, and the source keeps redelivering them. Fix the cause, then replace it: a "
                + "subscription by cancelling it and subscribing again, a projection feed by building a new one. "
                + SharedStorageMessages.MARKER_WHEN_SEVERAL_INSTANCES_RUN_IT;
    }

    /**
     * The message a reactor catch-up-then-live caller shows once its catch-up failed because the checkpoint stored under
     * its id is not a catch-up marker, with the caller's own noun substituted in. A cancel deletes that checkpoint, and
     * something else, such as a durable subscription, may still use it, so the message says to cancel only when nothing
     * else does, where {@link #catchUpFailed(String)} says to cancel.
     *
     * @param noun The noun describing what cannot accept live events, e.g. {@code "projection feed"} or
     *             {@code "subscription"}.
     */
    public static String catchUpFailedOnANonMarker(String noun) {
        return "Catch-up failed for this " + noun + ", because the checkpoint stored under its id is not a catch-up "
                + "marker. It refuses live events rather than acknowledging events that nothing folded, and the source "
                + "keeps redelivering them. Replace it with one under a new id. Cancelling a subscription deletes the "
                + "checkpoint stored under its id, so cancel it only when nothing else uses that checkpoint. "
                + SharedStorageMessages.NOT_A_MARKER_WHEN_SEVERAL_INSTANCES_RUN_IT + " "
                + SharedStorageMessages.NEW_ID_WHEN_SEVERAL_INSTANCES_RUN_IT;
    }

    /**
     * The message a reactor catch-up-then-live caller shows once an event its own handler fed it failed to apply after
     * the handler was told it was queued and nobody waited for it, as for one fed during a replay, with the caller's
     * own noun substituted in. The caller refuses live events
     * from then on, the same as after a failed catch-up, so the message names what failed instead.
     *
     * @param noun The noun describing what cannot accept live events, e.g. {@code "projection feed"} or
     *             {@code "subscription"}.
     */
    public static String queuedEventFailed(String noun) {
        return "An event the handler of this " + noun + " fed it failed to apply after it was queued, so it refuses "
                + "live events rather than acknowledging events that nothing folded, and the source keeps redelivering "
                + "them. Fix the cause, then replace it: a subscription by cancelling it and subscribing again, a "
                + "projection feed by building a new one. " + SharedStorageMessages.MARKER_WHEN_SEVERAL_INSTANCES_RUN_IT;
    }

    /**
     * Refuses an event a reactor handler fed its own handover once the events before it form a chain as long as the
     * live buffer cap, each fed from the handler of the one before. The answer to the event at the top of the chain
     * waits for every event below it, so a handler that feeds without end would otherwise leave it waiting for good.
     *
     * @param noun The noun describing what was fed, e.g. {@code "projection feed"} or {@code "subscription"}.
     * @param maxBufferedEvents The cap the chain reached.
     */
    public static String fedChainTooLong(String noun, int maxBufferedEvents) {
        return "The handler of this " + noun + " fed it " + maxBufferedEvents + " events in a row, each from the "
                + "handling of the one before, so it refuses the next one rather than wait for a chain that may not "
                + "end. The event the chain started from is not acknowledged. Fix the handler so that what it feeds "
                + "comes to an end.";
    }

    /**
     * Refuses a live event this handover did not apply because it was stopped before it went live, whether its replay
     * was stopped or no catch-up was left to run. Not a failure, so it says to offer the event again rather than to
     * rebuild anything.
     *
     * @param noun The noun describing what did not apply the event, e.g. {@code "projection feed"}.
     */
    public static String stoppedBeforeApplied(String noun) {
        return "This " + noun + " was stopped before it went live, so it did not apply the event. Do not acknowledge "
                + "it. Offer it again and a later delivery applies it.";
    }

    /**
     * Refuses a live event fed without waiting, the write path of an in-memory event store, while this handover is
     * stopped before it went live. The event is already stored, so it says not to write it again rather than to offer
     * it again.
     *
     * @param noun The noun describing what did not apply the event, e.g. {@code "subscription"}.
     */
    public static String stoppedBeforeBuffered(String noun) {
        return "This " + noun + " was stopped before it went live, so it neither applied the event nor kept it for its "
                + "catch-up. The event is stored, so do not write it again. The next catch-up reads it from the store.";
    }

    /**
     * Refuses a live event because another delivery of the same event was still running, so this call cannot tell
     * whether it will be applied. Only the blocking engine refuses for this reason, since it delivers live events
     * concurrently and turns away a second copy of one it is still delivering.
     *
     * @param noun The noun describing what the event was fed to, e.g. {@code "projection feed"}.
     */
    public static String sameEventStillDelivering(String noun) {
        return "Another delivery of the same event was still running on this " + noun + ", so this call did not apply "
                + "it. Do not acknowledge it. Offer it again and a later delivery applies it or finds it already applied.";
    }

    /**
     * Refuses a live event held during a blocking catch-up whose replay already applied it, when the source call that
     * records that the replay applied it threw. Only that event is refused, and the catch-up goes on.
     *
     * @param noun The noun describing what the event was fed to, e.g. {@code "projection feed"}.
     */
    public static String alreadyAppliedNotRecorded(String noun) {
        return "The replay of this " + noun + " already applied the event, and recording that it did failed. Do not "
                + "acknowledge it. Offer it again and a later delivery records it, while the replay's de-dup cache still "
                + "holds the event.";
    }

    /**
     * Refuses a live event whose caller was interrupted while it waited for a catch-up replay to apply the event.
     *
     * @param noun The noun describing what the event was waiting on, e.g. {@code "projection feed"}.
     */
    public static String interruptedBeforeApplied(String noun) {
        return "Interrupted while waiting for this " + noun + " to apply the event during its catch-up, so it may not "
                + "have been applied. Do not acknowledge it. Offer it again and a later delivery applies it.";
    }

    /**
     * Refuses a live event fed, while the handover is not live, from inside one of its own deliveries or callbacks,
     * such as a replayed or live fold or a source callback. Waiting would wait for a drain, or for a replay to start,
     * that the waiting thread itself holds up.
     *
     * @param noun The noun describing what was fed, e.g. {@code "projection feed"}.
     */
    public static String acceptedFromOwnDelivery(String noun) {
        return "A live event was fed to this " + noun + " from inside one of its own deliveries or callbacks while it "
                + "was not live. It would wait for work this same thread holds up, so it is refused instead. A projection "
                + "that lets this exception escape while it applies a replayed or held event can fail the catch-up for "
                + "good, and this " + noun + " then refuses every later event. " + WHAT_TO_DO_INSTEAD;
    }

    /**
     * Refuses a live event fed and waited on, while the handover is not live, from inside the deliveries or callbacks
     * of another blocking handover. That other handover's catch-up can be waiting for the calling thread, so waiting
     * here can leave two catch-ups each waiting for the other.
     *
     * @param noun The noun describing what was fed, e.g. {@code "projection feed"}.
     */
    public static String acceptedFromAnotherHandover(String noun) {
        return "A live event was fed to this " + noun + " and waited on from inside the handler or a callback of "
                + "another catch-up feed or subscription while this " + noun + " was not live. A catch-up of the other "
                + "one can be waiting for this thread, so the two could wait for each other, and the event is refused "
                + "instead. A handler that lets this exception escape while it applies a replayed or held event can fail "
                + "that catch-up for good, and its feed or subscription then refuses every later event. "
                + WHAT_TO_DO_INSTEAD;
    }

    /**
     * Refuses a live event fed and waited on, while the handover is not live, from a callback that has asked for its
     * catch-up or go-live. That request is queued until the callback returns, so the wait would never end.
     *
     * @param noun The noun describing what was fed, e.g. {@code "projection feed"}.
     */
    public static String acceptedBeforeOwnActivationRan(String noun) {
        return "A live event was fed to this " + noun + " and waited on from a callback that had called catchUp() or "
                + "goLive() on it. That call is queued until the callback returns, so the wait would never end, and the "
                + "event is refused instead. Call catchUp() or goLive() and feed the event after the callback has "
                + "returned.";
    }

    /**
     * The documentation section on what to do with an event one of the two refusals above turned away.
     */
    static final String REFUSED_EVENT_SECTION =
            "https://occurrent.org/docs/layer-0/push-subscription/#writing-a-refused-event-to-the-event-store";

    // Shared by both refusals, which leave what to do with the event to the documentation
    private static final String WHAT_TO_DO_INSTEAD = "Feeding the event from another thread instead can lose it, since "
            + "nothing feeds it again when that call throws. See " + REFUSED_EVENT_SECTION + " for what to do instead.";

    /**
     * Refuses a live event fed through {@code acceptOrDefer(..)} from inside one of the reactive handover's own
     * deliveries or callbacks. That delivery cannot start before the code that fed it returns, so the call could only
     * answer before the event is applied. A projection feed's fold is pointed at {@code acceptAndWait(..)}, and
     * anything else at code it does not run.
     *
     * @param noun The noun describing what was fed, e.g. {@code "projection feed"} or {@code "subscription"}.
     */
    public static String acceptedOrDeferredFromOwnDelivery(String noun) {
        String instead = "projection feed".equals(noun)
                ? "From inside its fold, call acceptAndWait(..) instead."
                : "Feed the event from code this " + noun + " does not run.";
        return "acceptOrDefer(..) was called on this " + noun + " from inside one of its own deliveries or callbacks. "
                + "The event cannot be applied before that code returns, so this call cannot report it as applied, "
                + "and it is refused. " + instead;
    }

    /**
     * Rejects a null replay-to-live de-dup key. The key function is caller-supplied and declared non-null, but nothing
     * enforces that at runtime, and a null reaches {@code BoundedIdCache} as a null element for its eviction queue,
     * which throws a bare {@link NullPointerException} from inside the cache. On the live path that happens after the
     * fold has already run, so the payload is delivered and the pipeline then fails with no indication of the cause.
     */
    public static String dedupKeyRequired() {
        return "The de-dup key function returned null for a payload. It must return a stable non-null id per event, "
                + "since that id is what suppresses the replay-to-live overlap.";
    }

    /**
     * Rejects a non-default {@code StartAt} passed to a catch-up-then-push subscription model. The model replays a
     * projection's history from the beginning, or on the reactor stack after its stored catch-up marker, and then
     * hands over to the live feed, so there is no position for a caller to choose.
     */
    public static final String NON_DEFAULT_START_AT_NOT_SUPPORTED =
            "This subscription model replays a projection's history from the beginning, or on the reactor stack after "
                    + "its stored catch-up marker, and then hands over to the live feed, so a caller-supplied startAt "
                    + "has no position to apply to. "
                    + "Use StartAt.subscriptionModelDefault().";
}
