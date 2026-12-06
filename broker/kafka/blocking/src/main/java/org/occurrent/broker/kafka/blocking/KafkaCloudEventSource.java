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

package org.occurrent.broker.kafka.blocking;

import io.cloudevents.CloudEvent;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.jspecify.annotations.Nullable;
import org.occurrent.broker.api.blocking.DeliveryFailurePolicy;
import org.occurrent.broker.api.blocking.DestinationResolver;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;
import org.occurrent.broker.kafka.blocking.internal.KafkaBuildTeardown;
import org.occurrent.filter.Filter;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadFactory;
import java.util.function.Predicate;

import static java.util.Objects.requireNonNull;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;

/**
 * Feeds a Kafka topic into a {@link PushSubscriptionModel}, the CloudEvent-level consume side ADR 133 decision 1
 * describes. Rebuilds each record as a {@link CloudEvent} through {@link KafkaCloudEventMapper}, hands it to
 * {@link PushSubscriptionModel#acceptOrDefer(CloudEvent)}, and commits only once the {@link RoutingOutcome}
 * that call returns says the event was actually consumed.
 * <p>
 * <strong>Holds a {@link PushSubscriptionModel}, never a {@link CatchupThenPushSubscriptionModel}</strong>, for the
 * same reason {@code RabbitMqCloudEventSource} does. ADR 133 decision 1 is explicit that a source feeds the live
 * model, not the catch-up wrapper in front of it.
 * <p>
 * <strong>Acknowledgement.</strong> A record for which {@code acceptOrDefer(...)} throws (a handler
 * exception, or a subscription filter that failed to evaluate) goes through the failure policy below, and its offset
 * is committed only once a {@link DeliveryFailurePolicy#PARK} of it is confirmed. A normal return is decided by
 * {@link RoutingOutcome#disposition()} alone, so this source stages a record's offset for the next commit exactly
 * when {@link RoutingOutcome#mayAcknowledge()} answers true for the outcome.
 * {@link RoutingOutcome.Disposition#HOLD} seeks back and paces the record rather than sending it through a failure
 * policy, see below, and {@link RoutingOutcome.Disposition#STOP} stops this source for good, also below.
 * {@link RoutingOutcome#NOT_DELIVERABLE}, a refusal the model does not promise is permanent, goes through the
 * failure policy like an exception. For those failures this source's configured
 * {@link DeliveryFailurePolicy} applies, {@link DeliveryFailurePolicy#REDELIVER} (the default) seeks the consumer
 * back to this record's offset,
 * {@link DeliveryFailurePolicy#PARK} republishes to a parking destination and only once that publish is confirmed
 * treats this record as resolved, exactly as a delivered one. A normal return with {@link RoutingOutcome#DEFERRED},
 * a {@link CatchupThenPushSubscriptionModel} wrapping {@code model} still replaying or draining, say, also never
 * commits, but always seeks the consumer back the same way {@code REDELIVER} does, bypassing
 * {@link DeliveryFailurePolicy} entirely, since nothing here is broken, only not ready yet, and {@code PARK} exists for
 * failures, not for pacing.
 * <p>
 * <strong>One dedicated thread owns the {@code Consumer} end to end</strong>, unlike {@code RabbitMqCloudEventSource}'s
 * split between a scheduler thread and an AMQP callback thread. A Kafka {@code Consumer} is not thread-safe, so this
 * source runs one loop, on one thread, that polls, decides the coarse lifecycle gate, feeds the model, and commits.
 * {@link Builder#pollTimeout(Duration)}'s own javadoc explains why one setting serves both the poll bound and the
 * lifecycle recheck cadence.
 * <p>
 * <strong>Consumes nothing before its ready is accepted.</strong> {@link Builder#build()} starts the loop thread
 * before it calls {@link PushSubscriptionModel#liveFeedReady()}, and the loop waits before its first poll until that
 * call was accepted. A source whose call the model refuses never polls, so it takes no record and commits nothing, and
 * its loop thread closes the {@code Consumer}.
 * <p>
 * <strong>Only the loop thread itself ever closes the {@code Consumer}.</strong> {@link #close()} sets the running
 * flag, calls {@code wakeup()} (the one {@code Consumer} method Kafka documents as safe to call from another
 * thread), and waits for the loop thread to finish, but the actual {@code Consumer.close()} call happens inside the
 * loop thread's own {@code finally} block once its loop exits, never on the caller's thread. A caller thread closing
 * the {@code Consumer} while the loop thread might still be inside a poll, a handler, or a commit would violate
 * Kafka's single-thread-access contract. The cost of that is that {@link #close()} can return before the
 * {@code Consumer} is actually closed, if the loop thread is still busy past its join wait, most often a slow
 * handler. The loop thread closes it as soon as that work finishes and the loop notices the running flag is false.
 * <p>
 * <strong>Commit batching, and what a crash costs.</strong> Every record in one {@code poll()} batch that resolves
 * (delivered, filtered, or a confirmed park) stages {@code record.offset() + 1} for its partition. One
 * {@code commitSync(Map)} call commits every partition that made progress once the whole batch is walked, never the
 * no-argument form. A crash between processing a poll's records and that batch commit redelivers whatever prefix of
 * that poll's records already resolved but was not yet committed. That is a replay of already-succeeded work, not a
 * skip. At-least-once delivery already requires every handler here to tolerate a repeat, and the batching only
 * changes how much of a poll gets redelivered after a crash, never whether an unresolved record could be skipped. A
 * {@code commitSync} failure Kafka itself marks retriable (a broker outage, most often) is retried with exponential
 * backoff, attempts uncapped, until it succeeds or this source closes, the same retry shape
 * {@code KafkaCloudEventSink} uses for a publish. A crash during that retry leaves the offset exactly as uncommitted
 * as an ordinary crash would, so redelivery covers it. Nothing is acknowledged or skipped because a commit was being
 * retried. A non-retriable commit failure (the consumer fenced out of its group, for example), or a
 * {@link Builder#commitRetryStrategy(RetryStrategy)} narrower than the default exhausting its own attempts, is
 * logged and this source tries again on a later commit, without seeking anything back first. Every partition's
 * position is already exactly where it should be once the batch is fully walked, past the last record this batch
 * actually handled, so the records a later commit would cover are precisely the ones already delivered, and a
 * rewind here would only redeliver the whole batch again on every poll for as long as the commit keeps failing,
 * forever under a persistent failure, for no safety this source does not already have. A throw from inside the
 * per-record loop itself is different, and does rewind, since it means some record in this batch, on this
 * partition or one the loop had not reached yet, was never handled at all while {@code poll()} had already
 * advanced every partition's position regardless.
 * <p>
 * <strong>Per-partition failure isolation.</strong> A record that does not resolve makes the consumer {@code seek}
 * back to that record's offset and this source stops processing that partition's remaining records for this poll,
 * so a later record in the same partition is never committed past the one that failed. Other partitions in the same
 * poll are unaffected, since their offsets are independent. A partition that seeks back this way is also paused for
 * roughly {@link Builder#pollTimeout(Duration)} before this source fetches from it again, so a record that keeps
 * failing is retried at that pace rather than at traffic rate, and a healthy partition committing offsets in the
 * same poll is never throttled down to a failing sibling's speed to get it.
 * <p>
 * <strong>Coarse lifecycle.</strong> Before every poll, this source reads {@link PushSubscriptionModel#subscriptionIds()}
 * and {@link PushSubscriptionModel#isRunning(String)} and pauses or resumes its own assignment to match, fetching
 * records while the model has a running subscription and not fetching otherwise. This is deliberately coarse, a small
 * delay either way is harmless, and it exists so this source never feeds a stopped or paused model, which per ADR 85
 * and ADR 104 drops the event rather than holding it. {@code poll()} still runs while paused, since a paused consumer
 * has to keep polling to heartbeat and complete rebalances. Kafka simply returns no records for paused partitions.
 * Never used to decide a single record. That decision comes from the {@link RoutingOutcome} above. Pausing can only
 * pause an assignment that already exists, and the assignment itself is only created by a {@code poll()} call, so a
 * fresh {@code Consumer}'s very first fetch can still return records before pausing has ever had a chance to apply.
 * When that happens this source seeks every affected partition back to the earliest record that poll returned,
 * rather than silently dropping what it already fetched but was never entitled to feed the model. The same recheck
 * also reads {@link Builder#readinessSource(Predicate)} for the subscription id, {@code true} by default, so this
 * source fetches less often while a {@link CatchupThenPushSubscriptionModel} wrapping {@code model} is still
 * replaying or draining into it, cutting down on how often the per-partition throttle below has to absorb a
 * {@link RoutingOutcome#DEFERRED} seek-back. Pacing only: {@link RoutingOutcome#DEFERRED} is what keeps this source
 * correct with no {@code readinessSource} configured at all, just noisier. This is independent of, and layered
 * underneath, the per-partition throttle below, which pauses only a poisoned partition. This gate pauses the whole
 * assignment instead, the same as the running check above. See {@link Builder#readinessSource(Predicate)} for how
 * to wire it.
 * <p>
 * <strong>{@link RoutingOutcome#UNAVAILABLE} is paced like {@code DEFERRED}, never sent through
 * {@link DeliveryFailurePolicy}.</strong> That outcome says nothing was in a position to be asked, the sole
 * subscription paused, the model not running, or nothing registered at all, and it never comes with an exception.
 * An earlier revision of this source re-read {@link PushSubscriptionModel#subscriptionIds()} and
 * {@link PushSubscriptionModel#isRunning(String)} at this point to tell that state apart from a genuine failure
 * reported the same way. Since {@link #shouldConsume()} is only read once before each {@code poll()}, not per
 * record, that re-read could answer differently than the outcome it was meant to explain, a subscription resumed or
 * paused again from inside a handler mid-batch landing between the two. Paced identically to {@code DEFERRED}
 * unconditionally instead, with no re-read. This source seeks back and throttles the partition, rather than
 * applying {@code PARK} or {@code REDELIVER} to a record nothing is actually wrong with.
 * <p>
 * <strong>A permanently failed catch-up stops this source, it does not commit or redeliver into it.</strong> A
 * {@link CatchupThenPushSubscriptionModel} wrapping {@code model} whose replay has permanently failed refuses every
 * later live event before attempting any dispatch, and an event whose handler throws a {@link RuntimeException}
 * after that failure. {@code acceptOrDefer(...)} returns either refusal as {@link RoutingOutcome#REFUSED}, unless
 * the subscription was cancelled or the model shut down while the call ran. No other refusal returns that outcome,
 * so this source decides on it alone. A handler whose own catch-up is fine and that reached into some other
 * permanently failed engine throws instead, and goes through {@link DeliveryFailurePolicy} like any other handler
 * failure.
 * <p>
 * On {@link RoutingOutcome#REFUSED} this source logs at error once and stops the poll loop for good, leaving the
 * triggering record's offset uncommitted so it is refetched by the next consumer in this group once the wrapper's
 * catch-up is fixed and restarted, rather than being parked or redelivered forever into the same permanent refusal.
 * <p>
 * A permanent stop, decided inside {@link #handleRecord} on {@code REFUSED} or the record-level {@code STOP} below,
 * also cuts this poll short rather than finishing it out. This source stops offering the rest of the batch to the
 * model, rewinding every partition it had not yet reached back to its own earliest fetched record instead of
 * walking each one into a refusal that would only repeat. Whatever this batch already resolved before the stop, on
 * this partition or any other, is still committed.
 * <p>
 * An {@link Error}, or a checked exception thrown without being declared, from anything the poll loop calls (a
 * handler, a filter, a push observer, the {@code readinessSource}, the parking producer or the {@code Consumer}
 * itself) also stops this source for good. The one exception is an {@link AssertionError} from a filter or a
 * handler, which goes through the {@link DeliveryFailurePolicy} like a {@code RuntimeException}. Nothing further is
 * committed, the {@code Consumer} leaves its group even under static membership, and the throwable is rethrown on
 * the loop thread.
 * <p>
 * <strong>Ordering.</strong> A partitioned topic gives no global order. Two events on different partitions can be
 * processed in either order by this source, whatever their publish order was. Events for one stream stay in order
 * against each other only when the publisher keyed by stream id onto one partition, which
 * {@code KafkaSharedTopicDestinationResolver} (the shipped default) does. A projection that accumulates state per
 * stream is fine under that default. One that depends on order across streams is not, and needs a single partition or a
 * different feed.
 */
public final class KafkaCloudEventSource implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaCloudEventSource.class);

    private final KafkaConsumer<String, byte[]> consumer;
    private final PushSubscriptionModel model;
    private final Duration pollTimeout;
    private final Duration closeTimeout;
    private final RetryStrategy commitRetryStrategy;
    private final KafkaDeliveryFailureAction failureAction;
    private final Predicate<String> readinessSource;
    private final Thread loopThread;
    // The loop waits here before its first poll until build() admits or abandons this source
    private final KafkaAdmissionGate admission = KafkaAdmissionGate.pending();
    // Completed by the loop thread when its consumer close returned or threw, before the parking producer's close
    // starts. Empty for a close that returned. Read by build() after an abandon
    private final CompletableFuture<Optional<Throwable>> consumerCloseReport = new CompletableFuture<>();

    // Touched only by the loop thread. A partition this batch seeked back to (a poison record) is paused here
    // until its own deadline, System.nanoTime() plus pollTimeout, rather than the whole loop sleeping for
    // pollTimeout regardless of which partitions actually staged something. System.nanoTime() rather than
    // currentTimeMillis(), so a wall-clock correction can never leave a paused partition paused far past
    // pollTimeout. A partition still flowing normally is never held up by a poison record on a different one. See
    // reconcilePauseResume(boolean) and processBatch(...).
    private final Map<TopicPartition, Long> throttledUntilNanos = new HashMap<>();

    // Set by close() to System.nanoTime() + closeTimeout, Long.MAX_VALUE until then. System.nanoTime() rather than
    // currentTimeMillis(), so a wall-clock correction after close() can never let remainingCloseBudget() outlive
    // what close() actually promised. Lets the loop thread bound its own WakeupException commit retry in
    // commitWithRetry(...) to what remains of that wait, rather than blocking on a bare commitSync(Map) past
    // closeTimeout. See that method's own comment.
    private volatile long closeDeadlineNanos = Long.MAX_VALUE;

    private volatile boolean running = true;
    // Set from the loop thread itself, inside handleRecord on a permanently failed catch-up, or in runLoop when an
    // Error or an undeclared checked exception ends the loop. Checked in shouldConsume() so this source never
    // resumes fetching once it has stopped, and in runLoop's finally to close with LEAVE_GROUP. running is also set
    // false in both places, which is what actually ends the loop, see the class javadoc.
    private volatile boolean permanentlyStopped = false;

    // Kept with this signature for the tests that construct a source by reflection
    private KafkaCloudEventSource(KafkaConsumer<String, byte[]> consumer, PushSubscriptionModel model,
                                   Duration pollTimeout, Duration closeTimeout, RetryStrategy commitRetryStrategy,
                                   KafkaDeliveryFailureAction failureAction, String groupId, Predicate<String> readinessSource) {
        this(consumer, model, pollTimeout, closeTimeout, commitRetryStrategy, failureAction, readinessSource,
                defaultLoopThreadFactory(groupId));
    }

    private KafkaCloudEventSource(KafkaConsumer<String, byte[]> consumer, PushSubscriptionModel model,
                                   Duration pollTimeout, Duration closeTimeout, RetryStrategy commitRetryStrategy,
                                   KafkaDeliveryFailureAction failureAction, Predicate<String> readinessSource,
                                   ThreadFactory loopThreadFactory) {
        this.consumer = consumer;
        this.model = model;
        this.pollTimeout = pollTimeout;
        this.closeTimeout = closeTimeout;
        this.commitRetryStrategy = commitRetryStrategy;
        this.failureAction = failureAction;
        this.readinessSource = readinessSource;
        this.loopThread = requireNonNull(loopThreadFactory.newThread(this::runLoop), "the loop thread cannot be null");
    }

    private static ThreadFactory defaultLoopThreadFactory(String groupId) {
        return runnable -> {
            Thread thread = new Thread(runnable, "kafka-cloudevent-source-" + groupId);
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * A {@code commitSync} failure Kafka itself marks retriable is retried under this by default, attempts
     * uncapped, until it succeeds or this source closes. The same shape {@code KafkaCloudEventSink} uses for a
     * publish, see the class javadoc's commit-batching paragraph for what a crash during that retry costs, and
     * {@link Builder#commitRetryStrategy(RetryStrategy)} for how to replace it.
     */
    private static RetryStrategy defaultCommitRetryStrategy() {
        return RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f)
                .retryIf(throwable -> throwable instanceof RetriableException);
    }

    /**
     * @param consumerConfig Kafka consumer configuration, {@code bootstrap.servers} and {@code group.id} at
     *                       minimum. Read once, at {@link Builder#build()}, to construct and own this source's own
     *                       {@code Consumer}. Refused when {@code group.id} is absent, and when
     *                       {@code enable.auto.commit} is anything other than exactly {@code "false"}, per ADR 133,
     *                       since seeking only works if nothing else commits. {@code auto.offset.reset} defaults to
     *                       {@code "earliest"}. A partition the group has no committed offset for, or whose committed
     *                       offset the topic no longer holds, then starts at the oldest record the topic still holds
     *                       rather than at its end, so a new group does not miss a record published while it joins. A
     *                       group whose committed offsets expired or were deleted therefore reads every record the
     *                       topic still holds again, including those it already handled. A value set here wins.
     *                       {@code "latest"} instead skips every record published before the first poll fixes the
     *                       position, and that poll comes after this source's {@code liveFeedReady()} was accepted.
     *                       {@code "by_duration:<duration>"}, with an ISO-8601 duration such as {@code "PT1H"}, starts
     *                       such a partition at the first record no older than that duration at the moment the
     *                       position is reset, which for a new group is that same first poll. Every older record is
     *                       skipped. Behind a catch-up that includes an event stored after the catch-up read the event
     *                       store and published more than that duration before the reset. Either value is a scope the
     *                       caller chooses over the default, so keep {@code "earliest"} when a catch-up is in front
     *                       and no event may be skipped. {@code "none"} makes every poll throw while the group has no
     *                       committed offset for a partition. This source then logs a warning and polls again after
     *                       {@link Builder#pollTimeout(Duration)}, and delivers nothing until the group has one.
     * @param model          The live model this source feeds. Never a {@link CatchupThenPushSubscriptionModel}, see
     *                       the class javadoc.
     */
    public static Builder builder(Map<String, Object> consumerConfig, PushSubscriptionModel model) {
        return new Builder(consumerConfig, model);
    }

    private void runLoop() {
        try {
            if (!admission.awaitDecision()) {
                // Abandoned by build(), so the consumer polls nothing and the finally closes it on this thread
                running = false;
                return;
            }
            while (running) {
                try {
                    boolean shouldConsume = shouldConsume();
                    reconcilePauseResume(shouldConsume);
                    ConsumerRecords<String, byte[]> records;
                    try {
                        records = consumer.poll(pollTimeout);
                    } catch (WakeupException e) {
                        continue; // running is re-checked at the top of the loop. False here means close() woke it up to exit.
                    }
                    if (records.isEmpty()) {
                        continue;
                    }
                    if (!shouldConsume) {
                        // reconcilePauseResume(...) above can only pause an assignment that already exists, and the
                        // very first poll() of a fresh Consumer is what creates that assignment in the first place. A
                        // record fetched in that same call, before pause has ever had a chance to apply, must not be
                        // silently dropped, since poll() already advanced this Consumer's own read position past it.
                        // Without a seek back here it would never be offered to this source again, without ever
                        // having been committed either. Rewinding every affected partition to its earliest fetched
                        // record undoes that advance, so the next poll() (once genuinely paused) simply refetches it.
                        seekToEarliestFetched(records);
                        continue;
                    }
                    processBatch(records);
                } catch (RuntimeException e) {
                    // A commitSync failure, retriable or not, is already handled inside processBatch and never
                    // reaches here. This catches everything else, poll() itself throwing (an authentication error,
                    // most notably) or a throw from the per-record loop (already rewound by processBatch before
                    // rethrowing), so one bad iteration never kills the only consume thread. The next poll retries
                    // from wherever the Consumer's own position and this source's seeks left it, which is safe
                    // exactly the way a crash mid-iteration already has to be, see the class javadoc's
                    // commit-batching paragraph. Backs off for pollTimeout first, since a persistent poll()
                    // failure would otherwise spin this loop as fast as the JVM allows instead of at the cadence
                    // every other path through this loop already keeps to.
                    if (e instanceof InterruptException) {
                        // Cleared so the next poll() can succeed. Kafka sets the interrupt flag again when it throws
                        // this, so otherwise every later poll() throws it too and the sleep below returns at once.
                        clearStrayInterrupt("the next poll()");
                    }
                    if (running) {
                        log.warn("The Kafka consume loop for group \"{}\" failed this iteration. Retrying after pollTimeout.",
                                consumer.groupMetadata().groupId(), e);
                        sleepUninterruptibly(pollTimeout);
                    }
                }
            }
        } catch (Throwable e) {
            // An Error, or a checked exception thrown without being declared, gets past the catch above and ends
            // this thread. Stopping for good makes the close below leave the group, so a static member frees its
            // partitions now instead of after session.timeout.ms. Nothing further is committed.
            // This also leaves the group when close() had already asked for an ordinary close. A restarting static
            // member then triggers one rebalance, which is intended, since the next consumer resumes from the same
            // committed offset either way.
            permanentlyStopped = true;
            running = false;
            log.error("The Kafka consume loop for group \"{}\" failed outside this source's delivery failure policy. "
                    + "Stopping this source and leaving its consumer group without committing anything further. The "
                    + "next consumer in this group resumes from the last committed offset.",
                    consumer.groupMetadata().groupId(), e);
            throw e;
        } finally {
            // Only this thread ever closes the Consumer, see the class javadoc. Reached whether the loop above
            // exits because close() set running false, because a permanent stop did the same inside
            // handleRecord, because the catch above stopped this source for good, or because build() abandoned
            // this source before its first poll. A permanent stop forces
            // LEAVE_GROUP so a static member (group.instance.id configured) still departs immediately, since
            // nothing is coming back to reclaim its assignment, unlike an ordinary close of the same source.
            // The interrupt flag is cleared first. On an interrupted thread Consumer#close throws
            // InterruptException right after one non-blocking attempt to send LEAVE_GROUP, instead of waiting up
            // to closeTimeout for it to go out. A handler that sets the flag and then throws an Error gets here
            // without passing either of the other places that clear it.
            clearStrayInterrupt("closing the consumer");
            // The consumer close is reported before the parking producer's close starts, so a build() that abandoned
            // this source waits for the consumer only
            try {
                if (permanentlyStopped) {
                    consumer.close(CloseOptions.timeout(closeTimeout)
                            .withGroupMembershipOperation(CloseOptions.GroupMembershipOperation.LEAVE_GROUP));
                } else {
                    consumer.close(closeTimeout);
                }
                consumerCloseReport.complete(Optional.empty());
            } catch (RuntimeException e) {
                consumerCloseReport.complete(Optional.of(e));
                log.warn("Failed to close the Kafka consumer cleanly during shutdown.", e);
            } catch (Throwable e) {
                consumerCloseReport.complete(Optional.of(e));
                throw e;
            } finally {
                // A permanent stop never calls close() itself, nothing is coming back to trigger it, so the parking
                // producer failureAction owns would otherwise leak until some other caller happens to close this
                // source. A finally, so an Error from the Consumer close above does not skip it either.
                // KafkaDeliveryFailureAction#close() does nothing on a second call, so close() calling it again
                // afterward, on an ordinary shutdown, is harmless.
                failureAction.close();
            }
        }
    }

    private boolean shouldConsume() {
        if (permanentlyStopped) {
            return false;
        }
        Set<String> subscriptionIds = model.subscriptionIds();
        String subscriptionId = subscriptionIds.isEmpty() ? null : subscriptionIds.iterator().next();
        return subscriptionId != null && model.isRunning(subscriptionId) && readinessSource.test(subscriptionId);
    }

    private void reconcilePauseResume(boolean shouldConsume) {
        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return;
        }
        resumeExpiredThrottledPartitions(assignment);
        if (shouldConsume) {
            Set<TopicPartition> toResume = new HashSet<>(assignment);
            toResume.removeAll(throttledUntilNanos.keySet());
            consumer.resume(toResume);
            // A partition still throttled stays paused even though the coarse gate above says to resume the rest
            // of the assignment. Re-paused explicitly rather than relying on it having stayed paused client-side,
            // since a rebalance can have reassigned it since its last pause() call.
            Set<TopicPartition> stillThrottled = new HashSet<>(throttledUntilNanos.keySet());
            stillThrottled.retainAll(assignment);
            if (!stillThrottled.isEmpty()) {
                consumer.pause(stillThrottled);
            }
        } else {
            consumer.pause(assignment);
        }
    }

    // Resumes a throttled partition once its deadline has passed, so a poison record's backoff window is bounded
    // to roughly pollTimeout rather than staying paused forever. Partitions no longer assigned (a rebalance moved
    // them elsewhere) are dropped from the map without calling resume() on them, since this Consumer no longer
    // owns them to resume.
    private void resumeExpiredThrottledPartitions(Set<TopicPartition> assignment) {
        if (throttledUntilNanos.isEmpty()) {
            return;
        }
        long now = System.nanoTime();
        Set<TopicPartition> expired = new HashSet<>();
        throttledUntilNanos.entrySet().removeIf(entry -> {
            boolean isExpired = entry.getValue() <= now;
            if (isExpired) {
                expired.add(entry.getKey());
            }
            return isExpired;
        });
        expired.retainAll(assignment);
        if (!expired.isEmpty()) {
            consumer.resume(expired);
        }
    }

    // Best effort. One partition's seek throwing (a rebalance that just took it away, most often) must not stop
    // every other partition in this batch from being rewound too, or the very failure this exists to route around
    // would abort the rewind after the first partition it happens to hit, in whatever order records.partitions()
    // iterates. A partition whose own seek keeps failing stays at risk until its assignment is resolved, but the
    // rest of the batch is not held hostage to it.
    private void seekToEarliestFetched(ConsumerRecords<String, byte[]> records) {
        seekToEarliestFetched(records, records.partitions());
    }

    // Same rewind, restricted to partitions. Used by processBatch(...) to rewind only the partitions a permanent
    // stop left untouched, rather than every partition in the batch, since a partition already fully walked by the
    // time the stop happened resolved legitimately and must keep what it staged.
    private void seekToEarliestFetched(ConsumerRecords<String, byte[]> records, Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            try {
                consumer.seek(partition, records.records(partition).get(0).offset());
            } catch (RuntimeException e) {
                log.warn("Failed to rewind partition {} back to its earliest fetched offset in this batch.", partition, e);
            }
        }
    }

    // A partition that seeks back this batch (a poison record) is paused until roughly pollTimeout has passed,
    // tracked in throttledUntilNanos and applied immediately below, rather than the whole loop backing off for
    // pollTimeout regardless of which partitions actually failed. A different partition that keeps staging offsets
    // in the same poll is never held to the poisoned one's pace.
    private void processBatch(ConsumerRecords<String, byte[]> records) {
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        Set<TopicPartition> seekedBackPartitions = new HashSet<>();
        try {
            List<TopicPartition> partitions = new ArrayList<>(records.partitions());
            partitionLoop:
            for (int i = 0; i < partitions.size(); i++) {
                TopicPartition partition = partitions.get(i);
                for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
                    if (!handleRecord(record, toCommit)) {
                        consumer.seek(partition, record.offset());
                        seekedBackPartitions.add(partition);
                        if (permanentlyStopped) {
                            // handleRecord just set running false for good (REFUSED or STOP), so this poll loop
                            // never comes back around to offer the rest of this batch to a model that has already
                            // given up. Every partition after this one was fetched by poll() but never reached, so
                            // it is rewound to its own earliest fetched record here rather than left to be routed
                            // to that same permanent refusal one record at a time.
                            seekToEarliestFetched(records, partitions.subList(i + 1, partitions.size()));
                            break partitionLoop;
                        }
                        break; // Stop this partition's remaining records for this poll. Other partitions are unaffected.
                    }
                }
            }
        } catch (RuntimeException e) {
            // A throw here, a failing seek most often, means some record in this batch was never handed to the
            // model at all, on this partition or any partition the loop had not reached yet, while poll() already
            // advanced every partition's position regardless of whether the loop ever got to it. Rewinding every
            // partition this batch touched back to its own earliest fetched record, the same seek
            // seekToEarliestFetched(records) already applies for the paused case above, undoes that advance, so
            // the next poll() refetches and reprocesses this whole batch from the start instead of silently
            // skipping whatever was never handled.
            seekToEarliestFetched(records);
            throw e;
        }
        if (!toCommit.isEmpty()) {
            // Cleared so a handler that left this thread's interrupt flag set does not fail this batch's commit. On an
            // interrupted thread commitSync throws InterruptException, which is not retriable, right after its first
            // attempt to send the commit and without waiting to learn whether the broker applied it.
            clearStrayInterrupt("committing this batch");
            try {
                commitWithRetry(toCommit);
            } catch (RuntimeException e) {
                // commitRetryStrategy exhausted, or the failure was never retriable to begin with. Unlike a throw
                // from the loop above, nothing here needs a rewind. Every partition's position is already exactly
                // where it should be, past the last record this batch actually handled, or at the seek-and-break
                // point for one that failed, so the records a later successful commit would cover are precisely
                // the ones this batch already delivered. Rewinding here would instead redeliver the whole batch
                // again on every poll for as long as the commit keeps failing, forever under a persistent
                // failure, for no safety this source does not already have. Logged and left for the loop to try
                // again on its own next commit. A crash before that later commit succeeds is plain at-least-once
                // redelivery, the same as any other crash between a poll's deliveries and its commit.
                log.warn("Failed to commit for group \"{}\" after this batch resolved. Retrying on a later commit.",
                        consumer.groupMetadata().groupId(), e);
            }
        }
        if (!seekedBackPartitions.isEmpty()) {
            // Paused now rather than left for the next reconcilePauseResume(...) call, so the very next poll()
            // already excludes these partitions instead of refetching and redelivering the identical record once
            // more before the throttle takes effect.
            long throttledUntil = System.nanoTime() + pollTimeout.toNanos();
            for (TopicPartition partition : seekedBackPartitions) {
                throttledUntilNanos.put(partition, throttledUntil);
            }
            consumer.pause(seekedBackPartitions);
        }
    }

    // Retries a retriable commitSync failure with commitRetryStrategy, attempts uncapped by the default, until it
    // succeeds or this source closes (running turns false). A non-retriable failure propagates immediately.
    private void commitWithRetry(Map<TopicPartition, OffsetAndMetadata> toCommit) {
        try {
            executeWithRetry(() -> consumer.commitSync(toCommit), __ -> running, commitRetryStrategy).run();
        } catch (WakeupException e) {
            // close() calling wakeup() while this thread was between blocking calls, most often a handler that
            // just called close() on itself, arms exactly this: the next blocking call raises it, and that next
            // call is this batch's own commitSync, not anything the caller of that blocking call chose to
            // interrupt. Every record in this batch already resolved, so losing this commit to a signal that was
            // never actually about the commit itself would replay the whole batch on the next start for no
            // reason. Kafka documents wakeup() as arming a single pending interrupt, consumed by the first
            // blocking call it raises in, so retrying the same commit once more proceeds normally. Bounded to
            // remainingCloseBudget() rather than a bare commitSync(Map), which falls back to the client's own
            // default.api.timeout.ms against an unreachable broker, past whatever close() actually promised to
            // wait for this loop thread to finish.
            consumer.commitSync(toCommit, remainingCloseBudget());
        }
    }

    // The budget close() gave this loop thread to finish, floored at zero once it has already elapsed, so the
    // WakeupException retry commit above can never block past what close() promised its own caller to wait.
    private Duration remainingCloseBudget() {
        long remainingNanos = closeDeadlineNanos - System.nanoTime();
        return Duration.ofNanos(Math.max(remainingNanos, 0));
    }

    // Clears the loop thread's interrupt flag, logged at debug when it was set. When a PushObserver catches an
    // InterruptedException the flag is set again so the caller can act on it. Nothing in this loop acts on an
    // interrupt, so the log line is the only trace left of one.
    private void clearStrayInterrupt(String before) {
        if (Thread.interrupted()) {
            log.debug("Cleared an interrupt left set on the Kafka consume loop thread for group \"{}\" before {}.",
                    consumer.groupMetadata().groupId(), before);
        }
    }

    // Sleeps for duration, restoring the interrupt flag rather than propagating it, since the loop thread has
    // nothing above it to hand an InterruptedException to and running is what it already checks to decide whether
    // to keep going.
    private static void sleepUninterruptibly(Duration duration) {
        try {
            Thread.sleep(duration.toMillis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // Returns true when record resolved (stages its offset into toCommit), false when the caller should seek back
    // to record and stop that partition's remaining records for this poll.
    private boolean handleRecord(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit) {
        CloudEvent cloudEvent;
        try {
            cloudEvent = KafkaCloudEventMapper.toCloudEvent(record);
        } catch (RuntimeException e) {
            log.debug("Failed to rebuild a CloudEvent from a record on topic \"{}\" partition {} offset {}.",
                    record.topic(), record.partition(), record.offset(), e);
            return resolve(record, toCommit, failureAction.apply(record));
        }
        RoutingOutcome outcome;
        try {
            outcome = model.acceptOrDefer(cloudEvent);
        } catch (RuntimeException | AssertionError e) {
            // Catches AssertionError too, since a filter or the handler can throw one, and an uncaught Error here
            // would leave the loop thread dead with the partition never advancing past this record. Only a filter
            // or a handler failure throws, a refusal comes back as an outcome.
            log.debug("A filter or handler failed for a record on topic \"{}\" partition {} offset {}.",
                    record.topic(), record.partition(), record.offset(), e);
            return resolve(record, toCommit, failureAction.apply(record));
        }
        return switch (outcome.disposition()) {
            case ACKNOWLEDGE -> {
                stage(record, toCommit);
                yield true;
            }
            case HOLD -> {
                // DEFERRED and UNAVAILABLE are paced identically, unconditionally, with no re-read of the model's
                // own running state. See the class javadoc for why an earlier revision's re-read was removed.
                // Bypasses DeliveryFailurePolicy (and any parking) entirely, since nothing here is broken, only
                // not ready yet, or paced behind the model's own lifecycle state. Yielding false, without ever
                // calling failureAction.apply(record), reuses the same seek-back and throttledUntilNanos pacing
                // processBatch(..) already applies for a partition it stops early, exactly the mechanism the
                // pre-existing readinessSource-gated path already relied on.
                yield false;
            }
            case FAIL -> {
                // NOT_DELIVERABLE, a refusal the model does not promise is permanent
                log.debug("A record on topic \"{}\" partition {} offset {} could not be delivered. Routing it " +
                        "through the configured delivery failure policy.",
                        record.topic(), record.partition(), record.offset());
                yield resolve(record, toCommit, failureAction.apply(record));
            }
            case STOP -> {
                // REFUSED, a catch-up wrapping this source's model has failed for good. Stopped rather than routed
                // through the failure policy, because offering the record again gets the same refusal. See the
                // class javadoc.
                log.error("A catch-up wrapping this source's model has permanently failed, refusing the record on "
                        + "topic \"{}\" partition {} offset {}. Stopping this source rather than committing or "
                        + "redelivering into the same refusal. The record is left uncommitted so it is refetched by "
                        + "the next consumer in this group once the wrapper's catch-up is fixed and restarted.",
                        record.topic(), record.partition(), record.offset());
                permanentlyStopped = true;
                running = false;
                yield false;
            }
        };
    }

    private boolean resolve(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit,
                             KafkaDeliveryFailureAction.Outcome outcome) {
        if (outcome == KafkaDeliveryFailureAction.Outcome.RESOLVED) {
            stage(record, toCommit);
            return true;
        }
        return false;
    }

    private static void stage(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit) {
        toCommit.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));
    }

    /**
     * Signals the poll loop to stop and waits up to {@link Builder#closeTimeout(Duration)} for it to finish, then
     * closes the parking producer this source created, if {@link DeliveryFailurePolicy#PARK} was configured. Never
     * closes the {@code Consumer} itself. See the class javadoc for why, and for what a loop thread still busy past
     * the wait means for when the {@code Consumer} actually closes.
     * <p>
     * Called from the loop thread itself, most often a handler that reacts to what it was just delivered by
     * closing this source, this skips the join. The loop thread can never finish this same iteration while
     * blocked waiting for itself, so joining here would only wait out the full timeout for nothing, and the loop
     * thread's own {@code finally} block still closes the {@code Consumer} once this call returns and the loop
     * next notices {@code running} is false.
     */
    @Override
    public void close() {
        running = false;
        closeDeadlineNanos = System.nanoTime() + closeTimeout.toNanos();
        try {
            consumer.wakeup();
        } catch (RuntimeException ignored) {
            // Already closed by the loop thread's own finally. Nothing left to wake up.
        }
        if (Thread.currentThread() != loopThread) {
            try {
                loopThread.join(closeTimeout.toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        failureAction.close();
    }

    public static final class Builder {
        private final Map<String, Object> consumerConfig;
        private final PushSubscriptionModel model;
        private @Nullable DestinationResolver<KafkaDestination> resolver;
        private @Nullable SubscriptionFilter bindingFilter;
        private @Nullable Set<KafkaDestination> bindings;
        private DeliveryFailurePolicy deliveryFailurePolicy = DeliveryFailurePolicy.REDELIVER;
        private @Nullable KafkaDestination parkingDestination;
        private Duration pollTimeout = Duration.ofSeconds(1);
        private Duration closeTimeout = Duration.ofSeconds(30);
        private RetryStrategy commitRetryStrategy = defaultCommitRetryStrategy();
        private Predicate<String> readinessSource = subscriptionId -> true;
        private @Nullable ThreadFactory loopThreadFactory;

        private Builder(Map<String, Object> consumerConfig, PushSubscriptionModel model) {
            requireNonNull(consumerConfig, "consumerConfig cannot be null");
            this.consumerConfig = new HashMap<>(consumerConfig);
            this.model = requireNonNull(model, PushSubscriptionModel.class.getSimpleName() + " cannot be null");
        }

        /**
         * Derives the subscribed topics from {@link #bindingFilter(SubscriptionFilter)} or, absent one, from
         * {@link DestinationResolver#catchAllDestination()}. Required unless {@link #bindings(Set)} is given.
         */
        public Builder resolver(DestinationResolver<KafkaDestination> resolver) {
            this.resolver = requireNonNull(resolver, DestinationResolver.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Narrows the subscribed topics to {@link DestinationResolver#destinationsFor(SubscriptionFilter)} for this
         * filter, falling back to {@link DestinationResolver#catchAllDestination()} when the resolver cannot derive
         * one. Requires {@link #resolver(DestinationResolver)}. Per ADR 133 decision 5, this filter narrows what
         * arrives. It must be at least as inclusive as the subscription's own filter, or events the subscription
         * would have accepted never arrive at all.
         */
        public Builder bindingFilter(SubscriptionFilter bindingFilter) {
            this.bindingFilter = requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return this;
        }

        /**
         * The same narrowing for a plain {@link Filter}, wrapped in an {@link AgnosticSubscriptionFilter} so it
         * applies whichever event store the events came from. Pass a {@link SubscriptionFilter} instead when the
         * narrowing has to be stream-specific or DCB-specific.
         */
        public Builder bindingFilter(Filter bindingFilter) {
            requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return bindingFilter(AgnosticSubscriptionFilter.filter(bindingFilter));
        }

        /**
         * Subscribes to exactly these destinations instead of deriving any from a resolver, the explicit escape
         * hatch for a subscription scheme a resolver cannot express. Only {@code topic()} and
         * {@code topicIsPattern()} are read. A key or headers on a given destination are ignored, since a Kafka
         * subscription has no per-message components. Every destination must agree on
         * {@link KafkaDestination#topicIsPattern()}. {@link #build()} refuses a set mixing literal and
         * pattern-typed destinations.
         */
        public Builder bindings(Set<KafkaDestination> bindings) {
            this.bindings = Set.copyOf(requireNonNull(bindings, "bindings cannot be null"));
            return this;
        }

        /**
         * What this source does with a record it will not commit. {@link DeliveryFailurePolicy#REDELIVER} by
         * default.
         */
        public Builder onDeliveryFailure(DeliveryFailurePolicy deliveryFailurePolicy) {
            this.deliveryFailurePolicy = requireNonNull(deliveryFailurePolicy, DeliveryFailurePolicy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * The destination {@link DeliveryFailurePolicy#PARK} publishes a failed delivery to. Required when
         * {@link #onDeliveryFailure(DeliveryFailurePolicy)} is {@code PARK} ({@link #build()} refuses otherwise).
         * Given without {@code PARK}, this is accepted but unused, not refused, the same choice
         * {@link KafkaDeliveryFailureAction#create(Map, DeliveryFailurePolicy, KafkaDestination, Logger)} makes, so
         * switching {@link #onDeliveryFailure} back to {@code REDELIVER} in application config never has to strip
         * this call out along with it.
         */
        public Builder parkingDestination(KafkaDestination parkingDestination) {
            this.parkingDestination = requireNonNull(parkingDestination, "parkingDestination cannot be null");
            return this;
        }

        /**
         * How long each {@code poll()} call blocks waiting for records, and, since this source's coarse lifecycle
         * gate (see the class javadoc) is rechecked once per loop iteration rather than on a separate schedule,
         * also how often that recheck happens. One second by default. Kafka requires this source to keep polling
         * even while paused, to heartbeat and complete rebalances, so the poll bound and the lifecycle recheck
         * cadence could not be split apart without this source running two competing timers against the same
         * single-threaded {@code Consumer}.
         * A small delay either way is harmless, see the class javadoc, so this rarely needs changing.
         */
        public Builder pollTimeout(Duration pollTimeout) {
            requireNonNull(pollTimeout, "pollTimeout cannot be null");
            if (pollTimeout.toMillis() <= 0) {
                throw new IllegalArgumentException("pollTimeout must be at least 1 millisecond, was " + pollTimeout);
            }
            this.pollTimeout = pollTimeout;
            return this;
        }

        /**
         * How long {@link KafkaCloudEventSource#close()} waits for the poll loop thread to finish before returning
         * anyway. Thirty seconds by default. Only that thread ever closes the {@code Consumer}, see the class
         * javadoc, so a loop thread still busy past this wait, most often a slow handler, means {@code close()}
         * returns before the {@code Consumer} is actually closed. It still closes as soon as that work finishes.
         */
        public Builder closeTimeout(Duration closeTimeout) {
            requireNonNull(closeTimeout, "closeTimeout cannot be null");
            if (closeTimeout.toMillis() <= 0) {
                throw new IllegalArgumentException("closeTimeout must be at least 1 millisecond, was " + closeTimeout);
            }
            this.closeTimeout = closeTimeout;
            return this;
        }

        /**
         * How a retriable {@code commitSync} failure is retried. Exponential backoff from 100 ms up to 2 seconds by
         * default, attempts uncapped until this source closes, the same shape {@link KafkaCloudEventSink.Builder#retryStrategy(RetryStrategy)}
         * defaults to for a publish. Retries only a {@code commitSync} failure Kafka itself marks
         * {@code org.apache.kafka.common.errors.RetriableException}, a broker outage most often. Passing a
         * {@link RetryStrategy} here replaces that predicate too, so a caller that wants a narrower or wider retry
         * configures its own.
         */
        public Builder commitRetryStrategy(RetryStrategy commitRetryStrategy) {
            this.commitRetryStrategy = requireNonNull(commitRetryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Asked, alongside {@code model}'s own running state, on every coarse lifecycle recheck (see the class
         * javadoc). {@code true} for every subscription id by default, which is exactly right for {@code model} fed
         * directly with no catch-up in front of it, or for {@code catchup = NONE}, since no wrapper exists there to
         * pace against.
         * <p>
         * A pacing hint only, never a correctness dependency: {@link RoutingOutcome#DEFERRED} is what keeps this
         * source correct against a {@link CatchupThenPushSubscriptionModel} wrapping {@code model} with no
         * {@code readinessSource} configured at all, seeking back rather than committing a record the wrapper is
         * still replaying or draining into. Configuring this only cuts down on how often that seek-back-and-retry
         * round trip happens during a replay. Wrap {@code model} in a {@link CatchupThenPushSubscriptionModel} and
         * pass {@code catchupThenPush::isReadyForLiveDelivery} here, so this source stops fetching for as long as
         * that wrapper's replay is still running or draining, and resumes once it reaches live. Built by an
         * {@code @Projection(source = PUSH)} or {@code @Saga(source = PUSH)} bean instead of by hand, the wrapper is
         * published as a Spring bean named {@code "catchupThenPushSubscriptionModel-" + id}, so
         * {@code applicationContext.getBean(name, CatchupThenPushSubscriptionModel.class)::isReadyForLiveDelivery}
         * reaches the same object, or, through the Kafka Spring Boot starter, wired automatically with no
         * configuration at all.
         */
        public Builder readinessSource(Predicate<String> readinessSource) {
            this.readinessSource = requireNonNull(readinessSource, "readinessSource cannot be null");
            return this;
        }

        // Lets a test own the thread the consume loop runs on
        Builder loopThreadFactory(ThreadFactory loopThreadFactory) {
            this.loopThreadFactory = requireNonNull(loopThreadFactory, "loopThreadFactory cannot be null");
            return this;
        }

        /**
         * Builds the source, subscribes its consumer, starts its consume loop and calls
         * {@link PushSubscriptionModel#liveFeedReady()} on the model as the last step that can fail. The loop polls
         * nothing before that call was accepted.
         * <p>
         * When the model refuses the call, because a catch-up on it has already read the event store, this throws an
         * {@link IllegalStateException} whose message is this source's type, group id and topics followed by the
         * model's own message, which says how to recover, with the model's exception as its cause.
         * <p>
         * A build that fails before its ready was accepted closes the consumer and the parking producer it created.
         * The failure it was failing with is the one it throws, and a failure to close the consumer is added to it as
         * suppressed. Once the loop thread has started, that thread closes the consumer, and this waits up to
         * {@link #closeTimeout(Duration)} for it. When the close takes longer, or the wait is interrupted, a
         * suppressed note says so and names the thread that holds the consumer.
         */
        public KafkaCloudEventSource build() {
            if (bindings == null && resolver == null) {
                throw new IllegalStateException("A resolver(...), or explicit bindings(...), is required");
            }
            if (deliveryFailurePolicy == DeliveryFailurePolicy.PARK && parkingDestination == null) {
                throw new IllegalStateException("A parkingDestination is required when onDeliveryFailure(PARK) is set");
            }
            if (deliveryFailurePolicy == DeliveryFailurePolicy.PARK && parkingDestination.topicIsPattern()) {
                throw new IllegalStateException("parkingDestination \"" + parkingDestination.topic() + "\" is " +
                        "pattern-typed (topicIsPattern() is true), meant for subscribing, never for publishing. " +
                        "PARK needs a literal topic name to park a failed delivery to.");
            }
            Object groupId = consumerConfig.get(ConsumerConfig.GROUP_ID_CONFIG);
            if (groupId == null || groupId.toString().isBlank()) {
                throw new IllegalStateException("consumerConfig must set \"" + ConsumerConfig.GROUP_ID_CONFIG +
                        "\" to a non-blank value, since this source's committed offsets, and its consume identity, " +
                        "are keyed by it. Absent or blank, KafkaConsumer construction still succeeds and this fails " +
                        "later, invisibly, as an InvalidGroupIdException the first time this source tries to commit " +
                        "or poll.");
            }
            Object configuredAutoCommit = consumerConfig.get(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG);
            if (configuredAutoCommit == null || !"false".equals(configuredAutoCommit.toString())) {
                throw new IllegalStateException("consumerConfig sets \"" + ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG +
                        "\" to \"" + configuredAutoCommit + "\", but this source requires exactly \"false\", since " +
                        "auto-commit advances the offset on a timer regardless of what this source decided, and a " +
                        "seek back after a delivery failure would still be committed past by it");
            }
            Set<KafkaDestination> destinations = KafkaTopology.topicsToSubscribe(resolver, bindingFilter, bindings);
            Map<String, Object> config = new HashMap<>(consumerConfig);
            // Kafka's own default, latest, lets a new group skip a record published before its first assignment
            config.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            String sourceName = "KafkaCloudEventSource for group \"" + groupId + "\" on topics "
                    + destinations.stream().map(KafkaDestination::topic).sorted().toList();
            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
            KafkaDeliveryFailureAction failureAction = null;
            KafkaCloudEventSource source = null;
            boolean loopStarted = false;
            try {
                failureAction = KafkaDeliveryFailureAction.create(consumerConfig, deliveryFailurePolicy, parkingDestination, log);
                KafkaTopology.subscribe(consumer, destinations);
                source = new KafkaCloudEventSource(consumer, model, pollTimeout, closeTimeout, commitRetryStrategy, failureAction, readinessSource,
                        loopThreadFactory == null ? defaultLoopThreadFactory(groupId.toString()) : loopThreadFactory);
                source.loopThread.start();
                loopStarted = true;
                try {
                    model.liveFeedReady();
                } catch (IllegalStateException refused) {
                    throw new IllegalStateException(sourceName + ": " + refused.getMessage(), refused);
                }
                source.admission.admit();
                return source;
            } catch (Throwable e) {
                if (source != null && source.admission.isAdmitted()) {
                    // Only the VM throws between the admit and the return, and an admitted source is not closed
                    throw e;
                }
                if (loopStarted) {
                    // Only the loop thread may close the consumer, so it is abandoned and closes it before any poll
                    source.admission.abandon();
                    KafkaBuildTeardown.awaitConsumerClose(e, source.consumerCloseReport, closeTimeout, source.loopThread.getName());
                } else {
                    KafkaBuildTeardown.closeSuppressing(e, consumer::close);
                    if (failureAction != null) {
                        KafkaBuildTeardown.closeSuppressing(e, failureAction::close);
                    }
                }
                throw e;
            }
        }
    }
}
