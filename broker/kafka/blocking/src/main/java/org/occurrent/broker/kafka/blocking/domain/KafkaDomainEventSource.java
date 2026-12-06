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

package org.occurrent.broker.kafka.blocking.domain;

import io.cloudevents.CloudEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CloseOptions;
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
import org.occurrent.broker.kafka.blocking.KafkaCloudEventMapper;
import org.occurrent.broker.kafka.blocking.KafkaDeliveryFailureAction;
import org.occurrent.broker.kafka.blocking.KafkaDestination;
import org.occurrent.broker.kafka.blocking.KafkaTopology;
import org.occurrent.broker.kafka.blocking.internal.KafkaAdmissionGate;
import org.occurrent.broker.kafka.blocking.internal.KafkaBuildTeardown;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.filter.Filter;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.AgnosticSubscriptionFilter;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.UnreadableLiveFilterException;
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

import static java.util.Objects.requireNonNull;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;

/**
 * Feeds a Kafka topic into a {@link DomainEventFeed}, the domain-level consume side ADR 133 decision 5 describes.
 * Rebuilds each record as a {@link CloudEvent} through {@link KafkaCloudEventMapper} and calls
 * {@link DomainEventFeed#acceptOrDeferCloudEvent(CloudEvent)}, which is where the matching, the decoding and the delivery
 * all happen. This source does no filtering of its own, since the feed is the only thing that can decide per ADR 133
 * decision 5.
 * <p>
 * <strong>Acknowledgement</strong> follows the {@link RoutingOutcome} {@code acceptOrDeferCloudEvent(...)} returns, exactly
 * as {@code KafkaCloudEventSource} follows the one its own model reports, and by reading the same
 * {@link RoutingOutcome#disposition()} that source reads. {@link RoutingOutcome.Disposition#ACKNOWLEDGE} stages
 * this record's offset for the next commit. {@link RoutingOutcome.Disposition#FAIL} and a thrown exception both
 * apply this source's configured {@link DeliveryFailurePolicy} instead.
 * {@link RoutingOutcome.Disposition#HOLD} does not commit either, and seeks back the same way
 * {@link DeliveryFailurePolicy#REDELIVER} does, bypassing {@link DeliveryFailurePolicy} entirely, since nothing
 * here is broken, only not ready yet, and {@code PARK} exists for failures rather than for pacing.
 * {@link RoutingOutcome.Disposition#STOP} stops this source for good, the same way
 * {@link UnreadableLiveFilterException} below does.
 * <p>
 * <strong>{@link UnreadableLiveFilterException} is different, and permanent.</strong> It means the projection this
 * feed carries was registered with a {@code data} payload filter this feed has no
 * {@link org.occurrent.filtermatching.DataFieldReader} for, a configuration error that cannot change without a new
 * registration, and the same exception instance is thrown again on every later call. On catching it, this source
 * logs the failure and <strong>sets this source to stop for good before it even attempts to seek the consumer back
 * to the triggering record</strong>, rather than after, and before committing whatever else resolved in the same
 * poll (other partitions, and earlier records in the same partition), rather than committing past the triggering
 * record or looping the poll again. That seek can itself throw, a rebalance that revoked the partition at the exact
 * moment this record was permanently refused, most often, and the same as any other failing seek that failure is
 * left to propagate rather than swallowed, but by the time it does, this source already reads as stopped for good,
 * since nothing about stopping depends on that seek having succeeded: the record's offset was never committed
 * either way. Setting the stop before the commit, specifically, means that commit is a single best-effort attempt
 * rather than a retry this source could get stuck behind, since it already reads this source as stopped and never
 * retries a failure past its first attempt. The poll loop thread then closes its own
 * {@code Consumer} as it exits, the same single exit path {@link #close()} itself uses, so the permanent stop
 * survives whether or not that commit succeeds. See the thread-ownership paragraph below. Stopping here,
 * immediately, is deliberate, and does not wait on Kafka to confirm the commit first. A {@code Consumer} that keeps
 * its assignment but stops polling is evicted from the group only after
 * {@code max.poll.interval.ms} (five minutes by default), which would leave this permanent, intentional stop
 * indistinguishable from a hung consumer for that whole window, log noise and a pointless rebalance included.
 * Closing sends Kafka's own clean group-departure request instead, so the next consumer in this group picks up
 * starting exactly at the triggering record's offset, the same one this source sought back to and never committed
 * past. That departure is forced with {@link org.apache.kafka.clients.consumer.CloseOptions.GroupMembershipOperation#LEAVE_GROUP},
 * not the default {@link #close()} otherwise leaves in place, since a consumer configured with
 * {@code group.instance.id} for static membership keeps its assignment through an ordinary close by design, correct
 * for a caller restarting the same source, since a restart should not trigger a rebalance, but wrong here. This
 * stop is permanent, nothing is coming back to reclaim the assignment, so it must free it immediately rather than
 * hold it open until an operator both fixes the registration and starts a new source. The triggering record is not
 * requeued anywhere and not parked. Parking would still publish and then commit past it, and this must never commit
 * past it at all. It stays exactly where the last successful commit left it until an operator fixes the
 * registration and starts a new source, or a rebalance hands this group's partitions to another consumer, so the
 * event survives rather than being lost.
 * <p>
 * A permanent stop, whether from {@link UnreadableLiveFilterException}, {@link DomainEventFeed#refusesPermanently()},
 * or the record-level {@code STOP} below, also cuts this poll short rather than finishing it out. This source stops
 * offering the rest of the batch to the feed, rewinding every partition it had not yet reached back to its own
 * earliest fetched record instead of walking each one into a refusal that would only repeat. Whatever this batch
 * already resolved before the stop, on this partition or any other, is still committed.
 * <p>
 * An {@link Error}, or a checked exception thrown without being declared, from anything the poll loop calls (the
 * feed, the projection it delivers to, the parking producer or the {@code Consumer} itself) also stops this source
 * for good. The one exception is an {@link AssertionError} from the feed or its projection, which goes through the
 * {@link DeliveryFailurePolicy} like a {@code RuntimeException}. Nothing further is committed, the {@code Consumer}
 * leaves its group even under static membership, and the throwable is rethrown on the loop thread.
 * <p>
 * <strong>One dedicated thread owns the {@code Consumer} end to end</strong>, unlike {@code RabbitMqDomainEventSource}'s
 * split between a scheduler thread and an AMQP callback thread. A Kafka {@code Consumer} is not thread-safe, so this
 * source runs one loop, on one thread, that polls, decides the coarse lifecycle gate, feeds the feed, and commits.
 * See {@code KafkaCloudEventSource}'s class javadoc for why {@link Builder#pollTimeout(Duration)} serves both the
 * poll bound and the lifecycle recheck cadence, and for the commit-batching design, the commit retry, and what a
 * crash between a poll's deliveries and its commit costs. All of that applies here unchanged.
 * <p>
 * <strong>Consumes nothing before its ready is accepted.</strong> {@link Builder#build()} starts the loop thread
 * before it calls {@link DomainEventFeed#liveFeedReady()}, and the loop waits before its first poll until that call
 * was accepted. A source whose call the feed refuses never polls, so it takes no record and commits nothing, and its
 * loop thread closes the {@code Consumer}.
 * <p>
 * <strong>Only the loop thread itself ever closes the {@code Consumer}</strong>, the same rule and the same reason
 * {@code KafkaCloudEventSource} states. {@link #close()} only signals and waits, the actual {@code Consumer.close()}
 * call lives in the loop thread's own {@code finally} block, reached whether the loop exits because {@link #close()}
 * was called or because of the permanent stop above, so a caller thread never touches the {@code Consumer} while
 * the loop thread might still be inside a poll, a handler, or a commit. Which of those two the loop exited for
 * decides which close options that {@code finally} block uses, the forced {@code LEAVE_GROUP} above for the
 * permanent stop, the default otherwise, see that paragraph for why the two must differ.
 * <p>
 * <strong>Coarse lifecycle.</strong> Before every poll, this source reads {@link DomainEventFeed#hasProjection()}
 * and {@link DomainEventFeed#isReadyForLiveDelivery()} and pauses or resumes its own assignment to match, consuming
 * only once a projection is registered and its catch-up-then-live transition has actually reached live, not merely
 * started. This exists for the same reason {@code RabbitMqDomainEventSource} polls the same two methods. Without
 * the registration half, a record arriving before the application registers its projection would hit
 * {@code acceptOrDeferCloudEvent(...)}'s {@link IllegalStateException} refusal on every delivery, and under
 * {@link DeliveryFailurePolicy#REDELIVER} that is an instant seek-and-redeliver loop, not a wait. Without the
 * readiness half, a record arriving before the application calls {@code catchUpAll()}/{@code catchUp(...)} or
 * {@code goLive(...)}, or while a replay is still actively running, would only ever buffer with nothing behind it,
 * which {@code acceptOrDeferCloudEvent(...)} answers with {@link RoutingOutcome#DEFERRED} for exactly that reason (see its
 * own javadoc): refused outright rather than buffered, bypassing {@link DeliveryFailurePolicy} regardless of what
 * this source is configured with, so {@code PARK} can never fire for a record that only needs the replay to catch
 * up. {@code poll()} still runs while paused, for the same heartbeat and
 * rebalance reason {@code KafkaCloudEventSource} states, and the same rewind-to-earliest-fetched it applies to a
 * record its very first, pre-pause fetch can still return applies here too.
 * <p>
 * <strong>Ordering.</strong> See {@code KafkaCloudEventSource}'s own class javadoc. The same caveat applies here
 * unchanged, since it is a property of the transport, not of which level a source feeds.
 */
public final class KafkaDomainEventSource<E> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KafkaDomainEventSource.class);

    private enum HandleResult {
        RESOLVED, REDELIVER, PERMANENT_STOP
    }

    private final KafkaConsumer<String, byte[]> consumer;
    private final DomainEventFeed<E> feed;
    private final Duration pollTimeout;
    private final Duration closeTimeout;
    private final RetryStrategy commitRetryStrategy;
    private final KafkaDeliveryFailureAction failureAction;
    private final Thread loopThread;
    // The loop waits here before its first poll until build() admits or abandons this source
    private final KafkaAdmissionGate admission = KafkaAdmissionGate.pending();
    // Completed by the loop thread when its consumer close returned or threw, before the parking producer's close
    // starts. Empty for a close that returned. Read by build() after an abandon
    private final CompletableFuture<Optional<Throwable>> consumerCloseReport = new CompletableFuture<>();

    // Touched only by the loop thread. System.nanoTime()-based, like closeDeadlineNanos below, so a wall-clock
    // correction can never leave a paused partition paused far past pollTimeout. See KafkaCloudEventSource's own
    // field of the same name and reconcilePauseResume(boolean)/processBatch(...) for the per-partition
    // poison-record throttle this backs.
    private final Map<TopicPartition, Long> throttledUntilNanos = new HashMap<>();

    // Set by close() to System.nanoTime() + closeTimeout, Long.MAX_VALUE until then. System.nanoTime() rather than
    // currentTimeMillis(), so a wall-clock correction after close() can never let remainingCloseBudget() outlive
    // what close() actually promised. See KafkaCloudEventSource's own field of the same name and
    // commitWithRetry(...) for what this bounds.
    private volatile long closeDeadlineNanos = Long.MAX_VALUE;

    private volatile boolean running = true;
    private volatile boolean permanentlyStopped = false;

    // Kept with this signature for the tests that construct a source by reflection
    private KafkaDomainEventSource(KafkaConsumer<String, byte[]> consumer, DomainEventFeed<E> feed, Duration pollTimeout,
                                    Duration closeTimeout, RetryStrategy commitRetryStrategy,
                                    KafkaDeliveryFailureAction failureAction, String groupId) {
        this(consumer, feed, pollTimeout, closeTimeout, commitRetryStrategy, failureAction, defaultLoopThreadFactory(groupId));
    }

    private KafkaDomainEventSource(KafkaConsumer<String, byte[]> consumer, DomainEventFeed<E> feed, Duration pollTimeout,
                                    Duration closeTimeout, RetryStrategy commitRetryStrategy,
                                    KafkaDeliveryFailureAction failureAction, ThreadFactory loopThreadFactory) {
        this.consumer = consumer;
        this.feed = feed;
        this.pollTimeout = pollTimeout;
        this.closeTimeout = closeTimeout;
        this.commitRetryStrategy = commitRetryStrategy;
        this.failureAction = failureAction;
        this.loopThread = requireNonNull(loopThreadFactory.newThread(this::runLoop), "the loop thread cannot be null");
    }

    private static ThreadFactory defaultLoopThreadFactory(String groupId) {
        return runnable -> {
            Thread thread = new Thread(runnable, "kafka-domainevent-source-" + groupId);
            thread.setDaemon(true);
            return thread;
        };
    }

    /**
     * A {@code commitSync} failure Kafka itself marks retriable is retried under this by default, attempts
     * uncapped, until it succeeds or this source closes. Same shape as {@code KafkaCloudEventSource}'s own default,
     * see its class javadoc, and {@link Builder#commitRetryStrategy(RetryStrategy)} for how to replace it.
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
     * @param feed           The feed this source calls {@link DomainEventFeed#acceptOrDeferCloudEvent(CloudEvent)} on.
     */
    public static <E> Builder<E> builder(Map<String, Object> consumerConfig, DomainEventFeed<E> feed) {
        return new Builder<>(consumerConfig, feed);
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
                    boolean shouldConsume = feed.hasProjection() && feed.isReadyForLiveDelivery();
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
                        // See KafkaCloudEventSource's own runLoop for why this rewind matters. pause(...) above can
                        // only pause an assignment that already exists, and the very first poll() of a fresh
                        // Consumer is what creates that assignment. A record fetched in that same call, before
                        // pause ever had a chance to apply, must not be silently dropped, since poll() already
                        // advanced this Consumer's own read position past it.
                        seekToEarliestFetched(records);
                        continue;
                    }
                    if (!processBatch(records)) {
                        break; // A permanent stop happened this batch. The finally below closes the Consumer.
                    }
                } catch (RuntimeException e) {
                    // A commitSync failure, retriable or not, is already handled inside processBatch and never
                    // reaches here. This catches everything else, poll() itself throwing (an authentication error,
                    // most notably) or a throw from the per-record loop (already rewound by processBatch before
                    // rethrowing), so one bad iteration never kills the only consume thread. Backs off for
                    // pollTimeout first, since a persistent poll() failure would otherwise spin this loop as fast
                    // as the JVM allows instead of at the cadence every other path through this loop already
                    // keeps to.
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
            // exits because running turned false, because of the permanent-stop break, because the catch above
            // stopped this source for good, or because build() abandoned this source before its first poll. A
            // permanent stop forces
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
                // KafkaDeliveryFailureAction#close() does nothing on a second call, so close() calling it
                // again afterward, on an ordinary shutdown, is harmless.
                failureAction.close();
            }
        }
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

    // Returns false when a permanent stop occurred this batch. running is now false and the loop must exit rather
    // than poll again, closing the Consumer from its own finally as it does. Whatever resolved before the
    // permanent-stop trigger, in this partition or any other, is still committed, exactly as an ordinary REDELIVER
    // failure would leave it, but only as a single best-effort attempt, since running is already false by the time
    // that commit runs. A failure there does not undo the permanent stop, it is set before the commit is even
    // attempted, since the triggering record's own seek already happened either way and nothing about stopping for
    // good depends on whether an unrelated, already-resolved record in the same batch got committed.
    private boolean processBatch(ConsumerRecords<String, byte[]> records) {
        Map<TopicPartition, OffsetAndMetadata> toCommit = new HashMap<>();
        boolean permanentStop = false;
        Set<TopicPartition> seekedBackPartitions = new HashSet<>();
        try {
            List<TopicPartition> partitions = new ArrayList<>(records.partitions());
            partitionLoop:
            for (int i = 0; i < partitions.size(); i++) {
                TopicPartition partition = partitions.get(i);
                for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
                    HandleResult result = handleRecord(record, toCommit);
                    if (result == HandleResult.PERMANENT_STOP) {
                        permanentStop = true;
                        // Set immediately, before the seek below is even attempted, not only after this whole
                        // per-record loop finishes (that used to happen 20-odd lines down, alongside permanentStop
                        // itself). consumer.seek(...) here can throw, a rebalance that revoked this partition at
                        // the exact moment this record was permanently refused, most often, and the outer catch
                        // below rewinds and rethrows past this method entirely, the same as any other failing
                        // seek. Without this reordering that rethrow would happen before running and
                        // permanentlyStopped were ever set, silently reverting a permanent stop back to "still
                        // running" for a record that can never become readable. Nothing about stopping for good
                        // depends on this seek succeeding, the offset was never committed either way, so the seek
                        // failing is allowed to propagate exactly as it always has. Only the ordering changes.
                        running = false;
                        permanentlyStopped = true;
                        consumer.seek(partition, record.offset());
                        // The rest of this batch, this partition's remaining records and every partition after
                        // it, was fetched by poll() but never reached, so it is rewound to its own earliest
                        // fetched record here rather than being offered to a feed that has already given up for
                        // good.
                        seekToEarliestFetched(records, partitions.subList(i + 1, partitions.size()));
                        break partitionLoop;
                    } else if (result == HandleResult.REDELIVER) {
                        consumer.seek(partition, record.offset());
                        seekedBackPartitions.add(partition);
                        break;
                    }
                }
            }
        } catch (RuntimeException e) {
            // A throw here, a failing seek most often, means some record in this batch was never handed to the
            // feed at all, on this partition or any partition the loop had not reached yet, while poll() already
            // advanced every partition's position regardless of whether the loop ever got to it. Rewinding every
            // partition this batch touched back to its own earliest fetched record undoes that advance, so the
            // next poll() refetches and reprocesses this whole batch from the start instead of silently skipping
            // whatever was never handled.
            seekToEarliestFetched(records);
            throw e;
        }
        // running and permanentlyStopped are already set, inside the loop above, the moment PERMANENT_STOP was
        // decided, before that record's own seek was even attempted, not here. Reaching this point at all means
        // that seek did not throw, since a throw would have propagated out of the try block above instead. Either
        // way, both fields already read their final values before the commit below runs, which is what bounds a
        // retriable commit failure here to the single best-effort attempt the class javadoc promises, instead of
        // retrying uncapped against a coordinator outage while running still read true.
        if (!toCommit.isEmpty()) {
            // Cleared so a handler that left this thread's interrupt flag set does not fail this batch's commit. On an
            // interrupted thread commitSync throws InterruptException, which is not retriable, right after its first
            // attempt to send the commit and without waiting to learn whether the broker applied it.
            clearStrayInterrupt("committing this batch");
            try {
                commitWithRetry(toCommit);
            } catch (RuntimeException e) {
                if (permanentStop) {
                    // The permanent stop below proceeds regardless. Whatever this batch staged but never committed
                    // is redelivered once another consumer in this group picks the partition back up, the same
                    // at-least-once redelivery a crash between a poll's deliveries and its commit already costs.
                    log.warn("Failed to commit for group \"{}\" while stopping this source for good. Proceeding " +
                            "with the permanent stop regardless.", consumer.groupMetadata().groupId(), e);
                } else {
                    // commitRetryStrategy exhausted, or the failure was never retriable to begin with. Unlike a
                    // throw from the loop above, nothing here needs a rewind. Every partition's position is already
                    // exactly where it should be, past the last record this batch actually handled, or at the
                    // seek-and-break point for one that failed, so the records a later successful commit would
                    // cover are precisely the ones this batch already delivered. Rewinding here would instead
                    // redeliver the whole batch again on every poll for as long as the commit keeps failing,
                    // forever under a persistent failure, for no safety this source does not already have. Logged
                    // and left for the loop to try again on its own next commit. A crash before that later commit
                    // succeeds is plain at-least-once redelivery, the same as any other crash between a poll's
                    // deliveries and its commit.
                    log.warn("Failed to commit for group \"{}\" after this batch resolved. Retrying on a later commit.",
                            consumer.groupMetadata().groupId(), e);
                }
            }
        }
        if (permanentStop) {
            return false;
        }
        if (!seekedBackPartitions.isEmpty()) {
            // Paused now rather than left for the next reconcilePauseResume(...) call, so the very next poll()
            // already excludes these partitions instead of refetching and redelivering the identical record once
            // more before the throttle takes effect. See KafkaCloudEventSource's own processBatch(...) for why
            // this is per partition rather than a single sleep for the whole batch.
            long throttledUntil = System.nanoTime() + pollTimeout.toNanos();
            for (TopicPartition partition : seekedBackPartitions) {
                throttledUntilNanos.put(partition, throttledUntil);
            }
            consumer.pause(seekedBackPartitions);
        }
        return true;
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

    // Clears the loop thread's interrupt flag, logged at debug when it was set. A projection may have set it again
    // after catching an InterruptedException. Nothing in this loop acts on an interrupt, so the log line is the
    // only trace left of one.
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

    private HandleResult handleRecord(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit) {
        CloudEvent cloudEvent;
        try {
            cloudEvent = KafkaCloudEventMapper.toCloudEvent(record);
        } catch (RuntimeException e) {
            log.debug("Failed to rebuild a CloudEvent from a record on topic \"{}\" partition {} offset {}.",
                    record.topic(), record.partition(), record.offset(), e);
            return toHandleResult(record, toCommit, failureAction.apply(record));
        }

        RoutingOutcome outcome;
        try {
            outcome = feed.acceptOrDeferCloudEvent(cloudEvent);
        } catch (UnreadableLiveFilterException e) {
            log.error("The registration on this feed has a data payload filter this feed cannot answer live. This " +
                    "is a permanent configuration error; stopping this source and leaving its consumer group " +
                    "rather than redelivering into the same failure. The triggering record's offset is left " +
                    "uncommitted so it survives for the next consumer once the registration is fixed. Register a " +
                    "new DomainEventFeed with a Filter that does not reference the field, or with a " +
                    "DataFieldReader that can read it.", e);
            return HandleResult.PERMANENT_STOP;
        } catch (RuntimeException | AssertionError e) {
            if (feed.refusesPermanently()) {
                // The registered projection's own catch-up has permanently failed, so this refusal is never going
                // to clear. Permanent, exactly like UnreadableLiveFilterException above, so stop the whole loop
                // rather than commit or redeliver into the same refusal forever. Asked of the feed rather than
                // read off the exception type, because a handler that reached into some other permanently failed
                // engine throws the same type without this feed being broken at all.
                log.error("The projection registered on this feed has a permanently failed catch-up. Stopping this "
                        + "source and leaving its consumer group rather than redelivering into the same refusal. "
                        + "The triggering record's offset is left uncommitted so it survives for the next consumer "
                        + "once the registration's catch-up is fixed and restarted.", e);
                return HandleResult.PERMANENT_STOP;
            }

            // Either the projection handler itself threw, or the narrow registeredProjection() race the class
            // javadoc describes (an IllegalStateException that is not an UnreadableLiveFilterException). Both are
            // ordinary failure-policy cases, unlike the permanent ones caught above.
            log.debug("The projection registered on this feed failed for a record on topic \"{}\" partition {} " +
                    "offset {}.", record.topic(), record.partition(), record.offset(), e);
            return toHandleResult(record, toCommit, failureAction.apply(record));
        }
        return switch (outcome.disposition()) {
            case ACKNOWLEDGE -> {
                stage(record, toCommit);
                yield HandleResult.RESOLVED;
            }
            case HOLD -> {
                // Bypasses DeliveryFailurePolicy (and any parking) entirely, since nothing here is broken, only
                // not ready yet. REDELIVER, without ever calling failureAction.apply(record), reuses the same
                // seek-back and throttledUntilNanos pacing processBatch(..) already applies for a partition it
                // stops early. DomainEventFeed#acceptOrDeferCloudEvent reports DEFERRED for this today, not UNAVAILABLE, per
                // its own javadoc, and both share this disposition either way.
                yield HandleResult.REDELIVER;
            }
            case FAIL -> {
                // DomainEventFeed#acceptOrDeferCloudEvent does not report NOT_DELIVERABLE today, per its own javadoc, so
                // this branch is what a later one would reach rather than a path a shipped feed takes.
                log.debug("A record on topic \"{}\" partition {} offset {} could not be delivered. Routing it " +
                        "through the configured delivery failure policy.",
                        record.topic(), record.partition(), record.offset());
                yield toHandleResult(record, toCommit, failureAction.apply(record));
            }
            case STOP -> {
                // Same permanent stop the two exceptions above get, for a refusal reported as an outcome rather
                // than thrown. Offering the record again gets the same refusal, so the failure policy is the
                // wrong place for it.
                log.error("A record on topic \"{}\" partition {} offset {} was permanently refused. Stopping "
                        + "this source and leaving its consumer group rather than redelivering into the same "
                        + "refusal. The record is left uncommitted so it survives for the next consumer once the "
                        + "refusing registration is fixed and restarted.",
                        record.topic(), record.partition(), record.offset());
                yield HandleResult.PERMANENT_STOP;
            }
        };
    }

    private static HandleResult toHandleResult(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit,
                                                 KafkaDeliveryFailureAction.Outcome outcome) {
        if (outcome == KafkaDeliveryFailureAction.Outcome.RESOLVED) {
            stage(record, toCommit);
            return HandleResult.RESOLVED;
        }
        return HandleResult.REDELIVER;
    }

    private static void stage(ConsumerRecord<String, byte[]> record, Map<TopicPartition, OffsetAndMetadata> toCommit) {
        toCommit.put(new TopicPartition(record.topic(), record.partition()), new OffsetAndMetadata(record.offset() + 1));
    }

    /**
     * Signals the poll loop to stop, if a permanent stop has not already done so, and waits up to
     * {@link Builder#closeTimeout(Duration)} for it to finish, then closes the parking producer this source
     * created, if {@link DeliveryFailurePolicy#PARK} was configured. Never closes the {@code Consumer} itself. See
     * the class javadoc for why, and for what a loop thread still busy past the wait means for when the
     * {@code Consumer} actually closes.
     * <p>
     * Called from the loop thread itself, most often a projection reacting to what it was just delivered by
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
            // Already closed by a permanent stop's own loop-thread finally. Nothing left to wake up.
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

    public static final class Builder<E> {
        private final Map<String, Object> consumerConfig;
        private final DomainEventFeed<E> feed;
        private @Nullable DestinationResolver<KafkaDestination> resolver;
        private @Nullable SubscriptionFilter bindingFilter;
        private @Nullable Set<KafkaDestination> bindings;
        private DeliveryFailurePolicy deliveryFailurePolicy = DeliveryFailurePolicy.REDELIVER;
        private @Nullable KafkaDestination parkingDestination;
        private Duration pollTimeout = Duration.ofSeconds(1);
        private Duration closeTimeout = Duration.ofSeconds(30);
        private RetryStrategy commitRetryStrategy = defaultCommitRetryStrategy();
        private @Nullable ThreadFactory loopThreadFactory;

        private Builder(Map<String, Object> consumerConfig, DomainEventFeed<E> feed) {
            requireNonNull(consumerConfig, "consumerConfig cannot be null");
            this.consumerConfig = new HashMap<>(consumerConfig);
            this.feed = requireNonNull(feed, DomainEventFeed.class.getSimpleName() + " cannot be null");
        }

        /**
         * Derives the subscribed topics from {@link #bindingFilter(SubscriptionFilter)} or, absent one, from
         * {@link DestinationResolver#catchAllDestination()}. Required unless {@link #bindings(Set)} is given.
         */
        public Builder<E> resolver(DestinationResolver<KafkaDestination> resolver) {
            this.resolver = requireNonNull(resolver, DestinationResolver.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * Narrows the subscribed topics to {@link DestinationResolver#destinationsFor(SubscriptionFilter)} for this
         * filter, falling back to {@link DestinationResolver#catchAllDestination()} when the resolver cannot derive
         * one. Requires {@link #resolver(DestinationResolver)}. Per ADR 133 decision 5, this filter narrows what
         * arrives. It must be at least as inclusive as the registered projection's own replay filter, or events the
         * projection would have accepted never arrive at all.
         */
        public Builder<E> bindingFilter(SubscriptionFilter bindingFilter) {
            this.bindingFilter = requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return this;
        }

        /**
         * The same narrowing for a plain {@link Filter}, wrapped in an {@link AgnosticSubscriptionFilter} so it
         * applies whichever event store the events came from. Pass a {@link SubscriptionFilter} instead when the
         * narrowing has to be stream-specific or DCB-specific.
         */
        public Builder<E> bindingFilter(Filter bindingFilter) {
            requireNonNull(bindingFilter, "bindingFilter cannot be null");
            return bindingFilter(AgnosticSubscriptionFilter.filter(bindingFilter));
        }

        /**
         * Subscribes to exactly these destinations instead of deriving any from a resolver, the explicit escape
         * hatch for a subscription scheme a resolver cannot express. Only {@code topic()} and
         * {@code topicIsPattern()} are read. A key or headers on a given destination are ignored. Every destination
         * must agree on {@link KafkaDestination#topicIsPattern()}. {@link #build()} refuses a set mixing literal
         * and pattern-typed destinations.
         */
        public Builder<E> bindings(Set<KafkaDestination> bindings) {
            this.bindings = Set.copyOf(requireNonNull(bindings, "bindings cannot be null"));
            return this;
        }

        /**
         * What this source does with a record it will not commit. {@link DeliveryFailurePolicy#REDELIVER} by
         * default. Never consulted for {@link UnreadableLiveFilterException}, see the class javadoc.
         */
        public Builder<E> onDeliveryFailure(DeliveryFailurePolicy deliveryFailurePolicy) {
            this.deliveryFailurePolicy = requireNonNull(deliveryFailurePolicy, DeliveryFailurePolicy.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * The destination {@link DeliveryFailurePolicy#PARK} publishes a failed delivery to. Required when
         * {@link #onDeliveryFailure(DeliveryFailurePolicy)} is {@code PARK} ({@link #build()} refuses otherwise).
         */
        public Builder<E> parkingDestination(KafkaDestination parkingDestination) {
            this.parkingDestination = requireNonNull(parkingDestination, "parkingDestination cannot be null");
            return this;
        }

        /**
         * How long each {@code poll()} call blocks waiting for records, and, since this source's coarse lifecycle
         * gate is rechecked once per loop iteration rather than on a separate schedule, also how often that
         * recheck happens. One second by default. See {@code KafkaCloudEventSource.Builder#pollTimeout(Duration)}'s
         * own javadoc for why the two share one setting.
         */
        public Builder<E> pollTimeout(Duration pollTimeout) {
            requireNonNull(pollTimeout, "pollTimeout cannot be null");
            if (pollTimeout.toMillis() <= 0) {
                throw new IllegalArgumentException("pollTimeout must be at least 1 millisecond, was " + pollTimeout);
            }
            this.pollTimeout = pollTimeout;
            return this;
        }

        /**
         * How long {@link KafkaDomainEventSource#close()} waits for the poll loop thread to finish before
         * returning anyway. Thirty seconds by default. Only that thread ever closes the {@code Consumer}, see the
         * class javadoc, so a loop thread still busy past this wait, most often a slow handler, means
         * {@code close()} returns before the {@code Consumer} is actually closed. It still closes as soon as that
         * work finishes.
         */
        public Builder<E> closeTimeout(Duration closeTimeout) {
            requireNonNull(closeTimeout, "closeTimeout cannot be null");
            if (closeTimeout.toMillis() <= 0) {
                throw new IllegalArgumentException("closeTimeout must be at least 1 millisecond, was " + closeTimeout);
            }
            this.closeTimeout = closeTimeout;
            return this;
        }

        /**
         * How a retriable {@code commitSync} failure is retried. Exponential backoff from 100 ms up to 2 seconds by
         * default, attempts uncapped until this source closes, the same shape {@code KafkaCloudEventSource.Builder}'s
         * own {@code commitRetryStrategy(RetryStrategy)} defaults to. Retries only a {@code commitSync} failure
         * Kafka itself marks {@code org.apache.kafka.common.errors.RetriableException}, a broker outage most often.
         * Passing a {@link RetryStrategy} here replaces that predicate too, so a caller that wants a narrower or
         * wider retry configures its own.
         */
        public Builder<E> commitRetryStrategy(RetryStrategy commitRetryStrategy) {
            this.commitRetryStrategy = requireNonNull(commitRetryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
            return this;
        }

        // Lets a test own the thread the consume loop runs on
        Builder<E> loopThreadFactory(ThreadFactory loopThreadFactory) {
            this.loopThreadFactory = requireNonNull(loopThreadFactory, "loopThreadFactory cannot be null");
            return this;
        }

        /**
         * Builds the source, subscribes its consumer, starts its consume loop and calls
         * {@link DomainEventFeed#liveFeedReady()} on the feed as the last step that can fail. The loop polls nothing
         * before that call was accepted.
         * <p>
         * When the feed refuses the call, because a catch-up on it has already read the event store, this throws an
         * {@link IllegalStateException} whose message is this source's type, group id and topics followed by the
         * feed's own message, which says how to recover, with the feed's exception as its cause.
         * <p>
         * A build that fails before its ready was accepted closes the consumer and the parking producer it created.
         * The failure it was failing with is the one it throws, and a failure to close the consumer is added to it as
         * suppressed. Once the loop thread has started, that thread closes the consumer, and this waits up to
         * {@link #closeTimeout(Duration)} for it. When the close takes longer, or the wait is interrupted, a
         * suppressed note says so and names the thread that holds the consumer.
         */
        public KafkaDomainEventSource<E> build() {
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
            String sourceName = "KafkaDomainEventSource for group \"" + groupId + "\" on topics "
                    + destinations.stream().map(KafkaDestination::topic).sorted().toList();
            KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer());
            KafkaDeliveryFailureAction failureAction = null;
            KafkaDomainEventSource<E> source = null;
            boolean loopStarted = false;
            try {
                failureAction = KafkaDeliveryFailureAction.create(consumerConfig, deliveryFailurePolicy, parkingDestination, log);
                KafkaTopology.subscribe(consumer, destinations);
                source = new KafkaDomainEventSource<>(consumer, feed, pollTimeout, closeTimeout, commitRetryStrategy, failureAction,
                        loopThreadFactory == null ? defaultLoopThreadFactory(groupId.toString()) : loopThreadFactory);
                source.loopThread.start();
                loopStarted = true;
                try {
                    feed.liveFeedReady();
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
