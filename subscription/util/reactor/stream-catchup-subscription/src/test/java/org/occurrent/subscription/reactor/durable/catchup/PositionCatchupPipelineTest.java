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

import org.occurrent.subscription.internal.SharedStorageMessages;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.*;
import org.occurrent.subscription.api.reactor.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.reactor.HistoryLossReportingSubscriptions;
import org.occurrent.subscription.api.reactor.HistoryLostException;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.CatchupCheckpoints;
import org.occurrent.subscription.internal.CheckpointCandidate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Deterministic unit tests for {@link PositionCatchupPipeline} using a fake position reader and a fake live source, so
 * the reserve-low-position-commit-late ordering and the sustained-write reconcile can be reproduced without a database.
 * The pipeline owns the whole bulk-reconcile-live handover, so these tests exercise every phase of the no-loss
 * contract in one place.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class PositionCatchupPipelineTest {

    private static final SubscriptionFilter LIVE_FILTER = StreamSubscriptionFilter.filter(Filter.all());
    private static final Predicate<CloudEvent> DELIVER_EVERYTHING = __ -> true;
    private static final PositionCatchupPipeline.ReplayStart FROM_THE_BEGINNING = new PositionCatchupPipeline.ReplayStart(0, new StringBasedCheckpoint("token"), 0, null);

    @Test
    void a_low_position_event_that_commits_after_the_handover_advanced_past_it_is_still_delivered_exactly_once() {
        // The bulk read sees positions 1..5 but position 2 was reserved before commit (ADR 45) and had not committed
        // yet when the forward-only replay passed it, so the replay never reads it. The head does not move, so
        // reconcile adds nothing. The live stream carries only e2, because the resume checkpoint is taken before the
        // replay and lands strictly past every event committed by then, so e4 and e5 are outside its range. A
        // position-watermark dedup that dropped live events with position <= 5 would drop e2 and lose it. Id-based
        // dedup delivers it exactly once.
        FakeReader reader = FakeReader.withEventsAt(1, 3, 4, 5).head(5);
        FakeLiveSource live = new FakeLiveSource(events("e2"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e3", "e4", "e5", "e2")
                .verifyComplete();
    }

    @Test
    void a_history_event_whose_write_committed_after_the_head_read_is_delivered_again_by_the_live_stream() {
        // The #891 shape. e5 held a position at or below the head and committed after the head was read, so the
        // history window reads it even though it is not history. Nothing the history read delivers is recorded, so
        // the live delivery is the only one a recording projection can act on and the dedup must not suppress it.
        // Feed the cache from the history windows again and e5 arrives once, during the replay, and is never
        // recorded, which is the defect.
        FakeReader reader = FakeReader.withEventsInRange(1, 5).head(5);
        FakeLiveSource live = new FakeLiveSource(events("e5"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2", "e3", "e4", "e5", "e5")
                .verifyComplete();
    }

    @Test
    void a_live_event_sharing_only_its_id_with_a_reconciled_event_is_delivered_and_not_suppressed() {
        // e1 from producer A is read during the reconcile phase (the bulk head is 0, so the bulk phase reads
        // nothing, and the reconcile snapshot at 1 picks up e1) and recorded in the dedup cache. A live event that
        // shares only its id, from producer B, is a different event under CloudEvents' (id, source) identity and
        // must still be delivered, not suppressed as a re-delivery of the reconciled one.
        FakeReader reader = FakeReader.withEventsAt(1).headSupplier(headsOf(0, 1));
        CloudEvent fromB = CloudEventBuilder.v1(event("e1")).withSource(URI.create("urn:producer:b")).build();
        FakeLiveSource live = new FakeLiveSource(List.of(fromB));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(ce -> ce.getId() + "@" + ce.getSource()))
                .expectNext("e1@urn:test", "e1@urn:producer:b")
                .verifyComplete();
    }

    @Test
    void the_named_catch_up_path_never_acknowledges_a_history_event() {
        // replayApplying is what every named subscription runs through, so it is what a recording projection runs
        // through, and the test above only covers the cold catchup(..) entry point. Acknowledge a history event here
        // and the live delivery of a write that was still in flight when the head was read is suppressed, which is
        // #891.
        FakeReader reader = FakeReader.withEventsInRange(1, 4).headSupplier(headsOf(2, 4));
        Acknowledgements acknowledgements = noAcknowledgements();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, acknowledgements, () -> true, event -> Mono.empty(), () -> {
        })).verifyComplete();

        assertThat(acknowledgements.contains(event("e1"))).as("read by a history window").isFalse();
        assertThat(acknowledgements.contains(event("e2"))).as("read by a history window").isFalse();
        assertThat(acknowledgements.contains(event("e3"))).as("read by the reconciliation window").isTrue();
        assertThat(acknowledgements.contains(event("e4"))).as("read by the reconciliation window").isTrue();
    }

    @Test
    void a_reconciled_event_whose_action_failed_is_not_acknowledged() {
        FakeReader reader = FakeReader.withEventsInRange(1, 3).headSupplier(headsOf(2, 3));
        Acknowledgements acknowledgements = noAcknowledgements();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        IllegalStateException failure = new IllegalStateException("The action failed");

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, acknowledgements, () -> true,
                        event -> event.getId().equals("e3") ? Mono.error(failure) : Mono.empty(), () -> {
                        }))
                .verifyErrorMatches(error -> error == failure);

        assertThat(acknowledgements.contains(event("e3"))).as("read by the reconciliation window and failed").isFalse();
    }

    @Test
    void a_reconciled_event_is_applied_with_the_acknowledged_events_beside_its_checkpoint_and_not_on_it() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).headSupplier(headsOf(2, 4)).taggedWithTheirPosition();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        List<String> applied = new CopyOnWriteArrayList<>();

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, noAcknowledgements(), () -> true,
                event -> Mono.deferContextual(context -> {
                    Checkpoint carried = ((CheckpointAwareCloudEvent) event).getCheckpoint();
                    String candidate = context.<CheckpointCandidate>getOrEmpty(CheckpointCandidate.CONTEXT_KEY)
                            .filter(it -> it.isFor(event))
                            .flatMap(it -> AcknowledgedCheckpoint.evidenceOf(it.checkpoint()))
                            .map(evidence -> evidence.keys().stream().map(AcknowledgedEvidence.Key::id).toList().toString())
                            .orElse("none");
                    applied.add(event.getId() + " carries " + AcknowledgedCheckpoint.evidenceOf(carried).isPresent() + ", stores " + candidate);
                    return Mono.empty();
                }), () -> {
                })).verifyComplete();

        assertThat(applied).containsExactly(
                "e1 carries false, stores none",
                "e2 carries false, stores none",
                "e3 carries false, stores [e3]",
                "e4 carries false, stores [e3, e4]");
    }

    @Test
    void two_subscribers_to_the_same_catch_up_do_not_suppress_each_others_live_copies() {
        // The first subscriber reads e3 in the reconciliation, so its live copy is suppressed. The second finds the head
        // at 3, reads e3 as history and is delivered its live copy, as in the #891 test above.
        FakeReader reader = FakeReader.withEventsInRange(1, 3).headSupplier(headsOf(2, 3));
        FakeLiveSource live = new FakeLiveSource(events("e3"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        Flux<String> catchup = pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId);

        StepVerifier.create(catchup).expectNext("e1", "e2", "e3").verifyComplete();
        StepVerifier.create(catchup).expectNext("e1", "e2", "e3", "e3").verifyComplete();
    }

    @Test
    void an_overlap_larger_than_the_old_1000_cap_delivers_each_event_exactly_once_when_the_ceiling_covers_it() {
        // The head is 500 when the replay starts and 2000 when reconcile snapshots it, so 1500 events were written
        // during the replay and the reconciliation pass reads them. Those are the events the live stream re-delivers,
        // since they committed after the resume checkpoint, and the reconciliation pass is what fills the cache. The
        // overlap is far past the old fixed 1000 cap, and with a ceiling that covers it every event arrives once.
        FakeReader reader = FakeReader.withEventsInRange(1, 2000).headSupplier(headsOf(500, 2000));
        FakeLiveSource live = new FakeLiveSource(eventsInRange(501, 2000));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 5000);

        List<String> delivered = pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId).collectList().block();

        assertThat(delivered).hasSize(2000);
        assertThat(delivered).doesNotHaveDuplicates();
        assertThat(Set.copyOf(delivered)).isEqualTo(idsInRange(1, 2000));
    }

    @Test
    void an_overlap_beyond_the_ceiling_may_be_delivered_more_than_once_but_is_never_lost() {
        // Everything here was written during the replay, so the head is 0 at the start and 500 when reconcile
        // snapshots it, and all 500 events come through the reconciliation pass that fills the cache. The overlap of
        // 500 re-delivered exceeds the ceiling of 100, so the oldest ids were evicted and are re-delivered. Eviction
        // can only cause a duplicate, never a loss, so every event still appears at least once.
        FakeReader reader = FakeReader.withEventsInRange(1, 500).headSupplier(headsOf(0, 500));
        FakeLiveSource live = new FakeLiveSource(eventsInRange(1, 500));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 100);

        List<String> delivered = pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId).collectList().block();

        assertThat(Set.copyOf(delivered)).isEqualTo(idsInRange(1, 500));
        assertThat(delivered.size()).isGreaterThan(500); // duplicates occurred, which is allowed
    }

    @Test
    void reconcile_hands_over_to_live_in_bounded_time_under_continuous_writes_and_loses_nothing() {
        // currentHead advances by 10 on every call, simulating writes that never stop during the catch-up. The old
        // reconcile re-read the head after every window and would chase this forever, never handing over to live (a
        // livelock). The snapshot-bounded reconcile reads the head exactly once, drains up to it, and completes: the
        // pipeline calls currentHead twice (bulk head 10, reconcile snapshot 20), so the replay drains positions 1..20
        // and then goes live. Everything past the snapshot is covered by the live stream, so nothing is lost.
        FakeReader reader = FakeReader.withEventsInRange(1, 40).headSupplier(advancingBy(10));
        FakeLiveSource live = new FakeLiveSource(events("live-1"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNextSequence(idsInRangeList(1, 20))
                .expectNext("live-1")
                .verifyComplete();
    }

    // Answers the head reads in order, so a test can put a chosen number of events into the reconciliation pass
    // rather than the history pass. The pipeline reads the head once for the bulk phase and once for reconcile.
    private static LongSupplier headsOf(long bulkHead, long reconcileHead) {
        AtomicBoolean bulkHeadRead = new AtomicBoolean(false);
        return () -> bulkHeadRead.compareAndSet(false, true) ? bulkHead : reconcileHead;
    }

    private static LongSupplier advancingBy(long step) {
        AtomicLong head = new AtomicLong();
        return () -> head.addAndGet(step);
    }

    private static List<CloudEvent> events(String... ids) {
        return java.util.Arrays.stream(ids).map(PositionCatchupPipelineTest::event).collect(Collectors.toList());
    }

    private static List<CloudEvent> eventsInRange(long fromInclusive, long toInclusive) {
        return idsInRangeList(fromInclusive, toInclusive).stream().map(PositionCatchupPipelineTest::event).collect(Collectors.toList());
    }

    private static Set<String> idsInRange(long fromInclusive, long toInclusive) {
        return Set.copyOf(idsInRangeList(fromInclusive, toInclusive));
    }

    private static List<String> idsInRangeList(long fromInclusive, long toInclusive) {
        return LongStream.rangeClosed(fromInclusive, toInclusive).mapToObj(PositionCatchupPipelineTest::id).collect(Collectors.toList());
    }

    private static String id(long position) {
        return "e" + position;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build();
    }

    private static Acknowledgements noAcknowledgements() {
        return new Acknowledgements(AcknowledgedEvidence.none(new AcknowledgedEvidence.Scope("subscription", "route", "")), null, 1000);
    }

    // Maps a position to an event and answers head reads from a supplier so a test can hold the head still or keep it
    // advancing to simulate sustained writes.
    // Two things make this test able to fail. The history has to be longer than concatMap's default prefetch of 32,
    // and the action has to complete on another thread. With a synchronous action the drain runs inline with the
    // emission, no queue ever builds, and the assertion holds wherever the announcement is made.
    @Test
    void the_history_is_fully_handled_before_the_reconciliation_is_announced() {
        FakeReader reader = FakeReader.withEventsInRange(1, 64).head(64);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        AtomicInteger handled = new AtomicInteger();
        AtomicInteger handledWhenAnnounced = new AtomicInteger(-1);

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, noAcknowledgements(),() -> true,
                        event -> Mono.<Void>fromRunnable(handled::incrementAndGet).subscribeOn(Schedulers.single()),
                        () -> handledWhenAnnounced.set(handled.get())))
                .verifyComplete();

        assertThat(handledWhenAnnounced).hasValue(64);
    }

    // A history that stopped part way through is not a history that was read, so nothing may announce that it was.
    // A recording projection told otherwise would record the rest of a rebuild it never finished as though it were
    // live.
    @Test
    void a_truncated_history_never_announces_that_it_was_read() {
        FakeReader reader = FakeReader.withEventsInRange(1, 10).head(10);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        AtomicBoolean keepReplaying = new AtomicBoolean(true);
        AtomicBoolean announced = new AtomicBoolean(false);

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, noAcknowledgements(),keepReplaying::get,
                        event -> Mono.fromRunnable(() -> keepReplaying.set(false)),
                        () -> announced.set(true)))
                .verifyComplete();

        assertThat(announced).isFalse();
    }

    @Test
    void a_stop_after_the_history_drained_reads_nothing_more_from_the_store() {
        AtomicLong headReads = new AtomicLong();
        FakeReader reader = FakeReader.withEventsInRange(1, 5).headSupplier(() -> {
            headReads.incrementAndGet();
            return 5L;
        });
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        AtomicBoolean keepReplaying = new AtomicBoolean(true);

        StepVerifier.create(pipeline.replayApplying(reader, FROM_THE_BEGINNING, noAcknowledgements(),keepReplaying::get,
                        event -> Mono.fromRunnable(() -> keepReplaying.set(false)),
                        () -> {
                        }))
                .verifyComplete();

        // One read, for the history. The reconciliation would have made a second one.
        assertThat(headReads).hasValue(1);
    }

    @Test
    void a_live_start_the_scope_reports_is_where_the_live_half_starts_and_the_wrapped_model_is_not_asked_for_one() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).liveStart("scope live start");
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2", "e3", "e4")
                .verifyComplete();

        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(new StringBasedCheckpoint("scope live start")).toString());
    }

    @Test
    void a_scope_that_reports_no_live_start_leaves_the_live_half_to_start_where_the_wrapped_model_says() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4);
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2", "e3", "e4")
                .verifyComplete();

        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(RecordingLiveSource.READ_NOW).toString());
    }

    @Test
    void a_live_start_stored_by_an_earlier_attempt_is_what_the_scope_is_opened_not_before() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, storedLiveStart, 0, 4)))
                .expectNextCount(2)
                .verifyComplete();

        assertThat(reader.openedNotBefore).containsExactly("stored live start");
    }

    @Test
    void a_start_that_stored_no_live_start_opens_the_scope_with_no_lower_bound() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)))
                .expectNextCount(4)
                .verifyComplete();

        assertThat(reader.openedNotBefore).containsExactly((String) null);
    }

    @Test
    void the_scope_is_closed_once_the_replay_has_completed() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)))
                .expectNextCount(4)
                .verifyComplete();

        assertThat(reader.closed).hasValue(1);
    }

    @Test
    void the_scope_is_closed_when_the_catchup_is_cancelled_during_the_replay() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).windowReadsNeverComplete();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)))
                .thenAwait(Duration.ofMillis(50))
                .thenCancel()
                .verify();

        assertThat(reader.closed).hasValue(1);
    }

    @Test
    void a_stored_live_start_the_model_still_has_is_kept_and_every_replayed_checkpoint_carries_it() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, storedLiveStart, 0, 4)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(GlobalCheckpoint.of(3, storedLiveStart, 0, 4), GlobalCheckpoint.of(4, storedLiveStart, 0, 4))
                .verifyComplete();
        // Once before the replay and once before the handover
        assertThat(live.resumeProbes).containsExactly(storedLiveStart, storedLiveStart);
        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(storedLiveStart).toString());
    }

    @Test
    void a_live_start_the_model_loses_during_the_replay_replays_again_from_the_origin_and_goes_live_from_a_start_read_now() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, storedLiveStart, 0, 4))
                        .doOnNext(__ -> live.lose(storedLiveStart))
                        .map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(GlobalCheckpoint.of(3, storedLiveStart, 0, 4), GlobalCheckpoint.of(4, storedLiveStart, 0, 4))
                .expectNext(GlobalCheckpoint.of(1, RecordingLiveSource.READ_NOW, 0, 4), GlobalCheckpoint.of(2, RecordingLiveSource.READ_NOW, 0, 4),
                        GlobalCheckpoint.of(3, RecordingLiveSource.READ_NOW, 0, 4), GlobalCheckpoint.of(4, RecordingLiveSource.READ_NOW, 0, 4))
                .verifyComplete();
        assertThat(live.resumeProbes).containsExactly(storedLiveStart, storedLiveStart, RecordingLiveSource.READ_NOW);
        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(RecordingLiveSource.READ_NOW).toString());
    }

    @Test
    void a_resume_from_a_stored_live_start_replays_no_further_than_the_stored_replay_end_and_reads_no_head() {
        AtomicLong headReads = new AtomicLong();
        FakeReader reader = FakeReader.withEventsInRange(1, 5).headSupplier(() -> {
            headReads.incrementAndGet();
            return 5L;
        }).taggedWithTheirPosition();
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, storedLiveStart, 0, 3)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(GlobalCheckpoint.of(3, storedLiveStart, 0, 3))
                .verifyComplete();
        // Positions 4 and 5 lie above the stored end, so they were committed after the stored live start and arrive live
        assertThat(headReads).hasValue(0);
        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(storedLiveStart).toString());
    }

    @Test
    void a_stored_live_start_the_model_no_longer_has_replays_again_from_the_beginning_and_goes_live_from_a_start_read_now() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint agedOut = new StringBasedCheckpoint("aged out live start");
        RecordingLiveSource live = new RecordingLiveSource(agedOut);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(3, agedOut, 0, 3)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(GlobalCheckpoint.of(1, RecordingLiveSource.READ_NOW, 0, 4), GlobalCheckpoint.of(2, RecordingLiveSource.READ_NOW, 0, 4),
                        GlobalCheckpoint.of(3, RecordingLiveSource.READ_NOW, 0, 4), GlobalCheckpoint.of(4, RecordingLiveSource.READ_NOW, 0, 4))
                .verifyComplete();
        assertThat(live.resumeProbes).containsExactly(agedOut, RecordingLiveSource.READ_NOW);
        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(RecordingLiveSource.READ_NOW).toString());
    }

    @Test
    void a_stored_live_start_the_model_no_longer_has_is_refused_when_the_replay_began_above_the_beginning() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint agedOut = new StringBasedCheckpoint("aged out live start");
        RecordingLiveSource live = new RecordingLiveSource(agedOut);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(3, agedOut, 1, 3)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("position 1")
                        .hasMessageContaining("from the beginning again")
                        .hasMessageNotContaining("cancel it first")
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT))
                .verify(Duration.ofSeconds(10));
        assertThat(live.resumeProbes).containsExactly(agedOut);
        assertThat(live.liveStarts).as("nothing handed over").isEmpty();
        assertThat(reader.closed).as("scope closed").hasValue(1);
    }

    @Test
    void a_live_start_the_model_loses_during_a_replay_that_began_above_the_beginning_is_refused_instead_of_replaying_again() {
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4).taggedWithTheirPosition();
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, storedLiveStart, 1, 4))
                        .doOnNext(__ -> live.lose(storedLiveStart))
                        .map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(marked(3, 1, 4, storedLiveStart), marked(4, 1, 4, storedLiveStart))
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("position 1")
                        .hasMessageContaining("from the beginning again")
                        .hasMessageNotContaining("cancel it first")
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT))
                .verify(Duration.ofSeconds(10));
        assertThat(live.liveStarts).as("nothing handed over").isEmpty();
    }

    @Test
    void a_live_start_the_model_loses_as_it_opens_is_refused_when_the_replay_began_above_the_beginning() {
        LosingAtOpenLiveSource live = new LosingAtOpenLiveSource(1);
        FakeReader reader = FakeReader.withEventsInRange(1, 4).head(4);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        Checkpoint storedLiveStart = new StringBasedCheckpoint("stored live start");

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(1, storedLiveStart, 1, 4)).map(CloudEvent::getId))
                .expectNext("e2", "e3", "e4")
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("position 1")
                        .hasMessageContaining("from the beginning again")
                        .hasMessageNotContaining("cancel it first")
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT))
                .verify(Duration.ofSeconds(10));
        assertThat(live.opensAt).as("opened once at the stored live start, not again after a second replay").containsExactly(storedLiveStart);
    }

    @Test
    @Timeout(30)
    void a_stored_live_start_the_model_no_longer_has_counts_the_replay_from_the_origin_as_one_run_again() {
        // Given
        FakeReader reader = FakeReader.withEventsInRange(1, 3).head(3);
        Checkpoint agedOut = new StringBasedCheckpoint("aged out live start");
        RecordingLiveSource live = new RecordingLiveSource(agedOut, RecordingLiveSource.READ_NOW);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        // When
        StepVerifier.FirstStep<String> replayed = StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(2, agedOut, 0, 3)).map(CloudEvent::getId));

        // Then
        replayed.expectNext("e1", "e2", "e3", "e1", "e2", "e3", "e1", "e2", "e3")
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .as("the failure once the replay from the origin and the 3 replays after it lost the live start")
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("4 replays"))
                .verify(Duration.ofSeconds(20));
        assertThat(live.resumeProbes).as("the stored live start, then the one read for each replay from the origin")
                .containsExactly(agedOut, RecordingLiveSource.READ_NOW, RecordingLiveSource.READ_NOW, RecordingLiveSource.READ_NOW);
    }

    @Test
    void a_start_at_position_0_reads_a_live_start_now_and_asks_the_model_about_it_only_after_the_replay() {
        FakeReader reader = FakeReader.withEventsInRange(1, 3).head(3).taggedWithTheirPosition();
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(GlobalCheckpoint.of(1, RecordingLiveSource.READ_NOW, 0, 3), GlobalCheckpoint.of(2, RecordingLiveSource.READ_NOW, 0, 3), GlobalCheckpoint.of(3, RecordingLiveSource.READ_NOW, 0, 3))
                .verifyComplete();
        assertThat(live.resumeProbes).containsExactly(RecordingLiveSource.READ_NOW);
        assertThat(live.liveStarts).containsExactly(StartAt.checkpoint(RecordingLiveSource.READ_NOW).toString());
    }

    @Test
    void a_start_at_a_bare_position_above_0_is_refused_before_anything_is_read_or_delivered() {
        FakeReader reader = FakeReader.withEventsInRange(1, 3).head(3).taggedWithTheirPosition();
        RecordingLiveSource live = new RecordingLiveSource();
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(1)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("after position 1")
                        .hasMessageContaining("EventMetadata.getCheckpoint()")
                        .hasMessageNotContaining("cancel it first")
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                        .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT))
                .verify(Duration.ofSeconds(10));
        assertThat(live.resumeProbes).as("asked").isEmpty();
        assertThat(live.liveStarts).as("handed over").isEmpty();
        assertThat(reader.closed).as("scope closed").hasValue(1);
    }

    @Test
    @Timeout(30)
    void a_catch_up_whose_live_start_the_model_loses_during_every_replay_fails_after_four_replays_instead_of_replaying_forever() {
        FakeReader reader = FakeReader.withEventsInRange(1, 3).head(3).taggedWithTheirPosition();
        // READ_NOW is the only live start the catch-up reads
        RecordingLiveSource live = new RecordingLiveSource(RecordingLiveSource.READ_NOW);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);
        Checkpoint first = GlobalCheckpoint.of(1, RecordingLiveSource.READ_NOW, 0, 3);
        Checkpoint second = GlobalCheckpoint.of(2, RecordingLiveSource.READ_NOW, 0, 3);
        Checkpoint third = GlobalCheckpoint.of(3, RecordingLiveSource.READ_NOW, 0, 3);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(PositionCatchupPipelineTest::checkpointOf))
                .expectNext(first, second, third, first, second, third, first, second, third, first, second, third)
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("4 replays")
                        .hasMessageMatching("(?s).*replays\\. The longest replay took \\d+ ms .*")
                        .hasMessageContaining("oplog"))
                .verify(Duration.ofSeconds(20));
        assertThat(live.resumeProbes).as("asked once after each replay").hasSize(4);
        assertThat(live.liveStarts).as("nothing handed over").isEmpty();
    }

    @Test
    void a_live_start_the_model_loses_as_it_opens_replays_again_from_the_origin_and_delivers_the_event_written_in_the_gap() {
        // The model answers true when asked if it can resume and loses the token as the live half opens at it.
        // The event at position 4 is only reached by a replay that runs again, since opening plain goes live from the present.
        LosingAtOpenLiveSource live = new LosingAtOpenLiveSource(1);
        FakeReader reader = FakeReader.withEventsInRange(1, 4).headSupplier(() -> live.lostOpens.isEmpty() ? 3 : 4);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2", "e3")
                .expectNext("e1", "e2", "e3", "e4")
                .verifyComplete();
        assertThat(live.issued).hasSize(2);
        assertThat(live.opensAt).as("the lost token and then one read after the first replay").containsExactly(live.issued.get(0), live.issued.get(1));
        assertThat(live.lostOpens).containsExactly(live.issued.get(0));
        assertThat(live.opensWithoutLossReporting).as("the live half is never opened with the plain subscribe").isEmpty();
    }

    @Test
    @Timeout(30)
    void a_live_start_the_model_loses_as_it_opens_after_each_replay_fails_after_four_replays_instead_of_replaying_forever() {
        LosingAtOpenLiveSource live = new LosingAtOpenLiveSource(Integer.MAX_VALUE);
        FakeReader reader = FakeReader.withEventsInRange(1, 2).head(2);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1000, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2", "e1", "e2", "e1", "e2", "e1", "e2")
                .expectErrorSatisfies(throwable -> assertThat(throwable)
                        .isInstanceOf(CatchupCannotResumeException.class)
                        .hasMessageContaining("4 replays")
                        .hasMessageMatching("(?s).*replays\\. The longest replay took \\d+ ms .*")
                        .hasMessageContaining("oplog"))
                .verify(Duration.ofSeconds(20));
        assertThat(live.opensAt).as("one open after each replay, each at a token read for that replay").hasSize(4).doesNotHaveDuplicates();
    }

    // 20,000 nested window reads don't fit on the stack of a scheduler thread. Reactor signals no StackOverflowError, so
    // a replay that nests them stops without an error, and only the timeout ends this test.
    @Test
    @Timeout(120)
    void a_replay_of_more_windows_than_a_stack_could_nest_delivers_every_event_and_goes_live() {
        FakeReader reader = FakeReader.withEventsInRange(1, 20_000).head(20_000).windowsPublishedOn(Schedulers.parallel());
        FakeLiveSource live = new FakeLiveSource(events("live-1"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNextSequence(idsInRangeList(1, 20_000))
                .expectNext("live-1")
                .expectComplete()
                .verify(Duration.ofSeconds(60));
    }

    // The reconciliation reads its windows after a history read of none
    @Test
    @Timeout(120)
    void a_reconciliation_of_more_windows_than_a_stack_could_nest_delivers_every_event_and_goes_live() {
        FakeReader reader = FakeReader.withEventsInRange(1, 20_000).headSupplier(headsOf(0, 20_000)).windowsPublishedOn(Schedulers.parallel());
        FakeLiveSource live = new FakeLiveSource(events("live-1"));
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1, 1000);

        StepVerifier.create(pipeline.catchup(live, LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNextSequence(idsInRangeList(1, 20_000))
                .expectNext("live-1")
                .expectComplete()
                .verify(Duration.ofSeconds(60));
    }

    // Counts stack frames instead of measuring time, so a slow machine can't fail it
    @Test
    void an_event_of_a_late_window_passes_through_no_more_subscribers_than_an_event_of_an_early_one() {
        FakeReader reader = FakeReader.withEventsInRange(1, 2000).head(2000).windowsPublishedOn(Schedulers.parallel());
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1, 1000);

        List<Long> stackDepths = pipeline.catchup(new FakeLiveSource(List.of()), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0))
                .map(__ -> StackWalker.getInstance().walk(Stream::count))
                .collectList()
                .block(Duration.ofSeconds(60));

        assertThat(stackDepths).hasSize(2000);
        assertThat(stackDepths.get(1999)).isEqualTo(stackDepths.get(9));
    }

    @Test
    void a_window_is_read_only_once_every_event_of_the_window_before_it_has_been_taken() {
        FakeReader reader = FakeReader.withEventsInRange(1, 6).head(6);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 2, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId), 0)
                .thenRequest(1)
                .expectNext("e1")
                .then(() -> assertThat(reader.windowsRead).containsExactly("(0, 2]"))
                .thenRequest(2)
                .expectNext("e2", "e3")
                .then(() -> assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]"))
                .thenRequest(1)
                .expectNext("e4")
                .then(() -> assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]", "(4, 6]"))
                .thenRequest(Long.MAX_VALUE)
                .expectNext("e5", "e6")
                .verifyComplete();
    }

    @Test
    void no_window_is_read_after_the_replay_is_cancelled() {
        FakeReader reader = FakeReader.withEventsInRange(1, 6).head(6);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 2, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId), 3)
                .expectNext("e1", "e2", "e3")
                .thenCancel()
                .verify();

        assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]");
    }

    @Test
    void no_window_is_read_after_one_that_failed() {
        IllegalStateException failure = new IllegalStateException("The window read failed");
        FakeReader reader = FakeReader.withEventsInRange(1, 6).head(6).failsToReadTheWindowAfter(2, failure);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 2, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e2")
                .verifyErrorMatches(error -> error == failure);

        assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]");
    }

    // An operator that honours onErrorContinue for the windows it reads would skip the failed one and lose its events
    @Test
    void a_window_that_failed_is_not_skipped_when_the_subscriber_continues_on_errors() {
        IllegalStateException failure = new IllegalStateException("The window read failed");
        FakeReader reader = FakeReader.withEventsInRange(1, 6).head(6).failsToReadTheWindowAfter(2, failure);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 2, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId)
                        .onErrorContinue((error, value) -> {
                        }))
                .expectNext("e1", "e2")
                .verifyErrorMatches(error -> error == failure);

        assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]");
    }

    // Windows that complete on the thread that asks for their events, asked for one event at a time and mostly empty
    @Test
    void many_windows_read_on_the_thread_of_the_subscriber_are_all_delivered() {
        FakeReader reader = FakeReader.withEventsAt(LongStream.rangeClosed(1, 2000).map(it -> it * 10).toArray()).head(20_000);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 1, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).limitRate(1))
                .expectNextCount(2000)
                .expectComplete()
                .verify(Duration.ofSeconds(60));

        assertThat(reader.windowsRead).hasSize(20_000);
    }

    @Test
    void a_window_without_events_is_followed_by_the_next_window_and_the_last_window_ends_at_the_head() {
        FakeReader reader = FakeReader.withEventsAt(1, 7).head(7);
        PositionCatchupPipeline pipeline = new PositionCatchupPipeline(reader, 2, 1000);

        StepVerifier.create(pipeline.catchup(new RecordingLiveSource(), LIVE_FILTER, DELIVER_EVERYTHING, GlobalCheckpoint.of(0)).map(CloudEvent::getId))
                .expectNext("e1", "e7")
                .verifyComplete();

        assertThat(reader.windowsRead).containsExactly("(0, 2]", "(2, 4]", "(4, 6]", "(6, 7]");
    }

    // The form a replay from an origin above zero stamps, which a version before it refuses
    private static Checkpoint marked(long position, long replayOrigin, long replayTo, Checkpoint liveFrom) {
        return new StringBasedCheckpoint(CatchupCheckpoints.format(position, replayOrigin, replayTo, liveFrom));
    }

    private static Checkpoint checkpointOf(CloudEvent cloudEvent) {
        return ((CheckpointAwareCloudEvent) cloudEvent).getCheckpoint();
    }

    private static final class FakeReader implements CatchupScope, CatchupScopes {
        private final TreeMap<Long, CloudEvent> byPosition = new TreeMap<>();
        private LongSupplier head = () -> 0L;
        private boolean taggedWithTheirPosition;
        private @Nullable String liveStart;
        private boolean windowReadsNeverComplete;
        private @Nullable Scheduler windowScheduler;
        private long failsAfterPosition = -1;
        private @Nullable Throwable windowFailure;
        private final List<String> windowsRead = Collections.synchronizedList(new ArrayList<>());
        private final List<@Nullable String> openedNotBefore = new CopyOnWriteArrayList<>();
        private final AtomicInteger closed = new AtomicInteger();

        static FakeReader withEventsAt(long... positions) {
            FakeReader reader = new FakeReader();
            for (long position : positions) {
                reader.byPosition.put(position, event(id(position)));
            }
            return reader;
        }

        static FakeReader withEventsInRange(long fromInclusive, long toInclusive) {
            FakeReader reader = new FakeReader();
            LongStream.rangeClosed(fromInclusive, toInclusive).forEach(position -> reader.byPosition.put(position, event(id(position))));
            return reader;
        }

        FakeReader head(long value) {
            this.head = () -> value;
            return this;
        }

        FakeReader headSupplier(LongSupplier supplier) {
            this.head = supplier;
            return this;
        }

        // The live start a store that opens a scope of its own reports
        FakeReader liveStart(String value) {
            this.liveStart = value;
            return this;
        }

        FakeReader windowReadsNeverComplete() {
            this.windowReadsNeverComplete = true;
            return this;
        }

        // Publishes each window on another thread the way a database driver does
        FakeReader windowsPublishedOn(Scheduler scheduler) {
            this.windowScheduler = scheduler;
            return this;
        }

        FakeReader failsToReadTheWindowAfter(long fromExclusive, Throwable failure) {
            this.failsAfterPosition = fromExclusive;
            this.windowFailure = failure;
            return this;
        }

        // Wraps each event with its position the way the Mongo readers do
        FakeReader taggedWithTheirPosition() {
            this.taggedWithTheirPosition = true;
            return this;
        }

        // Reads the store directly and reports no live start unless one is set, so the live start otherwise comes from the live source
        @Override
        public Mono<CatchupScope> open(@Nullable String notBefore) {
            openedNotBefore.add(notBefore);
            return Mono.just(this);
        }

        @Override
        public @Nullable String liveStart() {
            return liveStart;
        }

        @Override
        public Mono<Void> close() {
            return Mono.fromRunnable(closed::incrementAndGet);
        }

        @Override
        public Flux<CloudEvent> readWindow(long fromExclusive, long toInclusive) {
            if (windowReadsNeverComplete) {
                return Flux.never();
            }
            windowsRead.add("(" + fromExclusive + ", " + toInclusive + "]");
            if (windowFailure != null && fromExclusive == failsAfterPosition) {
                return Flux.error(windowFailure);
            }
            Flux<CloudEvent> window = Flux.fromIterable(byPosition.subMap(fromExclusive, false, toInclusive, true).entrySet())
                    .map(entry -> taggedWithTheirPosition ? new CheckpointAwareCloudEvent(entry.getValue(), GlobalCheckpoint.of(entry.getKey())) : entry.getValue());
            return windowScheduler == null ? window : window.publishOn(windowScheduler);
        }

        @Override
        public Mono<Long> currentHead() {
            return Mono.fromSupplier(head::getAsLong);
        }
    }

    // A live source whose subscribe replays a fixed, finite list so the handover can be verified deterministically. In
    // production the live stream is unbounded, but a finite list is enough to prove the dedup at the seam.
    private record FakeLiveSource(List<CloudEvent> live) implements CheckpointAwareSubscriptionModel {
        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(new StringBasedCheckpoint("token"));
        }

        @Override
        // The position never moves, so it is the one at the call
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.fromIterable(live);
        }
    }

    // A live source with nothing to deliver that can resume from every checkpoint except the ones it lost, and records
    // what it was asked and where it was subscribed from
    private static final class RecordingLiveSource implements CheckpointAwareSubscriptionModel {
        static final Checkpoint READ_NOW = new StringBasedCheckpoint("live start read now");
        private final Set<Checkpoint> lost = ConcurrentHashMap.newKeySet();
        private final List<Checkpoint> resumeProbes = new CopyOnWriteArrayList<>();
        private final List<String> liveStarts = new CopyOnWriteArrayList<>();

        RecordingLiveSource(Checkpoint... lost) {
            this.lost.addAll(List.of(lost));
        }

        void lose(Checkpoint checkpoint) {
            lost.add(checkpoint);
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.just(READ_NOW);
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Mono<Boolean> canResumeFrom(Checkpoint checkpoint) {
            return Mono.fromSupplier(() -> {
                resumeProbes.add(checkpoint);
                return !lost.contains(checkpoint);
            });
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            liveStarts.add(startAt.toString());
            return Flux.empty();
        }
    }

    // Can resume from every checkpoint, reads a new token each time and loses the first losingOpens tokens as the live half opens at them.
    private static final class LosingAtOpenLiveSource implements CheckpointAwareSubscriptionModel, HistoryLossReportingSubscriptions {
        private final int losingOpens;
        private final AtomicInteger tokens = new AtomicInteger();
        private final List<Checkpoint> issued = new CopyOnWriteArrayList<>();
        private final List<Checkpoint> opensAt = new CopyOnWriteArrayList<>();
        private final List<Checkpoint> lostOpens = new CopyOnWriteArrayList<>();
        private final List<String> opensWithoutLossReporting = new CopyOnWriteArrayList<>();

        LosingAtOpenLiveSource(int losingOpens) {
            this.losingOpens = losingOpens;
        }

        @Override
        public Mono<Checkpoint> globalCheckpoint() {
            return Mono.fromSupplier(() -> {
                Checkpoint token = new StringBasedCheckpoint("live start " + tokens.incrementAndGet());
                issued.add(token);
                return token;
            });
        }

        @Override
        public Mono<Checkpoint> globalCheckpointAsOfNow() {
            return globalCheckpoint();
        }

        @Override
        public Flux<CloudEvent> subscribeFailingIfStartLost(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.error(new AssertionError("The live half must be read through subscribeFailingOnHistoryLoss"));
        }

        @Override
        public Flux<CloudEvent> subscribeFailingOnHistoryLoss(@Nullable SubscriptionFilter filter, StartAt startAt) {
            return Flux.defer(() -> {
                Checkpoint token = ((StartAt.StartAtCheckpoint) startAt).checkpoint;
                opensAt.add(token);
                if (lostOpens.size() < losingOpens) {
                    lostOpens.add(token);
                    return Flux.error(new HistoryLostException(token, new IllegalStateException("oplog no longer reaches back")));
                }
                return Flux.empty();
            });
        }

        @Override
        public Flux<CloudEvent> subscribe(@Nullable SubscriptionFilter filter, StartAt startAt) {
            opensWithoutLossReporting.add(startAt.toString());
            return Flux.empty();
        }

        @Override
        public void addHistoryLossListener(HistoryLossListener listener) {
        }

        @Override
        public void removeHistoryLossListener(HistoryLossListener listener) {
        }
    }
}
