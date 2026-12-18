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

package org.occurrent.springboot.mongo.reactor;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.DcbSubscription;
import org.occurrent.annotation.ResumeBehavior;
import org.occurrent.annotation.Snapshot;
import org.occurrent.annotation.StartPosition;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.dsl.snapshot.DcbSnapshotKeys;
import org.occurrent.dsl.snapshot.DcbSnapshotView;
import org.occurrent.dsl.snapshot.SnapshotView;
import org.occurrent.dsl.snapshot.mongodb.spring.reactor.ReactiveSpringMongoSnapshotStore;
import org.occurrent.dsl.snapshot.reactor.ReactiveSnapshotStore;
import org.occurrent.eventstore.api.dcb.DcbCloudEvents;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.api.dcb.reactor.DcbEventStore;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.EventWriter;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.Recorder;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.RecordingSubscriber;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.TestEvent;
import org.occurrent.springboot.reactor.ComposedCatchupModel;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.FluxSubscriptionModel;
import org.occurrent.subscription.api.reactor.SubscriptionModelCapability;
import org.occurrent.subscription.api.reactor.ReplayAwareSubscriptions;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.data.mongodb.core.ReactiveMongoOperations;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.mongo.reactor.ApplicationRestart.FirstBootEnds.WHEN_THE_MARKER_IS_CHECKPOINTED;
import static org.occurrent.springboot.mongo.reactor.ApplicationRestart.FirstBootEnds.WHEN_THE_MARKER_IS_DELIVERED;

/**
 * Checks which events a reactive {@link Snapshot} that returns a {@link DcbSnapshotView} is delivered across an
 * application restart, for {@code NOW} with each {@code resumeBehavior} and for {@code BEGINNING} with
 * {@code SAME_AS_START_AT}.
 * <p>
 * A DCB snapshot folds every matching event it reads from the event store, so its saved state is the same whichever
 * events its subscription is delivered. The tests therefore check two things per boot. One is how many times the
 * registrar read the stored snapshot, which it does once per delivered event. The other is the highest folded positions
 * it saved. A delivery reads every event after the saved marker versions and saves the highest position it read, so a
 * redelivery that finds nothing new saves nothing. When a delivery can read events written after the one it was
 * delivered, the saved list depends on timing and only its last position is asserted.
 * <p>
 * A snapshot's checkpoint is stored after its handler returned, so a first boot that stores one is closed once the
 * stored checkpoint is the one a {@link DeliveryWitness} beside the snapshot was delivered {@code live-1} with.
 * <p>
 * {@code BEGINNING} with {@code DEFAULT} runs in an application of its own, which holds the delivery of
 * {@code historic-2} until {@code live-1} is written. Its catch-up then reads {@code live-1} in the reconciliation, and
 * the live feed, opened before {@code live-1}, carries it too. The stored checkpoint holds position 3 with that live
 * start, so it has to hold {@code live-1} as acknowledged as well, or the second boot is delivered it again, see
 * ADR 192.
 */
@DisplayName("Reactive DCB Snapshot startAt and resumeBehavior across an application restart")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(180)
class ReactiveDcbSnapshotResumeBehaviorAnnotationMongoTest {

    @Container
    static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static final ApplicationRestart APPLICATION = new ApplicationRestart(mongoDBContainer, RestartApplication.class, "dcb");
    private static final ApplicationRestart RECONCILING = new ApplicationRestart(mongoDBContainer, ReconcilingApplication.class, "dcb");

    private static final String SOURCE = "urn:occurrent:reactive-dcb-snapshot-resume-behavior";
    private static final String BEGINNING_DEFAULT = "reactive-dcb-snapshot-beginning-default";

    private static final Tag TAG = Tag.parse("test:reactive-dcb-snapshot-resume-behavior");
    private static final List<String> EVERYTHING_WRITTEN = List.of("historic-1", "historic-2", "live-1", "while-down-1", "live-2");

    // Positions run historic-1=1, historic-2=2, live-1=3, while-down-1=4, live-2=5. Reads count every delivery and the saved
    // positions show how far each save folded, so a redelivered live-1 cannot pass for while-down-1.
    // The second boot of the DEFAULT scenario can read live-2 already when while-down-1 is delivered, which leaves one save
    // or two, so only the last saved position is asserted there.
    @Test
    void a_dcb_snapshot_with_now_and_default_resume_behavior_is_not_delivered_history_on_first_boot_and_is_delivered_events_written_while_down_after_restart() {
        restart("reactive-dcb-snapshot-now-default", DcbSnapshotNowDefault.class, true, 1, exactly(3L), 2, endingAt(5L));
    }

    @Test
    void a_dcb_snapshot_with_now_and_same_as_start_at_is_delivered_only_the_present_again_after_restart_but_still_folds_events_written_while_down() {
        restart("reactive-dcb-snapshot-now-same", DcbSnapshotNowSameAsStartAt.class, false, 1, exactly(3L), 1, exactly(5L));
    }

    @Test
    void a_dcb_snapshot_with_beginning_and_same_as_start_at_is_delivered_the_whole_history_again_after_restart() {
        restart("reactive-dcb-snapshot-beginning-same", DcbSnapshotBeginningSameAsStartAt.class, false, 3, exactly(2L, 3L), 5, exactly(4L, 5L));
    }

    // The first boot reads historic-1 and historic-2 as history and live-1 in the reconciliation, and saves positions 2
    // and 3, since historic-2 is folded once live-1 is written. The second boot is delivered while-down-1 and live-2, and
    // a live-1 delivered again would be one read more.
    @Test
    void a_dcb_snapshot_with_beginning_and_default_resume_behavior_is_not_delivered_again_after_restart_the_event_its_reconciliation_read() {
        RECONCILING.run(BEGINNING_DEFAULT, DcbSnapshotBeginningDefault.class, WHEN_THE_MARKER_IS_DELIVERED,
                List.of("historic-1", "historic-2", "live-1"),
                EVERYTHING_WRITTEN,
                (context, marker) -> {
                    boolean firstBoot = marker.equals("live-1");
                    DcbSnapshotBeginningDefault snapshot = context.getBean(DcbSnapshotBeginningDefault.class);
                    await().during(ofSeconds(1)).atMost(ofSeconds(10)).untilAsserted(() -> {
                        assertThat(snapshot.store.reads()).isEqualTo(firstBoot ? 3 : 2);
                        assertThat(snapshot.store.savedPositions()).containsExactly(firstBoot ? new Long[]{2L, 3L} : new Long[]{4L, 5L});
                    });
                    if (firstBoot) {
                        GlobalCheckpoint stored = GlobalCheckpoint.parse(requireNonNull(context.getBean(CheckpointStorage.class).read(BEGINNING_DEFAULT).block(ofSeconds(5))));
                        Checkpoint liveStart = stored.liveFrom().orElseThrow();
                        assertThat(stored.position()).as("position").isEqualTo(3);
                        assertThat(stored.replayTo()).as("head of the history").hasValue(2);
                        assertThat(AcknowledgedCheckpoint.cursorOf(liveStart).asString()).as("live start").isEqualTo(snapshot.store.liveStartWhileTheHistoryWasRead);
                        assertThat(AcknowledgedCheckpoint.evidenceOf(liveStart).map(AcknowledgedEvidence::keys)).as("acknowledged events")
                                .contains(List.of(new Key(requireNonNull(snapshot.store.live1Id), SOURCE)));
                    }
                });
    }

    private static void restart(String snapshotId, Class<? extends SnapshotRecorder> recorderType,
                                boolean storesCheckpoint, int expectedReadsFirstBoot, Consumer<List<Long>> expectedSavedFirstBoot,
                                int expectedReadsSecondBoot, Consumer<List<Long>> expectedSavedSecondBoot) {
        APPLICATION.run(snapshotId, recorderType, storesCheckpoint ? WHEN_THE_MARKER_IS_CHECKPOINTED : WHEN_THE_MARKER_IS_DELIVERED,
                List.of("historic-1", "historic-2", "live-1"),
                EVERYTHING_WRITTEN,
                (context, marker) -> {
                    boolean firstBoot = marker.equals("live-1");
                    CountingSnapshotStore store = context.getBean(recorderType).store;
                    // Held for a second so a delivery that arrives after the marker would fail the assertion.
                    await().during(ofSeconds(1)).atMost(ofSeconds(5)).untilAsserted(() -> {
                        assertThat(store.reads()).isEqualTo(firstBoot ? expectedReadsFirstBoot : expectedReadsSecondBoot);
                        (firstBoot ? expectedSavedFirstBoot : expectedSavedSecondBoot).accept(store.savedPositions());
                    });
                });
    }

    private static Consumer<List<Long>> exactly(Long... positions) {
        return saved -> assertThat(saved).containsExactly(positions);
    }

    private static Consumer<List<Long>> endingAt(long position) {
        return saved -> assertThat(saved).isNotEmpty().last().isEqualTo(position);
    }

    @SpringBootApplication
    @EnableOccurrentReactive
    static class RestartApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return ApplicationRestart.converter(typeMapper, "urn:occurrent:reactive-dcb-snapshot-resume-behavior");
        }

        @Bean
        EventWriter eventWriter(DcbEventStore dcbEventStore, CloudEventConverter<TestEvent> converter,
                                @Value("${test.before-subscribe}") String beforeSubscribe,
                                @Value("${test.after-start}") String afterStart,
                                @Value("${test.last-history}") String lastHistory,
                                ObjectProvider<DcbSnapshotBeginningSameAsStartAt> replaying,
                                ObjectProvider<ComposedCatchupModel> composedCatchupModel,
                                ObjectProvider<FluxSubscriptionModel> subscriptionModel) {
            // The BEGINNING snapshot replays the history on every boot. An event written while that replay still runs
            // is delivered by the replay and by the live feed, so the marker is written once the replay is over.
            Runnable replayIsOver = () -> {
                // The boot that writes the history has subscriptions off, so nothing replays and there is no model
                if (subscriptionModel.getIfAvailable() == null) {
                    return;
                }
                ReplayAwareSubscriptions replayAware = composedCatchupModel.getObject().catchupModelFor((SubscriptionModelCapability) subscriptionModel.getObject()).orElseThrow();
                await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> {
                    assertThat(replaying.getObject().names()).contains(lastHistory);
                    assertThat(replayAware.isCatchingUp("reactive-dcb-snapshot-beginning-same")).isFalse();
                });
            };
            return new EventWriter(name -> append(dcbEventStore, converter, new TestEvent(name)), beforeSubscribe, afterStart, replayIsOver);
        }

        @Bean
        DeliveryWitness deliveryWitness() {
            return new DeliveryWitness();
        }

        @Bean
        CountingSnapshotStore dcbSnapshotNowDefaultStore(ReactiveMongoOperations mongoOperations) {
            return new CountingSnapshotStore(mongoOperations, "reactive-dcb-snapshot-now-default");
        }

        @Bean
        DcbSnapshotNowDefault dcbSnapshotNowDefault(@Qualifier("dcbSnapshotNowDefaultStore") CountingSnapshotStore store, DeliveryWitness witness) {
            return new DcbSnapshotNowDefault(store, witness);
        }

        @Bean
        CountingSnapshotStore dcbSnapshotNowSameAsStartAtStore(ReactiveMongoOperations mongoOperations) {
            return new CountingSnapshotStore(mongoOperations, "reactive-dcb-snapshot-now-same");
        }

        @Bean
        DcbSnapshotNowSameAsStartAt dcbSnapshotNowSameAsStartAt(@Qualifier("dcbSnapshotNowSameAsStartAtStore") CountingSnapshotStore store, DeliveryWitness witness) {
            return new DcbSnapshotNowSameAsStartAt(store, witness);
        }

        @Bean
        CountingSnapshotStore dcbSnapshotBeginningSameAsStartAtStore(ReactiveMongoOperations mongoOperations) {
            return new CountingSnapshotStore(mongoOperations, "reactive-dcb-snapshot-beginning-same");
        }

        @Bean
        DcbSnapshotBeginningSameAsStartAt dcbSnapshotBeginningSameAsStartAt(@Qualifier("dcbSnapshotBeginningSameAsStartAtStore") CountingSnapshotStore store, DeliveryWitness witness) {
            return new DcbSnapshotBeginningSameAsStartAt(store, witness);
        }
    }

    @SpringBootApplication
    @EnableOccurrentReactive
    static class ReconcilingApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return ApplicationRestart.converter(typeMapper, SOURCE);
        }

        @Bean
        HoldingSnapshotStore dcbSnapshotBeginningDefaultStore(ReactiveMongoOperations mongoOperations, @Value("${test.after-start}") String afterStart) {
            return new HoldingSnapshotStore(mongoOperations, BEGINNING_DEFAULT, afterStart.equals("live-1"));
        }

        @Bean
        DcbSnapshotBeginningDefault dcbSnapshotBeginningDefault(HoldingSnapshotStore store) {
            return new DcbSnapshotBeginningDefault(store);
        }

        // live-1 is written while the delivery of historic-2 is held, and live-2 once while-down-1 is folded, so each
        // event is folded by the delivery the test expects
        @Bean
        EventWriter eventWriter(DcbEventStore dcbEventStore, CloudEventConverter<TestEvent> converter,
                                @Value("${test.before-subscribe}") String beforeSubscribe,
                                @Value("${test.after-start}") String afterStart,
                                HoldingSnapshotStore store, ObjectProvider<CheckpointStorage> checkpointStorage) {
            Runnable beforeAfterStart = () -> {
                if (afterStart.equals("live-1")) {
                    store.awaitHistoryHeld(checkpointStorage.getObject());
                } else if (afterStart.equals("live-2")) {
                    await().atMost(ofSeconds(30)).pollInterval(ofMillis(50)).untilAsserted(() -> assertThat(store.folded()).contains("while-down-1"));
                }
            };
            return new EventWriter(name -> {
                TestEvent event = new TestEvent(name);
                append(dcbEventStore, converter, event);
                if (name.equals("live-1")) {
                    store.live1Written(event.eventId());
                }
            }, beforeSubscribe, afterStart, beforeAfterStart);
        }
    }

    private static void append(DcbEventStore dcbEventStore, CloudEventConverter<TestEvent> converter, TestEvent event) {
        List<CloudEvent> cloudEvents = converter.toCloudEvents(List.of(event))
                .stream()
                .map(cloudEvent -> DcbCloudEvents.withTags(cloudEvent, List.of(TAG)))
                .toList();
        dcbEventStore.append(cloudEvents).block();
    }

    static class DcbSnapshotNowDefault extends SnapshotRecorder {
        DcbSnapshotNowDefault(CountingSnapshotStore store, DeliveryWitness witness) {
            super(store, witness);
        }

        @Snapshot(id = "reactive-dcb-snapshot-now-default", storeName = "dcbSnapshotNowDefaultStore", startAt = StartPosition.NOW, resumeBehavior = ResumeBehavior.DEFAULT)
        DcbSnapshotView<Folded, TestEvent> snapshot() {
            return foldingSnapshot();
        }
    }

    static class DcbSnapshotNowSameAsStartAt extends SnapshotRecorder {
        DcbSnapshotNowSameAsStartAt(CountingSnapshotStore store, DeliveryWitness witness) {
            super(store, witness);
        }

        @Snapshot(id = "reactive-dcb-snapshot-now-same", storeName = "dcbSnapshotNowSameAsStartAtStore", startAt = StartPosition.NOW, resumeBehavior = ResumeBehavior.SAME_AS_START_AT)
        DcbSnapshotView<Folded, TestEvent> snapshot() {
            return foldingSnapshot();
        }
    }

    static class DcbSnapshotBeginningSameAsStartAt extends SnapshotRecorder {
        DcbSnapshotBeginningSameAsStartAt(CountingSnapshotStore store, DeliveryWitness witness) {
            super(store, witness);
        }

        @Snapshot(id = "reactive-dcb-snapshot-beginning-same", storeName = "dcbSnapshotBeginningSameAsStartAtStore", startAt = StartPosition.BEGINNING, resumeBehavior = ResumeBehavior.SAME_AS_START_AT)
        DcbSnapshotView<Folded, TestEvent> snapshot() {
            return foldingSnapshot();
        }
    }

    static class DcbSnapshotBeginningDefault implements Recorder {
        final HoldingSnapshotStore store;

        DcbSnapshotBeginningDefault(HoldingSnapshotStore store) {
            this.store = store;
        }

        @Snapshot(id = BEGINNING_DEFAULT, storeName = "dcbSnapshotBeginningDefaultStore", startAt = StartPosition.BEGINNING, resumeBehavior = ResumeBehavior.DEFAULT)
        DcbSnapshotView<Folded, TestEvent> snapshot() {
            return foldingSnapshot();
        }

        @Override
        public List<String> names() {
            return store.folded();
        }

        @Override
        public @Nullable String checkpointOf(String name) {
            return null;
        }
    }

    // Holds the second read, the one historic-2 is folded with, until live-1 is written. Only on the boot that writes
    // live-1, so the boot that writes the history and the second boot run unheld.
    static class HoldingSnapshotStore extends CountingSnapshotStore {
        private final boolean holds;
        private final CountDownLatch secondReadHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> live1Written = new CompletableFuture<>();
        volatile @Nullable String live1Id;
        volatile @Nullable String liveStartWhileTheHistoryWasRead;

        HoldingSnapshotStore(ReactiveMongoOperations mongoOperations, String snapshotId, boolean holds) {
            super(mongoOperations, snapshotId);
            this.holds = holds;
        }

        @Override
        public Mono<org.occurrent.dsl.snapshot.Snapshot<Folded>> findLatest(String key) {
            Mono<org.occurrent.dsl.snapshot.Snapshot<Folded>> read = super.findLatest(key);
            if (!holds || reads() != 2) {
                return read;
            }
            secondReadHeld.countDown();
            return Mono.fromFuture(live1Written.orTimeout(30, TimeUnit.SECONDS)).then(read);
        }

        // The checkpoint stored for historic-1 holds the live start the whole catch-up goes live from
        void awaitHistoryHeld(CheckpointStorage checkpointStorage) {
            try {
                assertThat(secondReadHeld.await(30, TimeUnit.SECONDS)).as("the delivery of historic-2 is held").isTrue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            Checkpoint stored = requireNonNull(checkpointStorage.read(BEGINNING_DEFAULT).block(ofSeconds(5)));
            liveStartWhileTheHistoryWasRead = AcknowledgedCheckpoint.cursorOf(GlobalCheckpoint.parse(stored).liveFrom().orElseThrow()).asString();
        }

        void live1Written(String eventId) {
            live1Id = eventId;
            live1Written.complete(null);
        }
    }

    // Delivered every event written while it runs, with the checkpoint of each, which a snapshot is not given.
    static class DeliveryWitness extends RecordingSubscriber {
        @DcbSubscription(id = "reactive-dcb-snapshot-witness", startAt = StartPosition.NOW, resumeBehavior = ResumeBehavior.SAME_AS_START_AT)
        Mono<Void> on(TestEvent event, EventMetadata metadata) {
            return record(event, metadata);
        }
    }

    // The snapshot is stored in MongoDB, so the names it folded on the first boot are still there on the second.
    abstract static class SnapshotRecorder implements Recorder {
        final CountingSnapshotStore store;
        private final DeliveryWitness witness;

        SnapshotRecorder(CountingSnapshotStore store, DeliveryWitness witness) {
            this.store = store;
            this.witness = witness;
        }

        @Override
        public List<String> names() {
            return store.folded();
        }

        @Override
        public @Nullable String checkpointOf(String name) {
            return witness.checkpointOf(name);
        }
    }

    static class CountingSnapshotStore implements ReactiveSnapshotStore<Folded> {
        private static final String KEY = DcbSnapshotKeys.canonicalKey(DcbCriteria.tags(TAG));

        private final ReactiveSnapshotStore<Folded> delegate;
        private final AtomicInteger reads = new AtomicInteger();
        private final CopyOnWriteArrayList<Long> savedPositions = new CopyOnWriteArrayList<>();

        CountingSnapshotStore(ReactiveMongoOperations mongoOperations, String snapshotId) {
            this.delegate = new ReactiveSpringMongoSnapshotStore<>(mongoOperations, Folded.class, "occurrent-snapshot-" + snapshotId);
        }

        @Override
        public Mono<org.occurrent.dsl.snapshot.Snapshot<Folded>> findLatest(String key) {
            reads.incrementAndGet();
            return delegate.findLatest(key);
        }

        @Override
        public Mono<Void> save(String key, org.occurrent.dsl.snapshot.Snapshot<Folded> snapshot) {
            return delegate.save(key, snapshot).doOnSuccess(ignored -> savedPositions.add(snapshot.highestFoldedPosition()));
        }

        int reads() {
            return reads.get();
        }

        List<Long> savedPositions() {
            return List.copyOf(savedPositions);
        }

        // Read from the delegate so that looking at the state is not counted as a read.
        List<String> folded() {
            return delegate.findLatest(KEY).blockOptional().map(snapshot -> snapshot.state().names()).orElse(List.of());
        }
    }

    private static DcbSnapshotView<Folded, TestEvent> foldingSnapshot() {
        return new DcbSnapshotView<>(
                SnapshotView.<Folded, TestEvent>builder(new Folded(List.of()))
                        .on(TestEvent.class, (state, event) -> new Folded(Stream.concat(state.names().stream(), Stream.of(event.name())).toList()))
                        .build(),
                DcbCriteria.tags(TAG));
    }

    record Folded(List<String> names) {
    }
}
