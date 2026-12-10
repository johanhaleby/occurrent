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
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.eventstore.api.AppendId;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class RecordingReactiveUpdateTest {

    private static final String PROJECTION_ID = "orderStatus";

    @Test
    void records_the_events_appendid_after_the_delegates_mono_completes() {
        List<String> order = new ArrayList<>();
        BiFunction<EventMetadata, String, Mono<Void>> delegate = orderTrackingDelegate(order, "delegate");
        AppliedAppendStore store = orderTrackingStore(AppliedAppendStore.inMemory(), order, "record");

        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(delegate, PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(AppendId.mint()), "event")).verifyComplete();

        assertThat(order).containsExactly("delegate", "record");
    }

    @Test
    void nothing_is_recorded_while_a_catch_up_is_reading_its_history() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        recording.catchupStarted(new Object());
        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyComplete();

        assertThat(store.hasApplied(PROJECTION_ID, appendId)).isFalse();
    }

    @Test
    void nothing_is_recorded_when_the_delegates_mono_errors() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        BiFunction<EventMetadata, String, Mono<Void>> delegate = (metadata, event) -> Mono.error(new RuntimeException("delegate failed"));
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(delegate, PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyError(RuntimeException.class);

        assertThat(store.hasApplied(PROJECTION_ID, appendId)).isFalse();
    }

    // The view has applied the event by then, so an error here would make the subscription redeliver it. The record is
    // written by the recording poll instead.
    @Test
    void the_update_completes_when_the_store_fails_to_record_the_append() {
        AppendId appendId = AppendId.mint();
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                throw new IllegalStateException("the store is down");
            }

            @Override
            public boolean hasApplied(String projectionId, AppendId appendId) {
                return false;
            }

            @Override
            public void clear(String projectionId) {
            }
        };
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyComplete();
    }

    @Test
    void an_event_with_no_appendid_extension_is_skipped_without_erroring() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(EventMetadata.empty(), "event")).verifyComplete();
    }

    @Test
    void an_event_with_a_malformed_non_uuid_appendid_is_skipped_without_erroring() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);
        EventMetadata malformed = new EventMetadata(Map.of(OccurrentCloudEventExtension.APPEND_ID, "not-a-uuid"));

        StepVerifier.create(recording.apply(malformed, "event")).verifyComplete();
    }

    @Test
    void a_repeated_appendid_is_written_once() {
        List<String> storeCalls = new ArrayList<>();
        AppliedAppendStore store = orderTrackingStore(AppliedAppendStore.inMemory(), storeCalls, "recordApplied");
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event1")).verifyComplete();
        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event2")).verifyComplete();

        assertThat(storeCalls).containsExactly("recordApplied");
    }

    // cannotPossiblyRecord being right about a repeat is the assertion above. This one is about the hop itself: a
    // test that only checked the final store state would still pass with cannotPossiblyRecord deleted, since
    // recordIfReady reaches that same state either way, just after paying for boundedElastic every time.
    @Test
    void a_repeated_appendid_completes_on_the_calling_thread_instead_of_hopping_to_boundedElastic() {
        List<String> completionThreads = new ArrayList<>();
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event1")
                        .doOnSuccess(ignored -> completionThreads.add(Thread.currentThread().getName())))
                .verifyComplete();
        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event2")
                        .doOnSuccess(ignored -> completionThreads.add(Thread.currentThread().getName())))
                .verifyComplete();

        assertThat(completionThreads).hasSize(2);
        assertThat(completionThreads.get(0)).as("the first delivery records, so it hops to record it").startsWith("boundedElastic");
        assertThat(completionThreads.get(1)).as("the second delivery is already recorded, so it never hops").isEqualTo(Thread.currentThread().getName());
    }

    @Test
    void a_catch_up_clears_and_recording_resumes_once_its_history_has_been_read() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId before = AppendId.mint();
        store.recordApplied(PROJECTION_ID, before);
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.pollForClear();

        assertThat(store.hasApplied(PROJECTION_ID, before)).isFalse();

        recording.historyRead(episode);
        AppendId after = AppendId.mint();
        StepVerifier.create(recording.apply(metadataWithAppendId(after), "event")).verifyComplete();

        assertThat(store.hasApplied(PROJECTION_ID, after)).isTrue();
    }

    @Test
    void a_failing_clear_leaves_the_recorder_non_recording_and_a_later_successful_clear_re_enables_it() {
        FlakyClearStore store = new FlakyClearStore();
        AppendId first = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.historyRead(episode);
        recording.pollForClear(); // first clear attempt, which fails
        StepVerifier.create(recording.apply(metadataWithAppendId(first), "event-during-failed-clear")).verifyComplete();
        assertThat(store.hasApplied(PROJECTION_ID, first)).isFalse();

        store.clearShouldFail = false;
        AppendId second = AppendId.mint();
        StepVerifier.create(recording.apply(metadataWithAppendId(second), "event-after-successful-clear")).verifyComplete();
        recording.pollForClear();

        assertThat(store.hasApplied(PROJECTION_ID, second)).isTrue();
    }

    @Test
    void nothing_is_recorded_for_a_delegate_that_reports_skipping_the_event() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(skippingDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyComplete();

        assertThat(store.hasApplied(PROJECTION_ID, appendId)).isFalse();
    }

    @Test
    void an_applied_event_is_still_recorded_when_the_delegate_can_report_skipping() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(applyingDelegate(), PROJECTION_ID, store);

        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyComplete();

        assertThat(store.hasApplied(PROJECTION_ID, appendId)).isTrue();
    }

    @Test
    void replayCompleted_chains_the_delegates_mono_first() {
        List<String> order = new ArrayList<>();
        ReactiveReplayAware delegate = new ReactiveReplayAware() {
            @Override
            public void replayStarted() {
                order.add("delegate-started");
            }

            @Override
            public Mono<Void> replayCompleted() {
                return Mono.<Void>empty().doOnSuccess(ignored -> order.add("delegate-completed"));
            }

            @Override
            public void replayAbandoned() {
                order.add("delegate-abandoned");
            }

            @Override
            public Mono<Void> alreadyDeliveredByReplay(EventMetadata metadata) {
                return Mono.<Void>empty().doOnSuccess(ignored -> order.add("delegate-already-delivered"));
            }
        };
        BiFunction<EventMetadata, String, Mono<Void>> update = (metadata, event) -> Mono.empty();
        RecordingReactiveUpdate<String> recording = newRecordingWithDelegateLifecycle(update, delegate);

        recording.replayStarted();
        StepVerifier.create(recording.replayCompleted()).verifyComplete();
        recording.replayAbandoned();
        StepVerifier.create(recording.alreadyDeliveredByReplay(EventMetadata.empty())).verifyComplete();

        assertThat(order).containsExactly("delegate-started", "delegate-completed", "delegate-abandoned", "delegate-already-delivered");
    }

    private static RecordingReactiveUpdate<String> newRecordingWithDelegateLifecycle(BiFunction<EventMetadata, String, Mono<Void>> update, ReactiveReplayAware lifecycle) {
        BiFunction<EventMetadata, String, Mono<Void>> delegate = new DelegateWithLifecycle(update, lifecycle);
        return new RecordingReactiveUpdate<>(delegate, PROJECTION_ID, AppliedAppendStore.inMemory());
    }

    private static final class DelegateWithLifecycle implements BiFunction<EventMetadata, String, Mono<Void>>, ReactiveReplayAware {
        private final BiFunction<EventMetadata, String, Mono<Void>> update;
        private final ReactiveReplayAware lifecycle;

        private DelegateWithLifecycle(BiFunction<EventMetadata, String, Mono<Void>> update, ReactiveReplayAware lifecycle) {
            this.update = update;
            this.lifecycle = lifecycle;
        }

        @Override
        public Mono<Void> apply(EventMetadata metadata, String event) {
            return update.apply(metadata, event);
        }

        @Override
        public void replayStarted() {
            lifecycle.replayStarted();
        }

        @Override
        public Mono<Void> replayCompleted() {
            return lifecycle.replayCompleted();
        }

        @Override
        public void replayAbandoned() {
            lifecycle.replayAbandoned();
        }

        @Override
        public Mono<Void> alreadyDeliveredByReplay(EventMetadata metadata) {
            return lifecycle.alreadyDeliveredByReplay(metadata);
        }
    }

    // A subscription model hands the recorder the CloudEvent of a live copy the replay already delivered. Delivered is
    // not applied, so the append is recorded only when the replay applied an event of it.
    @Test
    void a_live_copy_the_replay_delivered_records_its_append_only_when_the_replay_applied_an_event_of_it() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId skipped = AppendId.mint();
        AppendId applied = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(delegateApplyingOnly("applied"), PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        StepVerifier.create(recording.apply(metadataWithAppendId(skipped), "skipped")).verifyComplete();
        StepVerifier.create(recording.apply(metadataWithAppendId(applied), "applied")).verifyComplete();
        recording.historyRead(episode);
        recording.alreadyDeliveredByReplay(cloudEventWithAppendId(skipped));
        recording.alreadyDeliveredByReplay(cloudEventWithAppendId(applied));

        assertThat(store.hasApplied(PROJECTION_ID, skipped)).isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, applied)).isTrue();
    }

    // A view that buffers during a replay discards that buffer when the replay is stopped, so once a pull feed has
    // abandoned its replay nothing that replay applied counts any more.
    @Test
    void an_abandoned_replay_leaves_nothing_a_later_suppressed_copy_can_record() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId appendId = AppendId.mint();
        RecordingReactiveUpdate<String> recording = new RecordingReactiveUpdate<>(noopDelegate(), PROJECTION_ID, store);

        recording.replayStarted();
        StepVerifier.create(recording.apply(metadataWithAppendId(appendId), "event")).verifyComplete();
        recording.replayAbandoned();
        StepVerifier.create(recording.alreadyDeliveredByReplay(metadataWithAppendId(appendId))).verifyComplete();

        assertThat(store.hasApplied(PROJECTION_ID, appendId)).isFalse();
    }

    private static EventMetadata metadataWithAppendId(AppendId appendId) {
        return new EventMetadata(Map.of(OccurrentCloudEventExtension.APPEND_ID, appendId.toString()));
    }

    private static CloudEvent cloudEventWithAppendId(AppendId appendId) {
        return CloudEventBuilder.v1()
                .withId(appendId.toString())
                .withSource(URI.create("urn:occurrent:test"))
                .withType("Event")
                .withExtension(OccurrentCloudEventExtension.APPEND_ID, appendId.toString())
                .build();
    }

    private static BiFunction<EventMetadata, String, Mono<Void>> delegateApplyingOnly(String appliedEvent) {
        return new ApplyingOnlyDelegate(appliedEvent);
    }

    private static final class ApplyingOnlyDelegate implements BiFunction<EventMetadata, String, Mono<Void>>, SkippableUpdate<String> {
        private final String appliedEvent;

        private ApplyingOnlyDelegate(String appliedEvent) {
            this.appliedEvent = appliedEvent;
        }

        @Override
        public Mono<Void> apply(EventMetadata metadata, String event) {
            return Mono.empty();
        }

        @Override
        public Mono<Boolean> applyReportingWhetherApplied(EventMetadata metadata, String event) {
            return Mono.just(event.equals(appliedEvent));
        }
    }

    private static BiFunction<EventMetadata, String, Mono<Void>> noopDelegate() {
        return (metadata, event) -> Mono.empty();
    }

    // Mirrors CoalescingMaterializedUpdate's own null-id skip, without needing a real ViewStateRepository.
    private static BiFunction<EventMetadata, String, Mono<Void>> skippingDelegate() {
        return new SkippableDelegate(false);
    }

    private static BiFunction<EventMetadata, String, Mono<Void>> applyingDelegate() {
        return new SkippableDelegate(true);
    }

    private static final class SkippableDelegate implements BiFunction<EventMetadata, String, Mono<Void>>, SkippableUpdate<String> {
        private final boolean applies;

        private SkippableDelegate(boolean applies) {
            this.applies = applies;
        }

        @Override
        public Mono<Void> apply(EventMetadata metadata, String event) {
            return Mono.empty();
        }

        @Override
        public Mono<Boolean> applyReportingWhetherApplied(EventMetadata metadata, String event) {
            return Mono.just(applies);
        }
    }

    private static BiFunction<EventMetadata, String, Mono<Void>> orderTrackingDelegate(List<String> order, String marker) {
        return (metadata, event) -> Mono.<Void>empty().doOnSuccess(ignored -> order.add(marker));
    }

    private static AppliedAppendStore orderTrackingStore(AppliedAppendStore delegate, List<String> order, String marker) {
        return new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                order.add(marker);
                delegate.recordApplied(projectionId, appendId);
            }

            @Override
            public boolean hasApplied(String projectionId, AppendId appendId) {
                return delegate.hasApplied(projectionId, appendId);
            }

            @Override
            public void clear(String projectionId) {
                delegate.clear(projectionId);
            }
        };
    }

    private static final class FlakyClearStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        boolean clearShouldFail = true;

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            delegate.recordApplied(projectionId, appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            if (clearShouldFail) {
                throw new RuntimeException("clear failed");
            }
            delegate.clear(projectionId);
        }
    }
}
