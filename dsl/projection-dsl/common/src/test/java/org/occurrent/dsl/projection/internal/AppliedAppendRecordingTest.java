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

package org.occurrent.dsl.projection.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupThenLiveOptions;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.eventstore.api.AppendId;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class AppliedAppendRecordingTest {

    private static final String PROJECTION_ID = "orders";

    // Reproduces the race a shared lock closes: without one, a live delivery could read "ready" just before a
    // catch-up's clear ran, then write its append back in right after that clear finished, reinstating a record the
    // clear was supposed to remove.
    @Test
    void a_concurrent_catch_up_cannot_interleave_between_the_readiness_check_and_the_write_it_authorized() throws InterruptedException {
        List<String> order = new ArrayList<>();
        CountDownLatch recordingStarted = new CountDownLatch(1);
        CountDownLatch catchupAnnounced = new CountDownLatch(1);
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                order.add("record-start");
                recordingStarted.countDown();
                try {
                    // Gives the concurrent catch-up announcement below a window to run. It must not be able to: it
                    // needs the same lock this write is still holding.
                    catchupAnnounced.await(200, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                delegate.recordApplied(projectionId, appendId);
                order.add("record-end");
            }

            @Override
            public boolean hasApplied(String projectionId, AppendId appendId) {
                return delegate.hasApplied(projectionId, appendId);
            }

            @Override
            public void clear(String projectionId) {
                order.add("clear");
                delegate.clear(projectionId);
            }
        };
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);

        Thread recorder = new Thread(() -> recording.recordIfReady(metadataWithAppendId(AppendId.mint())));
        recorder.start();
        recordingStarted.await();
        recording.catchupStarted(new Object());
        catchupAnnounced.countDown();
        recorder.join(TimeUnit.SECONDS.toMillis(5));
        recording.pollForClear();

        assertThat(recorder.isAlive()).isFalse();
        assertThat(order).containsExactly("record-start", "record-end", "clear");
    }

    // Both signals are sent from the thread driving the catch-up, and on the blocking stream model the boundary is
    // sent from inside the replay's own loop. If either waited on the lock the store calls are made under, an
    // unavailable store would stall the replay itself rather than only the recording.
    @Test
    void neither_signal_waits_for_a_store_call_already_in_flight() throws InterruptedException {
        CountDownLatch clearEntered = new CountDownLatch(1);
        CountDownLatch releaseClear = new CountDownLatch(1);
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppliedAppendStore heldStore = new AppliedAppendStore() {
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
                clearEntered.countDown();
                awaitFor(releaseClear);
                delegate.clear(projectionId);
            }
        };
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, heldStore);

        // A first catch-up, whose clear the poll below runs and gets stuck in.
        recording.catchupStarted(new Object());
        Thread stuckInClear = new Thread(recording::pollForClear);
        stuckInClear.start();
        assertThat(clearEntered.await(5, TimeUnit.SECONDS)).isTrue();

        Object episode = new Object();
        CountDownLatch signalsReturned = new CountDownLatch(1);
        Thread signalling = new Thread(() -> {
            recording.catchupStarted(episode);
            recording.historyRead(episode);
            signalsReturned.countDown();
        });
        signalling.start();

        assertThat(signalsReturned.await(2, TimeUnit.SECONDS))
                .as("both signals returned while the store call was still in flight")
                .isTrue();

        releaseClear.countDown();
        stuckInClear.join(TimeUnit.SECONDS.toMillis(30));
        signalling.join(TimeUnit.SECONDS.toMillis(5));
    }

    // cannotPossiblyRecord is the one method on this class a caller may call from a thread that must never block,
    // so it has to answer instead of waiting whenever clearLock is already held by a store call in flight, the
    // same store call neither_signal_waits_for_a_store_call_already_in_flight above proves the two signals never
    // wait for either.
    @Test
    void cannotPossiblyRecord_answers_false_at_once_rather_than_waiting_for_a_store_call_already_in_flight() throws InterruptedException {
        CountDownLatch clearEntered = new CountDownLatch(1);
        CountDownLatch releaseClear = new CountDownLatch(1);
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppliedAppendStore heldStore = new AppliedAppendStore() {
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
                clearEntered.countDown();
                awaitFor(releaseClear);
                delegate.clear(projectionId);
            }
        };
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, heldStore);
        recording.catchupStarted(new Object());
        Thread stuckInClear = new Thread(recording::pollForClear);
        stuckInClear.start();
        assertThat(clearEntered.await(5, TimeUnit.SECONDS)).isTrue();

        CountDownLatch answered = new CountDownLatch(1);
        AtomicBoolean cannotPossiblyRecord = new AtomicBoolean(true);
        Thread asking = new Thread(() -> {
            cannotPossiblyRecord.set(recording.cannotPossiblyRecord(metadataWithAppendId(AppendId.mint())));
            answered.countDown();
        });
        asking.start();

        assertThat(answered.await(2, TimeUnit.SECONDS))
                .as("answered while the store call was still in flight, rather than waiting for it")
                .isTrue();
        assertThat(cannotPossiblyRecord.get()).isFalse();

        releaseClear.countDown();
        stuckInClear.join(TimeUnit.SECONDS.toMillis(30));
        asking.join(TimeUnit.SECONDS.toMillis(5));
    }

    @Test
    void the_first_delivery_after_a_catch_up_starts_runs_the_clear_that_catch_up_owes() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId before = AppendId.mint();
        store.recordApplied(PROJECTION_ID, before);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);

        recording.catchupStarted(new Object());
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(store.hasApplied(PROJECTION_ID, before)).isFalse();
    }

    // A catch-up whose deliveries were all filtered out server-side gives the recorder nothing to run the clear on,
    // so the poll has to.
    @Test
    void a_poll_tick_runs_the_clear_for_a_catch_up_that_delivered_nothing() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppendId before = AppendId.mint();
        store.recordApplied(PROJECTION_ID, before);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);

        recording.catchupStarted(new Object());
        boolean stillOwed = recording.pollForClear();

        assertThat(stillOwed).isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, before)).isFalse();
    }

    // The signal is sent from the thread that registers the catch-up, before anything that could deliver exists, so
    // it must not block that thread on a store round trip.
    @Test
    void catchupStarted_touches_the_store_on_no_thread_of_its_own() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));

        recording.catchupStarted(new Object());

        assertThat(clears).isEmpty();
    }

    // The defect this design exists to fix (#890). A catch-up delivers the events written since it started through
    // the same action it used for the history, and for some of them that is the only delivery, so treating the whole
    // catch-up as history loses them.
    @Test
    void an_append_delivered_after_the_history_has_been_read_is_recorded_even_though_the_catch_up_has_not_handed_over() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        AppendId history = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(history));
        assertThat(store.hasApplied(PROJECTION_ID, history)).isFalse();

        recording.historyRead(episode);
        AppendId writtenDuringTheCatchup = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(writtenDuringTheCatchup));

        assertThat(store.hasApplied(PROJECTION_ID, writtenDuringTheCatchup)).isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, history)).isFalse();
    }

    // The episode token, and the whole reason there is one. A catch-up that lost its subscription can still be
    // running when its replacement starts, and its history-read signal arriving late must not move the replacement
    // past a history the replacement has not read yet.
    @Test
    void a_history_read_from_a_catch_up_that_has_been_replaced_does_not_start_recording_for_the_replacement() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object replaced = new Object();
        Object replacement = new Object();

        recording.catchupStarted(replaced);
        recording.catchupStarted(replacement);
        recording.historyRead(replaced);

        AppendId historyOfTheReplacement = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(historyOfTheReplacement));
        assertThat(store.hasApplied(PROJECTION_ID, historyOfTheReplacement)).isFalse();

        recording.historyRead(replacement);
        AppendId writtenDuringTheReplacement = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(writtenDuringTheReplacement));

        assertThat(store.hasApplied(PROJECTION_ID, writtenDuringTheReplacement)).isTrue();
    }

    // Every delivery seen while the history is being read attempts the clear, but a clear that already succeeded is
    // not run again: a history of N events must clear once, not N times.
    @Test
    void a_catch_up_clears_the_store_at_most_once_across_every_delivery_of_its_history() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));

        recording.catchupStarted(new Object());
        for (int i = 0; i < 1000; i++) {
            recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        }

        assertThat(clears).hasSize(1);
    }

    // A poll tick runs the clear the catch-up owes, and a delivery arriving afterwards must not run it again. The
    // poll holds a projection at its fast interval for the whole catch-up, so a tick landing between two history
    // deliveries is the ordinary interleaving rather than an unlucky one.
    @Test
    void a_poll_tick_during_the_history_leaves_nothing_for_the_next_delivery_to_clear_again() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));

        recording.catchupStarted(new Object());
        recording.pollForClear();
        for (int i = 0; i < 1000; i++) {
            recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        }

        assertThat(clears).hasSize(1);
    }

    @Test
    void a_second_catch_up_clears_again() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));

        Object first = new Object();
        recording.catchupStarted(first);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        assertThat(clears).hasSize(1);

        recording.historyRead(first);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        recording.catchupStarted(new Object());
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(clears).hasSize(2);
    }

    // A stop parks a catch-up after its history has been read and a start reads that history again. Nothing goes
    // live in between, so the second catch-up's start is the only thing that can say so.
    @Test
    void a_catch_up_relaunched_after_its_history_was_read_clears_again_with_no_live_delivery_in_between() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));

        Object parked = new Object();
        recording.catchupStarted(parked);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.historyRead(parked);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        assertThat(clears).hasSize(1);

        recording.catchupStarted(new Object());
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(clears).hasSize(2);
    }

    // The full state machine: a failing clear is retried on every delivery until it succeeds, and once it succeeds,
    // every later delivery in the same catch-up is left alone rather than retried.
    @Test
    void a_failing_clear_is_retried_every_delivery_until_it_succeeds_then_suppressed_for_the_rest_of_the_catch_up() {
        List<String> clears = new ArrayList<>();
        AtomicBoolean clearShouldFail = new AtomicBoolean(true);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, clearShouldFail));

        recording.catchupStarted(new Object());
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        assertThat(clears).hasSize(2);

        clearShouldFail.set(false);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        assertThat(clears).hasSize(3);

        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        assertThat(clears).hasSize(3);
    }

    // A failing clear keeps recording off and is retried, and never fails the delivery or the poll that ran it. An
    // AppliedAppendStore written in Kotlin can throw a checked exception from clear() without declaring it.
    @Test
    void a_clear_that_throws_a_checked_exception_fails_neither_the_delivery_nor_the_poll() {
        assertThatAFailingClearFailsNeitherTheDeliveryNorThePoll(new IOException("the store is down"));
    }

    @Test
    void a_clear_that_throws_a_runtime_exception_fails_neither_the_delivery_nor_the_poll() {
        assertThatAFailingClearFailsNeitherTheDeliveryNorThePoll(new IllegalStateException("the store is down"));
    }

    private static void assertThatAFailingClearFailsNeitherTheDeliveryNorThePoll(Exception clearFailure) {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(true), clearFailure));
        recording.catchupStarted(new Object());

        Throwable thrownByDelivery = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(AppendId.mint())));
        Throwable thrownByPoll = catchThrowable(recording::pollForClear);

        assertThat(thrownByDelivery).as("a delivery while the owed clear fails").isNull();
        assertThat(thrownByPoll).as("a poll while the owed clear fails").isNull();
        assertThat(clears).hasSize(2);
    }

    // The clear stays a precondition after the history has been read, so a projection whose history read handled
    // nothing (an empty store, or a filter that matched none of it) still clears before it records anything.
    @Test
    void the_events_written_since_a_catch_up_started_clear_once_before_they_record_and_not_again_per_delivery() {
        List<String> clears = new ArrayList<>();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, clearCountingStore(clears, new AtomicBoolean(false)));
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.historyRead(episode);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(clears).hasSize(1);
    }

    // Recording an append while a clear is owed would only give that clear something more to delete, so it waits.
    // Without the wait the append is lost for good, since this catch-up is the only delivery it gets.
    @Test
    void an_append_handled_while_a_clear_is_owed_is_written_once_that_clear_succeeds() {
        List<String> clears = new ArrayList<>();
        AtomicBoolean clearShouldFail = new AtomicBoolean(true);
        AppliedAppendStore store = clearCountingStore(clears, clearShouldFail);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.historyRead(episode);
        AppendId first = AppendId.mint();
        AppendId second = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(first));
        recording.recordIfReady(metadataWithAppendId(second));
        assertThat(store.hasApplied(PROJECTION_ID, first)).isFalse();

        clearShouldFail.set(false);
        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(store.hasApplied(PROJECTION_ID, first)).isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, second)).isTrue();
    }

    // retryPendingClear runs the clear and deliberately writes nothing, since it is not told which catch-up the
    // projection is in. The next delivery is what has to notice the buffer is now writable.
    @Test
    void appends_waiting_for_a_clear_are_written_by_the_next_delivery_when_retryPendingClear_made_that_clear_succeed() {
        AtomicBoolean clearShouldFail = new AtomicBoolean(true);
        AppliedAppendStore store = clearCountingStore(new ArrayList<>(), clearShouldFail);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.historyRead(episode);
        AppendId waiting = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(waiting));
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isFalse();

        clearShouldFail.set(false);
        recording.retryPendingClear();
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isFalse();

        recording.recordIfReady(metadataWithAppendId(AppendId.mint()));

        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isTrue();
    }

    // pollForClear does know, so it writes them itself. This is what keeps a projection that has gone quiet from
    // holding an append until its next delivery, which may never come.
    @Test
    void appends_waiting_for_a_clear_are_written_by_the_poll_tick_that_makes_that_clear_succeed() {
        AtomicBoolean clearShouldFail = new AtomicBoolean(true);
        AppliedAppendStore store = clearCountingStore(new ArrayList<>(), clearShouldFail);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.historyRead(episode);
        AppendId waiting = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(waiting));
        assertThat(recording.pollForClear()).isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isFalse();

        clearShouldFail.set(false);

        assertThat(recording.pollForClear()).isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isTrue();
    }

    // A catch-up starting means the read model is being built from scratch, so anything a previous one was still
    // holding describes events that read model has not been given.
    @Test
    void appends_waiting_for_a_clear_are_dropped_when_the_next_catch_up_starts() {
        AtomicBoolean clearShouldFail = new AtomicBoolean(true);
        AppliedAppendStore store = clearCountingStore(new ArrayList<>(), clearShouldFail);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object first = new Object();

        recording.catchupStarted(first);
        recording.historyRead(first);
        AppendId waiting = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(waiting));
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isFalse();

        clearShouldFail.set(false);
        Object second = new Object();
        recording.catchupStarted(second);
        recording.historyRead(second);
        AppendId afterTheSecondCatchup = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(afterTheSecondCatchup));

        assertThat(store.hasApplied(PROJECTION_ID, waiting)).isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, afterTheSecondCatchup)).isTrue();
    }

    @Test
    void a_projection_that_has_never_caught_up_records_every_append_it_is_given() {
        List<String> clears = new ArrayList<>();
        AppliedAppendStore store = clearCountingStore(clears, new AtomicBoolean(false));
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);

        AppendId first = AppendId.mint();
        AppendId second = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(first));
        recording.recordIfReady(metadataWithAppendId(second));

        assertThat(clears).isEmpty();
        assertThat(store.hasApplied(PROJECTION_ID, first)).isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, second)).isTrue();
    }

    private static void awaitFor(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out waiting for the test to release the store");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    // An append with several events is applied more than once during one replay, and the handover remembers events
    // rather than appends, so an append whose later events are still in the handover's cache has to still be here.
    // Forgetting it would leave a suppressed live copy of one of those events unrecorded and its wait timing out.
    @Test
    void an_append_applied_again_outlives_the_appends_added_before_it() {
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, AppliedAppendStore.inMemory());
        Object episode = new Object();
        recording.catchupStarted(episode);
        AppendId shared = AppendId.mint();
        recording.applied(metadataWithAppendId(shared));
        for (int i = 0; i < CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE - 1; i++) {
            recording.applied(metadataWithAppendId(AppendId.mint()));
        }

        // A second event of the same append, then one more append, which is what pushes the oldest entry out.
        recording.applied(metadataWithAppendId(shared));
        recording.applied(metadataWithAppendId(AppendId.mint()));

        assertThat(recording.appliedByReplay(metadataWithAppendId(shared)))
                .as("the append was applied again, so it is not the oldest entry any more").isTrue();
    }

    // Asking about an append is not using it. A suppression can be reported while the replay is still reading its
    // history, so questions about other appends would otherwise make this one the oldest and have it forgotten while a
    // live copy of its events can still be suppressed.
    @Test
    void asking_about_other_appends_does_not_make_an_applied_one_the_oldest() {
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, AppliedAppendStore.inMemory());
        Object episode = new Object();
        recording.catchupStarted(episode);
        AppendId shared = AppendId.mint();
        recording.applied(metadataWithAppendId(shared));
        List<AppendId> others = new ArrayList<>();
        for (int i = 0; i < CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE - 1; i++) {
            AppendId other = AppendId.mint();
            others.add(other);
            recording.applied(metadataWithAppendId(other));
        }
        recording.applied(metadataWithAppendId(shared));

        others.forEach(other -> recording.appliedByReplay(metadataWithAppendId(other)));
        recording.applied(metadataWithAppendId(AppendId.mint()));

        assertThat(recording.appliedByReplay(metadataWithAppendId(shared)))
                .as("the questions about the other appends did not make this one the oldest").isTrue();
    }

    // The defect behind #1603. An append whose write threw was forgotten, so when it was the last event of its append
    // and nobody offered that event again, no receipt was ever written.
    @Test
    void an_append_whose_write_threw_is_written_by_a_poll_tick_once_the_store_recovers_with_no_catch_up() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId a = AppendId.mint();

        Throwable thrown = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));
        failing.set(false);
        boolean stillOwed = recording.pollForClear();

        assertThat(thrown).isInstanceOf(RuntimeException.class).hasMessage("recordApplied failed");
        assertThat(written).containsExactly(a);
        assertThat(stillOwed).isFalse();
    }

    @Test
    void an_append_whose_write_threw_after_the_history_was_read_is_written_by_a_poll_tick_once_the_store_recovers() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.pollForClear();
        recording.historyRead(episode);
        AppendId a = AppendId.mint();

        Throwable thrown = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));
        failing.set(false);
        boolean stillOwed = recording.pollForClear();

        assertThat(thrown).isInstanceOf(RuntimeException.class);
        assertThat(written).containsExactly(a);
        assertThat(stillOwed).isFalse();
    }

    @Test
    void a_poll_tick_that_cannot_write_what_waits_does_not_throw_and_says_it_is_still_owed_until_the_store_recovers() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId a = AppendId.mint();
        catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));

        boolean[] stillOwedWhileFailing = new boolean[1];
        Throwable thrownByPoll = catchThrowable(() -> stillOwedWhileFailing[0] = recording.pollForClear());
        List<AppendId> writtenWhileFailing = List.copyOf(written);
        failing.set(false);
        boolean stillOwedAfterRecovery = recording.pollForClear();

        assertThat(thrownByPoll).isNull();
        assertThat(stillOwedWhileFailing[0]).isTrue();
        assertThat(writtenWhileFailing).isEmpty();
        assertThat(written).containsExactly(a);
        assertThat(stillOwedAfterRecovery).isFalse();
    }

    @Test
    void an_append_delivered_while_an_earlier_write_keeps_failing_waits_too_and_both_are_written_oldest_first_on_recovery() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId a = AppendId.mint();
        AppendId b = AppendId.mint();

        Throwable thrownForA = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));
        Throwable thrownForB = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(b)));
        failing.set(false);
        recording.pollForClear();

        assertThat(thrownForA).isInstanceOf(RuntimeException.class);
        assertThat(thrownForB).isInstanceOf(RuntimeException.class);
        assertThat(written).containsExactly(a, b);
    }

    @Test
    void the_next_delivery_writes_what_waits_ahead_of_its_own_append() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId a = AppendId.mint();
        AppendId b = AppendId.mint();
        catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));

        failing.set(false);
        recording.recordIfReady(metadataWithAppendId(b));

        assertThat(written).containsExactly(a, b);
    }

    // A catch-up rebuilds the read model, so what a previous run was holding describes a model that is gone.
    @Test
    void a_catch_up_that_starts_after_a_write_threw_drops_the_append_that_waited() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId a = AppendId.mint();
        catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));
        failing.set(false);
        Object episode = new Object();

        recording.catchupStarted(episode);
        recording.pollForClear();
        recording.historyRead(episode);
        boolean stillOwed = recording.pollForClear();

        assertThat(written).isEmpty();
        assertThat(stillOwed).isFalse();
    }

    // Making room for a new append used to evict the oldest waiting one before anything was written, so a full set
    // lost an append the recovered store would have taken.
    @Test
    void a_delivery_after_the_store_recovers_writes_every_append_that_waited_even_when_the_set_was_full() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore store = writeFailingStore(failing, written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        List<AppendId> waiting = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            AppendId appendId = AppendId.mint();
            waiting.add(appendId);
            catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(appendId)));
        }
        AppendId fresh = AppendId.mint();

        failing.set(false);
        recording.recordIfReady(metadataWithAppendId(fresh));

        List<AppendId> expected = new ArrayList<>(waiting);
        expected.add(fresh);
        assertThat(written).containsExactlyInAnyOrderElementsOf(expected);
    }

    // One append the store keeps rejecting must neither fail the delivery of another nor hold back the ones that
    // waited behind it.
    @Test
    void an_append_the_store_keeps_rejecting_neither_fails_a_later_delivery_nor_holds_back_the_ones_waiting_behind_it() {
        AtomicBoolean failing = new AtomicBoolean(true);
        List<AppendId> written = new ArrayList<>();
        AppendId a = AppendId.mint();
        AppendId b = AppendId.mint();
        AppendId c = AppendId.mint();
        AppliedAppendStore store = writeFailingStore(failing, Set.of(a), written);
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Throwable thrownForA = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(a)));
        catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(c)));
        failing.set(false);

        Throwable thrownForB = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(b)));
        boolean stillOwed = recording.pollForClear();

        assertThat(thrownForA).isInstanceOf(RuntimeException.class);
        assertThat(thrownForB).isNull();
        assertThat(written).containsExactlyInAnyOrder(b, c);
        assertThat(stillOwed).isTrue();
    }

    // A full set makes room by dropping its oldest append. That append gets one write attempt first, because the
    // failure that stopped the head of the set says nothing about the one behind it.
    @Test
    void the_oldest_waiting_append_is_written_rather_than_dropped_when_a_failed_delivery_finds_the_set_full() {
        AtomicBoolean filling = new AtomicBoolean(true);
        AtomicBoolean recovered = new AtomicBoolean(false);
        AtomicReference<AppendId> head = new AtomicReference<>();
        AppendId x = AppendId.mint();
        List<AppendId> written = new ArrayList<>();
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                if (filling.get()) {
                    throw new RuntimeException("recordApplied failed");
                }
                if (!recovered.get() && (head.compareAndSet(null, appendId) || appendId.equals(x))) {
                    throw new RuntimeException("recordApplied failed");
                }
                delegate.recordApplied(projectionId, appendId);
                written.add(appendId);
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
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        for (int i = 0; i < 1000; i++) {
            catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(AppendId.mint())));
        }
        filling.set(false);

        Throwable thrownForX = catchThrowable(() -> recording.recordIfReady(metadataWithAppendId(x)));
        List<AppendId> writtenByTheDelivery = List.copyOf(written);
        recovered.set(true);
        recording.pollForClear();

        assertThat(writtenByTheDelivery).hasSize(1);
        assertThat(thrownForX).isInstanceOf(RuntimeException.class);
        assertThat(written).hasSize(1001).doesNotHaveDuplicates().contains(head.get(), x);
    }

    private static EventMetadata metadataWithAppendId(AppendId appendId) {
        return new EventMetadata(Map.of(OccurrentCloudEventExtension.APPEND_ID, appendId.toString()));
    }

    // Fails recordApplied(..) while failing is true, and lists each append it did write in order.
    private static AppliedAppendStore writeFailingStore(AtomicBoolean failing, List<AppendId> written) {
        return writeFailingStore(failing, Set.of(), written);
    }

    // As above, and also rejects every write of an append in rejected for as long as the store lives.
    private static AppliedAppendStore writeFailingStore(AtomicBoolean failing, Set<AppendId> rejected, List<AppendId> written) {
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        return new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                if (failing.get() || rejected.contains(appendId)) {
                    throw new RuntimeException("recordApplied failed");
                }
                delegate.recordApplied(projectionId, appendId);
                written.add(appendId);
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

    // Records every clear(..) call in order, failing them while shouldFail is true.
    private static AppliedAppendStore clearCountingStore(List<String> clears, AtomicBoolean shouldFail) {
        return clearCountingStore(clears, shouldFail, new RuntimeException("clear failed"));
    }

    private static AppliedAppendStore clearCountingStore(List<String> clears, AtomicBoolean shouldFail, Exception failure) {
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        return new AppliedAppendStore() {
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
                clears.add(projectionId);
                if (shouldFail.get()) {
                    sneakyThrow(failure);
                }
                delegate.clear(projectionId);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }
}
