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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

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

    // The appends a replay applied from the first event the model gave up are the ones it applied as a live delivery
    // would have, since nothing delivers a given-up event again. The history read records nothing, so they are kept,
    // and written once it is read.
    @Test
    void the_appends_applied_from_the_first_given_up_event_on_are_written_once_the_history_is_read_and_not_before() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId beforeTheGivenUpEvent = AppendId.mint();
        AppendId firstGivenUp = AppendId.mint();
        AppendId afterIt = AppendId.mint();

        recording.catchupStarted(episode);
        recording.applied(metadataWithAppendId(beforeTheGivenUpEvent));
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(firstGivenUp));
        recording.applied(metadataWithAppendId(afterIt));
        recording.recordAppliedSinceGivenUp(episode);

        assertThat(store.hasApplied(PROJECTION_ID, firstGivenUp)).as("written while the history is still being read").isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, afterIt)).as("written while the history is still being read").isFalse();

        recording.historyRead(episode);
        recording.recordAppliedSinceGivenUp(episode);

        assertThat(store.hasApplied(PROJECTION_ID, firstGivenUp)).as("the first given-up event's append, once the history is read").isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, afterIt)).as("an append applied after it, once the history is read").isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, beforeTheGivenUpEvent)).as("an append applied before the first given-up event, which the history read does not record").isFalse();
    }

    @Test
    void the_appends_applied_since_the_first_given_up_event_are_written_once() {
        List<String> writes = new ArrayList<>();
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                writes.add(appendId.toString());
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
        });
        Object episode = new Object();
        AppendId givenUp = AppendId.mint();
        AppendId afterIt = AppendId.mint();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(givenUp));
        recording.applied(metadataWithAppendId(afterIt));
        recording.historyRead(episode);

        recording.recordAppliedSinceGivenUp(episode);
        recording.recordAppliedSinceGivenUp(episode);

        assertThat(writes).as("writes, in order, of the appends applied since the first given-up event").containsExactly(givenUp.toString(), afterIt.toString());
    }

    @Test
    void the_clear_a_catch_up_owes_runs_before_the_appends_applied_since_the_first_given_up_event_are_written() {
        List<String> clears = new ArrayList<>();
        AppliedAppendStore store = clearCountingStore(clears, new AtomicBoolean(false));
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId givenUp = AppendId.mint();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(givenUp));
        recording.historyRead(episode);

        recording.recordAppliedSinceGivenUp(episode);

        assertThat(clears).as("clears of the projection's records").hasSize(1);
        assertThat(store.hasApplied(PROJECTION_ID, givenUp)).as("the append of the given-up event, written after that clear rather than wiped by it").isTrue();
    }

    @Test
    void a_catch_up_whose_history_never_reached_a_given_up_event_records_nothing_when_asked_to() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object withoutGivenUp = new Object();
        AppendId history = AppendId.mint();
        recording.catchupStarted(withoutGivenUp);
        recording.applied(metadataWithAppendId(history));
        recording.historyRead(withoutGivenUp);

        recording.recordAppliedSinceGivenUp(withoutGivenUp);

        assertThat(store.hasApplied(PROJECTION_ID, history)).as("an append only the history applied").isFalse();
        assertThatTheNextCatchUpThatReachesAGivenUpEventRecordsIt(recording, store);
    }

    @Test
    void a_catch_up_abandoned_after_it_reached_a_given_up_event_writes_nothing() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object abandoned = new Object();
        AppendId givenUp = AppendId.mint();
        recording.catchupStarted(abandoned);
        recording.givenUpEventReached(abandoned);
        recording.applied(metadataWithAppendId(givenUp));

        recording.historyAbandoned(abandoned);
        recording.recordAppliedSinceGivenUp(abandoned);

        assertThat(store.hasApplied(PROJECTION_ID, givenUp)).as("the append the abandoned history read applied").isFalse();
        assertThatTheNextCatchUpThatReachesAGivenUpEventRecordsIt(recording, store);
    }

    @Test
    void a_catch_up_replaced_after_it_reached_a_given_up_event_writes_nothing_for_the_one_that_replaced_it() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object replaced = new Object();
        Object replacement = new Object();
        AppendId appliedByTheReplaced = AppendId.mint();
        recording.catchupStarted(replaced);
        recording.givenUpEventReached(replaced);
        recording.applied(metadataWithAppendId(appliedByTheReplaced));
        recording.catchupStarted(replacement);

        recording.historyRead(replaced);
        recording.recordAppliedSinceGivenUp(replaced);
        recording.historyRead(replacement);
        recording.recordAppliedSinceGivenUp(replacement);

        assertThat(store.hasApplied(PROJECTION_ID, appliedByTheReplaced)).as("an append the replaced catch-up applied after it reached a given-up event").isFalse();
        assertThatTheNextCatchUpThatReachesAGivenUpEventRecordsIt(recording, store);
    }

    @Test
    void a_history_read_that_reaches_the_first_given_up_event_again_keeps_only_what_it_applied_since() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId appliedBeforeItReachedItAgain = AppendId.mint();
        AppendId appliedSince = AppendId.mint();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(appliedBeforeItReachedItAgain));
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(appliedSince));
        recording.historyRead(episode);

        recording.recordAppliedSinceGivenUp(episode);

        assertThat(store.hasApplied(PROJECTION_ID, appliedSince)).as("an append applied since the history read reached the event the second time").isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, appliedBeforeItReachedItAgain)).as("an append applied before the history read reached the event the second time").isFalse();
    }

    // Bounded like the appends a replay applied an event of, and the oldest are the ones forgotten, since a wait is more
    // likely for an append written recently.
    @Test
    void more_appends_than_the_bound_applied_since_the_first_given_up_event_forget_the_oldest() {
        AppliedAppendStore store = AppliedAppendStore.inMemory();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        List<AppendId> applied = new ArrayList<>();
        for (int i = 0; i <= CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE; i++) {
            AppendId appendId = AppendId.mint();
            applied.add(appendId);
            recording.applied(metadataWithAppendId(appendId));
        }
        recording.historyRead(episode);

        recording.recordAppliedSinceGivenUp(episode);

        assertThat(store.hasApplied(PROJECTION_ID, applied.getFirst())).as("the oldest of %d appends applied since the first given-up event", applied.size()).isFalse();
        assertThat(applied.subList(1, applied.size())).as("the newest %d of them", applied.size() - 1)
                .allSatisfy(appendId -> assertThat(store.hasApplied(PROJECTION_ID, appendId)).isTrue());
    }

    // A failed write must not forget the appends after it, since a projection that receives no further delivery would
    // never record them, and a wait for one of them would time out.
    @Test
    void the_appends_a_failed_write_left_unwritten_are_written_by_the_poll_with_no_further_delivery() {
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppendId first = AppendId.mint();
        AppendId failing = AppendId.mint();
        AppendId last = AppendId.mint();
        AtomicInteger failuresLeft = new AtomicInteger(2);
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                if (appendId.equals(failing) && failuresLeft.getAndDecrement() > 0) {
                    throw new RuntimeException("write failed");
                }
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
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(first));
        recording.applied(metadataWithAppendId(failing));
        recording.applied(metadataWithAppendId(last));
        recording.historyRead(episode);

        Throwable thrown = catchThrowable(() -> recording.recordAppliedSinceGivenUp(episode));
        boolean owedAfterFailingPoll = recording.pollForClear();
        boolean failingStillUnwritten = !store.hasApplied(PROJECTION_ID, failing);
        boolean owedAfterWritingPoll = recording.pollForClear();

        assertThat(thrown).as("what recordAppliedSinceGivenUp threw for the failing write").hasMessage("write failed");
        assertThat(owedAfterFailingPoll).as("whether the poll whose write failed again says some are still not written").isTrue();
        assertThat(failingStillUnwritten).as("whether the failing append was still unwritten after that poll").isTrue();
        assertThat(owedAfterWritingPoll).as("whether the poll that wrote the rest says some are still not written").isFalse();
        assertThat(List.of(first, failing, last)).as("the appends applied since the first given-up event")
                .allSatisfy(appendId -> assertThat(store.hasApplied(PROJECTION_ID, appendId)).isTrue());
    }

    @Test
    void a_new_catch_up_drops_the_appends_a_failed_write_left_unwritten() {
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        AppendId failing = AppendId.mint();
        AtomicBoolean failWrites = new AtomicBoolean(true);
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                if (failWrites.get()) {
                    throw new RuntimeException("write failed");
                }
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
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        recording.applied(metadataWithAppendId(failing));
        recording.historyRead(episode);
        catchThrowable(() -> recording.recordAppliedSinceGivenUp(episode));
        recording.catchupStarted(new Object());
        failWrites.set(false);

        recording.pollForClear();

        assertThat(store.hasApplied(PROJECTION_ID, failing)).as("the append a previous catch-up could not write, which the new catch-up rebuilds").isFalse();
    }

    // Written for a fresh catch-up of the recording that must not have been disturbed by the one before it
    private static void assertThatTheNextCatchUpThatReachesAGivenUpEventRecordsIt(AppliedAppendRecording recording, AppliedAppendStore store) {
        Object next = new Object();
        AppendId givenUp = AppendId.mint();
        recording.catchupStarted(next);
        recording.givenUpEventReached(next);
        recording.applied(metadataWithAppendId(givenUp));
        recording.historyRead(next);
        recording.recordAppliedSinceGivenUp(next);
        assertThat(store.hasApplied(PROJECTION_ID, givenUp)).as("the append of a given-up event the next catch-up reached").isTrue();
    }

    private static EventMetadata metadataWithAppendId(AppendId appendId) {
        return new EventMetadata(Map.of(OccurrentCloudEventExtension.APPEND_ID, appendId.toString()));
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
