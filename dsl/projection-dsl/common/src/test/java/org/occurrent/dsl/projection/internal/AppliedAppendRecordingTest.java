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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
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
        AppendId third = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(third));

        assertThat(store.hasApplied(PROJECTION_ID, third)).as("whether the delivery's own append is written").isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, first)).as("whether the first, kept append is written by the delivery").isFalse();

        recording.pollForClear();

        assertThat(store.hasApplied(PROJECTION_ID, first)).isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, second)).isTrue();
    }

    // retryPendingClear runs the clear and deliberately writes nothing, since it is not told which catch-up the
    // projection is in. The next delivery is what has to notice the buffer is now writable.
    @Test
    void appends_waiting_for_a_clear_are_written_by_the_poll_after_the_next_delivery_when_retryPendingClear_made_that_clear_succeed() {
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

        AppendId delivered = AppendId.mint();
        recording.recordIfReady(metadataWithAppendId(delivered));

        assertThat(store.hasApplied(PROJECTION_ID, delivered)).as("whether the delivery's own append is written").isTrue();
        assertThat(store.hasApplied(PROJECTION_ID, waiting)).as("whether the waiting append is written by the delivery").isFalse();

        recording.pollForClear();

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

    // From the first event the model gave up, the replay is the only delivery an event gets, so its append is recorded
    // as the replay applies it rather than after the history read.
    @Test
    void the_appends_applied_from_the_first_given_up_event_on_are_recorded_as_the_replay_applies_them() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId beforeTheGivenUpEvent = AppendId.mint();
        AppendId firstGivenUp = AppendId.mint();
        AppendId afterIt = AppendId.mint();

        recording.catchupStarted(episode);
        applyDuringHistory(recording, beforeTheGivenUpEvent);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, firstGivenUp);
        applyDuringHistory(recording, afterIt);

        assertThat(store.written).as("appends written while the history is still being read, in the order they were applied")
                .containsExactly(firstGivenUp, afterIt);
        assertThat(store.hasApplied(PROJECTION_ID, beforeTheGivenUpEvent)).as("an append applied before the first given-up event, which the history read does not record").isFalse();

        recording.historyRead(episode);

        assertThat(store.written).as("appends written once the history is read, which were all written already").containsExactly(firstGivenUp, afterIt);
    }

    @Test
    void a_catch_up_whose_history_never_reached_a_given_up_event_records_nothing_during_the_history() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object withoutGivenUp = new Object();
        AppendId history = AppendId.mint();
        recording.catchupStarted(withoutGivenUp);

        applyDuringHistory(recording, history);
        recording.historyRead(withoutGivenUp);

        assertThat(store.hasApplied(PROJECTION_ID, history)).as("an append only the history applied").isFalse();
    }

    @Test
    void a_given_up_event_reached_for_another_catch_up_changes_nothing() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object current = new Object();
        AppendId applied = AppendId.mint();
        recording.catchupStarted(current);

        recording.givenUpEventReached(new Object());
        applyDuringHistory(recording, applied);

        assertThat(store.hasApplied(PROJECTION_ID, applied)).as("an append applied by a catch-up whose history never reached a given-up event").isFalse();
    }

    @Test
    void a_recorder_is_no_longer_certain_to_skip_an_append_during_the_history_once_the_given_up_event_is_reached() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.pollForClear();
        EventMetadata metadata = metadataWithAppendId(AppendId.mint());

        boolean skippedBefore = recording.cannotPossiblyRecord(metadata);
        recording.givenUpEventReached(episode);
        boolean skippedAfter = recording.cannotPossiblyRecord(metadata);

        assertThat(skippedBefore).as("whether recording was certain to make no store call before the given-up event").isTrue();
        assertThat(skippedAfter).as("whether recording was certain to make no store call once the given-up event was reached").isFalse();
    }

    @Test
    void the_clear_a_catch_up_owes_runs_before_the_first_append_applied_from_the_given_up_event_is_written() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId givenUp = AppendId.mint();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);

        applyDuringHistory(recording, givenUp);

        assertThat(store.order).as("store calls, with the clear first so the write is not wiped by it").containsExactly("clear", "record " + givenUp);
    }

    // More than the replay cache holds, since a recorded append is remembered by the store alone and a wait for any
    // of them has to answer true.
    @Test
    void more_than_ten_thousand_appends_applied_after_the_given_up_event_are_all_recorded() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        List<AppendId> applied = new ArrayList<>();
        for (int i = 0; i <= CatchupThenLiveOptions.DEFAULT_DEDUP_CACHE_SIZE; i++) {
            AppendId appendId = AppendId.mint();
            applied.add(appendId);
            applyDuringHistory(recording, appendId);
        }
        recording.historyRead(episode);

        assertThat(store.written).as("the %d appends applied since the first given-up event, oldest first", applied.size()).containsExactlyElementsOf(applied);
    }

    // A delivery neither throws for the failed write nor calls the store that just failed. It keeps its own append
    // behind the failed one, and the poll writes both in the order they were applied.
    @Test
    void a_delivery_after_a_failed_write_keeps_its_own_append_behind_the_failed_one_and_the_poll_writes_both_in_order() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId kept = AppendId.mint();
        AppendId delivered = AppendId.mint();
        store.failingFor(kept);
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, kept);
        recording.historyRead(episode);

        Throwable thrown = catchThrowable(() -> applyAfterHistory(recording, delivered));
        boolean owedWhileStillFailing = recording.pollForClear();
        store.stopFailingFor(kept);
        boolean owedAfterRecovery = recording.pollForClear();

        assertThat(thrown).as("what the delivery threw while the write of the kept append was failing").isNull();
        assertThat(store.attempts).as("the writes attempted, where the delivery made none").containsExactly(kept, kept, kept, delivered);
        assertThat(owedWhileStillFailing).as("whether the poll whose write failed again says a clear is owed, which the failed write alone does not").isFalse();
        assertThat(owedAfterRecovery).as("whether the poll that wrote both says a clear is owed").isFalse();
        assertThat(store.written).as("what was written, in the order the appends were applied").containsExactly(kept, delivered);
    }

    @Test
    void a_failed_write_during_the_history_is_not_thrown_and_the_poll_writes_the_appends_when_no_delivery_follows() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId first = AppendId.mint();
        AppendId failing = AppendId.mint();
        AppendId last = AppendId.mint();
        store.failingFor(failing);
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);

        Throwable thrown = catchThrowable(() -> {
            applyDuringHistory(recording, first);
            applyDuringHistory(recording, failing);
            applyDuringHistory(recording, last);
        });
        recording.historyRead(episode);
        boolean owedWhileFailing = recording.pollForClear();
        store.stopFailingFor(failing);
        boolean owedAfterRecovery = recording.pollForClear();

        assertThat(thrown).as("what the replay's deliveries threw for the failing write").isNull();
        assertThat(owedWhileFailing).as("whether the poll whose write failed again says a clear is owed, which the failed write alone does not").isFalse();
        assertThat(owedAfterRecovery).as("whether the poll that wrote the rest says a clear is owed").isFalse();
        assertThat(store.written).as("what was written, in the order the appends were applied").containsExactly(first, failing, last);
    }

    // One store call per delivery while the store is down would make a replay of a long history as slow as the store's
    // timeout times the number of events.
    @Test
    void while_the_store_is_down_a_delivery_makes_no_store_call_after_the_first_failure_and_the_poll_records_every_append_once_it_is_up() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        List<AppendId> applied = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            applied.add(AppendId.mint());
        }
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);

        applyDuringHistory(recording, applied.get(0));
        applyDuringHistory(recording, applied.get(1));
        store.failWrites.set(true);
        applyDuringHistory(recording, applied.get(2));
        applyDuringHistory(recording, applied.get(3));
        applyDuringHistory(recording, applied.get(4));
        store.failWrites.set(false);
        applyDuringHistory(recording, applied.get(5));
        recording.historyRead(episode);
        List<AppendId> attemptedBeforeThePoll = List.copyOf(store.attempts);
        boolean owedAfterPoll = recording.pollForClear();

        assertThat(attemptedBeforeThePoll).as("writes attempted by the deliveries, the failed one being the last").containsExactly(applied.get(0), applied.get(1), applied.get(2));
        assertThat(owedAfterPoll).as("whether the poll says some are still not written").isFalse();
        assertThat(store.written).as("every append, in the order it was applied").containsExactlyElementsOf(applied);
    }

    // The store still holds the append the last record wrote until the clear succeeds. An append applied meanwhile that is
    // that very one must be kept, or the clear that follows deletes it and nothing writes it back.
    @Test
    void an_append_that_repeats_the_last_one_recorded_is_written_again_when_a_failing_clear_succeeds_after_it_was_applied() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId appendA = AppendId.mint();
        applyAfterHistory(recording, appendA);
        Object episode = new Object();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.historyRead(episode);

        applyAfterHistory(recording, appendA);
        store.failClear.set(false);
        recording.pollForClear();

        assertThat(store.hasApplied(PROJECTION_ID, appendA)).as("whether the append is recorded after the clear that deleted it succeeded").isTrue();
        assertThat(store.order).as("what the store was asked to do, in order").containsExactly("record " + appendA, "clear failed", "clear", "record " + appendA);
    }

    // A clear that failed while an append was applied leaves that append kept. The delivery after the clear recovers
    // must have its own append in the store when it returns, and it writes only that one, so the older kept append
    // waits for the poll.
    @Test
    void a_delivery_writes_its_own_append_when_a_clear_that_failed_while_an_earlier_append_was_applied_succeeds() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId appendA = AppendId.mint();
        AppendId appendB = AppendId.mint();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.historyRead(episode);
        applyAfterHistory(recording, appendA);
        List<AppendId> writtenWhileTheClearFailed = List.copyOf(store.written);
        store.failClear.set(false);

        applyAfterHistory(recording, appendB);

        assertThat(writtenWhileTheClearFailed).as("what was written while the clear failed").isEmpty();
        assertThat(store.written).as("what the store holds once the delivery returned, in the order written").containsExactly(appendB);
        assertThat(store.hasApplied(PROJECTION_ID, appendB)).as("whether the delivery's own append B is recorded").isTrue();

        recording.pollForClear();

        assertThat(store.written).as("what the store holds once the poll ran, in the order written").containsExactly(appendB, appendA);
        assertThat(store.hasApplied(PROJECTION_ID, appendA)).as("whether append A is recorded after the poll").isTrue();
    }

    @Test
    void a_delivery_makes_one_store_call_and_has_its_own_append_in_the_store_however_many_older_appends_are_kept() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        List<AppendId> kept = keepAppendsWhileAClearFails(recording, store, 3_000);
        AppendId own = AppendId.mint();
        store.failClear.set(false);
        int attemptsBeforeTheDelivery = store.attempts.size();

        applyAfterHistory(recording, own);

        assertThat(store.attempts.size() - attemptsBeforeTheDelivery).as("store calls the delivery made with " + kept.size() + " older appends kept").isEqualTo(1);
        assertThat(store.hasApplied(PROJECTION_ID, own)).as("whether the delivery's own append is in the store when it returned").isTrue();
    }

    @Test
    void the_poll_after_such_a_delivery_writes_every_older_kept_append_oldest_first_and_not_the_delivery_s_own_again() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        List<AppendId> kept = keepAppendsWhileAClearFails(recording, store, 3_000);
        AppendId own = AppendId.mint();
        store.failClear.set(false);
        applyAfterHistory(recording, own);
        int attemptsBeforeThePoll = store.attempts.size();

        boolean owedAfterPoll = recording.pollForClear();

        List<AppendId> attemptedByThePoll = store.attempts.subList(attemptsBeforeThePoll, store.attempts.size());
        assertThat(owedAfterPoll).as("whether the poll says some are still not written").isFalse();
        assertThat(attemptedByThePoll).as("what the poll wrote, oldest first and without the delivery's own append").containsExactlyElementsOf(kept);
        assertThat(store.written).as("every write, the delivery's own first").containsExactlyElementsOf(concat(List.of(own), kept));
    }

    private static List<AppendId> keepAppendsWhileAClearFails(AppliedAppendRecording recording, ScriptedStore store, int count) {
        Object episode = new Object();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.historyRead(episode);
        List<AppendId> kept = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            AppendId appendId = AppendId.mint();
            kept.add(appendId);
            applyAfterHistory(recording, appendId);
        }
        return kept;
    }

    private static List<AppendId> concat(List<AppendId> first, List<AppendId> second) {
        List<AppendId> all = new ArrayList<>(first);
        all.addAll(second);
        return all;
    }

    // A poll that held the lock until it had written every kept append would stall a live delivery for as many store calls
    // as there are kept appends, which is as long as the store takes times the backlog.
    @Test
    void a_live_delivery_waits_for_at_most_one_store_call_of_a_poll_that_has_a_backlog_to_write() throws InterruptedException {
        List<AppendId> backlog = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            backlog.add(AppendId.mint());
        }
        AppendId live = AppendId.mint();
        CountDownLatch pollInFirstWrite = new CountDownLatch(1);
        CountDownLatch releaseFirstWrite = new CountDownLatch(1);
        AtomicBoolean firstPollWrite = new AtomicBoolean(true);
        AtomicInteger pollWrites = new AtomicInteger();
        AtomicBoolean failClear = new AtomicBoolean(true);
        List<AppendId> written = new CopyOnWriteArrayList<>();
        AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        Thread[] poller = new Thread[1];
        Thread[] deliverer = new Thread[1];
        AtomicInteger pollWritesAtTheDeliverysFirstStoreCall = new AtomicInteger(-1);
        AppliedAppendStore store = new AppliedAppendStore() {
            @Override
            public void recordApplied(String projectionId, AppendId appendId) {
                if (Thread.currentThread() == deliverer[0]) {
                    pollWritesAtTheDeliverysFirstStoreCall.compareAndSet(-1, pollWrites.get());
                }
                if (Thread.currentThread() == poller[0]) {
                    pollWrites.incrementAndGet();
                    if (firstPollWrite.getAndSet(false)) {
                        pollInFirstWrite.countDown();
                        awaitFor(releaseFirstWrite);
                    }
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
                if (failClear.get()) {
                    throw new RuntimeException("clear failed");
                }
                delegate.clear(projectionId);
            }
        };
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        recording.catchupStarted(episode);
        recording.historyRead(episode);
        backlog.forEach(appendId -> applyAfterHistory(recording, appendId));
        failClear.set(false);

        poller[0] = new Thread(recording::pollForClear);
        poller[0].start();
        assertThat(pollInFirstWrite.await(5, TimeUnit.SECONDS)).as("whether the poll reached its first write").isTrue();
        CountDownLatch deliveryReturned = new CountDownLatch(1);
        Thread delivery = new Thread(() -> {
            applyAfterHistory(recording, live);
            deliveryReturned.countDown();
        });
        deliverer[0] = delivery;
        delivery.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (delivery.getState() != Thread.State.WAITING && delivery.getState() != Thread.State.TERMINATED && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        releaseFirstWrite.countDown();

        boolean deliveryFinished = deliveryReturned.await(10, TimeUnit.SECONDS);
        poller[0].join(TimeUnit.SECONDS.toMillis(10));
        delivery.join(TimeUnit.SECONDS.toMillis(10));

        assertThat(deliveryFinished).as("whether the live delivery finished while the poll was still writing").isTrue();
        assertThat(pollWritesAtTheDeliverysFirstStoreCall.get()).as("store calls the poll had made when the live delivery made its first store call, where more than two means the poll held the delivery for more than one store call").isBetween(1, 2);
        List<AppendId> writtenBacklog = new ArrayList<>(written);
        writtenBacklog.remove(live);
        assertThat(written).as("every append, each once").containsExactlyInAnyOrderElementsOf(concat(backlog, List.of(live)));
        assertThat(writtenBacklog).as("the backlog, in the order it was applied").containsExactlyElementsOf(backlog);
    }

    @Test
    void a_delivery_after_the_history_writes_its_own_append_and_the_poll_then_writes_the_ones_kept_during_the_history() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId keptByTheHistory = AppendId.mint();
        AppendId delivered = AppendId.mint();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, keptByTheHistory);
        recording.historyRead(episode);
        store.failClear.set(false);

        applyAfterHistory(recording, delivered);

        assertThat(store.written).as("what the delivery wrote").containsExactly(delivered);

        recording.pollForClear();

        assertThat(store.written).as("what was written once the poll ran, in order").containsExactly(delivered, keptByTheHistory);
    }

    @Test
    void a_replaced_catch_up_drops_the_appends_a_failed_write_kept() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object replaced = new Object();
        AppendId kept = AppendId.mint();
        store.failWrites.set(true);
        recording.catchupStarted(replaced);
        recording.givenUpEventReached(replaced);
        applyDuringHistory(recording, kept);
        recording.pollForClear();
        store.failWrites.set(false);
        List<AppendId> attemptedBeforeTheReplacement = List.copyOf(store.attempts);

        recording.catchupStarted(new Object());
        boolean owedAfterTheReplacement = recording.pollForClear();
        applyDuringHistory(recording, AppendId.mint());

        assertThat(attemptedBeforeTheReplacement).as("the append was kept, and retried by the poll, until the catch-up was replaced").containsExactly(kept, kept);
        assertThat(owedAfterTheReplacement).as("whether anything is owed once the replacement has cleared").isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, kept)).as("the append a replaced catch-up could not write, which the replacement rebuilds").isFalse();
        assertThat(store.written).as("what was written after the replacement started").isEmpty();
    }

    @Test
    void a_replaced_catch_up_drops_the_appends_kept_while_its_clear_was_owed() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object replaced = new Object();
        store.failClear.set(true);
        recording.catchupStarted(replaced);
        recording.givenUpEventReached(replaced);
        applyDuringHistory(recording, AppendId.mint());
        applyDuringHistory(recording, AppendId.mint());
        store.failClear.set(false);

        recording.catchupStarted(new Object());
        recording.pollForClear();
        applyDuringHistory(recording, AppendId.mint());

        assertThat(store.written).as("what was written once the replacement had cleared").isEmpty();
    }

    // No record exists for this projection until the clear has succeeded, since a record written before it would be
    // deleted by it.
    @Test
    void appends_applied_during_the_history_are_not_written_while_the_clear_fails_and_once_a_delivery_clears_it_writes_its_own_and_the_poll_the_rest() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId first = AppendId.mint();
        AppendId second = AppendId.mint();
        AppendId third = AppendId.mint();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);

        applyDuringHistory(recording, first);
        applyDuringHistory(recording, second);
        List<AppendId> writtenWhileTheClearFailed = List.copyOf(store.written);
        store.failClear.set(false);
        applyDuringHistory(recording, third);

        assertThat(writtenWhileTheClearFailed).as("what was written while the clear failed").isEmpty();
        assertThat(store.written).as("what the delivery that cleared wrote").containsExactly(third);

        recording.pollForClear();

        assertThat(store.written).as("what was written once the poll ran, in order").containsExactly(third, first, second);
        assertThat(store.order.indexOf("record " + first)).as("position of the first write").isGreaterThan(store.order.lastIndexOf("clear failed"));
    }

    @Test
    void appends_applied_during_the_history_are_written_by_the_poll_that_clears_and_none_before_it() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId first = AppendId.mint();
        AppendId second = AppendId.mint();
        store.failClear.set(true);
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, first);
        applyDuringHistory(recording, second);
        boolean owedWhileTheClearFails = recording.pollForClear();
        List<AppendId> writtenWhileTheClearFailed = List.copyOf(store.written);
        store.failClear.set(false);

        boolean owedAfterThePoll = recording.pollForClear();

        assertThat(owedWhileTheClearFails).as("whether the poll says the clear and the appends are still owed").isTrue();
        assertThat(writtenWhileTheClearFailed).as("what was written while the clear failed").isEmpty();
        assertThat(owedAfterThePoll).as("whether the poll that cleared says something is still owed").isFalse();
        assertThat(store.written).as("what was written once the clear succeeded, in order").containsExactly(first, second);
    }

    // 0.34.0 threw a live write failure into the delivery, which made the subscription redeliver an event the view had
    // already applied.
    @Test
    void a_live_delivery_whose_write_fails_returns_normally_and_the_poll_writes_it_once_the_store_is_back() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        AppendId live = AppendId.mint();
        store.failWrites.set(true);

        Throwable thrown = catchThrowable(() -> applyAfterHistory(recording, live));
        boolean writtenWhileTheStoreWasDown = store.hasApplied(PROJECTION_ID, live);
        store.failWrites.set(false);
        recording.pollForClear();

        assertThat(thrown).as("what the live delivery threw for the failed write").isNull();
        assertThat(writtenWhileTheStoreWasDown).as("whether the append was recorded while the store was down").isFalse();
        assertThat(store.hasApplied(PROJECTION_ID, live)).as("whether the poll recorded the append once the store was back").isTrue();
        assertThat(store.written).containsExactly(live);
    }

    // A catch-up that reached its first given-up event and then retried its history read. The retried read starts
    // again from the first event, so what was applied before the given-up event the first time isn't recorded the
    // second time.
    @Test
    void a_retried_history_read_records_nothing_before_the_given_up_event_again() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId beforeTheBoundary = AppendId.mint();
        AppendId givenUp = AppendId.mint();
        AppendId afterIt = AppendId.mint();

        recording.catchupStarted(episode);
        applyDuringHistory(recording, beforeTheBoundary);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, givenUp);
        recording.historyReadRetried(episode);
        // The retried read applies the prefix again, ahead of the boundary it has not reached yet.
        applyDuringHistory(recording, beforeTheBoundary);
        recording.givenUpEventReached(episode);
        applyDuringHistory(recording, afterIt);
        recording.historyRead(episode);

        assertThat(store.attempts).as("the writes attempted, where the prefix applied again is not among them").containsExactly(givenUp, afterIt);
        assertThat(store.hasApplied(PROJECTION_ID, beforeTheBoundary)).as("whether an append before the boundary was recorded").isFalse();
    }

    @Test
    void a_history_read_retried_for_another_catch_up_changes_nothing() {
        ScriptedStore store = new ScriptedStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        Object episode = new Object();
        AppendId givenUp = AppendId.mint();
        recording.catchupStarted(episode);
        recording.givenUpEventReached(episode);

        recording.historyReadRetried(new Object());
        applyDuringHistory(recording, givenUp);

        assertThat(store.written).as("what was written for the catch-up whose history was not retried").containsExactly(givenUp);
    }

    // What the model does for each event the replay applies, before and after the history is read.
    private static void applyDuringHistory(AppliedAppendRecording recording, AppendId appendId) {
        EventMetadata metadata = metadataWithAppendId(appendId);
        recording.applied(metadata);
        recording.recordIfReady(metadata);
    }

    private static void applyAfterHistory(AppliedAppendRecording recording, AppendId appendId) {
        recording.recordIfReady(metadataWithAppendId(appendId));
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

    // An in-memory store that fails on demand, and remembers every write it was asked for and every one that succeeded.
    private static final class ScriptedStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        private final Set<AppendId> failingAppends = new HashSet<>();
        private final AtomicBoolean failWrites = new AtomicBoolean(false);
        private final AtomicBoolean failClear = new AtomicBoolean(false);
        private final List<AppendId> attempts = new ArrayList<>();
        private final List<AppendId> written = new ArrayList<>();
        private final List<String> order = new ArrayList<>();

        private void failingFor(AppendId appendId) {
            failingAppends.add(appendId);
        }

        private void stopFailingFor(AppendId appendId) {
            failingAppends.remove(appendId);
        }

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            attempts.add(appendId);
            if (failWrites.get() || failingAppends.contains(appendId)) {
                throw new RuntimeException("write failed");
            }
            delegate.recordApplied(projectionId, appendId);
            written.add(appendId);
            order.add("record " + appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            if (failClear.get()) {
                order.add("clear failed");
                throw new RuntimeException("clear failed");
            }
            delegate.clear(projectionId);
            order.add("clear");
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }
}
