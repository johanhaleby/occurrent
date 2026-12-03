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

package org.occurrent.subscription.blocking.durable;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A plain {@link DurableSubscriptionModel#resumeSubscription(String)} of a paused subscription whose last event had its
 * checkpoint declined by the persist predicate. While the resume reads the stored checkpoint, the wrapped model's own
 * start runs the subscription again from its own position, so the wrapped model refuses the resume at the stored
 * checkpoint. That checkpoint then covers nothing the subscription read after it, since the wrapped model delivers none
 * of those again, so a quiet position isn't saved over it. When the wrapped model restarts at the stored checkpoint, it
 * delivers them again, and the quiet position is saved.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class DurableSubscriptionModelRefusedPlainResumeQuietPositionTest {

    private static final String SUBSCRIPTION_ID = "subscription";
    private static final Checkpoint START = new StringBasedCheckpoint("start");
    private static final Checkpoint STORED = new StringBasedCheckpoint("stored");
    private static final Checkpoint DECLINED = new StringBasedCheckpoint("declined");
    private static final Checkpoint QUIET_POSITION = new StringBasedCheckpoint("quiet-position");

    private final RepositionableQuietPositionReportingModel wrapped = RepositionableQuietPositionReportingModel.refusingTheResumeOfARunningSubscription();
    private final ReadBlockingStorage storage = new ReadBlockingStorage();
    private final AtomicBoolean persist = new AtomicBoolean(true);
    private final ExecutorService threads = Executors.newCachedThreadPool();

    @AfterEach
    void releaseTheReadAndStopTheThreads() {
        storage.readMayReturn.countDown();
        threads.shutdownNow();
    }

    @Test
    void a_quiet_position_is_not_saved_over_the_stored_checkpoint_when_the_wrapped_model_refused_the_plain_resume_since_its_own_start_ran_the_subscription_again() throws Exception {
        // Given a declined event after the stored checkpoint, a pause, and a resume that waits in its read of the checkpoint
        DurableSubscriptionModel model = pausedAfterADeclinedEvent();
        storage.blockTheNextRead();
        CompletableFuture<?> resume = CompletableFuture.runAsync(() -> model.resumeSubscription(SUBSCRIPTION_ID), threads);
        assertThat(storage.readStarted.await(10, SECONDS)).as("resume waiting in its read").isTrue();

        // When the wrapped model's own start runs the subscription again before the resume gets on
        CompletableFuture.runAsync(() -> wrapped.start(true), threads).get(10, SECONDS);
        storage.readMayReturn.countDown();
        assertThatThrownBy(() -> resume.get(10, SECONDS)).hasRootCauseInstanceOf(SubscriptionAlreadyRunningException.class);
        wrapped.readNothing(SUBSCRIPTION_ID, QUIET_POSITION);

        // Then
        assertAll(
                () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model resumed at").isEmpty(),
                () -> assertThat(storage.read(SUBSCRIPTION_ID)).as("checkpoint stored after a quiet position after the refused resume").isEqualTo(STORED)
        );
    }

    @Test
    void a_quiet_position_is_saved_when_the_wrapped_model_restarted_at_the_stored_checkpoint_the_plain_resume_goes_to() {
        // Given a declined event after the stored checkpoint, and a pause
        DurableSubscriptionModel model = pausedAfterADeclinedEvent();

        // When
        model.resumeSubscription(SUBSCRIPTION_ID);
        await().atMost(10, SECONDS).until(() -> wrapped.readNothing(SUBSCRIPTION_ID, QUIET_POSITION));

        // Then
        assertAll(
                () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model resumed at").containsExactly(STORED),
                () -> assertThat(storage.read(SUBSCRIPTION_ID)).as("checkpoint stored after a quiet position after the resume").isEqualTo(QUIET_POSITION)
        );
    }

    // The checkpoint of the first event is stored and that of the second is declined by the persist predicate
    private DurableSubscriptionModel pausedAfterADeclinedEvent() {
        DurableSubscriptionModel model = new DurableSubscriptionModel(wrapped, storage, new DurableSubscriptionModelConfig(__ -> persist.get()).saveQuietPositionEvery(Duration.ofMillis(1)));
        model.subscribe(SUBSCRIPTION_ID, null, StartAt.checkpoint(START), cloudEvent -> {
        });
        wrapped.deliver(SUBSCRIPTION_ID, STORED);
        persist.set(false);
        wrapped.deliver(SUBSCRIPTION_ID, DECLINED);
        assertThat(storage.read(SUBSCRIPTION_ID)).as("checkpoint stored by the events").isEqualTo(STORED);
        model.pauseSubscription(SUBSCRIPTION_ID);
        return model;
    }

    // Holds the next read on a latch once asked to, so a test knows a resume is inside it
    private static final class ReadBlockingStorage extends InMemoryCheckpointStorage {
        final CountDownLatch readStarted = new CountDownLatch(1);
        final CountDownLatch readMayReturn = new CountDownLatch(1);
        private final AtomicBoolean blockNextRead = new AtomicBoolean();

        void blockTheNextRead() {
            blockNextRead.set(true);
        }

        @Override
        public Checkpoint read(String subscriptionId) {
            Checkpoint read = super.read(subscriptionId);
            if (blockNextRead.getAndSet(false)) {
                readStarted.countDown();
                try {
                    readMayReturn.await(10, SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return read;
        }
    }
}
