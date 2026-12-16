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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions.PreparedResume;
import org.occurrent.subscription.api.blocking.RepositionableSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A {@code resumeSubscription(x)} reads what the live delegate resumes x from before its turn under the model lock. A
 * write of x's position by the live delegate after that read, made before the live delegate resumes x from what was
 * read, moves it, so the resume reads again and resumes x from the written position, and doesn't throw.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleResumeOvertakenByAWriteOfThePositionTest {

    private static final String X = "x";
    private static final String RESUME_OF_X = "resume-of-x";
    private static final Checkpoint WRITTEN = new StringBasedCheckpoint("written-while-the-resume-waited");
    private static final Duration BOUND = Duration.ofSeconds(10);

    private final ControllableLiveModel controllable = new ControllableLiveModel();
    private final RecordingLiveModel live = new RecordingLiveModel(controllable);
    private final ReadSignallingStorage storage = new ReadSignallingStorage();
    private final GatedDurableSubscriptionModel durable = new GatedDurableSubscriptionModel(live, storage);
    private final CatchupSubscriptionModel model = new CatchupSubscriptionModel(durable, new GatedHistory(cloudEvent("1")), new CatchupSubscriptionModelConfig(100));

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        durable.firstPreparedResumeOfXMayGoOn.countDown();
        CompletableFuture.runAsync(model::shutdown, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_resume_whose_read_is_overtaken_by_a_write_of_the_position_reads_again_and_resumes_from_the_written_position() throws Exception {
        // Given x paused
        subscribeAndPause(X);

        // When a resume of x has read its position and is held before the live delegate resumes x from it, and the live delegate then writes the position of x
        CompletableFuture<Subscription> resumeOfX = CompletableFuture.supplyAsync(() -> model.resumeSubscription(X), daemonExecutor(RESUME_OF_X));
        assertThat(storage.readOfXByTheResume.await(10, TimeUnit.SECONDS)).as("whether the resume of x read the position stored for x").isTrue();
        assertThat(durable.firstPreparedResumeOfXReached.await(10, TimeUnit.SECONDS)).as("whether the resume of x reached the live delegate with what it read").isTrue();
        durable.resumeSubscription(X, StartAt.checkpoint(WRITTEN));
        durable.pauseSubscription(X);
        assertThat(storage.read(X)).as("the position stored for x once the live delegate wrote it").isEqualTo(WRITTEN);
        assertThat(resumeOfX).as("the resume of x held with what it read while the position was written").isNotDone();
        durable.firstPreparedResumeOfXMayGoOn.countDown();

        // Then the resume of x reads again and resumes x from the written position
        assertThat(resumeOfX).as("the resume of x whose read was overtaken by the write of its position").succeedsWithin(BOUND);
        assertThat(model.isRunning(X)).as("whether x runs once the resume returned").isTrue();
        assertThat(live.repositionedOn(RESUME_OF_X)).as("what the live delegate was resumed from by the resume of x").containsExactly(WRITTEN);
    }

    private void subscribeAndPause(String subscriptionId) {
        model.subscribe(subscriptionId, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(subscriptionId);
        assertThat(model.isPaused(subscriptionId)).as("whether " + subscriptionId + " is paused before the test starts").isTrue();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Counts down once the thread of the resume of x has read the position stored for x
    private static final class ReadSignallingStorage extends InMemoryCheckpointStorage {
        final CountDownLatch readOfXByTheResume = new CountDownLatch(1);

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            Checkpoint checkpoint = super.read(subscriptionId);
            if (subscriptionId.equals(X) && Thread.currentThread().getName().equals(RESUME_OF_X)) {
                readOfXByTheResume.countDown();
            }
            return checkpoint;
        }
    }

    // Holds the first resume of x from what was prepared on the thread of the resume of x, before the live delegate decides it, until the test lets it go on
    private static final class GatedDurableSubscriptionModel extends DurableSubscriptionModel {
        final CountDownLatch firstPreparedResumeOfXReached = new CountDownLatch(1);
        final CountDownLatch firstPreparedResumeOfXMayGoOn = new CountDownLatch(1);
        private final AtomicBoolean held = new AtomicBoolean();

        private GatedDurableSubscriptionModel(CheckpointAwareSubscriptionModel subscriptionModel, InMemoryCheckpointStorage storage) {
            super(subscriptionModel, storage);
        }

        @Override
        public Optional<Subscription> resumeAsPrepared(String subscriptionId, PreparedResume prepared) {
            if (subscriptionId.equals(X) && Thread.currentThread().getName().equals(RESUME_OF_X) && held.compareAndSet(false, true)) {
                firstPreparedResumeOfXReached.countDown();
                awaitLatch(firstPreparedResumeOfXMayGoOn);
            }
            return super.resumeAsPrepared(subscriptionId, prepared);
        }
    }

    // The controllable live model, which records the checkpoint each resume at a position was made from, and on which thread
    private static final class RecordingLiveModel implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        private final ControllableLiveModel delegate;
        private final List<Repositioned> repositioned = new CopyOnWriteArrayList<>();

        private RecordingLiveModel(ControllableLiveModel delegate) {
            this.delegate = delegate;
        }

        List<Checkpoint> repositionedOn(String threadName) {
            return repositioned.stream().filter(r -> r.threadName.equals(threadName)).map(Repositioned::checkpoint).toList();
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            Checkpoint checkpoint = startAt instanceof StartAt.StartAtCheckpoint at ? at.checkpoint : null;
            Subscription subscription = delegate.resumeSubscription(subscriptionId, startAt);
            repositioned.add(new Repositioned(Thread.currentThread().getName(), checkpoint));
            return subscription;
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return delegate.globalCheckpoint();
        }

        @Override
        public boolean canResumeFrom(Checkpoint checkpoint) {
            return delegate.canResumeFrom(checkpoint);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, startAt, action);
        }

        @Override
        public Subscription subscribePaused(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribePaused(subscriptionId, filter, startAt, action);
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public void shutdown() {
            delegate.shutdown();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            return delegate.resumeSubscription(subscriptionId);
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
            delegate.pauseSubscription(subscriptionId);
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
            delegate.cancelSubscription(subscriptionId);
        }

        private record Repositioned(String threadName, @Nullable Checkpoint checkpoint) {
        }
    }
}
