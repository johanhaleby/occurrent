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

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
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
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An evaluation of the start position that stores this node's write version with the checkpoint it read is a write of
 * the subscription's checkpoint, so a resume prepared before it and resumed as prepared after it answers empty and
 * resumes nothing. A resume prepared again afterwards resumes.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DurableSubscriptionModelPreparedResumeAfterAWriteVersionTest {

    private static final String ID = "subscription";
    private static final Checkpoint STORED_BY_ANOTHER_NODE = new StringBasedCheckpoint("stored-by-another-node");

    private final CountingStorage storage = new CountingStorage();
    private final StartAtEvaluatingDelegate delegate = new StartAtEvaluatingDelegate();
    private final DurableSubscriptionModel model = new DurableSubscriptionModel(delegate, storage,
            new DurableSubscriptionModelConfig(1).startWhenNoStartPositionCanBeRecorded(true), id -> OptionalLong.of(2));

    @Test
    void a_resume_prepared_before_an_evaluation_of_the_start_at_stored_this_nodes_write_version_is_empty_when_resumed_as_prepared_and_a_new_preparation_resumes() {
        // Given a subscribe from the model default made while nothing was stored, and a checkpoint another node stored while it is paused
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), event -> {
        });
        storage.save(ID, STORED_BY_ANOTHER_NODE);
        PreparedResume prepared = model.prepareResume(ID);
        int storesAfterThePreparation = storage.storeWriteVersionCalls.get();

        // When the wrapped model evaluates the start at, which stores this node's version with the checkpoint it reads
        StartAt evaluated = delegate.evaluateTheStartAt();
        int storesByTheEvaluation = storage.storeWriteVersionCalls.get() - storesAfterThePreparation;
        Optional<Subscription> resumed = model.resumeAsPrepared(ID, prepared);

        // Then nothing is resumed from the stale preparation
        assertThat(evaluated).as("what the evaluation answered").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class, startAt -> assertThat(startAt.checkpoint).isEqualTo(STORED_BY_ANOTHER_NODE));
        assertThat(storesByTheEvaluation).as("calls of storeWriteVersion by the evaluation").isEqualTo(1);
        assertThat(resumed).as("the subscription resumed from a preparation read before the evaluation stored the version").isEmpty();
        assertThat(delegate.resumes()).as("the resumes the wrapped model got from the stale preparation").isZero();

        // And a resume prepared again resumes at the stored checkpoint
        Optional<Subscription> resumedAgain = model.resumeAsPrepared(ID, model.prepareResume(ID));
        assertThat(resumedAgain).as("the subscription resumed from a preparation read after the evaluation").isPresent();
        assertThat(delegate.repositionedTo).as("what the wrapped model was repositioned to by the new preparation").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class,
                startAt -> assertThat(startAt.checkpoint).isEqualTo(STORED_BY_ANOTHER_NODE));
    }

    private static final class CountingStorage extends InMemoryCheckpointStorage {
        final AtomicInteger storeWriteVersionCalls = new AtomicInteger();

        @Override
        public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
            storeWriteVersionCalls.incrementAndGet();
            return super.storeWriteVersion(subscriptionId, writeVersion);
        }
    }

    // A paused wrapped model that can be repositioned, keeps the start at of the subscribe to evaluate when the test asks, and records how it was resumed
    private static final class StartAtEvaluatingDelegate implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        final AtomicInteger plainResumes = new AtomicInteger();
        volatile @Nullable StartAt repositionedTo;
        private volatile @Nullable StartAt startAt;

        StartAt evaluateTheStartAt() {
            return startAt.get(new StartAt.SubscriptionModelContext(StartAtEvaluatingDelegate.class));
        }

        int resumes() {
            return plainResumes.get() + (repositionedTo == null ? 0 : 1);
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            this.startAt = startAt;
            return new StartedSubscription(subscriptionId);
        }

        @Override
        public boolean restartsAt(Checkpoint checkpoint) {
            return true;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId, StartAt startAt) {
            repositionedTo = startAt;
            return new StartedSubscription(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            plainResumes.incrementAndGet();
            return new StartedSubscription(subscriptionId);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return null;
        }

        @Override
        public void stop() {
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return false;
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            return true;
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
        }
    }

    private record StartedSubscription(String id) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            return true;
        }
    }
}
