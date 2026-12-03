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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A first position that an evaluation of the subscribe's {@code StartAt} writes, once the wrapped model has a global
 * position the subscribe didn't have, is a write of the subscription's position. So a resume prepared before that write
 * and resumed as prepared after it answers empty and resumes nothing, and the caller prepares again and resumes from
 * the written position.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DurableSubscriptionModelPreparedResumeAfterAFirstPositionTest {

    private static final String ID = "subscription";
    private static final Checkpoint FIRST_POSITION = new StringBasedCheckpoint("first-position");

    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final StartAtEvaluatingDelegate delegate = new StartAtEvaluatingDelegate();
    private final DurableSubscriptionModel model = new DurableSubscriptionModel(delegate, storage, new DurableSubscriptionModelConfig(1).startWhenNoStartPositionCanBeRecorded(true));

    @Test
    void a_resume_prepared_before_an_evaluation_of_the_start_at_wrote_the_first_position_is_empty_and_a_new_preparation_resumes_from_that_position() {
        // Given a subscribe made while the wrapped model had no global position, so it recorded none, and a resume prepared after it
        model.subscribe(ID, null, StartAt.subscriptionModelDefault(), event -> {
        });
        assertThat(storage.read(ID)).as("the position stored for the subscription once the subscribe returned").isNull();
        delegate.global = FIRST_POSITION;
        PreparedResume prepared = model.prepareResume(ID);

        // When the wrapped model evaluates the start at, which writes the first position, and the resume is then made as prepared
        StartAt evaluated = delegate.evaluateTheStartAt();
        assertThat(storage.read(ID)).as("the position stored once the evaluation wrote the first position").isEqualTo(FIRST_POSITION);
        assertThat(evaluated).as("what the evaluation answered").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class, startAt -> assertThat(startAt.checkpoint).isEqualTo(FIRST_POSITION));
        Optional<Subscription> resumed = model.resumeAsPrepared(ID, prepared);

        // Then nothing is resumed, and a resume prepared again resumes from the first position
        assertThat(resumed).as("the subscription resumed from a preparation read before the first position was written").isEmpty();
        assertThat(delegate.resumes()).as("the resumes the wrapped model got from the stale preparation").isZero();
        Optional<Subscription> resumedAgain = model.resumeAsPrepared(ID, model.prepareResume(ID));
        assertThat(resumedAgain).as("the subscription resumed from a preparation read after the first position was written").isPresent();
        assertThat(delegate.resumes()).as("the resumes the wrapped model got from the new preparation").isEqualTo(1);
        assertThat(delegate.repositionedTo).as("what the wrapped model was repositioned to by the new preparation").isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class,
                startAt -> assertThat(startAt.checkpoint).isEqualTo(FIRST_POSITION));
    }

    // A wrapped model that can be repositioned, keeps the start at of the subscribe to evaluate when the test asks, and records how it was resumed
    private static final class StartAtEvaluatingDelegate implements CheckpointAwareSubscriptionModel, RepositionableSubscriptions {
        final AtomicInteger plainResumes = new AtomicInteger();
        volatile @Nullable StartAt repositionedTo;
        volatile @Nullable Checkpoint global;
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
            return global;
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
