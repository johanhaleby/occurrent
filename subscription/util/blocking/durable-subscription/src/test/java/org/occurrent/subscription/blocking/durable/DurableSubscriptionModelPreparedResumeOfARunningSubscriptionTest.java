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

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions.PreparedResume;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A resume prepared for a subscription the wrapped model reports as running stores nothing, as a plain resume of a
 * running subscription stores nothing. A resume prepared while the subscription was paused is refused once the
 * subscription runs again by a resume that didn't go through this model, and resumes nothing.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class DurableSubscriptionModelPreparedResumeOfARunningSubscriptionTest {

    private static final String ID = "subscription";
    private static final Checkpoint START = new StringBasedCheckpoint("start");
    private static final Checkpoint STORED_BY_ANOTHER_NODE = new StringBasedCheckpoint("stored-by-another-node");

    private final RepositionableQuietPositionReportingModel wrapped = new RepositionableQuietPositionReportingModel();
    private final CountingStorage storage = new CountingStorage();
    private final DurableSubscriptionModel durable = new DurableSubscriptionModel(wrapped, storage, id -> OptionalLong.of(2));

    @Test
    void a_resume_prepared_for_a_running_subscription_stores_no_write_version_and_is_refused_when_resumed_as_prepared() {
        // Given a running subscription with a checkpoint stored for it
        durable.subscribe(ID, null, StartAt.checkpoint(START), cloudEvent -> {
        });
        storage.delete(ID);
        storage.save(ID, STORED_BY_ANOTHER_NODE, CheckpointWriteCondition.notOlderThan(1));
        assertThat(wrapped.isRunning(ID)).as("whether the subscription runs").isTrue();
        int storesBefore = storage.storeWriteVersionCalls.get();

        // When a resume is prepared and then resumed as prepared
        PreparedResume prepared = durable.prepareResume(ID);
        Throwable thrown = catchThrowable(() -> durable.resumeAsPrepared(ID, prepared));

        // Then nothing was stored by the preparation, and the resume is refused
        assertAll(
                () -> assertThat(storage.storeWriteVersionCalls.get() - storesBefore).as("calls of storeWriteVersion by the preparation").isZero(),
                () -> assertThat(storage.writeVersion(ID)).as("stored version").isEqualTo(OptionalLong.of(1)),
                () -> assertThat(thrown).as("thrown by resumeAsPrepared").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(wrapped.plainResumes).as("plain resumes of the wrapped model").hasValue(0),
                () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").isEmpty()
        );
    }

    @Test
    void a_resume_prepared_while_paused_is_refused_once_the_wrapped_model_was_resumed_without_the_durable_model_and_resumes_nothing() {
        // Given a resume prepared while the subscription is paused, with a checkpoint stored by another node
        durable.subscribe(ID, null, StartAt.checkpoint(START), cloudEvent -> {
        });
        durable.pauseSubscription(ID);
        storage.delete(ID);
        storage.save(ID, STORED_BY_ANOTHER_NODE, CheckpointWriteCondition.notOlderThan(1));
        PreparedResume prepared = durable.prepareResume(ID);

        // And the wrapped model resumed directly, so the subscription runs again
        wrapped.resumeSubscription(ID);
        assertThat(wrapped.isRunning(ID)).as("whether the subscription runs").isTrue();

        // When the resume is made as prepared
        Throwable thrown = catchThrowable(() -> durable.resumeAsPrepared(ID, prepared));

        // Then it is refused, and the wrapped model got only the direct resume
        assertAll(
                () -> assertThat(thrown).as("thrown by resumeAsPrepared").isInstanceOf(SubscriptionAlreadyRunningException.class),
                () -> assertThat(wrapped.plainResumes).as("plain resumes of the wrapped model, the direct one included").hasValue(1),
                () -> assertThat(wrapped.resumedAt).as("checkpoints the wrapped model was asked to resume at").isEmpty()
        );
    }

    private static final class CountingStorage implements CheckpointStorage {
        final InMemoryCheckpointStorage delegate = new InMemoryCheckpointStorage();
        final AtomicInteger storeWriteVersionCalls = new AtomicInteger();

        @Override
        public @Nullable Checkpoint read(String subscriptionId) {
            return delegate.read(subscriptionId);
        }

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            return delegate.save(subscriptionId, checkpoint, condition);
        }

        @Override
        public boolean evaluatesWriteConditions() {
            return delegate.evaluatesWriteConditions();
        }

        @Override
        public OptionalLong writeVersion(String subscriptionId) {
            return delegate.writeVersion(subscriptionId);
        }

        @Override
        public void delete(String subscriptionId) {
            delegate.delete(subscriptionId);
        }

        @Override
        public boolean exists(String subscriptionId) {
            return delegate.exists(subscriptionId);
        }

        @Override
        public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
            storeWriteVersionCalls.incrementAndGet();
            return delegate.storeWriteVersion(subscriptionId, writeVersion);
        }
    }
}
