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

package org.occurrent.subscription.blocking.durable.catchup;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.daemonExecutor;
import static org.occurrent.subscription.blocking.durable.catchup.OwedResumeStreamFixture.onAnOwedResumeThread;

/**
 * A replay a subclass starts through the protected {@code startCatchupAsync(..)} outside a subscribe has no subscription
 * record, and a {@code start(true)} owes it only a run of that parked replay. A cancel of the id that returns after the
 * start's turn and before the owed resume takes the claim withdraws that resume. The start returns without throwing, the
 * live delegate gets no resume of the id, and the cancelled replay delivers nothing. The owed resume is held where it
 * first asks the live delegate for a capability, before it reads anything of the subscription.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupCancelOfAReplayParkedOutsideASubscribeWithdrawsTheOwedResumeTest {

    private static final String X = "x";
    private static final long BOUND_SECONDS = 10;
    private static final List<String> HISTORY = List.of("history-1", "history-2");

    private final InMemorySubscriptionModel inMemory = new InMemorySubscriptionModel();
    private final LiveDelegateThatHoldsTheOwedResume wrapped = new LiveDelegateThatHoldsTheOwedResume(inMemory);
    private final ModelWithAReplayOfItsOwn model = new ModelWithAReplayOfItsOwn(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition());
    private final List<String> delivered = new CopyOnWriteArrayList<>();

    @AfterEach
    void shut_down() throws Exception {
        wrapped.release.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @Test
    void a_cancel_that_returns_after_the_turn_and_before_the_owed_run_of_a_parked_replay_without_a_record_leaves_the_live_delegate_unresumed() throws Exception {
        // Given the model is stopped, a subclass starts a replay of x outside a subscribe, which the stopped model parks,
        // and a start(true) owes x a run of that replay, held after the turn before it reads anything of x
        model.stop();
        model.replayOutsideASubscribe(X, delivered);
        assertThat(model.hasParkedReplay(X)).as("whether the stopped model parked the replay of x").isTrue();
        wrapped.holds.set(true);
        CompletableFuture<Void> start = CompletableFuture.runAsync(() -> model.start(true), daemonExecutor("start-of-the-model"));
        assertThat(wrapped.entered.await(BOUND_SECONDS, TimeUnit.SECONDS)).as("whether the resume the start owes x began after the turn").isTrue();

        // When x is cancelled, and the owed resume then goes on
        CompletableFuture<Void> cancel = CompletableFuture.runAsync(() -> model.cancelSubscription(X), daemonExecutor("cancel-of-x"));
        assertThat(cancel).as("the cancel of x made while the owed resume is held").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        wrapped.release.countDown();

        // Then the start returns without throwing, the live delegate got no resume of x, and the cancelled replay delivered nothing
        assertThat(start).as("the start once its owed resume of x has run").succeedsWithin(BOUND_SECONDS, TimeUnit.SECONDS);
        assertThat(wrapped.resumed).as("the resumes the live delegate got").doesNotContain(X);
        assertThat(delivered).as("the events the cancelled replay delivered").isEmpty();
        assertThat(model.hasParkedReplay(X)).as("whether a replay of x is still parked").isFalse();
    }

    // Starts a replay of its own through the protected startCatchupAsync, outside a subscribe, as a subclass may
    private static final class ModelWithAReplayOfItsOwn extends StreamCatchupSubscriptionModel {
        ModelWithAReplayOfItsOwn(HookedSubscriptionModel wrapped, InMemoryEventStore eventStore) {
            super(wrapped, eventStore, new CatchupSubscriptionModelConfig(100));
        }

        void replayOutsideASubscribe(String subscriptionId, List<String> delivered) {
            startCatchupAsync(subscriptionId, lastStored -> {
                delivered.addAll(HISTORY);
                return getWrappedSubscriptionModel().subscribe(subscriptionId, null, StartAt.now(), event -> delivered.add(event.getId()));
            }, false);
        }
    }

    // Holds the first ask for the prepared-resume capability made on a thread that runs the resume a start owes, which
    // a resume makes before it reads the subscription, until released
    private static final class LiveDelegateThatHoldsTheOwedResume extends HookedSubscriptionModel {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean holds = new AtomicBoolean();

        LiveDelegateThatHoldsTheOwedResume(InMemorySubscriptionModel delegate) {
            super(delegate);
        }

        @Override
        public <T extends SubscriptionModelCapability> Optional<T> capability(Class<T> type) {
            if (type == PreparedResumeSubscriptions.class && onAnOwedResumeThread() && holds.compareAndSet(true, false)) {
                entered.countDown();
                try {
                    release.await(BOUND_SECONDS * 2, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return type.isInstance(this) ? Optional.of(type.cast(this)) : Optional.empty();
        }
    }
}
