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

package org.occurrent.subscription.mongodb.blocking.changestream.internal;

import com.mongodb.client.ChangeStreamIterable;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.Model;
import org.occurrent.subscription.mongodb.blocking.changestream.internal.ChangeStreamSubscriptions.PresentAtSubscribe;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

// A cancel marks the question for the present of a run that is about to ask for it again, and the run gives up on the
// present once it finds the mark. Nothing lets a test stop a cancel between that mark and the removal of the
// registration, so the map that holds the registrations lets the run end its give-up whenever the cancelling thread
// is about to remove a registration whose question is marked already
@DisplayName("ChangeStreamSubscriptions a cancel of a subscription asking for the present")
class ChangeStreamSubscriptionsCancelRefusesNoStartTest {

    private static final long WAIT_SECONDS = 10;

    @Test
    void a_cancel_while_the_run_is_about_to_ask_for_the_present_again_refuses_no_start() throws Exception {
        // Given
        CountDownLatch retryDue = new CountDownLatch(1);
        CountDownLatch retryReleased = new CountDownLatch(1);
        RetryStrategy retryStrategy = RetryStrategy.fixed(1).onBeforeRetry((Throwable __) -> {
            retryDue.countDown();
            awaitOrFail(retryReleased);
        });
        UnreachableModel model = new UnreachableModel();
        ChangeStreamSubscriptions subscriptions = new ChangeStreamSubscriptions(new Object(), model, ChangeStreamSubscriptionsCancelRefusesNoStartTest.class,
                LoggerFactory.getLogger(ChangeStreamSubscriptionsCancelRefusesNoStartTest.class), TimeRepresentation.RFC_3339_STRING, retryStrategy, false, null, null, true);
        List<String> refused = new CopyOnWriteArrayList<>();
        subscriptions.addStartRefusalListener(new StartRefusalListener() {
            @Override
            public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
                refused.add(subscriptionId);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
                refused.add(subscriptionId);
            }

            @Override
            public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
                refused.add(subscriptionId);
            }

            @Override
            public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
                refused.add(subscriptionId);
            }
        });
        Thread cancelling = Thread.currentThread();
        heldIn(subscriptions, new RegistrationsLettingTheRunEndOnceMarked(cancelling, () -> {
            retryReleased.countDown();
            awaitTheEndOf(model.run.get());
        }));
        subscriptions.subscribe("id", List::of, StartAt.now(), __ -> {
        }, false);
        assertThat(retryDue.await(WAIT_SECONDS, SECONDS)).isTrue();

        // When
        subscriptions.cancelSubscription("id");
        retryReleased.countDown();
        awaitTheEndOf(model.run.get());

        // Then
        assertThat(model.run.get().isAlive()).isFalse();
        assertThat(refused).isEmpty();
        assertThat(model.startFailure.get().get()).isNotInstanceOf(UnsupportedStartAtException.class).hasMessage("Subscription \"id\" was cancelled before it started.");
    }

    private static final class UnreachableModel implements Model {
        private final AtomicReference<Thread> run = new AtomicReference<>();
        private final AtomicReference<Supplier<RuntimeException>> startFailure = new AtomicReference<>();

        @Override
        public ChangeStreamIterable<Document> watch(List<Bson> pipeline) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Document runCommand(Document command) {
            throw new IllegalStateException("MongoDB is unreachable");
        }

        @Override
        public void execute(Runnable task) {
            Thread thread = new Thread(task, "run of the subscription");
            run.set(thread);
            thread.start();
        }

        @Override
        public boolean executorIsShutDown() {
            return false;
        }

        @Override
        public void shutdownExecutor() {
        }

        @Override
        public Subscription subscription(String subscriptionId, CountDownLatch started, Supplier<RuntimeException> startFailure) {
            this.startFailure.set(startFailure);
            return null;
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void pauseSubscription(String subscriptionId) {
        }

        @Override
        public void cancelSubscription(String subscriptionId) {
        }
    }

    // Runs whileMarked once, on the cancelling thread, before that thread removes a registration whose question for the
    // present is marked as cancelled, so the run can take its give-up into a registration a cancel has marked and not
    // yet removed. A cancel that marks the question inside the update that removes the registration never runs it
    private static final class RegistrationsLettingTheRunEndOnceMarked extends ConcurrentHashMap<String, Object> {
        private final Thread cancelling;
        private final Runnable whileMarked;
        private final AtomicBoolean ran = new AtomicBoolean();

        private RegistrationsLettingTheRunEndOnceMarked(Thread cancelling, Runnable whileMarked) {
            this.cancelling = cancelling;
            this.whileMarked = whileMarked;
        }

        @Override
        public Object remove(Object key) {
            beforeTheRemovalOf(key);
            return super.remove(key);
        }

        @Override
        public Object computeIfPresent(String key, BiFunction<? super String, ? super Object, ?> remappingFunction) {
            beforeTheRemovalOf(key);
            return super.computeIfPresent(key, remappingFunction);
        }

        private void beforeTheRemovalOf(Object key) {
            Object current = get(key);
            if (Thread.currentThread() == cancelling && current != null && presentOf(current).isCancelled() && ran.compareAndSet(false, true)) {
                whileMarked.run();
            }
        }
    }

    // The registrations are private to ChangeStreamSubscriptions, and so is what each holds
    private static void heldIn(ChangeStreamSubscriptions subscriptions, ConcurrentHashMap<String, Object> registrations) throws Exception {
        Field held = ChangeStreamSubscriptions.class.getDeclaredField("held");
        held.setAccessible(true);
        held.set(subscriptions, registrations);
    }

    private static PresentAtSubscribe presentOf(Object held) {
        try {
            Method run = held.getClass().getDeclaredMethod("run");
            run.setAccessible(true);
            Object internalSubscription = run.invoke(held);
            Field present = internalSubscription.getClass().getDeclaredField("presentAtSubscribe");
            present.setAccessible(true);
            return (PresentAtSubscribe) present.get(internalSubscription);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void awaitOrFail(CountDownLatch latch) {
        try {
            if (!latch.await(WAIT_SECONDS, SECONDS)) {
                throw new IllegalStateException("Not released within " + WAIT_SECONDS + " seconds");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static void awaitTheEndOf(Thread thread) {
        try {
            thread.join(SECONDS.toMillis(WAIT_SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
