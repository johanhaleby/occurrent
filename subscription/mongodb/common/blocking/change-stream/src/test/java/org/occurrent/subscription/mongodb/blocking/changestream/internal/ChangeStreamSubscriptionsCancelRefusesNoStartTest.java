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
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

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

    // The run of the resume is interrupted while the subscribe still asks for the present, which holds it paused. The
    // map delays that run's change of its entry until the woken resume has asked about its refusal, or for a second
    @Test
    void a_resume_woken_by_a_hold_finds_the_subscription_held_paused_for_its_refusal() throws Exception {
        // Given
        CountDownLatch subscribeAsking = new CountDownLatch(1);
        CountDownLatch subscribeAnswered = new CountDownLatch(1);
        CountDownLatch resumeHasAsked = new CountDownLatch(1);
        UnreachableModel model = new UnreachableModel(() -> {
            subscribeAsking.countDown();
            awaitOrFail(subscribeAnswered);
        });
        ChangeStreamSubscriptions subscriptions = new ChangeStreamSubscriptions(new Object(), model, ChangeStreamSubscriptionsCancelRefusesNoStartTest.class,
                LoggerFactory.getLogger(ChangeStreamSubscriptionsCancelRefusesNoStartTest.class), TimeRepresentation.RFC_3339_STRING, RetryStrategy.none(), false, null, null, true);
        heldIn(subscriptions, new RegistrationsKeepingARunUntilAsked(model.run, resumeHasAsked));
        // The subscribe throws once MongoDB answers it, which is after the asserted values are read
        Thread subscribing = new Thread(() -> catchThrowable(() -> subscriptions.subscribe("id", List::of, StartAt.now(), __ -> {
        }, true)), "subscribe of the subscription");
        subscribing.start();
        assertThat(subscribeAsking.await(WAIT_SECONDS, SECONDS)).isTrue();
        Subscription resumed = subscriptions.resumeSubscription("id", null);

        // When
        model.run.get().interrupt();
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ofSeconds(WAIT_SECONDS)));
        boolean heldForIt = thrown instanceof UnsupportedStartAtException refusal && subscriptions.isHeldPausedFor("id", refusal);
        resumeHasAsked.countDown();
        subscribeAnswered.countDown();
        awaitTheEndOf(model.run.get());
        awaitTheEndOf(subscribing);

        // Then
        assertAll(
                () -> assertThat(thrown).isInstanceOf(UnsupportedStartAtException.class),
                () -> assertThat(heldForIt).as("isHeldPausedFor the refusal the woken resume got").isTrue());
    }

    // The run of the resume is interrupted while the subscribe still asks for the present, which holds it paused. The
    // map keeps that run right after it replaces its registration, until the handle has been asked, or for a second
    @Test
    void a_handle_that_finds_the_run_no_longer_running_reads_the_refusal_of_the_hold() throws Exception {
        // Given
        CountDownLatch subscribeAsking = new CountDownLatch(1);
        CountDownLatch subscribeAnswered = new CountDownLatch(1);
        CountDownLatch runHasLeft = new CountDownLatch(1);
        CountDownLatch handleHasBeenAsked = new CountDownLatch(1);
        UnreachableModel model = new UnreachableModel(() -> {
            subscribeAsking.countDown();
            awaitOrFail(subscribeAnswered);
        });
        ChangeStreamSubscriptions subscriptions = new ChangeStreamSubscriptions(new Object(), model, ChangeStreamSubscriptionsCancelRefusesNoStartTest.class,
                LoggerFactory.getLogger(ChangeStreamSubscriptionsCancelRefusesNoStartTest.class), TimeRepresentation.RFC_3339_STRING, RetryStrategy.none(), false, null, null, true);
        RegistrationsKeepingARunThatLeft registrations = new RegistrationsKeepingARunThatLeft(model.run, runHasLeft, handleHasBeenAsked);
        heldIn(subscriptions, registrations);
        // The subscribe throws once MongoDB answers it, which is after the asserted values are read
        Thread subscribing = new Thread(() -> catchThrowable(() -> subscriptions.subscribe("id", List::of, StartAt.now(), __ -> {
        }, true)), "subscribe of the subscription");
        subscribing.start();
        assertThat(subscribeAsking.await(WAIT_SECONDS, SECONDS)).isTrue();
        Subscription resumed = subscriptions.resumeSubscription("id", null);

        // When
        model.run.get().interrupt();
        assertThat(runHasLeft.await(WAIT_SECONDS, SECONDS)).isTrue();
        boolean running = subscriptions.isRunning("id");
        Throwable thrown = catchThrowable(() -> resumed.waitUntilStarted(Duration.ZERO));
        handleHasBeenAsked.countDown();
        subscribeAnswered.countDown();
        awaitTheEndOf(model.run.get());
        awaitTheEndOf(subscribing);

        // Then
        assertAll(
                () -> assertThat(registrations.askedWhileKept).as("both were asked while the run was kept").isTrue(),
                () -> assertThat(running).as("isRunning once the run replaced its registration").isFalse(),
                () -> assertThat(thrown).as("what waitUntilStarted threw once the run was no longer running")
                        .isInstanceOf(UnsupportedStartAtException.class));
    }

    private static final class UnreachableModel implements Model {
        private final AtomicReference<Thread> run = new AtomicReference<>();
        private final AtomicReference<Supplier<RuntimeException>> startFailure = new AtomicReference<>();
        private final Runnable beforeItFails;

        private UnreachableModel() {
            this(() -> {
            });
        }

        private UnreachableModel(Runnable beforeItFails) {
            this.beforeItFails = beforeItFails;
        }

        @Override
        public ChangeStreamIterable<Document> watch(List<Bson> pipeline) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Document runCommand(Document command) {
            beforeItFails.run();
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
            return new WaitingHandle(subscriptionId, started, startFailure);
        }
    }

    // Waits as the handle of the native driver's model does
    private record WaitingHandle(String id, CountDownLatch started, Supplier<RuntimeException> startFailure) implements Subscription {
        @Override
        public boolean waitUntilStarted(Duration timeout) {
            try {
                boolean released = started.await(timeout.toMillis(), MILLISECONDS);
                RuntimeException failure = startFailure.get();
                if (failure != null) {
                    throw failure;
                }
                return released;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
        }
    }

    // Delays the run thread's replacement of its own entry until asked opens, for at most a second. A run that wakes
    // the resume only after the replacement always waits the full second
    private static final class RegistrationsKeepingARunUntilAsked extends ConcurrentHashMap<String, Object> {
        private final AtomicReference<Thread> run;
        private final CountDownLatch asked;

        private RegistrationsKeepingARunUntilAsked(AtomicReference<Thread> run, CountDownLatch asked) {
            this.run = run;
            this.asked = asked;
        }

        @Override
        public boolean replace(String key, Object oldValue, Object newValue) {
            if (Thread.currentThread() == run.get()) {
                awaitForASecondKeepingTheInterrupt(asked);
            }
            return super.replace(key, oldValue, newValue);
        }

        // The run is interrupted here, and an await on an interrupted thread throws at once
        private static void awaitForASecondKeepingTheInterrupt(CountDownLatch latch) {
            boolean interrupted = Thread.interrupted();
            try {
                latch.await(1, SECONDS);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    // Keeps the run thread right after it replaces its registration, counting left down, until asked opens or a second
    // has passed
    private static final class RegistrationsKeepingARunThatLeft extends ConcurrentHashMap<String, Object> {
        private final AtomicReference<Thread> run;
        private final CountDownLatch left;
        private final CountDownLatch asked;
        private final AtomicBoolean askedWhileKept = new AtomicBoolean();

        private RegistrationsKeepingARunThatLeft(AtomicReference<Thread> run, CountDownLatch left, CountDownLatch asked) {
            this.run = run;
            this.left = left;
            this.asked = asked;
        }

        @Override
        public boolean replace(String key, Object oldValue, Object newValue) {
            boolean replaced = super.replace(key, oldValue, newValue);
            if (Thread.currentThread() == run.get()) {
                left.countDown();
                RegistrationsKeepingARunUntilAsked.awaitForASecondKeepingTheInterrupt(asked);
                askedWhileKept.set(asked.getCount() == 0);
            }
            return replaced;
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
