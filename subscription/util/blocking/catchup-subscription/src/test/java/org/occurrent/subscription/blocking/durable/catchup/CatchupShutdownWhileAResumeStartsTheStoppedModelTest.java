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

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.assertj.core.api.InstanceOfAssertFactories;
import org.awaitility.core.ConditionTimeoutException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.CheckpointAwareSubscriptionModel;
import org.occurrent.subscription.api.blocking.GateOnlyStartSubscriptions;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code resumeSubscription(id)} of a stopped model starts its children when the subscription is paused, and it decides
 * that from a count of the shutdowns that had begun when the resume began. A {@code shutdown()} that begins while the
 * resume asks the live delegate whether the subscription is paused, either as the resume gives up waiting for the claim
 * or under the claim, must keep the start from clearing {@code stopped} of the children, and the resume must change nothing.
 */
@DisplayName("CatchupShutdownWhileAResumeStartsTheStoppedModel")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupShutdownWhileAResumeStartsTheStoppedModelTest {

    private static final String X = "x";

    private final List<CloudEvent> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch holdTheShutdown = new CountDownLatch(1);
    private final CountDownLatch holdTheIsPausedCall = new CountDownLatch(1);
    private final AtomicInteger hookRuns = new AtomicInteger();
    private final AtomicReference<Thread> hookThread = new AtomicReference<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private RecordingSubscriptionModel liveDelegate;
    private CatchupSubscriptionModel model;
    private AbstractCatchupSubscriptionModel streamChild;
    private AbstractCatchupSubscriptionModel.Claim claimOfX;
    private volatile CompletableFuture<Void> shutdown = CompletableFuture.completedFuture(null);

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_records_its_starts() throws Exception {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        liveDelegate = new RecordingSubscriptionModel(inMemory);
        model = new CatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
        streamChild = streamChildOf(model);
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdTheShutdown.countDown();
        holdTheIsPausedCall.countDown();
        if (claimOfX != null) {
            claimOfX.close();
        }
        CompletableFuture<Void> finalShutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("final-shutdown-of-the-model"));
        try {
            finalShutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        }
    }

    @Test
    void a_shutdown_that_begins_while_a_resume_that_gave_up_waiting_for_the_claim_asks_if_x_is_paused_leaves_the_model_stopped_and_the_resume_says_nothing_was_changed() throws Exception {
        // Given a paused x on a stopped model, an event written while it is stopped, and another call that holds the
        // claim of x for longer than a call waits
        int startsBefore = aPausedXOnAStoppedModel();
        claimOfX = streamChild.claim(X);

        // When a resume of x waits for that claim, and then asks the live delegate if x is paused as it gives up, and a
        // shutdown begins during that question and is held after it flagged the model
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheClaim(resumingThread.getNow(null))).as("whether the resume of x waits for its claim").isTrue());
        CompletableFuture<Void> flagged = holdAShutdownOnceItHasFlaggedTheModel();
        onTheIsPausedCallOfX(resumingThread, "startsAsTheResumeGivesUp", () -> {
            shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);
            awaitQuietly(flagged, 10);
        });

        // Then the resume gives up saying nothing was changed, not that the model was started
        assertThat(resume).as("the resume of x that gave up waiting for its claim").failsWithin(40, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(IllegalStateException.class)
                .withMessageContaining(X)
                .withMessageContaining(AbstractCatchupSubscriptionModel.NOTHING_CHANGED)
                .withMessageNotContaining(AbstractCatchupSubscriptionModel.STARTED_BUT_NOT_RESUMED);
        // And the model is still stopped while the shutdown is held, so the hook was reached on the resume's own thread
        assertAll(
                () -> assertThat(hookRuns).as("the times the isPaused(x) call of the give-up was hooked").hasValue(1),
                () -> assertThat(hookThread).as("the thread the hook ran on").hasValue(resumingThread.getNow(null)),
                () -> assertThat(flagged).as("whether the shutdown flagged the model during that call").isCompleted(),
                () -> assertThat(presentChildrenOf(model)).as("the children once the resume gave up").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped").hasValue(startsBefore)
        );
        // And once the claim is given back and the shutdown has returned or thrown, the model was never started again
        holdTheShutdown.countDown();
        claimOfX.close();
        claimOfX = null;
        awaitQuietly(shutdown, 30);
        assertAll(
                () -> assertThat(presentChildrenOf(model)).as("the children after the shutdown").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped, after the shutdown").hasValue(startsBefore),
                () -> assertThat(liveDelegate.isRunning()).as("whether the live delegate runs").isFalse(),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty(),
                () -> assertThat(received).as("what reached the action of x").isEmpty()
        );
    }

    @Test
    void a_resume_that_gave_up_waiting_for_the_claim_does_not_keep_a_shutdown_from_shutting_the_live_delegate_down_while_the_live_delegate_is_asked_if_x_is_paused() throws Exception {
        // Given a paused x on a stopped model, an event written while it is stopped, and another call that holds the
        // claim of x for longer than a call waits
        int startsBefore = aPausedXOnAStoppedModel();
        claimOfX = streamChild.claim(X);
        CompletableFuture<Boolean> isPausedStillBlockedAtTheDelegateShutdown = new CompletableFuture<>();
        liveDelegate.beforeShutdown = () -> isPausedStillBlockedAtTheDelegateShutdown.complete(holdTheIsPausedCall.getCount() > 0);

        // When a resume of x waits for that claim, and the isPaused(x) call it makes as it gives up does not return
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheClaim(resumingThread.getNow(null))).as("whether the resume of x waits for its claim").isTrue());
        CompletableFuture<Void> entered = new CompletableFuture<>();
        onTheIsPausedCallOfX(resumingThread, "startsAsTheResumeGivesUp", () -> {
            entered.complete(null);
            awaitQuietly(holdTheIsPausedCall, 30);
        });
        assertThat(entered).as("whether the resume of x gave up and asked the live delegate if x is paused").succeedsWithin(20, TimeUnit.SECONDS);
        // And a shutdown begins while that call blocks
        shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);

        // Then the live delegate is shut down within five seconds, while that call still blocks
        assertThat(isPausedStillBlockedAtTheDelegateShutdown).as("whether the isPaused(x) call still blocked when the live delegate was shut down")
                .succeedsWithin(5, TimeUnit.SECONDS, InstanceOfAssertFactories.BOOLEAN)
                .isTrue();
        // And once that call returns, the resume says nothing was changed and the model stays stopped
        holdTheIsPausedCall.countDown();
        assertThat(resume).as("the resume of x that gave up waiting for its claim").failsWithin(40, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(IllegalStateException.class)
                .withMessageContaining(X)
                .withMessageContaining(AbstractCatchupSubscriptionModel.NOTHING_CHANGED)
                .withMessageNotContaining(AbstractCatchupSubscriptionModel.STARTED_BUT_NOT_RESUMED);
        claimOfX.close();
        claimOfX = null;
        awaitQuietly(shutdown, 30);
        assertAll(
                () -> assertThat(hookRuns).as("the times the isPaused(x) call of the give-up was hooked").hasValue(1),
                () -> assertThat(presentChildrenOf(model)).as("the children after the resume gave up").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped").hasValue(startsBefore),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty()
        );
    }

    @Test
    void a_shutdown_that_begins_while_a_resume_that_holds_the_claim_asks_if_x_is_paused_leaves_the_model_stopped_and_the_resume_returns_a_handle_that_never_started() throws Exception {
        // Given a paused x on a stopped model, an event written while it is stopped, and no other call that holds the
        // claim of x
        int startsBefore = aPausedXOnAStoppedModel();

        // When a resume of x decides under its claim to start the model, and a shutdown begins during the isPaused(x)
        // call of that decision and is held after it flagged the model
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Void> flagged = holdAShutdownOnceItHasFlaggedTheModel();
        onTheIsPausedCallOfX(resumingThread, "startsTheChildren", () -> {
            shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);
            awaitQuietly(flagged, 10);
        });
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });

        // Then the resume returns a handle that never started, and the start changed nothing
        assertThat(resume).as("the resume of x").succeedsWithin(40, TimeUnit.SECONDS);
        Subscription handle = resume.get();
        assertAll(
                () -> assertThat(handle.waitUntilStarted(Duration.ofSeconds(1))).as("whether the handle the resume returned started").isFalse(),
                () -> assertThat(hookRuns).as("the times the isPaused(x) call of the decision was hooked").hasValue(1),
                () -> assertThat(hookThread).as("the thread the hook ran on").hasValue(resumingThread.getNow(null)),
                () -> assertThat(flagged).as("whether the shutdown flagged the model during that call").isCompleted(),
                () -> assertThat(presentChildrenOf(model)).as("the children once the resume returned").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped").hasValue(startsBefore)
        );
        // And after the shutdown has returned or thrown, the model is still stopped and nothing was resumed
        holdTheShutdown.countDown();
        awaitQuietly(shutdown, 30);
        assertAll(
                () -> assertThat(presentChildrenOf(model)).as("the children after the shutdown").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped, after the shutdown").hasValue(startsBefore),
                () -> assertThat(liveDelegate.isRunning()).as("whether the live delegate runs").isFalse(),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty(),
                () -> assertThat(received).as("what reached the action of x").isEmpty()
        );
    }

    // Answers the starts of the live delegate once x is paused and the model is stopped
    private int aPausedXOnAStoppedModel() throws Exception {
        Subscription subscribed = model.subscribe(X, StartAtTime.beginningOfTime(), received::add);
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        model.pauseSubscription(X);
        model.stop();
        assertThat(presentChildrenOf(model)).as("the children of the model").isNotEmpty()
                .allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped before the resume").isTrue());
        eventStore.write("stream", List.of(anEvent()));
        return liveDelegate.starts.get();
    }

    // The children of the dispatcher this configuration wired, the stream child alone for an in-memory stream store
    private static List<AbstractCatchupSubscriptionModel> presentChildrenOf(CatchupSubscriptionModel model) throws Exception {
        List<AbstractCatchupSubscriptionModel> children = new ArrayList<>();
        for (String name : List.of("streamCatchupSubscriptionModel", "dcbCatchupSubscriptionModel", "agnosticCatchupSubscriptionModel")) {
            Field field = CatchupSubscriptionModel.class.getDeclaredField(name);
            field.setAccessible(true);
            Object child = field.get(model);
            if (child != null) {
                children.add((AbstractCatchupSubscriptionModel) child);
            }
        }
        return children;
    }

    // The child a subscribe with no filter routes to, whose claim of x a resume of the model waits for, and whose
    // markShuttingDown a shutdown of the model runs
    private static AbstractCatchupSubscriptionModel streamChildOf(CatchupSubscriptionModel model) throws Exception {
        Field child = CatchupSubscriptionModel.class.getDeclaredField("streamCatchupSubscriptionModel");
        child.setAccessible(true);
        return (AbstractCatchupSubscriptionModel) child.get(model);
    }

    // The first shutdown to flag the model is held there, before it forgets the catch-ups, until the test lets it go
    private CompletableFuture<Void> holdAShutdownOnceItHasFlaggedTheModel() {
        AtomicBoolean firstShutdown = new AtomicBoolean(true);
        CompletableFuture<Void> flagged = new CompletableFuture<>();
        streamChild.betweenShutdownMarksAndClear = () -> {
            if (firstShutdown.getAndSet(false)) {
                flagged.complete(null);
                awaitQuietly(holdTheShutdown, 30);
            }
        };
        return flagged;
    }

    // Runs hook once, on the resume's thread, in the first isPaused(x) call of the live delegate that a call of the named
    // method of the model is making, so the hook is in the give-up or in the decision and in no other call
    private void onTheIsPausedCallOfX(CompletableFuture<Thread> resumingThread, String madeByMethod, Runnable hook) {
        AtomicBoolean armed = new AtomicBoolean(true);
        liveDelegate.beforeIsPaused = id -> {
            if (id.equals(X) && Thread.currentThread() == resumingThread.getNow(null) && madeBy(madeByMethod) && armed.getAndSet(false)) {
                hookRuns.incrementAndGet();
                hookThread.set(Thread.currentThread());
                hook.run();
            }
        };
    }

    private static boolean madeBy(String method) {
        return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    // Polls the claim with a timed try, so the thread is seen between polls as timed waiting
    private static boolean waitsForTheClaim(Thread thread) {
        return thread != null
                && (thread.getState() == Thread.State.TIMED_WAITING || thread.getState() == Thread.State.WAITING)
                && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("claim"));
    }

    // Bounded, so a call held up by the shutdown lets the test go on and the assertions report what it did
    private static void awaitQuietly(CompletableFuture<?> future, long seconds) {
        try {
            future.get(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (TimeoutException | ExecutionException ignored) {
            // Reported by the assertions on the future
        }
    }

    private static void awaitQuietly(CountDownLatch latch, long seconds) {
        try {
            latch.await(seconds, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static CloudEvent anEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static CompletableFuture<Void> onAnotherThread(String name, Runnable call) {
        return CompletableFuture.runAsync(call, daemonExecutor(name));
    }

    private static <T> CompletableFuture<T> supplyOnAnotherThread(String name, Supplier<T> call) {
        return CompletableFuture.supplyAsync(call, daemonExecutor(name));
    }

    private static void eventually(long seconds, Runnable assertion) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).untilAsserted(assertion::run);
        } catch (ConditionTimeoutException e) {
            // Awaitility wraps the last failed assertion, which is the one to report
            if (e.getCause() instanceof AssertionError failed) {
                throw failed;
            }
            throw e;
        }
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    // Wraps the in-memory model, which a catch-up model needs to ask for a global checkpoint, records the resumes, starts
    // and shutdowns asked of it, and runs a hook of the test before each shutdown and each isPaused(id)
    private static final class RecordingSubscriptionModel implements CheckpointAwareSubscriptionModel, GateOnlyStartSubscriptions {
        private final InMemorySubscriptionModel delegate;
        private final List<String> resumed = new CopyOnWriteArrayList<>();
        private final AtomicInteger starts = new AtomicInteger();
        private volatile Runnable beforeShutdown = () -> {
        };
        private volatile Consumer<String> beforeIsPaused = id -> {
        };

        private RecordingSubscriptionModel(InMemorySubscriptionModel delegate) {
            this.delegate = delegate;
        }

        @Override
        public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
            return delegate.subscribe(subscriptionId, filter, StartAt.now(), action);
        }

        @Override
        public @Nullable Checkpoint globalCheckpoint() {
            return new StringBasedCheckpoint("in-memory-global-position");
        }

        @Override
        public void stop() {
            delegate.stop();
        }

        @Override
        public void start(boolean resumeSubscriptionsAutomatically) {
            starts.incrementAndGet();
            delegate.start(resumeSubscriptionsAutomatically);
        }

        @Override
        public void startGateOnly() {
            starts.incrementAndGet();
            GateOnlyStartSubscriptions.findIn(delegate).orElseThrow().startGateOnly();
        }

        @Override
        public boolean isRunning() {
            return delegate.isRunning();
        }

        @Override
        public boolean isRunning(String subscriptionId) {
            return delegate.isRunning(subscriptionId);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            beforeIsPaused.accept(subscriptionId);
            return delegate.isPaused(subscriptionId);
        }

        @Override
        public Subscription resumeSubscription(String subscriptionId) {
            resumed.add(subscriptionId);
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

        @Override
        public void shutdown() {
            beforeShutdown.run();
            delegate.shutdown();
        }
    }
}
