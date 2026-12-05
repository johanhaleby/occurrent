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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.lang.reflect.Field;
import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code resumeSubscription(id)} of a stopped model holds the model lock, the claim and the handover lock while it
 * asks the live delegate whether the subscription is paused, to decide whether it starts the children. A live delegate can
 * hold that question up until it is shut down. A {@code shutdown()} that begins meanwhile waits for the model lock, so
 * it must shut the live delegate down without it, and the resume must then change nothing.
 */
@DisplayName("CatchupShutdownWhileAResumeAsksWhetherTheSubscriptionIsPaused")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class CatchupShutdownWhileAResumeAsksWhetherTheSubscriptionIsPausedTest {

    private static final String X = "x";

    private final List<CloudEvent> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch holdTheIsPausedCall = new CountDownLatch(1);
    private final AtomicInteger hookRuns = new AtomicInteger();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private HookedSubscriptionModel liveDelegate;
    private CatchupSubscriptionModel model;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_can_hold_an_is_paused_call() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        liveDelegate = new HookedSubscriptionModel(inMemory);
        model = new CatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_what_is_held_and_shut_down() {
        holdTheIsPausedCall.countDown();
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
    void a_shutdown_shuts_the_live_delegate_down_and_returns_while_a_resume_of_a_stopped_model_waits_for_the_live_delegate_to_say_whether_x_is_paused() throws Exception {
        // Given a paused x on a stopped model, and an event written while it is stopped
        Subscription subscribed = model.subscribe(X, StartAtTime.beginningOfTime(), received::add);
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        model.pauseSubscription(X);
        model.stop();
        assertThat(presentChildrenOf(model)).as("the children of the model").isNotEmpty()
                .allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped before the resume").isTrue());
        eventStore.write("stream", List.of(anEvent()));
        int startsBefore = liveDelegate.starts.get();
        // And a live delegate that holds up the isPaused(x) call the resume makes to decide whether it starts the model,
        // until the live delegate is shut down
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        AtomicBoolean armed = new AtomicBoolean(true);
        liveDelegate.beforeIsPaused = id -> {
            if (id.equals(X) && Thread.currentThread() == resumingThread.getNow(null) && madeBy("startsTheChildren") && armed.getAndSet(false)) {
                hookRuns.incrementAndGet();
                entered.complete(null);
                awaitQuietly(holdTheIsPausedCall, 30);
            }
        };
        CompletableFuture<Boolean> isPausedStillHeldAtTheDelegateShutdown = new CompletableFuture<>();
        liveDelegate.beforeShutdown = () -> {
            isPausedStillHeldAtTheDelegateShutdown.complete(holdTheIsPausedCall.getCount() > 0);
            holdTheIsPausedCall.countDown();
        };

        // When a resume of x asks the live delegate whether x is paused, and a shutdown begins while that call is held up
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        assertThat(entered).as("whether the resume of x asked the live delegate if x is paused").succeedsWithin(10, TimeUnit.SECONDS);
        CompletableFuture<Void> shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);

        // Then the shutdown shuts the live delegate down while the isPaused(x) call is still held up, and returns
        assertThat(isPausedStillHeldAtTheDelegateShutdown).as("whether the isPaused(x) call of the resume was still held up when the shutdown shut the live delegate down")
                .succeedsWithin(15, TimeUnit.SECONDS, InstanceOfAssertFactories.BOOLEAN)
                .isTrue();
        assertThat(shutdown).as("the shutdown of the model begun while the resume of x waited for isPaused(x)").succeedsWithin(15, TimeUnit.SECONDS);
        // And the resume returns a handle that never starts, and nothing was started or resumed
        assertThat(resume).as("the resume of x").succeedsWithin(15, TimeUnit.SECONDS);
        Subscription handle = resume.get();
        assertAll(
                () -> assertThat(handle.waitUntilStarted(Duration.ofSeconds(1))).as("whether the handle the resume returned started").isFalse(),
                () -> assertThat(hookRuns).as("the times the isPaused(x) call of the decision was held up").hasValue(1),
                () -> assertThat(presentChildrenOf(model)).as("the children after the shutdown").allSatisfy(child -> assertThat(child.stopped).as("whether a child is stopped").isTrue()),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped").hasValue(startsBefore),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty(),
                () -> assertThat(received).as("what reached the action of x").isEmpty()
        );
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

    private static boolean madeBy(String method) {
        return Arrays.stream(Thread.currentThread().getStackTrace()).anyMatch(frame -> frame.getMethodName().equals(method));
    }

    // Bounded, so a call held up by the test lets the test go on and the assertions report what it did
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

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }
}
