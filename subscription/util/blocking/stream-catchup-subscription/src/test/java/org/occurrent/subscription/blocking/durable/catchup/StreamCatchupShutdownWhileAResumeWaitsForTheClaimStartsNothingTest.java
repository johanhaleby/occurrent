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
import org.awaitility.core.ConditionTimeoutException;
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

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A {@code resumeSubscription(id)} of a stopped model that gives up waiting for the claim of its subscription starts
 * the model before it throws, as its javadoc promises. A {@code shutdown()} that begins while the resume waits flags the
 * model at once, without the model lock the resume holds, and from then on the resume must start nothing, or it starts
 * a model that is being shut down and says so in its exception.
 */
@DisplayName("StreamCatchupShutdownWhileAResumeWaitsForTheClaimStartsNothing")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(90)
class StreamCatchupShutdownWhileAResumeWaitsForTheClaimStartsNothingTest {

    private static final String X = "x";

    private final List<CloudEvent> received = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private HookedSubscriptionModel liveDelegate;
    private StreamCatchupSubscriptionModel model;
    private AbstractCatchupSubscriptionModel.Claim claimOfX;

    @BeforeEach
    void create_a_model_over_a_live_delegate_that_records_its_starts() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        liveDelegate = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(liveDelegate, eventStore, new CatchupSubscriptionModelConfig(100));
    }

    @AfterEach
    void release_the_claim_and_shut_down() {
        if (claimOfX != null) {
            claimOfX.close();
        }
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model"));
        try {
            shutdown.get(30, TimeUnit.SECONDS);
        } catch (Exception ignored) {
            // A shutdown that hangs or throws is left alone, the assertions of the test have already reported it
        }
    }

    @Test
    void a_shutdown_that_begins_while_a_resume_of_a_stopped_model_waits_for_the_claim_leaves_the_model_stopped_and_the_resume_says_nothing_was_changed() throws Exception {
        // Given a paused x on a stopped model, an event written while it is stopped, and another call that holds the
        // claim of x for longer than a call waits
        Subscription subscribed = model.subscribe(X, StartAtTime.beginningOfTime(), received::add);
        assertThat(subscribed.waitUntilStarted(Duration.ofSeconds(10))).as("whether x started").isTrue();
        model.pauseSubscription(X);
        model.stop();
        assertThat(model.stopped).as("whether the model is stopped before the resume").isTrue();
        eventStore.write("stream", List.of(anEvent()));
        int startsBefore = liveDelegate.starts.get();
        claimOfX = model.claim(X);

        // When a resume of x waits for that claim, and a shutdown flags the model meanwhile and is held there until the
        // resume has given up, so the live delegate is not shut down and x is still paused when the resume gives up
        CompletableFuture<Thread> resumingThread = new CompletableFuture<>();
        CompletableFuture<Subscription> resume = supplyOnAnotherThread("resume-of-x", () -> {
            resumingThread.complete(Thread.currentThread());
            return model.resumeSubscription(X);
        });
        eventually(5, () -> assertThat(waitsForTheClaim(resumingThread.getNow(null))).as("whether the resume of x waits for its claim").isTrue());
        AtomicBoolean firstShutdown = new AtomicBoolean(true);
        CompletableFuture<Void> flagged = new CompletableFuture<>();
        model.betweenShutdownMarksAndClear = () -> {
            if (firstShutdown.getAndSet(false)) {
                flagged.complete(null);
                awaitQuietly(resume, 30);
            }
        };
        CompletableFuture<Void> shutdown = onAnotherThread("shutdown-of-the-model", model::shutdown);
        assertThat(flagged).as("whether the shutdown flagged the model while the resume of x waited for its claim").succeedsWithin(5, TimeUnit.SECONDS);

        // Then the resume gives up saying nothing was changed, not that the model was started
        assertThat(resume).as("the resume of x that gave up waiting for its claim").failsWithin(40, TimeUnit.SECONDS)
                .withThrowableOfType(ExecutionException.class)
                .havingCause()
                .isInstanceOf(IllegalStateException.class)
                .withMessageContaining(X)
                .withMessageContaining(AbstractCatchupSubscriptionModel.NOTHING_CHANGED)
                .withMessageNotContaining(AbstractCatchupSubscriptionModel.STARTED_BUT_NOT_RESUMED);
        // And once the claim is given back and the shutdown has returned or thrown, the model was never started again
        claimOfX.close();
        claimOfX = null;
        awaitQuietly(shutdown, 30);
        assertAll(
                () -> assertThat(model.stopped).as("whether the model is stopped after the resume gave up").isTrue(),
                () -> assertThat(liveDelegate.starts).as("the starts of the live delegate since the model was stopped").hasValue(startsBefore),
                () -> assertThat(liveDelegate.isRunning()).as("whether the live delegate runs").isFalse(),
                () -> assertThat(liveDelegate.resumed).as("the subscriptions the live delegate was asked to resume").isEmpty(),
                () -> assertThat(received).as("what reached the action of x").isEmpty()
        );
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
}
