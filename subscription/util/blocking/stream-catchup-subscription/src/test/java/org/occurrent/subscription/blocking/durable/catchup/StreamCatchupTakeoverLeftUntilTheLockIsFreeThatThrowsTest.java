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
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A {@code resumeSubscription(..)} made on a thread that holds the model lock, while a takeover is pending after the live
 * delegate lost the history from its live start, leaves the takeover until the lock is free, since the takeover stores
 * the position it replays from. The handle the resume returns fails with what that takeover throws, rather than waiting
 * for good.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverLeftUntilTheLockIsFreeThatThrowsTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private InMemorySubscriptionModel inMemory;
    private InMemoryEventStore eventStore;
    private FailingTakeoverSaveStorage storage;
    private LiveStartLosingSubscriptionModel liveModel;
    private StreamCatchupSubscriptionModel catchup;
    private final CountDownLatch takeoverAsked = new CountDownLatch(1);
    private final CountDownLatch letTheTakeoverThreadGo = new CountDownLatch(1);
    private final CountDownLatch resumeReturned = new CountDownLatch(1);
    private final CountDownLatch startReturned = new CountDownLatch(1);
    private final AtomicReference<@Nullable Subscription> handleOfTheResume = new AtomicReference<>();
    private final AtomicReference<@Nullable Throwable> resumeThrew = new AtomicReference<>();
    private final AtomicReference<@Nullable Throwable> startThrew = new AtomicReference<>();

    @BeforeEach
    void create_a_catch_up_whose_live_model_loses_its_live_start_and_whose_takeover_is_held() {
        inMemory = new InMemorySubscriptionModel();
        eventStore = new InMemoryEventStore(inMemory);
        storage = new FailingTakeoverSaveStorage();
        // The first live start the live model opens is lost, and the takeover the live model's own thread asks for is held until the test ends
        liveModel = new LiveStartLosingSubscriptionModel(inMemory, true, false, () -> {
        }).betweenTheFirstTakeOverPauseAndWhatFollows(() -> {
            takeoverAsked.countDown();
            await().atMost(60, TimeUnit.SECONDS).until(() -> letTheTakeoverThreadGo.getCount() == 0);
        });
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore,
                new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1)));
        for (int i = 1; i <= 3; i++) {
            write();
        }
    }

    @AfterEach
    void shut_down_without_waiting_for_a_start_that_never_returned() {
        letTheTakeoverThreadGo.countDown();
        shutDownOnADaemonThread(catchup::shutdown);
        shutDownOnADaemonThread(inMemory::shutdown);
    }

    @Test
    void the_handle_of_a_resume_made_under_the_model_lock_fails_when_the_takeover_left_until_the_lock_is_free_throws() throws Exception {
        // Given a takeover that is asked for and pending in a stopped model, and a live delegate whose start resumes the subscription
        catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), event -> {
        });
        assertThat(takeoverAsked.await(15, TimeUnit.SECONDS)).as("whether the live model lost the live start and asked the catch-up to take the subscription over").isTrue();
        catchup.stop();
        liveModel.beforeTheNextStart(() -> {
            try {
                handleOfTheResume.set(catchup.resumeSubscription(ID));
            } catch (Throwable e) {
                resumeThrew.set(e);
            } finally {
                resumeReturned.countDown();
            }
        });
        storage.failTheNextTakeoverSave.set(true);

        // When the model is started, and the live delegate's start resumes the subscription while the start holds the model lock
        CompletableFuture.runAsync(() -> {
            try {
                catchup.start(false);
            } catch (Throwable e) {
                startThrew.set(e);
            } finally {
                startReturned.countDown();
            }
        }, daemonExecutor("outer-start"));
        assertThat(resumeReturned.await(15, TimeUnit.SECONDS)).as("whether the resume made from the live delegate's start returned").isTrue();
        assertThat(startReturned.await(15, TimeUnit.SECONDS)).as("whether the start returned").isTrue();

        // Then the handle of the resume fails with what the takeover threw once the lock was free
        assertThat(resumeThrew.get()).as("what the resume made from the live delegate's start threw").isNull();
        assertThat(startThrew.get()).as("what the start threw").isNull();
        Throwable thrownByTheHandle = catchThrowable(() -> handleOfTheResume.get().waitUntilStarted(WAIT));
        assertThat(storage.failed.get()).as("whether the takeover's save of the position it replays from failed").isTrue();
        assertThat(thrownByTheHandle).as("what the handle of the resume threw, whose takeover threw").isSameAs(storage.failure);
    }

    private void write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
    }

    private static Executor daemonExecutor(String name) {
        return runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            thread.start();
        };
    }

    private static void shutDownOnADaemonThread(Runnable shutdown) {
        try {
            CompletableFuture.runAsync(shutdown, daemonExecutor("shutdown")).get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            // A start that never returned holds the lock, and the daemon threads end with the test JVM
        }
    }

    // Once armed, the next save a takeover thread makes of the position its replay starts at throws
    private static final class FailingTakeoverSaveStorage extends InMemoryCheckpointStorage {
        final AtomicBoolean failTheNextTakeoverSave = new AtomicBoolean();
        final AtomicBoolean failed = new AtomicBoolean();
        final RuntimeException failure = new IllegalStateException("the takeover's save failed on purpose");

        @Override
        public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
            if (Thread.currentThread().getName().startsWith("occurrent-catchup-takeover-") && checkpoint.asString().startsWith("position:0;")
                && failTheNextTakeoverSave.compareAndSet(true, false)) {
                failed.set(true);
                throw failure;
            }
            return super.save(subscriptionId, checkpoint, condition);
        }
    }
}
