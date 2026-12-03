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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.StartAt;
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
import static org.assertj.core.api.InstanceOfAssertFactories.THROWABLE;
import static org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LIFECYCLE_WAIT;

/**
 * A {@code stop()} or a {@code start(..)} from another thread, made while a resume an action handed over has not
 * returned, is handed to the lifecycle thread behind it. While a {@link CatchupListener} holds the model lock, the
 * resume doesn't return, and the call waits on the lifecycle thread for the lock. It gives up once the listener has held
 * the lock for {@code LIFECYCLE_WAIT}, throws {@link IllegalStateException} and changes nothing, also once the listener
 * has returned. The lifecycle thread stops waiting for the lock for it then, so a later wait for the handed calls, which
 * needs no lock, completes while the listener still holds it.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StreamCatchupLifecycleCallBehindAHandedCallHeldUpByCallersCodeThrowsTest {

    private static final String X = "x";
    private static final String Y = "y";
    private static final String Z = "z";
    private static final Duration A_CALL_THAT_GIVES_UP = LIFECYCLE_WAIT.plusSeconds(5);
    // Well under LIFECYCLE_WAIT, after which a wait queued behind a call that still waits for the lock gives up too
    private static final Duration A_WAIT_THAT_NEEDS_NO_LOCK = Duration.ofSeconds(5);

    enum Call {
        STOP("stop()") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.stop();
            }

            @Override
            int madeOn(HookedSubscriptionModel live) {
                return live.stops.get();
            }
        },
        START("start(false)") {
            @Override
            void on(StreamCatchupSubscriptionModel model) {
                model.start(false);
            }

            @Override
            int madeOn(HookedSubscriptionModel live) {
                return live.starts.get();
            }
        };

        final String described;

        Call(String described) {
            this.described = described;
        }

        abstract void on(StreamCatchupSubscriptionModel model);

        abstract int madeOn(HookedSubscriptionModel live);
    }

    private final CountDownLatch listenerHoldsTheLock = new CountDownLatch(1);
    private final CountDownLatch listenerMayReturn = new CountDownLatch(1);
    private final CountDownLatch actionReturned = new CountDownLatch(1);
    private final AtomicBoolean listenerHeldTheLock = new AtomicBoolean();
    private final AtomicBoolean actionHandedOver = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> thrownByTheAction = new AtomicReference<>();
    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel live;
    private InMemoryEventStore eventStore;
    private StreamCatchupSubscriptionModel model;

    @BeforeEach
    void create_a_started_model_with_x_paused_and_a_y_whose_action_resumes_x() {
        inMemory = new InMemorySubscriptionModel();
        live = new HookedSubscriptionModel(inMemory);
        eventStore = new InMemoryEventStore(inMemory).withoutStreamPosition();
        model = new StreamCatchupSubscriptionModel(live, eventStore, new CatchupSubscriptionModelConfig(100));
        model.subscribe(X, null, StartAt.now(), event -> {
        });
        model.pauseSubscription(X);
        // The history of z, written before y subscribes, so no live call of y runs before the listener holds the lock
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        model.subscribe(Y, null, StartAt.now(), event -> {
            if (actionHandedOver.compareAndSet(false, true)) {
                try {
                    model.resumeSubscription(X);
                } catch (Throwable e) {
                    thrownByTheAction.set(e);
                } finally {
                    actionReturned.countDown();
                }
            }
        });
    }

    @AfterEach
    void release_everything_and_shut_down() throws Exception {
        listenerMayReturn.countDown();
        CompletableFuture.runAsync(() -> {
            model.shutdown();
            inMemory.shutdown();
        }, daemonExecutor("shutdown-of-the-model")).get(30, TimeUnit.SECONDS);
    }

    @ParameterizedTest
    @EnumSource(Call.class)
    @Timeout(90)
    void a_lifecycle_call_from_another_thread_behind_a_handed_call_that_waits_for_a_listener_under_the_lock_throws_after_the_wait_and_changes_nothing(Call call) throws Exception {
        // Given a listener of z that holds the model lock, and the action of y has handed a resume of x over and returned
        givenAListenerOfZHoldsTheLockAndTheActionOfYHandedAResumeOverAndReturned();
        int madeBefore = call.madeOn(live);

        // When the call is made from another thread while the listener still holds the lock
        // Then it throws once the listener has held the lock for the wait, before the listener returns
        assertTheCallGivesUpWhileTheListenerHoldsTheLock(call);

        // And once the listener returns and the calls handed over have run, the call that gave up has changed nothing
        listenerMayReturn.countDown();
        model.awaitTheHandedCalls(null, "a wait of the test for the calls handed over");
        assertThat(call.madeOn(live)).as("the " + call.described + " calls the live delegate got once the listener returned and the handed calls had run").isEqualTo(madeBefore);
        assertThat(model.isRunning()).as("whether the model runs once the listener returned and the handed calls had run").isTrue();
    }

    @Test
    @Timeout(90)
    void a_wait_for_the_handed_calls_made_once_a_stop_behind_them_gave_up_completes_while_the_listener_still_holds_the_lock() throws Exception {
        // Given a stop from another thread gave up behind the resume the action of y handed over, while a listener of z holds the model lock
        givenAListenerOfZHoldsTheLockAndTheActionOfYHandedAResumeOverAndReturned();
        assertTheCallGivesUpWhileTheListenerHoldsTheLock(Call.STOP);

        // When another thread waits for the handed calls, which needs no lock, while the listener still holds the lock
        CompletableFuture<@Nullable Throwable> thrownByTheWait = CompletableFuture.supplyAsync(() -> catchThrowable(() -> model.awaitTheHandedCalls(null, "a wait of the test for the calls handed over")),
                daemonExecutor("wait-for-the-handed-calls"));

        // Then the wait completes without throwing, since the lifecycle thread no longer waits for the lock for the stop that gave up
        assertThat(thrownByTheWait).as("what the wait for the handed calls made once the stop gave up threw").succeedsWithin(A_WAIT_THAT_NEEDS_NO_LOCK).isNull();
    }

    private void givenAListenerOfZHoldsTheLockAndTheActionOfYHandedAResumeOverAndReturned() throws InterruptedException {
        aListenerOfZHoldsTheLock();
        eventStore.write(UUID.randomUUID().toString(), List.of(cloudEvent()));
        assertThat(actionReturned.await(20, TimeUnit.SECONDS)).as("whether the action of y returned").isTrue();
        assertThat(thrownByTheAction.get()).as("what the action of y threw").isNull();
    }

    private void assertTheCallGivesUpWhileTheListenerHoldsTheLock(Call call) {
        CompletableFuture<@Nullable Throwable> thrownByTheCall = CompletableFuture.supplyAsync(() -> catchThrowable(() -> call.on(model)), daemonExecutor("call-under-test"));
        assertThat(thrownByTheCall).as("what the " + call.described + " made behind the handed resume while the listener held the lock threw").succeedsWithin(A_CALL_THAT_GIVES_UP)
                .isInstanceOf(IllegalStateException.class)
                .asInstanceOf(THROWABLE)
                .hasMessageContaining("because code the caller supplied")
                .hasMessageContaining("Nothing was changed.");
    }

    // The resume of z relaunches its parked replay, which tells the listener under the model lock
    private void aListenerOfZHoldsTheLock() throws InterruptedException {
        model.listenForCatchup(Z, new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (listenerHeldTheLock.compareAndSet(false, true)) {
                    listenerHoldsTheLock.countDown();
                    awaitUninterruptibly(listenerMayReturn);
                }
            }

            @Override
            public void historyRead(Object episode) {
            }
        });
        model.subscribePaused(Z, null, StartAtTime.beginningOfTime(), event -> {
        });
        CompletableFuture.runAsync(() -> model.resumeSubscription(Z), daemonExecutor("resume-of-z"));
        assertThat(listenerHoldsTheLock.await(20, TimeUnit.SECONDS)).as("whether the listener of z holds the model lock").isTrue();
    }

    private static CloudEvent cloudEvent() {
        return CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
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
