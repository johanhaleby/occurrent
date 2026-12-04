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
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Each test makes two calls of the fixture on one subscription at the same time, a late loss report and a resume, two
 * resumes, or a cancel and a pause. It reaches the interleaving with latches and the state of a thread, and asserts what
 * the subscription shows afterwards.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class LiveStartLosingSubscriptionModelTest {

    private static final String ID = "subscription";
    private static final Checkpoint HELD_AT = GlobalCheckpoint.of(1);
    private static final Checkpoint RESUMED_AT = GlobalCheckpoint.of(2);

    private final HoldingIsPausedModel inMemory = new HoldingIsPausedModel();
    private final InMemoryEventStore eventStore = new InMemoryEventStore(inMemory);
    private final LiveStartLosingSubscriptionModel liveModel = new LiveStartLosingSubscriptionModel(inMemory, true, false, () -> {
    });
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();
    private final CountDownLatch letTheOpenGo = new CountDownLatch(1);
    private volatile Runnable whenAsked = () -> {
    };

    @BeforeEach
    void hold_the_subscription_paused_at_a_checkpoint_after_a_listener_took_it_over() {
        // The first listener runs what the test arms it with and answers that the model handles the loss, the second takes every one over
        liveModel.addHistoryLossListener(new Answering(() -> {
            whenAsked.run();
            return HistoryLossHandling.leaveToSubscriptionModel();
        }));
        liveModel.addHistoryLossListener(new Answering(() -> HistoryLossHandling.takeOver(() -> {
        })));
        liveModel.subscribe(ID, null, StartAt.checkpoint(HELD_AT), action());
        await().atMost(15, TimeUnit.SECONDS).until(() -> liveModel.isPaused(ID));
    }

    @AfterEach
    void shut_down() {
        letTheOpenGo.countDown();
        inMemory.shutdown();
    }

    /**
     * A report that the position a paused subscription is held at is gone, and that a listener answers late, changes
     * nothing once a resume at another checkpoint took the subscription over meanwhile.
     */
    @Test
    @Timeout(60)
    void a_late_history_loss_report_leaves_alone_the_subscription_a_resume_at_another_checkpoint_took_over() {
        // Given a listener that resumes the subscription at another checkpoint while it is asked, before the one that takes over answers
        AtomicReference<@Nullable Subscription> resumed = new AtomicReference<>();
        AtomicBoolean resumedHandleStarted = new AtomicBoolean();
        whenAsked = () -> {
            Subscription handle = liveModel.resumeSubscription(ID, StartAt.checkpoint(RESUMED_AT));
            resumed.set(handle);
            resumedHandleStarted.set(handle.waitUntilStarted(Duration.ofSeconds(15)));
        };

        // When the position it was held at is reported lost, and the resume is accepted before the listener that takes over answers
        liveModel.losesTheHistoryOfWhatItHoldsPaused(ID);

        // Then the subscription reads as resumed, its handle started, and what is written afterwards is delivered once
        assertThat(resumed.get()).as("whether a listener resumed the subscription").isNotNull();
        assertThat(resumedHandleStarted).as("whether the handle of the resume started").isTrue();
        assertThat(liveModel.isPaused(ID)).as("whether the subscription reads paused after the late report").isFalse();
        assertThat(liveModel.isRunning(ID)).as("whether the subscription reads running after the late report").isTrue();
        String written = write();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(received).as("the events the resumed subscription got").contains(written));
        assertThat(received.stream().filter(written::equals).count()).as("how often the event written after the resume was delivered, got " + received).isEqualTo(1);
    }

    /**
     * A resume without a position, made while a positioned resume of the same subscription still opens it, doesn't
     * resume what the positioned resume holds back, and reports that the subscription runs.
     */
    @Test
    @Timeout(60)
    void a_resume_without_a_position_does_not_skip_the_open_a_positioned_resume_has_in_flight() throws Exception {
        // Given a subscription a pause took the place of an open of, so it is held paused with what the delegate holds back for it, and a stopped model
        CountDownLatch openEnded = new CountDownLatch(1);
        CountDownLatch openHeld = new CountDownLatch(1);
        liveModel.beforeTheNextResumedOpen(() -> {
            openHeld.countDown();
            holdUntil(letTheOpenGo);
        });
        liveModel.afterTheNextOpenEnds(openEnded::countDown);
        liveModel.resumeSubscription(ID, StartAt.checkpoint(RESUMED_AT));
        assertThat(openHeld.await(15, TimeUnit.SECONDS)).as("whether the open of the resume is in flight").isTrue();
        liveModel.pauseSubscription(ID);
        letTheOpenGo.countDown();
        assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open the pause took the place of ended").isTrue();
        liveModel.stop();
        assertThat(inMemory.isPaused(ID)).as("whether the delegate holds the kept subscription paused").isTrue();

        // When a positioned resume at the same checkpoint is held inside the delegate's isPaused, and a resume without a position is made meanwhile
        AtomicReference<@Nullable Subscription> positionedResult = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> positionedThrew = new AtomicReference<>();
        Thread positioned = new Thread(() -> {
            try {
                positionedResult.set(liveModel.resumeSubscription(ID, StartAt.checkpoint(RESUMED_AT)));
            } catch (Throwable t) {
                positionedThrew.set(t);
            }
        }, "positioned-resume");
        positioned.setDaemon(true);
        inMemory.holdThisThreadInIsPaused(positioned);
        positioned.start();
        assertThat(inMemory.positionedIsInIsPaused.await(15, TimeUnit.SECONDS)).as("whether the positioned resume reached the delegate's isPaused").isTrue();
        AtomicReference<@Nullable Subscription> unpositionedResult = new AtomicReference<>();
        AtomicReference<@Nullable Throwable> unpositionedThrew = new AtomicReference<>();
        Thread unpositioned = new Thread(() -> {
            try {
                unpositionedResult.set(liveModel.resumeSubscription(ID));
            } catch (Throwable t) {
                unpositionedThrew.set(t);
            }
        }, "unpositioned-resume");
        unpositioned.setDaemon(true);
        inMemory.theUnpositionedResumeIs(unpositioned);
        unpositioned.start();
        positioned.join(TimeUnit.SECONDS.toMillis(20));
        unpositioned.join(TimeUnit.SECONDS.toMillis(20));

        // Then the resume without a position reports that an open is in flight, and the positioned resume goes live and delivers what is written once
        assertThat(unpositionedThrew.get()).as("what the resume without a position threw, when it returned " + unpositionedResult.get()).isInstanceOf(SubscriptionAlreadyRunningException.class);
        assertThat(positionedThrew.get()).as("what the positioned resume threw").isNull();
        Subscription positionedHandle = positionedResult.get();
        assertThat(positionedHandle).as("the handle of the positioned resume").isNotNull();
        assertThat(positionedHandle.waitUntilStarted(Duration.ofSeconds(15))).as("whether the handle of the positioned resume started").isTrue();
        String written = write();
        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(received).as("the events the resumed subscription got").contains(written));
        assertThat(received.stream().filter(written::equals).count()).as("how often the event written after the resume was delivered, got " + received).isEqualTo(1);
    }

    /**
     * A pause made after a cancel, while the takeover of a lost position is still held, has nothing to hold. The
     * subscription is gone, so the pause reports it unknown instead of bringing it back as paused.
     */
    @Test
    @Timeout(60)
    void a_pause_after_a_cancel_while_a_takeover_is_held_does_not_bring_the_cancelled_subscription_back() throws Exception {
        // Given a model of its own, since the one of the setup used up the hook, and a listener that takes over the lost position
        String cancelledId = "cancelled-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            model.addHistoryLossListener(new Answering(() -> HistoryLossHandling.takeOver(() -> {
            })));
            AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
            CountDownLatch openEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(openEnded::countDown);

            // When the subscription is cancelled and then paused while the takeover is held, before it is held paused
            model.beforeTheFirstTakeOverIsHeldPaused(() -> {
                model.cancelSubscription(cancelledId);
                try {
                    model.pauseSubscription(cancelledId);
                } catch (Throwable t) {
                    pauseThrew.set(t);
                }
            });
            model.subscribe(cancelledId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the cancelled subscription reads neither paused nor running, and the pause reported it unknown
            assertThat(model.isPaused(cancelledId)).as("whether the cancelled subscription reads paused").isFalse();
            assertThat(model.isRunning(cancelledId)).as("whether the cancelled subscription reads running").isFalse();
            assertThat(pauseThrew.get()).as("what the pause of the cancelled subscription threw").isInstanceOf(UnknownSubscriptionException.class);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A cancel made while the first listener is still answering that it takes the lost position over removes the open
     * before the takeover marks it. A pause made while the takeover is held then has nothing to hold, so the cancelled
     * subscription stays gone and the task of the takeover doesn't run.
     */
    @Test
    @Timeout(60)
    void a_subscription_cancelled_while_the_listener_answers_that_it_takes_it_over_stays_gone_when_the_takeover_hook_pauses_it() throws Exception {
        // Given a model of its own, since the one of the setup used up the hook, and a listener that holds its answer that it takes over
        String cancelledId = "cancelled-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            CountDownLatch listenerEntered = new CountDownLatch(1);
            CountDownLatch releaseListener = new CountDownLatch(1);
            AtomicBoolean afterPauseRan = new AtomicBoolean();
            AtomicReference<@Nullable Throwable> pauseThrew = new AtomicReference<>();
            CountDownLatch openEnded = new CountDownLatch(1);
            model.addHistoryLossListener(new Answering(() -> {
                listenerEntered.countDown();
                holdUntil(releaseListener);
                return HistoryLossHandling.takeOver(() -> afterPauseRan.set(true));
            }));
            model.afterTheNextOpenEnds(openEnded::countDown);
            model.beforeTheFirstTakeOverIsHeldPaused(() -> {
                try {
                    model.pauseSubscription(cancelledId);
                } catch (Throwable t) {
                    pauseThrew.set(t);
                }
            });

            // When the subscription is cancelled while the listener is answering, and the takeover then pauses it in its hook
            model.subscribe(cancelledId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(listenerEntered.await(15, TimeUnit.SECONDS)).as("whether the listener was asked").isTrue();
            model.cancelSubscription(cancelledId);
            releaseListener.countDown();
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the cancelled subscription reads neither paused nor running, the pause reported it unknown, and the task of the takeover didn't run
            assertThat(model.isPaused(cancelledId)).as("whether the cancelled subscription reads paused").isFalse();
            assertThat(model.isRunning(cancelledId)).as("whether the cancelled subscription reads running").isFalse();
            assertThat(pauseThrew.get()).as("what the pause of the cancelled subscription threw").isInstanceOf(UnknownSubscriptionException.class);
            assertThat(afterPauseRan).as("whether the task of the takeover ran").isFalse();
        } finally {
            delegate.shutdown();
        }
    }

    private record Answering(Supplier<HistoryLossHandling> answer) implements HistoryLossListener {
        @Override
        public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
            return answer.get();
        }

        @Override
        public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
        }
    }

    private Consumer<CloudEvent> action() {
        return event -> received.add(event.getId());
    }

    private String write() {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        eventStore.write(UUID.randomUUID().toString(), List.of(event));
        return event.getId();
    }

    private static void holdUntil(CountDownLatch release) {
        try {
            release.await(20, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Holds the positioned resume in its first {@code isPaused} until the resume without a position either asked
     * {@code isPaused} too, or waits for a lock, so the interleaving is reached whether or not the fixture serialises
     * the two.
     */
    private static final class HoldingIsPausedModel extends InMemorySubscriptionModel {
        final CountDownLatch positionedIsInIsPaused = new CountDownLatch(1);
        private final AtomicReference<@Nullable Thread> positioned = new AtomicReference<>();
        private final AtomicReference<@Nullable Thread> unpositioned = new AtomicReference<>();
        private final AtomicBoolean unpositionedAsked = new AtomicBoolean();

        void holdThisThreadInIsPaused(Thread positioned) {
            this.positioned.set(positioned);
        }

        void theUnpositionedResumeIs(Thread unpositioned) {
            this.unpositioned.set(unpositioned);
        }

        @Override
        public boolean isPaused(String subscriptionId) {
            Thread caller = Thread.currentThread();
            if (caller == positioned.get() && positionedIsInIsPaused.getCount() > 0) {
                positionedIsInIsPaused.countDown();
                await().atMost(20, TimeUnit.SECONDS).until(() -> {
                    Thread other = unpositioned.get();
                    return unpositionedAsked.get() || (other != null && other.getState() == Thread.State.BLOCKED);
                });
            } else if (caller == unpositioned.get()) {
                unpositionedAsked.set(true);
            }
            return super.isPaused(subscriptionId);
        }
    }
}
