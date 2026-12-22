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
import org.occurrent.subscription.DuplicateSubscriptionIdException;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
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

    /**
     * A pause made while the first open of a subscription is held takes that open's place, so the open doesn't lose the
     * live start it was given. The loss goes to the resume at that checkpoint instead.
     */
    @Test
    @Timeout(60)
    void a_pause_while_the_first_open_is_held_leaves_the_loss_of_its_live_start_to_the_resume_at_that_checkpoint() throws Exception {
        // Given a model of its own that loses the next open it makes, and a listener that counts the losses it is asked about
        String pausedId = "paused-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicInteger writtenInTheGap = new AtomicInteger();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, writtenInTheGap::incrementAndGet);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is paused while its first open is held, and the open is then let go
            holdTheFirstOpenWhile(model, pausedId, () -> model.pauseSubscription(pausedId));

            // Then the open that the pause took the place of wrote nothing in the gap and lost nothing
            assertThat(writtenInTheGap).as("how often the open the pause took the place of wrote in the gap").hasValue(0);
            assertThat(model.lostLiveStarts).as("the live starts lost by the open the pause took the place of").isEmpty();
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint the open was given can be resumed from").isTrue();
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(0);

            // And the resume at that checkpoint is the open that loses it
            CountDownLatch resumedOpenEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(resumedOpenEnded::countDown);
            model.resumeSubscription(pausedId, StartAt.checkpoint(HELD_AT));
            assertThat(resumedOpenEnded.await(15, TimeUnit.SECONDS)).as("whether the open of the resume ended").isTrue();
            assertThat(writtenInTheGap).as("how often the open of the resume wrote in the gap").hasValue(1);
            assertThat(model.lostLiveStarts).as("the live starts lost by the open of the resume").containsExactly(HELD_AT);
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint can be resumed from after the resume lost it").isFalse();
            await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(1));
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A cancel made while the first open of a subscription is held takes that open's place, so the open doesn't lose the
     * live start it was given. The loss goes to the next subscribe at that checkpoint instead.
     */
    @Test
    @Timeout(60)
    void a_cancel_while_the_first_open_is_held_leaves_the_loss_of_its_live_start_to_the_next_subscribe_at_that_checkpoint() throws Exception {
        // Given a model of its own that loses the next open it makes, and a listener that counts the losses it is asked about
        String cancelledId = "cancelled-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicInteger writtenInTheGap = new AtomicInteger();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, writtenInTheGap::incrementAndGet);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is cancelled while its first open is held, and the open is then let go
            holdTheFirstOpenWhile(model, cancelledId, () -> model.cancelSubscription(cancelledId));

            // Then the open that the cancel took the place of wrote nothing in the gap and lost nothing
            assertThat(writtenInTheGap).as("how often the open the cancel took the place of wrote in the gap").hasValue(0);
            assertThat(model.lostLiveStarts).as("the live starts lost by the open the cancel took the place of").isEmpty();
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint the open was given can be resumed from").isTrue();
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(0);

            // And the next subscribe at that checkpoint is the open that loses it
            CountDownLatch nextOpenEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(nextOpenEnded::countDown);
            model.subscribe(cancelledId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(nextOpenEnded.await(15, TimeUnit.SECONDS)).as("whether the open of the next subscribe ended").isTrue();
            assertThat(writtenInTheGap).as("how often the open of the next subscribe wrote in the gap").hasValue(1);
            assertThat(model.lostLiveStarts).as("the live starts lost by the open of the next subscribe").containsExactly(HELD_AT);
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint can be resumed from after the next subscribe lost it").isFalse();
            await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(1));
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * An open loses its live start only once the gap is written, so a probe made while the gap is being written finds the
     * checkpoint it was given still resumable, and once the open ended it no longer is.
     */
    @Test
    @Timeout(60)
    void the_checkpoint_an_open_loses_its_live_start_at_can_still_be_resumed_from_while_the_gap_is_written() {
        // Given a model of its own that opens on the calling thread and loses the next open it makes, whose gap write asks whether the checkpoint can be resumed from
        String losingId = "losing-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable LiveStartLosingSubscriptionModel> probed = new AtomicReference<>();
        AtomicReference<@Nullable Boolean> resumableWhileTheGapIsWritten = new AtomicReference<>();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, true, () -> resumableWhileTheGapIsWritten.set(probed.get().canResumeFrom(HELD_AT)));
        probed.set(model);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is opened at that checkpoint, so its first open loses the live start and ends before the subscribe returns
            model.subscribe(losingId, null, StartAt.checkpoint(HELD_AT), action());

            // Then the checkpoint could be resumed from while the gap was written, and can't be once the open ended
            assertThat(resumableWhileTheGapIsWritten.get()).as("whether the checkpoint could be resumed from while the gap was written").isTrue();
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint can be resumed from once the open ended").isFalse();
            assertThat(model.lostLiveStarts).as("the live starts lost by the open").containsExactly(HELD_AT);
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(1);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A gap write that throws loses nothing, so the checkpoint the open was given stays resumable and no listener is asked
     * about a loss.
     */
    @Test
    @Timeout(60)
    void a_gap_write_that_throws_leaves_the_checkpoint_the_open_was_given_resumable() {
        // Given a model of its own that opens on the calling thread and loses the next open it makes, whose gap write throws
        String losingId = "losing-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        RuntimeException gapWriteFailed = new RuntimeException("gap write failed");
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, true, () -> {
            throw gapWriteFailed;
        });
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is opened at that checkpoint
            Throwable subscribeThrew = catchThrowable(() -> model.subscribe(losingId, null, StartAt.checkpoint(HELD_AT), action()));

            // Then the throw of the gap write reached the subscribe, and the checkpoint is still resumable with nothing lost
            assertThat(subscribeThrew).as("what the subscribe whose gap write threw threw").isSameAs(gapWriteFailed);
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint the open was given can be resumed from").isTrue();
            assertThat(model.lostLiveStarts).as("the live starts lost by the open whose gap write threw").isEmpty();
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(0);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A subscribe for a subscription whose resumed open is still in flight is refused before it replaces that open. The
     * resume keeps its open, so it goes live, its handle reads as started and what was written meanwhile is delivered once.
     */
    @Test
    @Timeout(60)
    void a_subscribe_while_a_resumed_open_is_in_flight_is_refused_and_the_resume_still_goes_live() throws Exception {
        // Given a model of its own that keeps every open, and a subscription paused while its first open was held
        String resumedId = "resumed-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(delegate);
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        }).neverLosingAnOpen();
        CountDownLatch resumedOpenHeld = new CountDownLatch(1);
        CountDownLatch releaseResumedOpen = new CountDownLatch(1);
        CountDownLatch resumedOpenEnded = new CountDownLatch(1);
        try {
            holdTheFirstOpenWhile(model, resumedId, () -> model.pauseSubscription(resumedId));
            assertThat(model.isPaused(resumedId)).as("whether the subscription reads paused").isTrue();
            model.beforeTheNextResumedOpen(() -> {
                resumedOpenHeld.countDown();
                holdUntil(releaseResumedOpen);
            });
            model.afterTheNextOpenEnds(resumedOpenEnded::countDown);
            Subscription resumed = model.resumeSubscription(resumedId, StartAt.checkpoint(HELD_AT));
            assertThat(resumedOpenHeld.await(15, TimeUnit.SECONDS)).as("whether the open of the resume is in flight").isTrue();

            // When a subscribe for the same id is made, and an event is written, while the open of the resume is held
            Throwable subscribeThrew = catchThrowable(() -> model.subscribe(resumedId, null, StartAt.checkpoint(HELD_AT), action()));
            String written = writeTo(store);
            releaseResumedOpen.countDown();

            // Then the subscribe is refused, and the resume goes live and delivers what was written once
            assertThat(subscribeThrew).as("what the subscribe for an id with an open in flight threw").isInstanceOf(DuplicateSubscriptionIdException.class);
            assertThat(resumedOpenEnded.await(15, TimeUnit.SECONDS)).as("whether the open of the resume ended").isTrue();
            assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("whether the handle of the resume started").isTrue();
            assertThat(model.isRunning(resumedId)).as("whether the subscription reads running").isTrue();
            await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(received).as("the events the resumed subscription got").contains(written));
            assertThat(received.stream().filter(written::equals).count()).as("how often the event written while the open was held was delivered, got " + received).isEqualTo(1);
        } finally {
            releaseResumedOpen.countDown();
            delegate.shutdown();
        }
    }

    /**
     * An open a cancel took the place of while its first open was held never evaluates the start position function,
     * as the function saves the checkpoint the cancel deleted.
     */
    @Test
    @Timeout(60)
    void a_cancel_while_the_first_open_is_held_keeps_the_open_from_evaluating_the_start_position_function() throws Exception {
        // Given a model of its own that keeps every open, and a start position function that counts its calls
        String cancelledId = "cancelled-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        }).neverLosingAnOpen();
        AtomicInteger evaluations = new AtomicInteger();
        try {
            // When the subscription is cancelled while its first open is held, and the open ends after the cancel
            holdTheFirstOpenWhile(model, cancelledId, StartAt.dynamic(() -> {
                evaluations.incrementAndGet();
                return StartAt.now();
            }), () -> model.cancelSubscription(cancelledId));

            // Then the function never ran, and the subscription stays gone
            assertThat(evaluations.get()).as("how often the start position function ran after the cancel").isZero();
            assertThat(model.isRunning(cancelledId)).as("whether the cancelled subscription reads running").isFalse();
            assertThat(model.isPaused(cancelledId)).as("whether the cancelled subscription reads paused").isFalse();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A subscribe for an id a pause took the place of the first open of is refused, and a resume of the original
     * subscription then delivers to its action only.
     */
    @Test
    @Timeout(60)
    void a_subscribe_for_an_id_paused_while_its_first_open_was_held_is_refused_and_the_resume_delivers_to_the_original_only() throws Exception {
        // Given a model of its own that keeps every open, and a subscription paused while its first open was held, with a subscribe for the same id made meanwhile
        String pausedId = "paused-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        InMemoryEventStore store = new InMemoryEventStore(delegate);
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        }).neverLosingAnOpen();
        CopyOnWriteArrayList<String> receivedByTheSecond = new CopyOnWriteArrayList<>();
        AtomicReference<@Nullable Throwable> secondSubscribeThrew = new AtomicReference<>();
        try {
            holdTheFirstOpenWhile(model, pausedId, () -> {
                model.pauseSubscription(pausedId);
                secondSubscribeThrew.set(catchThrowable(() -> model.subscribe(pausedId, null, StartAt.now(), event -> receivedByTheSecond.add(event.getId()))));
            });

            assertThat(secondSubscribeThrew.get()).as("what the subscribe for a paused id threw").isInstanceOf(DuplicateSubscriptionIdException.class);
            assertThat(model.isPaused(pausedId)).as("whether the subscription still reads paused").isTrue();

            // When the original subscription is resumed, and an event is written
            Subscription resumed = model.resumeSubscription(pausedId, StartAt.checkpoint(HELD_AT));
            assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("whether the handle of the resume started").isTrue();
            String written = writeTo(store);

            // Then only the original action got the event
            await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> assertThat(received).as("the events the original subscription got").contains(written));
            assertThat(receivedByTheSecond).as("the events the refused subscribe got").isEmpty();
            assertThat(model.isRunning(pausedId)).as("whether the resumed subscription reads running").isTrue();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A pause made while the gap is written takes the place of the open that writes it, so that open reports nothing and
     * the checkpoint it was given stays lost for the next open at it.
     */
    @Test
    @Timeout(60)
    void a_pause_while_the_gap_is_written_makes_the_open_it_took_the_place_of_report_nothing_while_the_checkpoint_is_lost() {
        // Given a model of its own that opens on the calling thread and loses the next open it makes, whose gap write pauses the subscription
        String pausedId = "paused-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable LiveStartLosingSubscriptionModel> pausing = new AtomicReference<>();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, true, () -> pausing.get().pauseSubscription(pausedId));
        pausing.set(model);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is opened at that checkpoint, so the pause takes the open's place before it ends
            model.subscribe(pausedId, null, StartAt.checkpoint(HELD_AT), action());

            // Then the open the pause took the place of reported nothing, and the checkpoint is still lost
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint the open was given can be resumed from").isFalse();
            assertThat(model.lostLiveStarts).as("the live starts lost by the open the pause took the place of").isEmpty();
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(0);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A pause and a resume made while the gap is written leave the resumed open to go live, as the checkpoint isn't lost
     * until the gap is written, and the open they took the place of reports nothing.
     */
    @Test
    @Timeout(60)
    void a_pause_and_a_resume_while_the_gap_is_written_leave_the_resumed_open_live_and_report_nothing() {
        // Given a model of its own that opens on the calling thread, whose gap write pauses and resumes the subscription at that checkpoint
        String pausedId = "paused-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable LiveStartLosingSubscriptionModel> pausing = new AtomicReference<>();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, true, () -> {
            pausing.get().pauseSubscription(pausedId);
            pausing.get().resumeSubscription(pausedId, StartAt.checkpoint(HELD_AT));
        });
        pausing.set(model);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));

            // When the subscription is opened at that checkpoint
            model.subscribe(pausedId, null, StartAt.checkpoint(HELD_AT), action());

            // Then the resumed open is live, no listener was asked, and the checkpoint is lost for the next open
            assertThat(model.isRunning(pausedId)).as("whether the subscription runs after the resume").isTrue();
            assertThat(model.isPaused(pausedId)).as("whether the subscription reads paused after the resume").isFalse();
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(0);
            assertThat(model.lostLiveStarts).as("the live starts lost by the open the pause took the place of").isEmpty();
            assertThat(model.canResumeFrom(HELD_AT)).as("whether the checkpoint the gap lost can be resumed from").isFalse();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * Two reports that the position a start resumed at is gone, made at the same time, tell the listeners once.
     */
    @Test
    @Timeout(60)
    void two_simultaneous_reports_that_the_position_a_start_resumed_at_is_gone_ask_the_listeners_once() throws Exception {
        // Given a start that resumed the subscription held paused at that position, and a listener that blocks while it is asked
        AtomicInteger asked = new AtomicInteger();
        CountDownLatch firstAsked = new CountDownLatch(1);
        CountDownLatch firstMayAnswer = new CountDownLatch(1);
        whenAsked = () -> {
            if (asked.incrementAndGet() == 1) {
                firstAsked.countDown();
                await().atMost(15, TimeUnit.SECONDS).until(() -> firstMayAnswer.getCount() == 0);
            }
        };
        liveModel.startResumingWhereItWasHeldOnceThisReturns(() -> {
        });
        liveModel.start(true);

        // When the loss is reported from a second thread while the first report asks the listeners
        Thread first = Thread.ofVirtual().start(() -> liveModel.losesWhatAStartResumedAt(HELD_AT));
        try {
            assertThat(firstAsked.await(15, TimeUnit.SECONDS)).as("whether the first report asked the listeners").isTrue();
            Thread second = Thread.ofVirtual().start(() -> liveModel.losesWhatAStartResumedAt(HELD_AT));
            second.join(Duration.ofSeconds(15));
        } finally {
            firstMayAnswer.countDown();
        }
        first.join(Duration.ofSeconds(15));

        // Then the listeners were asked once
        assertThat(asked).as("how often the listeners were asked about the loss").hasValue(1);
    }

    /**
     * The next open at a checkpoint a pause kept the earlier open from reporting as lost loses its live start and asks the
     * listeners about it.
     */
    @Test
    @Timeout(60)
    void a_resume_at_the_checkpoint_a_pause_while_the_gap_was_written_left_lost_loses_its_live_start() {
        // Given a model of its own that opens on the calling thread, and a subscribe whose gap write paused the subscription
        String pausedId = "paused-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable LiveStartLosingSubscriptionModel> pausing = new AtomicReference<>();
        AtomicInteger lossesAsked = new AtomicInteger();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, true, () -> pausing.get().pauseSubscription(pausedId));
        pausing.set(model);
        try {
            model.addHistoryLossListener(new Answering(() -> {
                lossesAsked.incrementAndGet();
                return HistoryLossHandling.takeOver(() -> {
                });
            }));
            model.subscribe(pausedId, null, StartAt.checkpoint(HELD_AT), action());

            // When the subscription is resumed at that checkpoint
            model.resumeSubscription(pausedId, StartAt.checkpoint(HELD_AT));

            // Then the resumed open lost its live start once, and a listener was asked once
            assertThat(model.lostLiveStarts).as("the live starts lost by the resumed open").containsExactly(HELD_AT);
            assertThat(lossesAsked).as("how often a listener was asked about a loss").hasValue(1);
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A restart after a loss stays current through a pause and ends on a resume or a cancel, as a MongoDB subscription
     * model's run does, so a later listener is still told it's current after an earlier listener paused the subscription.
     */
    @Test
    @Timeout(60)
    void a_listener_told_of_a_restart_a_pause_took_the_place_of_is_told_it_is_still_current() throws Exception {
        // Given a model of its own that restarts after the loss, whose first listener pauses the subscription when told of the restart
        String restartedId = "restarted-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable Boolean> stillCurrent = new AtomicReference<>();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            model.addHistoryLossListener(new RestartListener(() -> model.pauseSubscription(restartedId)));
            model.addHistoryLossListener(new RestartListener(() -> {
            }, stillCurrentAnswer -> stillCurrent.set(stillCurrentAnswer.getAsBoolean())));

            // When the subscription is opened at a checkpoint whose live start is lost
            CountDownLatch openEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(openEnded::countDown);
            model.subscribe(restartedId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the second listener was told that the restart is still current
            assertThat(stillCurrent.get()).as("what the second listener was told about whether the restart is still current").isTrue();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A restart after a loss that a cancel took the place of is no longer current, so a cancel made while an earlier
     * listener is told about the restart makes the answer a later listener gets false.
     */
    @Test
    @Timeout(60)
    void a_listener_told_of_a_restart_a_cancel_took_the_place_of_is_told_it_is_no_longer_current() throws Exception {
        // Given a model of its own that restarts after the loss, whose first listener cancels the subscription when told of the restart
        String restartedId = "restarted-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable Boolean> stillCurrent = new AtomicReference<>();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            model.addHistoryLossListener(new RestartListener(() -> model.cancelSubscription(restartedId)));
            model.addHistoryLossListener(new RestartListener(() -> {
            }, stillCurrentAnswer -> stillCurrent.set(stillCurrentAnswer.getAsBoolean())));

            // When the subscription is opened at a checkpoint whose live start is lost
            CountDownLatch openEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(openEnded::countDown);
            model.subscribe(restartedId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the second listener was told that the restart is no longer current
            assertThat(stillCurrent.get()).as("what the second listener was told about whether the restart is still current").isFalse();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A cancel made while the listeners are asked about the loss doesn't keep a listener from being told of the restart,
     * as ChangeStreamSubscriptions tells every listener, and the answer it gets is that the restart is no longer current.
     */
    @Test
    @Timeout(60)
    void a_listener_is_told_of_a_restart_a_cancel_took_the_place_of_while_the_loss_was_asked_about_and_is_told_it_is_no_longer_current() throws Exception {
        // Given a model of its own that restarts after the loss, whose first listener cancels the subscription when asked about the loss
        String restartedId = "restarted-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        AtomicReference<@Nullable Boolean> stillCurrent = new AtomicReference<>();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            model.addHistoryLossListener(new Answering(() -> {
                model.cancelSubscription(restartedId);
                return HistoryLossHandling.leaveToSubscriptionModel();
            }));
            model.addHistoryLossListener(new RestartListener(() -> {
            }, stillCurrentAnswer -> stillCurrent.set(stillCurrentAnswer.getAsBoolean())));

            // When the subscription is opened at a checkpoint whose live start is lost
            CountDownLatch openEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(openEnded::countDown);
            model.subscribe(restartedId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the second listener was told of the restart, and that it is no longer current
            assertThat(stillCurrent.get()).as("what the second listener was told about whether the restart is still current").isFalse();
        } finally {
            delegate.shutdown();
        }
    }

    /**
     * A pause made while the first listener is told of the restart holds the subscription paused at the present the
     * restart was told of, so a resume where it was held opens there.
     */
    @Test
    @Timeout(60)
    void a_pause_while_a_listener_is_told_of_a_restart_leaves_the_subscription_held_paused_at_the_present_it_was_told_of() throws Exception {
        // Given a model of its own that restarts after the loss, whose listener pauses the subscription when told of the restart
        String restartedId = "restarted-subscription";
        InMemorySubscriptionModel delegate = new InMemorySubscriptionModel();
        LiveStartLosingSubscriptionModel model = new LiveStartLosingSubscriptionModel(delegate, true, false, () -> {
        });
        try {
            model.addHistoryLossListener(new RestartListener(() -> model.pauseSubscription(restartedId)));

            // When the subscription is opened at a checkpoint whose live start is lost, and the open ends
            CountDownLatch openEnded = new CountDownLatch(1);
            model.afterTheNextOpenEnds(openEnded::countDown);
            model.subscribe(restartedId, null, StartAt.checkpoint(HELD_AT), action());
            assertThat(openEnded.await(15, TimeUnit.SECONDS)).as("whether the open ended").isTrue();

            // Then the subscription is held paused, and a resume where it was held opens at the present the restart was told of
            assertThat(model.isPaused(restartedId)).as("whether the subscription reads paused").isTrue();
            assertThat(model.restartedFromThePresent).as("the presents the restart was told of").hasSize(1);
            CountDownLatch resumedOpenEnded = new CountDownLatch(1);
            model.resumingWhereItWasHeldOnceThisReturns(() -> {
            });
            model.afterTheNextOpenEnds(resumedOpenEnded::countDown);
            Subscription resumed = model.resumeSubscription(restartedId);
            assertThat(resumedOpenEnded.await(15, TimeUnit.SECONDS)).as("whether the open of the resume ended").isTrue();
            assertThat(resumed.waitUntilStarted(Duration.ofSeconds(15))).as("whether the handle of the resume started").isTrue();
            assertThat(model.openedAt).as("the checkpoints the model opened at").contains(model.restartedFromThePresent.get(0));
        } finally {
            delegate.shutdown();
        }
    }

    // Holds the first open of a subscribe at HELD_AT while step runs, then lets it go and waits for it to end
    private void holdTheFirstOpenWhile(LiveStartLosingSubscriptionModel model, String subscriptionId, Runnable step) throws InterruptedException {
        holdTheFirstOpenWhile(model, subscriptionId, StartAt.checkpoint(HELD_AT), step);
    }

    private void holdTheFirstOpenWhile(LiveStartLosingSubscriptionModel model, String subscriptionId, StartAt startAt, Runnable step) throws InterruptedException {
        CountDownLatch firstOpenHeld = new CountDownLatch(1);
        CountDownLatch releaseFirstOpen = new CountDownLatch(1);
        CountDownLatch firstOpenEnded = new CountDownLatch(1);
        model.beforeTheFirstOpen(() -> {
            firstOpenHeld.countDown();
            holdUntil(releaseFirstOpen);
        });
        model.afterTheNextOpenEnds(firstOpenEnded::countDown);
        try {
            model.subscribe(subscriptionId, null, startAt, action());
            assertThat(firstOpenHeld.await(15, TimeUnit.SECONDS)).as("whether the first open is in flight").isTrue();
            step.run();
        } finally {
            releaseFirstOpen.countDown();
        }
        assertThat(firstOpenEnded.await(15, TimeUnit.SECONDS)).as("whether the first open ended").isTrue();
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

    private record RestartListener(Runnable whenTold, Consumer<BooleanSupplier> askingStillCurrent) implements HistoryLossListener {
        RestartListener(Runnable whenTold) {
            this(whenTold, stillCurrent -> {
            });
        }

        @Override
        public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
            return HistoryLossHandling.leaveToSubscriptionModel();
        }

        @Override
        public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
            whenTold.run();
            askingStillCurrent.accept(stillCurrent);
        }
    }

    private Consumer<CloudEvent> action() {
        return event -> received.add(event.getId());
    }

    private String write() {
        return writeTo(eventStore);
    }

    private static String writeTo(InMemoryEventStore store) {
        CloudEvent event = CloudEventBuilder.v1().withId(UUID.randomUUID().toString()).withSource(URI.create("urn:test")).withType("test.event").withTime(OffsetDateTime.now()).build();
        store.write(UUID.randomUUID().toString(), List.of(event));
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
