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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.jackson.JacksonCloudEventConverter;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;

/**
 * A takeover resumes the subscription the live model holds paused at the live start the takeover replay goes live
 * from. The live model can refuse that resume as already running, since a start(true) of it resumed the subscription
 * meanwhile, and the subscription can be paused again before the takeover tries once more. While the live model holds
 * the subscription paused, the takeover resumes it again at that live start. When the live model neither runs nor
 * holds it, the takeover ends with the refusal.
 */
@DisplayName("StreamCatchupTakeoverResumeRefused")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class StreamCatchupTakeoverResumeRefusedTest {

    private static final String ID = "subscription";
    private static final Duration WAIT = Duration.ofSeconds(10);
    // A stop that waits for the handover lock gives up only after LIFECYCLE_WAIT, 10 s
    private static final Duration UNDER_THE_LIFECYCLE_WAIT = Duration.ofSeconds(5);

    private final Logger catchupLogger = (Logger) LoggerFactory.getLogger("org.occurrent.subscription.blocking.durable.catchup");
    private final ErrorsLogged errorsLogged = new ErrorsLogged();
    private final CopyOnWriteArrayList<DomainEvent> received = new CopyOnWriteArrayList<>();
    private InMemorySubscriptionModel inMemorySubscriptionModel;
    private CloudEventConverter<DomainEvent> cloudEventConverter;
    private InMemoryEventStore eventStore;
    private List<DomainEvent> history;
    private HistoryLosingLiveModel liveModel;
    private StreamCatchupSubscriptionModel catchup;

    @BeforeEach
    void create_instances() {
        inMemorySubscriptionModel = new InMemorySubscriptionModel();
        cloudEventConverter = new JacksonCloudEventConverter.Builder<DomainEvent>(new ObjectMapper(), URI.create("urn:test")).idMapper(DomainEvent::eventId).build();
        eventStore = new InMemoryEventStore(inMemorySubscriptionModel);
        LocalDateTime time = LocalDateTime.now();
        history = List.of(nameDefined(time, "event1"), nameDefined(time, "event2"), nameDefined(time, "event3"));
        history.forEach(event -> eventStore.write(event.eventId(), cloudEventConverter.toCloudEvents(List.of(event))));
        liveModel = new HistoryLosingLiveModel();
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(new InMemoryCheckpointStorage()).andPersistCheckpointDuringCatchupPhaseForEveryNEvents(1));
        catchup = new StreamCatchupSubscriptionModel(liveModel, eventStore, config);
        errorsLogged.start();
        catchupLogger.addAppender(errorsLogged);
    }

    @AfterEach
    void shutdown() {
        catchupLogger.detachAppender(errorsLogged);
        catchup.shutdown();
        inMemorySubscriptionModel.shutdown();
    }

    @Test
    void a_takeover_whose_resume_the_live_model_refuses_while_it_holds_the_subscription_paused_resumes_it_again_where_the_takeover_goes_live() {
        // Given a subscription handed over to the live model at its first live start
        Subscription subscribed = subscribeFromTheBeginningAndAwaitTheHandOver();
        Checkpoint lostLiveStart = startOnTheLiveModel();
        DomainEvent afterTheGap = nameDefined(LocalDateTime.now(), "after the gap");
        liveModel.beforeTheNextResumeAt(() -> liveModel.commits(cloudEventOf(afterTheGap)));
        liveModel.failingTheNextRepositioningResumeWith(new SubscriptionAlreadyRunningException(ID));

        // When the live model loses the history from that live start, and refuses the first resume of the takeover while it holds the subscription paused
        liveModel.losesTheHistoryOf(ID, lostLiveStart);

        // Then the takeover resumes the subscription again where it goes live, and an event committed meanwhile is delivered
        await().atMost(WAIT).until(() -> liveModel.isRunning(ID) || !errorsLogged.messages.isEmpty());
        Throwable thrownWaitingForTheSubscription = catchThrowable(() -> subscribed.waitUntilStarted(WAIT));
        List<Checkpoint> resumedAt = liveModel.resumeAtStartAts.stream().map(this::resolved).toList();
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(resumedAt).as("positions the takeover asked the live model to resume at, the refused resume and the one after it").hasSize(2).containsOnly(resumedAt.get(0)),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").containsExactly(ID),
                () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isTrue(),
                () -> assertThat(liveModel.isPaused(ID)).as("paused on the live model").isFalse(),
                () -> assertThat(startOnTheLiveModel()).as("start the live model resumed the subscription at").isEqualTo(resumedAt.get(0)),
                () -> assertThat(thrownWaitingForTheSubscription).as("thrown waiting for the subscription to start").isNull()
        );
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events received").endsWith(afterTheGap));
        assertThat(catchup.isPaused(ID)).as("paused").isFalse();
    }

    @Test
    void a_takeover_whose_resume_the_live_model_refuses_while_it_neither_runs_nor_holds_the_subscription_ends_with_the_refusal() {
        // Given a subscription handed over to the live model at its first live start
        subscribeFromTheBeginningAndAwaitTheHandOver();
        SubscriptionAlreadyRunningException refusal = new SubscriptionAlreadyRunningException(ID);
        liveModel.beforeTheNextResumeAt(() -> liveModel.cancelSubscription(ID));
        liveModel.failingTheNextRepositioningResumeWith(refusal);

        // When the live model loses the history from that live start, and refuses the first resume of the takeover once it no longer has the subscription
        liveModel.losesTheHistoryOf(ID, startOnTheLiveModel());

        // Then the takeover ends with the refusal instead of resuming a subscription the live model no longer has
        await().atMost(WAIT).untilAsserted(() -> assertThat(errorsLogged.messages).as("errors logged").hasSize(1));
        assertAll(
                () -> assertThat(errorsLogged.failures).as("failure logged").containsExactly(refusal),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").isEmpty(),
                () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isFalse(),
                () -> assertThat(liveModel.isPaused(ID)).as("paused on the live model").isFalse()
        );
    }

    @Test
    void a_takeover_whose_resume_the_live_model_keeps_refusing_while_it_holds_the_subscription_paused_keeps_it_paused_and_resumes_it_once_the_live_model_takes_the_resume() {
        // Given a subscription handed over to the live model at its first live start
        subscribeFromTheBeginningAndAwaitTheHandOver();
        liveModel.failingEveryRepositioningResumeWith(new SubscriptionAlreadyRunningException(ID));

        // When the live model loses the history from that live start, and refuses every resume of the takeover while it holds the subscription paused
        liveModel.losesTheHistoryOf(ID, startOnTheLiveModel());

        // Then the takeover keeps the subscription paused and tries again where it goes live, instead of ending with the refusal
        awaitRepeatedResumesOrAnError();
        List<Checkpoint> refusedAt = liveModel.resumeAtStartAts.stream().map(this::resolved).toList();
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(refusedAt).as("positions of the refused resumes, each where the takeover goes live").hasSizeGreaterThan(2).containsOnly(refusedAt.get(0)),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").isEmpty(),
                () -> assertThat(liveModel.isPaused(ID)).as("paused on the live model").isTrue(),
                () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isFalse()
        );

        // And once the live model takes the resume, the takeover resumes the subscription where it goes live
        liveModel.stopsFailingRepositioningResumes();
        await().atMost(WAIT).until(() -> liveModel.isRunning(ID) || !errorsLogged.messages.isEmpty());
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").containsExactly(ID),
                () -> assertThat(startOnTheLiveModel()).as("start the live model resumed the subscription at").isEqualTo(refusedAt.get(0))
        );
    }

    @Test
    void a_stop_while_the_live_model_keeps_refusing_the_resume_of_a_takeover_returns_and_a_start_that_resumes_subscriptions_delivers_an_event_written_in_the_gap() {
        // Given a takeover whose every resume the live model refuses while it holds the subscription paused
        subscribeFromTheBeginningAndAwaitTheHandOver();
        Checkpoint lostLiveStart = startOnTheLiveModel();
        liveModel.withoutHistoryBack(lostLiveStart);
        liveModel.failingEveryRepositioningResumeWith(new SubscriptionAlreadyRunningException(ID));
        liveModel.losesTheHistoryOf(ID, lostLiveStart);
        awaitRepeatedResumesOrAnError();

        // When the model is stopped
        CompletableFuture<Void> stop = CompletableFuture.runAsync(catchup::stop);

        // Then the stop returns without the takeover resuming the subscription
        assertThat(stop).as("stop").succeedsWithin(UNDER_THE_LIFECYCLE_WAIT);
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").isEmpty(),
                () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isFalse()
        );

        // And once the live model takes the resume, a start that resumes subscriptions delivers an event written in the gap
        liveModel.stopsFailingRepositioningResumes();
        DomainEvent afterTheGap = nameDefined(LocalDateTime.now(), "after the gap");
        eventStore.write(afterTheGap.eventId(), cloudEventConverter.toCloudEvents(List.of(afterTheGap)));
        liveModel.commits(cloudEventOf(afterTheGap));
        catchup.start(true);
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events received").endsWith(afterTheGap));
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isTrue(),
                () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse()
        );
    }

    @Test
    void a_stop_while_the_live_model_keeps_refusing_the_resume_of_a_takeover_as_the_subscription_runs_ends_the_retries_and_a_start_that_resumes_subscriptions_delivers_an_event_written_in_the_gap() {
        // Given a takeover, on a thread of its own, whose every resume the live model refuses after it ran the subscription where it holds it
        subscribeFromTheBeginningAndAwaitTheHandOver();
        Checkpoint lostLiveStart = startOnTheLiveModel();
        liveModel.withoutHistoryBack(lostLiveStart);
        liveModel.runningTheSubscriptionAndFailingEveryRepositioningResumeWith(new SubscriptionAlreadyRunningException(ID));
        CompletableFuture<Void> takeover = CompletableFuture.runAsync(() -> liveModel.losesTheHistoryOf(ID, lostLiveStart));
        try {
            awaitRepeatedResumesOrAnError();

            // When the model is stopped
            CompletableFuture<Void> stop = CompletableFuture.runAsync(catchup::stop);

            // Then the stop and the takeover return, and the takeover asks the live model to resume the subscription no more
            assertThat(stop).as("stop").succeedsWithin(UNDER_THE_LIFECYCLE_WAIT);
            int resumesAskedForWhenTheStopReturned = liveModel.resumeAtStartAts.size();
            assertThat(takeover).as("takeover").succeedsWithin(UNDER_THE_LIFECYCLE_WAIT);
            assertAll(
                    () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                    () -> assertThat(liveModel.resumeAtStartAts).as("resumes the takeover asked the live model for once the stop returned").hasSize(resumesAskedForWhenTheStopReturned),
                    () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").isEmpty(),
                    () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isFalse()
            );

            // And once the live model takes the resume, a start that resumes subscriptions delivers an event written in the gap
            liveModel.stopsFailingRepositioningResumes();
            DomainEvent afterTheGap = nameDefined(LocalDateTime.now(), "after the gap");
            eventStore.write(afterTheGap.eventId(), cloudEventConverter.toCloudEvents(List.of(afterTheGap)));
            liveModel.commits(cloudEventOf(afterTheGap));
            catchup.start(true);
            await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("events received").endsWith(afterTheGap));
            assertAll(
                    () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                    () -> assertThat(liveModel.isRunning(ID)).as("running on the live model").isTrue(),
                    () -> assertThat(catchup.isPaused(ID)).as("paused").isFalse()
            );
        } finally {
            liveModel.stopsFailingRepositioningResumes();
        }
    }

    @Test
    void a_shutdown_while_the_live_model_keeps_refusing_the_resume_of_a_takeover_returns() {
        // Given a takeover whose every resume the live model refuses while it holds the subscription paused
        subscribeFromTheBeginningAndAwaitTheHandOver();
        liveModel.failingEveryRepositioningResumeWith(new SubscriptionAlreadyRunningException(ID));
        liveModel.losesTheHistoryOf(ID, startOnTheLiveModel());
        awaitRepeatedResumesOrAnError();

        // When the model is shut down
        CompletableFuture<Void> shutdown = CompletableFuture.runAsync(catchup::shutdown);

        // Then the shutdown returns without the takeover resuming the subscription
        assertThat(shutdown).as("shutdown").succeedsWithin(UNDER_THE_LIFECYCLE_WAIT);
        assertAll(
                () -> assertThat(errorsLogged.messages).as("errors logged").isEmpty(),
                () -> assertThat(liveModel.resumeCalls).as("resumes of the live model").isEmpty()
        );
    }

    private void awaitRepeatedResumesOrAnError() {
        await().atMost(WAIT).until(() -> liveModel.resumeAtStartAts.size() > 2 || !errorsLogged.messages.isEmpty());
    }

    private Subscription subscribeFromTheBeginningAndAwaitTheHandOver() {
        Subscription subscribed = catchup.subscribe(ID, StartAt.checkpoint(GlobalCheckpoint.of(0)), action());
        await().atMost(WAIT).untilAsserted(() -> assertThat(liveModel.isRunning(ID)).as("handed over to the live model").isTrue());
        await().atMost(WAIT).untilAsserted(() -> assertThat(received).as("history replayed").containsExactlyElementsOf(history));
        return subscribed;
    }

    private Checkpoint startOnTheLiveModel() {
        return resolved(liveModel.startOf(ID));
    }

    private Checkpoint resolved(StartAt startAt) {
        return ((StartAtCheckpoint) startAt.get(new SubscriptionModelContext(HistoryLosingLiveModel.class))).checkpoint;
    }

    private Consumer<CloudEvent> action() {
        return cloudEvent -> received.add(cloudEventConverter.toDomainEvent(cloudEvent));
    }

    private CloudEvent cloudEventOf(DomainEvent event) {
        return cloudEventConverter.toCloudEvents(List.of(event)).get(0);
    }

    private static NameDefined nameDefined(LocalDateTime time, String name) {
        return new NameDefined(UUID.randomUUID().toString(), time, "name", name);
    }

    private static final class ErrorsLogged extends AppenderBase<ILoggingEvent> {
        private final List<String> messages = new CopyOnWriteArrayList<>();
        private final List<Throwable> failures = new CopyOnWriteArrayList<>();

        @Override
        protected void append(ILoggingEvent event) {
            if (event.getLevel() == Level.ERROR) {
                if (event.getThrowableProxy() instanceof ch.qos.logback.classic.spi.ThrowableProxy proxy) {
                    failures.add(proxy.getThrowable());
                }
                messages.add(event.getFormattedMessage());
            }
        }
    }
}
