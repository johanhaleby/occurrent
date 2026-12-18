/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.springboot.mongo.reactor;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.annotation.ResumeBehavior;
import org.occurrent.annotation.StartPosition;
import org.occurrent.annotation.Subscription;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.application.converter.typemapper.ReflectionCloudEventTypeMapper;
import org.occurrent.application.service.reactor.ApplicationService;
import org.occurrent.application.service.reactor.ApplicationService;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.EventWriter;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.RecordingSubscriber;
import org.occurrent.springboot.mongo.reactor.ApplicationRestart.TestEvent;
import org.occurrent.subscription.CatchupTimeCheckpoint;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.reactor.CheckpointStorage;
import org.occurrent.subscription.api.reactor.SubscriptionModelLifeCycle;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.BeanFactoryAware;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static java.time.Duration.ofMillis;
import static java.time.Duration.ofSeconds;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.mongo.reactor.ApplicationRestart.awaitDelivered;

/**
 * Proves what a reactive subscription that starts at {@code NOW} does when an earlier {@code BEGINNING} start of the same
 * subscription id left a catch-up checkpoint in storage. The first boot replays {@code historic-1} and {@code historic-2},
 * then the test plants the position form catch-up checkpoint a {@code BEGINNING} catch-up stores while it replays, and the
 * second boot starts the subscription again, as {@code NOW}.
 */
@DisplayName("Reactive startAt NOW and a catch-up checkpoint left in storage by an earlier BEGINNING start")
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
@Timeout(180)
class ReactiveNowStartAtLeftOverCheckpointMongoTest {

    @Container
    static final MongoDBContainer mongoDBContainer = ReplicaSetReadyMongoDBContainer.withDefaultVersion();

    private static final String LEFT_OVER_ID = "reactive-now-left-over";

    @Test
    void now_with_default_resume_behavior_replays_from_the_catch_up_checkpoint_an_earlier_beginning_start_left_in_storage() {
        List<String> handledBySecondBoot = restartWithLeftOverCheckpoint("reactive-now-left-over-now", "now");

        assertReplayedFromTheCheckpoint(handledBySecondBoot);
    }

    @Test
    void default_start_position_replays_from_the_catch_up_checkpoint_an_earlier_beginning_start_left_in_storage() {
        List<String> handledBySecondBoot = restartWithLeftOverCheckpoint("reactive-now-left-over-default", "default");

        assertReplayedFromTheCheckpoint(handledBySecondBoot);
    }

    // With SAME_AS_START_AT the second boot gets only the event written after it started, although the same catch-up
    // checkpoint is in storage.
    @Test
    void now_with_same_as_start_at_starts_at_the_present_on_a_restart_although_a_catch_up_checkpoint_is_in_storage() {
        List<String> handledBySecondBoot = restartWithLeftOverCheckpoint("reactive-now-left-over-same", "now-same-as-start-at");

        assertThat(handledBySecondBoot).containsExactly("live-2");
    }

    // Pausing and resuming is not a restart. The subscription is NOW with SAME_AS_START_AT and a catch-up checkpoint is
    // planted while it is paused. A resume does not start over from storage, so neither historic event is replayed from
    // the planted checkpoint. live-1 may reach the handler again, since delivery across a pause is at least once.
    @Test
    void now_with_same_as_start_at_does_not_replay_from_a_catch_up_checkpoint_planted_while_paused_when_it_is_resumed() {
        List<String> handled = pauseAndResumeWithCatchUpCheckpointPlanted("reactive-now-left-over-paused", false).handled();

        assertResumedWithoutReplayingFromTheCheckpoint(handled);
    }

    // The pause does not cancel the save of live-1's position, so the call of live-1 ends only once the save does. The
    // resume then hands live-1 to the handler again before live-2.
    @Test
    void now_with_same_as_start_at_does_not_replay_from_a_catch_up_checkpoint_planted_while_paused_when_the_save_of_live_1_ends_after_the_resume() {
        PausedRun run = pauseAndResumeWithCatchUpCheckpointPlanted("reactive-now-left-over-paused-save", true);

        assertThat(run.handled()).containsExactly("live-1", "live-1", "live-2");
        assertThat(run.heldSaveCancelled()).as("whether the pause cancelled the held save of live-1").isFalse();
        assertThat(run.heldSaveCompleted()).as("whether the held save of live-1 completed after the release").isTrue();
    }

    private record PausedRun(List<String> handled, boolean heldSaveCancelled, boolean heldSaveCompleted) {
    }

    private static void assertResumedWithoutReplayingFromTheCheckpoint(List<String> handled) {
        assertThat(handled).doesNotContain("historic-1", "historic-2");
        assertThat(handled.stream().distinct()).containsExactly("live-1", "live-2");
    }

    private static PausedRun pauseAndResumeWithCatchUpCheckpointPlanted(String databaseName, boolean holdTheSaveOfLive1) {
        String[] args = Stream.concat(Stream.of(bootArgs(databaseName, "now-same-as-start-at", "historic-1,historic-2", "live-1")),
                Stream.of("--test.hold-the-save-of-live-1=" + holdTheSaveOfLive1)).toArray(String[]::new);
        try (ConfigurableApplicationContext context = ApplicationRestart.bootWritingHistoryFirst(RestartApplication.class, args)) {
            LeftOverNowSameAsStartAt handler = context.getBean(LeftOverNowSameAsStartAt.class);
            awaitDelivered(handler, "live-1");
            Checkpoint live = new StringBasedCheckpoint(handler.checkpointOf("live-1"));
            CheckpointStorage storage = context.getBean(CheckpointStorage.class);
            SubscriptionModelLifeCycle subscriptionModel = context.getBean(SubscriptionModelLifeCycle.class);
            if (holdTheSaveOfLive1) {
                context.getBean(HoldTheSaveOfLive1.class).awaitHeld();
            }

            subscriptionModel.pauseSubscription(LEFT_OVER_ID);
            await().atMost(ofSeconds(10)).pollInterval(ofMillis(50)).until(() -> subscriptionModel.isPaused(LEFT_OVER_ID));
            storage.save(LEFT_OVER_ID, GlobalCheckpoint.of(1, live, 0, 2)).block();
            assertThat(GlobalCheckpoint.isGlobalCheckpoint(storage.read(LEFT_OVER_ID).block())).as("catch-up checkpoint").isTrue();
            var resumed = subscriptionModel.resumeSubscription(LEFT_OVER_ID);
            if (holdTheSaveOfLive1) {
                await().during(ofSeconds(1)).atMost(ofSeconds(5)).pollInterval(ofMillis(50))
                        .untilAsserted(() -> assertThat(handler.names()).as("deliveries of live-1 while the held save is not released").containsOnlyOnce("live-1"));
                context.getBean(HoldTheSaveOfLive1.class).release();
            }
            resumed.waitUntilStarted().block(ofSeconds(30));
            @SuppressWarnings("unchecked")
            ApplicationService<TestEvent> applicationService = context.getBean(ApplicationService.class);
            applicationService.execute("live-2", __ -> List.of(new TestEvent("live-2"))).block();
            awaitDelivered(handler, "live-2");
            HoldTheSaveOfLive1 held = holdTheSaveOfLive1 ? context.getBean(HoldTheSaveOfLive1.class) : null;
            return new PausedRun(handler.names(), held != null && held.cancelled(), held != null && held.completed());
        }
    }

    // The checkpoint says historic-1 was handled, so the replay starts at historic-2. The live start precedes the event
    // written while down, so the replay reaches it and the live feed can deliver it too, which is why no count is asserted.
    private static void assertReplayedFromTheCheckpoint(List<String> handledBySecondBoot) {
        assertThat(handledBySecondBoot).containsSubsequence("historic-2", "while-down-1", "live-2");
        assertThat(handledBySecondBoot).filteredOn(name -> name.startsWith("historic")).containsExactly("historic-2");
    }

    private static List<String> restartWithLeftOverCheckpoint(String databaseName, String secondBootStartsAt) {
        try (ConfigurableApplicationContext firstBoot = ApplicationRestart.bootWritingHistoryFirst(RestartApplication.class,
                bootArgs(databaseName, "beginning", "historic-1,historic-2", ""))) {
            awaitDelivered(firstBoot.getBean(LeftOverBeginning.class), "historic-2");
            CheckpointStorage storage = firstBoot.getBean(CheckpointStorage.class);
            // Every event the catch-up replays is stored with the live start it read before the replay, so the one after
            // historic-2 is the last of the replay and carries it.
            AtomicReference<Checkpoint> live = new AtomicReference<>();
            await().atMost(ofSeconds(30)).pollInterval(ofMillis(100)).untilAsserted(() -> {
                Checkpoint stored = storage.read(LEFT_OVER_ID).block();
                assertThat(stored).isNotNull();
                assertThat(stored.asString()).startsWith("position:2;");
                live.set(GlobalCheckpoint.parse(stored).liveFrom().orElseThrow());
            });
            storage.save(LEFT_OVER_ID, GlobalCheckpoint.of(1, live.get(), 0, 2)).block();
            Checkpoint planted = storage.read(LEFT_OVER_ID).block();
            assertThat(GlobalCheckpoint.isGlobalCheckpoint(planted) || CatchupTimeCheckpoint.isCatchupTimeCheckpoint(planted)).as("catch-up checkpoint").isTrue();
        }
        try (ConfigurableApplicationContext secondBoot = ApplicationRestart.bootWritingHistoryFirst(RestartApplication.class,
                bootArgs(databaseName, secondBootStartsAt, "while-down-1", "live-2"))) {
            Class<? extends RecordingSubscriber> handlerType = switch (secondBootStartsAt) {
                case "now" -> LeftOverNow.class;
                case "now-same-as-start-at" -> LeftOverNowSameAsStartAt.class;
                default -> LeftOverDefault.class;
            };
            RecordingSubscriber handler = secondBoot.getBean(handlerType);
            awaitDelivered(handler, "live-2");
            return handler.names();
        }
    }

    private static String[] bootArgs(String databaseName, String startsAt, String beforeSubscribe, String afterStart) {
        return Stream.concat(Stream.of(
                        "--spring.mongodb.uri=" + mongoDBContainer.getReplicaSetUrl(databaseName),
                        "--spring.main.web-application-type=none",
                        "--occurrent.event-store.capabilities=stream",
                        "--occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:" + databaseName,
                        "--test.before-subscribe=" + beforeSubscribe,
                        "--test.after-start=" + afterStart),
                Stream.of("--test.left-over=" + startsAt)).toArray(String[]::new);
    }

    @SpringBootApplication
    @EnableOccurrentReactive
    static class RestartApplication {

        @Bean
        CloudEventTypeMapper<TestEvent> testEventCloudEventTypeMapper() {
            return ReflectionCloudEventTypeMapper.qualified();
        }

        @Bean
        CloudEventConverter<TestEvent> testEventCloudEventConverter(CloudEventTypeMapper<TestEvent> typeMapper) {
            return ApplicationRestart.converter(typeMapper, "urn:occurrent:reactive-now-left-over");
        }

        @Bean
        EventWriter eventWriter(ApplicationService<TestEvent> applicationService,
                                @Value("${test.before-subscribe}") String beforeSubscribe,
                                @Value("${test.after-start}") String afterStart) {
            return new EventWriter(name -> applicationService.execute(UUID.randomUUID().toString(), __ -> List.of(new TestEvent(name))).block(), beforeSubscribe, afterStart);
        }

        @Bean
        @ConditionalOnProperty(name = "test.hold-the-save-of-live-1", havingValue = "true")
        static HoldTheSaveOfLive1 holdTheSaveOfLive1() {
            return new HoldTheSaveOfLive1();
        }

        @Bean
        @ConditionalOnProperty(name = "test.left-over", havingValue = "beginning")
        LeftOverBeginning leftOverBeginning() {
            return new LeftOverBeginning();
        }

        @Bean
        @ConditionalOnProperty(name = "test.left-over", havingValue = "now")
        LeftOverNow leftOverNow() {
            return new LeftOverNow();
        }

        @Bean
        @ConditionalOnProperty(name = "test.left-over", havingValue = "now-same-as-start-at")
        LeftOverNowSameAsStartAt leftOverNowSameAsStartAt() {
            return new LeftOverNowSameAsStartAt();
        }

        @Bean
        @ConditionalOnProperty(name = "test.left-over", havingValue = "default")
        LeftOverDefault leftOverDefault() {
            return new LeftOverDefault();
        }
    }

    // Wraps the checkpoint storage so that the first save of live-1's position stays in flight across a pause, since the
    // pause does not cancel it, and ends once the test releases it, by saving as usual. The save is recognised by the
    // checkpoint the handler was given for live-1.
    static class HoldTheSaveOfLive1 implements BeanPostProcessor, BeanFactoryAware {
        private final CountDownLatch held = new CountDownLatch(1);
        private final Sinks.Empty<Void> release = Sinks.empty();
        private final AtomicBoolean holding = new AtomicBoolean(true);
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final AtomicBoolean completed = new AtomicBoolean();
        private BeanFactory beanFactory;

        @Override
        public void setBeanFactory(BeanFactory beanFactory) {
            this.beanFactory = beanFactory;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String beanName) {
            return bean instanceof CheckpointStorage storage ? new HoldingCheckpointStorage(storage) : bean;
        }

        void awaitHeld() {
            await().atMost(ofSeconds(10)).pollInterval(ofMillis(10)).until(() -> held.getCount() == 0);
        }

        void release() {
            release.tryEmitEmpty();
        }

        boolean cancelled() {
            return cancelled.get();
        }

        boolean completed() {
            return completed.get();
        }

        private class HoldingCheckpointStorage implements CheckpointStorage {
            private final CheckpointStorage delegate;

            HoldingCheckpointStorage(CheckpointStorage delegate) {
                this.delegate = delegate;
            }

            @Override
            public Mono<Checkpoint> save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
                String live1 = beanFactory.getBean(LeftOverNowSameAsStartAt.class).checkpointOf("live-1");
                if (checkpoint.asString().equals(live1) && holding.compareAndSet(true, false)) {
                    return Mono.fromRunnable(held::countDown).then(release.asMono()).then(Mono.defer(() -> delegate.save(subscriptionId, checkpoint, condition)))
                            .doOnSuccess(__ -> completed.set(true))
                            .doOnCancel(() -> cancelled.set(true));
                }
                return delegate.save(subscriptionId, checkpoint, condition);
            }

            @Override
            public Mono<Checkpoint> read(String subscriptionId) {
                return delegate.read(subscriptionId);
            }

            @Override
            public boolean evaluatesWriteConditions() {
                return delegate.evaluatesWriteConditions();
            }

            @Override
            public boolean evaluatesWriteConditionsFor(String subscriptionId) {
                return delegate.evaluatesWriteConditionsFor(subscriptionId);
            }

            @Override
            public Mono<Long> writeVersion(String subscriptionId) {
                return delegate.writeVersion(subscriptionId);
            }

            @Override
            public Mono<Void> delete(String subscriptionId) {
                return delegate.delete(subscriptionId);
            }

            @Override
            public Mono<Void> delete(String subscriptionId, CheckpointWriteCondition condition) {
                return delegate.delete(subscriptionId, condition);
            }

            @Override
            public boolean evaluatesDeleteConditions() {
                return delegate.evaluatesDeleteConditions();
            }

            @Override
            public Mono<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate) {
                return delegate.resolveFirstCheckpointRace(subscriptionId, candidate);
            }
        }
    }

    static class LeftOverBeginning extends RecordingSubscriber {
        @Subscription(id = LEFT_OVER_ID, startAt = StartPosition.BEGINNING)
        Mono<Void> on(TestEvent event, EventMetadata metadata) {
            return record(event, metadata);
        }
    }

    static class LeftOverNow extends RecordingSubscriber {
        @Subscription(id = LEFT_OVER_ID, startAt = StartPosition.NOW, resumeBehavior = ResumeBehavior.DEFAULT)
        Mono<Void> on(TestEvent event, EventMetadata metadata) {
            return record(event, metadata);
        }
    }

    static class LeftOverNowSameAsStartAt extends RecordingSubscriber {
        @Subscription(id = LEFT_OVER_ID, startAt = StartPosition.NOW, resumeBehavior = ResumeBehavior.SAME_AS_START_AT)
        Mono<Void> on(TestEvent event, EventMetadata metadata) {
            return record(event, metadata);
        }
    }

    static class LeftOverDefault extends RecordingSubscriber {
        @Subscription(id = LEFT_OVER_ID)
        Mono<Void> on(TestEvent event, EventMetadata metadata) {
            return record(event, metadata);
        }
    }
}
