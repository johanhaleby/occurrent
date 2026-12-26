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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.cloudevents.CloudEvent;
import org.bson.Document;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.HistoryLossHandling;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.HistoryLossReportingSubscriptions.HistoryLossListener;
import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.subscription.mongodb.internal.MongoCommons.CHANGE_STREAM_HISTORY_LOST_ERROR_CODE;

@Testcontainers
@Timeout(90)
class NativeMongoSubscriptionModelResumeHistoryLostTest {
    private static final String ID = "reader";
    private static final Duration START_TIMEOUT = Duration.ofSeconds(15);

    @Container
    private static final MongoDBContainer mongo = FailPoint.container();

    @ParameterizedTest(name = "restart after history loss = {0}")
    @ValueSource(booleans = {true, false})
    void a_plain_resume_after_a_refused_rewind_uses_the_history_loss_setting_if_the_last_handled_checkpoint_is_also_lost(
            boolean restartAtPresent) throws InterruptedException {
        var connection = new ConnectionString(mongo.getReplicaSetUrl("resume-history-lost-" + restartAtPresent));
        var commands = new CommandLog();
        var config = NativeMongoSubscriptionModelConfig.withConfig()
                .restartSubscriptionsOnChangeStreamHistoryLost(restartAtPresent)
                .retryStrategy(RetryStrategy.retry().maxAttempts(2));
        var resolvingRewind = new CountDownLatch(1);
        var releaseRewind = new CountDownLatch(1);
        var retryingRewind = new AtomicBoolean();
        var delivered = new LinkedBlockingQueue<CloudEvent>();
        var missing = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        var modelLog = new ListAppender<ILoggingEvent>();
        modelLog.list = new CopyOnWriteArrayList<>();
        modelLog.start();
        var logger = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
        logger.addAppender(modelLog);

        try (var client = MongoClients.create(MongoClientSettings.builder().applyConnectionString(connection).addCommandListener(commands).build());
             var executor = Executors.newCachedThreadPool()) {
            var database = client.getDatabase(requireNonNull(connection.getDatabase()));
            database.createCollection("events");
            var events = database.getCollection("events");
            var model = new NativeMongoSubscriptionModel(database, events, TimeRepresentation.RFC_3339_STRING, executor, config);
            try {
                var rewindCheckpoint = (MongoOperationTimeCheckpoint) requireNonNull(model.globalCheckpoint());
                var original = model.subscribe(ID, StartAt.checkpoint(rewindCheckpoint), event -> {
                    if (event.getId().equals("handled")) {
                        model.pauseSubscription(ID);
                    }
                    delivered.add(event);
                });
                assertStarted(original);
                write(events, "handled");
                CloudEvent handled = delivered.poll(START_TIMEOUT.toSeconds(), SECONDS);
                assertThat(handled).isNotNull();
                var lastHandled = (MongoResumeTokenCheckpoint) CheckpointAwareCloudEvent.getCheckpointOrThrowIAE(handled);
                assertThat(model.isPaused(ID)).isTrue();
                write(events, "during-pause");

                StartAt rewind = StartAt.dynamic(() -> {
                    resolvingRewind.countDown();
                    try {
                        assertThat(releaseRewind.await(START_TIMEOUT.toSeconds(), SECONDS)).as("release of the rewind").isTrue();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(e);
                    }
                    return retryingRewind.get() ? missing : StartAt.checkpoint(rewindCheckpoint);
                });
                model.resumeSubscription(ID, rewind);
                assertThat(resolvingRewind.await(START_TIMEOUT.toSeconds(), SECONDS)).as("the rewind starts resolving").isTrue();
                model.pauseSubscription(ID);
                releaseRewind.countDown();

                // A failed listener lets the rewind retry under either setting. The retry supplies the invalid checkpoint.
                HistoryLossListener failRewindRecovery = new HistoryLossListener() {
                    @Override
                    public HistoryLossHandling handleHistoryLoss(String subscriptionId, Checkpoint lostFrom) {
                        retryingRewind.set(true);
                        throw new IllegalStateException("Cannot recover the rewind");
                    }

                    @Override
                    public void restartingAfterHistoryLoss(String subscriptionId, Checkpoint restartedFrom, BooleanSupplier stillCurrent) {
                    }
                };
                model.addHistoryLossListener(failRewindRecovery);
                int openedBefore = commands.changeStreamsOpened().size();
                FailPoint.failing(client, "aggregate", FailPoint.times(2), CHANGE_STREAM_HISTORY_LOST_ERROR_CODE);

                var refusedRewind = model.resumeSubscription(ID);
                assertThatThrownBy(() -> refusedRewind.waitUntilStarted(START_TIMEOUT))
                        .isInstanceOfSatisfying(UnsupportedStartAtException.class,
                                refusal -> assertThat(refusal.startAt()).isSameAs(missing));
                assertThat(model.isPaused(ID)).as("the subscription after the rewind is refused").isTrue();
                model.removeHistoryLossListener(failRewindRecovery);

                var recovered = model.resumeSubscription(ID);
                if (restartAtPresent) {
                    assertStarted(recovered);
                    // Restarting at the present opts out of delivery of events written before that restart.
                    write(events, "after-restart");
                    assertThat(delivered.poll(START_TIMEOUT.toSeconds(), SECONDS))
                            .extracting(CloudEvent::getId).isEqualTo("after-restart");
                    assertThat(modelLog.list).as("what the model logged about the restart")
                            .filteredOn(logged -> logged.getFormattedMessage().contains("will restart subscription from current time"))
                            .singleElement().satisfies(logged -> assertThat(logged.getFormattedMessage())
                                    .contains("The events from the lost position up to the restart are skipped."));
                } else {
                    assertHistoryLost(recovered, lastHandled);
                    assertHistoryLost(original, lastHandled);
                    assertThat(model.subscriptionIds()).doesNotContain(ID);
                    assertThat(delivered).isEmpty();
                }

                var opened = commands.changeStreamsOpened();
                var recoveryOpens = opened.subList(openedBefore, opened.size());
                assertThat(commands.refusals()).containsExactly("aggregate error 286", "aggregate error 286");
                assertThat(recoveryOpens).hasSize(restartAtPresent ? 3 : 2);
                assertThat(recoveryOpens.get(0)).containsEntry("startAtOperationTime", rewindCheckpoint.operationTime);
                assertThat(recoveryOpens.get(1)).containsEntry("startAfter", lastHandled.resumeToken);
                if (restartAtPresent) {
                    assertThat(recoveryOpens.get(2).getTimestamp("startAtOperationTime")).isGreaterThan(rewindCheckpoint.operationTime);
                }
            } finally {
                releaseRewind.countDown();
                model.shutdown();
                FailPoint.off(client);
                logger.detachAppender(modelLog);
                modelLog.stop();
            }
        }
    }

    private static void assertStarted(Subscription handle) {
        assertThat(handle.waitUntilStarted(START_TIMEOUT)).isTrue();
    }

    private static void assertHistoryLost(Subscription handle, MongoResumeTokenCheckpoint lastHandled) {
        assertThatThrownBy(() -> handle.waitUntilStarted(START_TIMEOUT))
                .isInstanceOfSatisfying(UnsupportedStartAtException.class, refusal -> {
                    assertThat(refusal.startAt()).isInstanceOfSatisfying(StartAt.StartAtCheckpoint.class,
                            at -> assertThat(at.checkpoint).isEqualTo(lastHandled));
                    assertThat(refusal).rootCause().isInstanceOfSatisfying(MongoCommandException.class,
                            cause -> assertThat(cause.getErrorCode()).isEqualTo(CHANGE_STREAM_HISTORY_LOST_ERROR_CODE));
                });
    }

    private static void write(MongoCollection<Document> events, String id) {
        events.insertOne(new Document("id", id).append("source", "urn:test").append("specversion", "1.0").append("type", "event"));
    }
}
