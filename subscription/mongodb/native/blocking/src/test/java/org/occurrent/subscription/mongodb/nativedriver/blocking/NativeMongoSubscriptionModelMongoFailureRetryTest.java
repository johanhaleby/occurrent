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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoDatabase;
import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.mongodb.timerepresentation.TimeRepresentation;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.retry.internal.RetryExecution;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * A real server that fails {@code hostInfo} and the change stream probe on purpose, to prove what the model retries,
 * and what ends a retry.
 */
@Testcontainers
@Timeout(240)
@DisplayNameGeneration(ReplaceUnderscores.class)
class NativeMongoSubscriptionModelMongoFailureRetryTest {

    private static final String DATABASE = "mongofailureretry";
    private static final int UNAUTHORIZED = 13;
    private static final int FAILED_TO_SATISFY_READ_PREFERENCE = 133;
    private static final int INTERRUPTED_AT_SHUTDOWN = 11600;

    @Container
    private static final MongoDBContainer mongoDBContainer = FailPoint.container();

    private final ConcurrentHashMap<String, AtomicInteger> commandsStarted = new ConcurrentHashMap<>();
    // Run on the thread that sends the command, before it is sent
    private final ConcurrentHashMap<String, Runnable> whenStarted = new ConcurrentHashMap<>();
    private MongoClient mongoClient;
    private ExecutorService executor;
    private NativeMongoSubscriptionModel subscriptionModel;

    @BeforeEach
    void create_instances() {
        CommandListener counting = new CommandListener() {
            @Override
            public void commandStarted(CommandStartedEvent event) {
                commandsStarted.computeIfAbsent(event.getCommandName(), name -> new AtomicInteger()).incrementAndGet();
                whenStarted.getOrDefault(event.getCommandName(), () -> {
                }).run();
            }
        };
        mongoClient = MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(mongoDBContainer.getReplicaSetUrl(DATABASE)))
                .addCommandListener(counting)
                .build());
        executor = Executors.newCachedThreadPool();
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)));
    }

    @AfterEach
    void shutdown() {
        FailPoint.off(mongoClient);
        subscriptionModel.shutdown();
        executor.shutdownNow();
        mongoClient.close();
    }

    @Test
    void globalCheckpoint_retries_a_lost_connection_and_answers_an_operation_time_checkpoint() {
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.times(1));

        Checkpoint checkpoint = subscriptionModel.globalCheckpoint();

        assertThat(checkpoint).isInstanceOf(MongoOperationTimeCheckpoint.class);
        assertThat(started("hostInfo")).isEqualTo(2);
    }

    @Test
    void globalCheckpoint_throws_a_lost_connection_at_once_when_the_retry_strategy_does_not_retry() {
        subscriptionModel = modelWith(RetryStrategy.none());
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.times(1));

        assertThatThrownBy(() -> subscriptionModel.globalCheckpoint()).satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue());
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void globalCheckpoint_answers_null_without_a_retry_when_the_server_refuses_hostInfo() {
        // A refused hostInfo is what a shared Atlas cluster answers, and it stays refused, so null is the contract's answer and not a failure
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)));
        FailPoint.failing(mongoClient, "hostInfo", FailPoint.times(1), UNAUTHORIZED);

        Checkpoint checkpoint = assertTimeoutPreemptively(Duration.ofSeconds(10), () -> subscriptionModel.globalCheckpoint());

        assertThat(checkpoint).isNull();
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void globalCheckpoint_retries_a_refusal_with_a_transient_code_and_then_throws_it_instead_of_answering_null() {
        // Error 11600 passes on its own, so it is asked again, and when the strategy gives up the failure is thrown. Null would tell a catch-up that the server cannot say
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(3));
        FailPoint.failing(mongoClient, "hostInfo", FailPoint.ALWAYS_ON, INTERRUPTED_AT_SHUTDOWN);

        assertThatThrownBy(() -> subscriptionModel.globalCheckpoint())
                .isInstanceOfSatisfying(MongoCommandException.class, e -> assertThat(e.getErrorCode()).isEqualTo(INTERRUPTED_AT_SHUTDOWN));
        assertThat(started("hostInfo")).isEqualTo(3);
    }

    @Test
    void globalCheckpoint_with_stillWanted_throws_the_failure_without_asking_again_once_stillWanted_is_false() {
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMillis(10)).maxAttempts(5));
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.ALWAYS_ON);

        assertTimeoutPreemptively(Duration.ofSeconds(10), () ->
                assertThatThrownBy(() -> subscriptionModel.globalCheckpoint(() -> started("hostInfo") < 1))
                        .satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue()));
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void globalCheckpoint_with_stillWanted_ends_the_retry_partway_through_a_backoff_once_stillWanted_is_false() {
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)));
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.ALWAYS_ON);
        AtomicBoolean wanted = new AtomicBoolean(true);

        AsyncCall<Checkpoint> call = AsyncCall.start(() -> subscriptionModel.globalCheckpoint(wanted::get));
        call.awaitBackoff();
        wanted.set(false);

        assertThat(call.failure()).satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue());
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void globalCheckpoint_ends_the_retry_partway_through_a_backoff_when_the_model_shuts_down() {
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)));
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.ALWAYS_ON);

        AsyncCall<Checkpoint> call = AsyncCall.start(() -> subscriptionModel.globalCheckpoint());
        call.awaitBackoff();
        subscriptionModel.shutdown();

        assertThat(call.failure()).satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue());
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void globalCheckpoint_ends_the_retry_with_a_runtime_exception_that_wraps_the_failure_when_the_thread_is_interrupted_during_a_backoff() {
        BackoffGate backoff = new BackoffGate();
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)).onRetryableError(backoff::hold));
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.ALWAYS_ON);

        AsyncCall<Checkpoint> call = AsyncCall.start(() -> subscriptionModel.globalCheckpoint());
        backoff.awaitHeld();
        call.interrupt();

        Throwable failure = call.failure();
        assertThat(failure.getClass()).isEqualTo(RuntimeException.class);
        assertThat(failure.getCause()).satisfies(cause -> assertThat(MongoCommons.isTransientFailure(cause)).isTrue());
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void canResumeFrom_retries_a_command_failure_with_error_code_133_and_answers_true() {
        // 133 is FailedToSatisfyReadPreference, which MongoDB's own change streams resume on
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint());
        FailPoint.failing(mongoClient, "aggregate", FailPoint.times(1), FAILED_TO_SATISFY_READ_PREFERENCE);

        boolean canResume = subscriptionModel.canResumeFrom(checkpoint);

        assertThat(canResume).isTrue();
        assertThat(started("aggregate")).isEqualTo(2);
    }

    @Test
    void canResumeFrom_ends_the_retry_partway_through_a_backoff_when_the_model_shuts_down() {
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint());
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)));
        FailPoint.closingTheConnectionOf(mongoClient, "aggregate", FailPoint.ALWAYS_ON);

        AsyncCall<Boolean> call = AsyncCall.start(() -> subscriptionModel.canResumeFrom(checkpoint));
        call.awaitBackoff();
        subscriptionModel.shutdown();

        assertThat(call.failure()).satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue());
        assertThat(started("aggregate")).isEqualTo(1);
    }

    @Test
    void canResumeFrom_ends_the_retry_with_a_runtime_exception_that_wraps_the_failure_when_the_thread_is_interrupted_during_a_backoff() {
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint());
        BackoffGate backoff = new BackoffGate();
        subscriptionModel = modelWith(RetryStrategy.fixed(Duration.ofMinutes(5)).onRetryableError(backoff::hold));
        FailPoint.closingTheConnectionOf(mongoClient, "aggregate", FailPoint.ALWAYS_ON);

        AsyncCall<Boolean> call = AsyncCall.start(() -> subscriptionModel.canResumeFrom(checkpoint));
        backoff.awaitHeld();
        call.interrupt();

        Throwable failure = call.failure();
        assertThat(failure.getClass()).isEqualTo(RuntimeException.class);
        assertThat(failure.getCause()).satisfies(cause -> assertThat(MongoCommons.isTransientFailure(cause)).isTrue());
        assertThat(started("aggregate")).isEqualTo(1);
    }

    @Test
    void a_failure_that_is_thrown_at_once_is_logged_once_at_warn_without_a_stack_trace() {
        // The caller gets the exception and its stack trace, so logging it as well only repeats it
        Checkpoint checkpoint = requireNonNull(subscriptionModel.globalCheckpoint());
        FailPoint.failing(mongoClient, "aggregate", FailPoint.times(1), UNAUTHORIZED);
        Logger modelLog = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level originalLevel = modelLog.getLevel();
        modelLog.addAppender(appender);
        modelLog.setLevel(Level.WARN);
        try {
            assertThatThrownBy(() -> subscriptionModel.canResumeFrom(checkpoint)).isInstanceOf(MongoCommandException.class);
        } finally {
            modelLog.setLevel(originalLevel);
            modelLog.detachAppender(appender);
            appender.stop();
        }

        List<ILoggingEvent> failures = appender.list.stream()
                .filter(event -> event.getFormattedMessage().contains("can resume from checkpoint"))
                .collect(Collectors.toList());
        assertThat(failures).hasSize(1).allSatisfy(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains("MongoCommandException", "not retried");
            assertThat(event.getThrowableProxy()).isNull();
        });
        assertThat(started("aggregate")).isEqualTo(1);
    }

    @Test
    void an_attempt_that_fails_after_shutdown_is_logged_once_at_debug_and_never_at_warn() {
        // Shutting down while the command is in flight, since a shutdown during a backoff ends the retry without a new attempt
        FailPoint.closingTheConnectionOf(mongoClient, "hostInfo", FailPoint.times(1));
        whenStarted.put("hostInfo", subscriptionModel::shutdown);
        Logger modelLog = (Logger) LoggerFactory.getLogger(NativeMongoSubscriptionModel.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        Level originalLevel = modelLog.getLevel();
        modelLog.addAppender(appender);
        modelLog.setLevel(Level.DEBUG);
        try {
            assertTimeoutPreemptively(Duration.ofSeconds(30), () ->
                    assertThatThrownBy(() -> subscriptionModel.globalCheckpoint())
                            .satisfies(e -> assertThat(MongoCommons.isTransientFailure(e)).isTrue()));
        } finally {
            modelLog.setLevel(originalLevel);
            modelLog.detachAppender(appender);
            appender.stop();
        }

        List<ILoggingEvent> failures = appender.list.stream()
                .filter(event -> event.getFormattedMessage().contains("for the global checkpoint"))
                .collect(Collectors.toList());
        assertThat(failures).hasSize(1).allSatisfy(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.DEBUG);
            assertThat(event.getFormattedMessage()).contains("shutting down");
        });
        assertThat(appender.list).noneMatch(event -> event.getLevel().isGreaterOrEqual(Level.WARN));
        assertThat(started("hostInfo")).isEqualTo(1);
    }

    @Test
    void a_timed_wait_inside_the_first_attempt_is_not_a_backoff() throws InterruptedException {
        CountDownLatch releaseAttempt = new CountDownLatch(1);
        AtomicInteger attempts = new AtomicInteger();
        AsyncCall<String> call = AsyncCall.start(RetryExecution.executeWithRetry(() -> {
            if (attempts.incrementAndGet() == 1) {
                try {
                    releaseAttempt.await(5, TimeUnit.MINUTES);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            throw new IllegalStateException("attempt " + attempts.get() + " failed");
        }, throwable -> true, RetryStrategy.fixed(Duration.ofMinutes(5))));
        try {
            await().atMost(Duration.ofSeconds(30)).until(call::isTimedWaiting);

            assertThat(call.inBackoff()).as("a timed wait inside the first attempt").isFalse();

            releaseAttempt.countDown();
            call.awaitBackoff();
        } finally {
            releaseAttempt.countDown();
            call.interrupt();
        }
    }

    private NativeMongoSubscriptionModel modelWith(RetryStrategy retryStrategy) {
        if (subscriptionModel != null) {
            subscriptionModel.shutdown();
        }
        MongoDatabase database = mongoClient.getDatabase(DATABASE);
        return new NativeMongoSubscriptionModel(database, "events", TimeRepresentation.RFC_3339_STRING, executor, retryStrategy);
    }

    private int started(String command) {
        AtomicInteger started = commandsStarted.get(command);
        return started == null ? 0 : started.get();
    }

    // Holds the retry after it has decided to retry and before its backoff sleep, until an interrupt arrives.
    // The interrupt then lands in the sleep, never between the retry's interrupt check and its shutdown check
    private static final class BackoffGate {
        private final CountDownLatch held = new CountDownLatch(1);
        private final CountDownLatch neverOpened = new CountDownLatch(1);

        void hold(Throwable failure) {
            held.countDown();
            try {
                neverOpened.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        void awaitHeld() {
            try {
                assertThat(held.await(30, TimeUnit.SECONDS)).as("the retry was about to back off").isTrue();
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    // A call on a thread of its own, so a test can act while the call waits out a backoff
    private static final class AsyncCall<T> {
        private final Thread thread;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final AtomicBoolean finished = new AtomicBoolean();

        private AsyncCall(Supplier<T> call) {
            thread = new Thread(() -> {
                try {
                    call.get();
                } catch (Throwable e) {
                    failure.set(e);
                } finally {
                    finished.set(true);
                }
            }, "async-call");
            thread.setDaemon(true);
        }

        static <T> AsyncCall<T> start(Supplier<T> call) {
            AsyncCall<T> async = new AsyncCall<>(call);
            async.thread.start();
            return async;
        }

        // RetryExecution is on the stack for a whole attempt too, so only its backoff sleep shows the first attempt has failed
        boolean inBackoff() {
            return thread.getState() == Thread.State.TIMED_WAITING
                    && Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getClassName().endsWith("RetryExecution")
                    && frame.getMethodName().equals("sleepObservingShutdown"));
        }

        boolean isTimedWaiting() {
            return thread.getState() == Thread.State.TIMED_WAITING;
        }

        void awaitBackoff() {
            await().atMost(Duration.ofSeconds(30)).until(this::inBackoff);
        }

        void interrupt() {
            thread.interrupt();
        }

        // What the call threw, once it has ended
        Throwable failure() {
            try {
                thread.join(Duration.ofSeconds(10).toMillis());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            assertThat(finished).as("the call ended").isTrue();
            return requireNonNull(failure.get(), "the call did not throw");
        }
    }
}
