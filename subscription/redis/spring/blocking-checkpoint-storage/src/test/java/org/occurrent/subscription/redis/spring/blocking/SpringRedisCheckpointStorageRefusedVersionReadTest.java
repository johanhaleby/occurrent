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

package org.occurrent.subscription.redis.spring.blocking;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A version read that Redis refuses says nothing about what the version key holds, so the call is retried. The refusal
 * is an ACL rule that denies GET, lifted before the first retry.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringRedisCheckpointStorageRefusedVersionReadTest {

    // Redis has ACL from 6.0
    @Container
    private static final GenericContainer<?> redisContainer = new GenericContainer<>("redis:7.2.3-alpine").withExposedPorts(6379);

    @RegisterExtension
    FlushRedisExtension flushRedisExtension = new FlushRedisExtension(redisContainer.getHost(), redisContainer.getFirstMappedPort());

    private final List<Throwable> retriedFailures = new CopyOnWriteArrayList<>();

    private LettuceConnectionFactory lettuceConnectionFactory;
    private StringRedisTemplate redis;
    private SpringRedisCheckpointStorage storage;
    private ExecutorService executor;
    private String subscriptionId;
    private String versionKey;

    @BeforeEach
    void connect() {
        lettuceConnectionFactory = new LettuceConnectionFactory(redisContainer.getHost(), redisContainer.getFirstMappedPort());
        lettuceConnectionFactory.afterPropertiesSet();
        redis = new StringRedisTemplate(lettuceConnectionFactory);
        // The attempt limit ends a call that stays refused
        storage = new SpringRedisCheckpointStorage(redis, RetryStrategy.fixed(10).maxAttempts(3).onBeforeRetry((Throwable failure) -> {
            retriedFailures.add(failure);
            acl("+get");
        }));
        executor = Executors.newSingleThreadExecutor();
        subscriptionId = UUID.randomUUID().toString();
        versionKey = SpringRedisCheckpointStorage.versionKey(subscriptionId);
    }

    @AfterEach
    void disconnect() throws InterruptedException {
        acl("+get");
        storage.shutdown();
        executor.shutdownNow();
        boolean terminated = executor.awaitTermination(10, TimeUnit.SECONDS);
        lettuceConnectionFactory.destroy();
        assertThat(terminated).as("call thread ended").isTrue();
    }

    // An ifAbsent save is left out, since its script reads the checkpoint key with GET before the version
    enum VersionReadingCall {
        SAVE_NOT_OLDER_THAN("old", (storage, id) -> storage.save(id, checkpoint("new"), CheckpointWriteCondition.notOlderThan(100)),
                checkpoint("new"), "new", "100"),
        WRITE_VERSION("old", (storage, id) -> storage.writeVersion(id),
                OptionalLong.of(50), "old", "50"),
        STORE_WRITE_VERSION("old", (storage, id) -> storage.storeWriteVersion(id, 100),
                Optional.of(checkpoint("old")), "old", "100"),
        RESOLVE_FIRST_CHECKPOINT_RACE(null, (storage, id) -> storage.resolveFirstCheckpointRace(id, checkpoint("new"), 100),
                Optional.of(checkpoint("new")), "new", "100"),
        RESOLVE_FIRST_CHECKPOINT_RACE_WITHOUT_CREATING_A_CHECKPOINT("new", (storage, id) -> storage.resolveFirstCheckpointRaceWithoutCreatingACheckpoint(id, checkpoint("new"), 100),
                Optional.of(checkpoint("new")), "new", "100");

        private final String storedCheckpoint;
        private final BiFunction<SpringRedisCheckpointStorage, String, Object> call;
        private final Object expectedAnswer;
        private final String expectedCheckpoint;
        private final String expectedVersion;

        VersionReadingCall(String storedCheckpoint, BiFunction<SpringRedisCheckpointStorage, String, Object> call,
                           Object expectedAnswer, String expectedCheckpoint, String expectedVersion) {
            this.storedCheckpoint = storedCheckpoint;
            this.call = call;
            this.expectedAnswer = expectedAnswer;
            this.expectedCheckpoint = expectedCheckpoint;
            this.expectedVersion = expectedVersion;
        }
    }

    @ParameterizedTest
    @EnumSource(VersionReadingCall.class)
    void a_call_whose_version_read_is_refused_is_retried_and_succeeds_once_the_read_is_allowed(VersionReadingCall versionReadingCall) {
        redis.opsForValue().set(versionKey, "50");
        if (versionReadingCall.storedCheckpoint != null) {
            redis.opsForValue().set(subscriptionId, versionReadingCall.storedCheckpoint);
        }
        acl("-get");

        AtomicReference<Object> answer = new AtomicReference<>();
        Future<?> result = executor.submit(() -> answer.set(versionReadingCall.call.apply(storage, subscriptionId)));
        Throwable failure = catchThrowable(() -> result.get(10, TimeUnit.SECONDS));

        assertThat(failure).as("failure of the call").isNull();
        assertAll(
                () -> assertThat(retriedFailures).as("retried failures").singleElement()
                        .satisfies(retried -> assertThat(retried).hasStackTraceContaining("permission")),
                () -> assertThat(answer.get()).as("answer").isEqualTo(versionReadingCall.expectedAnswer),
                () -> assertThat(redis.opsForValue().get(subscriptionId)).as("checkpoint key").isEqualTo(versionReadingCall.expectedCheckpoint),
                () -> assertThat(redis.opsForValue().get(versionKey)).as("version key").isEqualTo(versionReadingCall.expectedVersion)
        );
    }

    private static void acl(String rule) {
        try {
            ExecResult result = redisContainer.execInContainer("redis-cli", "ACL", "SETUSER", "default", rule);
            assertThat(result.getStdout().trim()).as("ACL SETUSER default %s", rule).isEqualTo("OK");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Checkpoint checkpoint(String value) {
        return new StringBasedCheckpoint(value);
    }
}
