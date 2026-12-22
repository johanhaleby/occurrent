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

import io.lettuce.core.RedisCommandExecutionException;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.springframework.data.redis.RedisSystemException;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Arrays;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.BDDMockito.then;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.spy;

/**
 * A version key that holds something other than a version, for example a checkpoint that Occurrent 0.32.0 stored for a
 * subscription with that key as its id. The storage retries by default, so failing calls are awaited with a bound.
 */
@Timeout(60)
@DisplayNameGeneration(ReplaceUnderscores.class)
@Testcontainers
class SpringRedisCheckpointStorageLeftoverVersionKeyTest {

    private static final String LEFTOVER_CHECKPOINT = "{\"_data\": {\"$binary\": \"glBiNHkAAAAD\", \"$type\": \"00\"}}";

    @Container
    private static final GenericContainer<?> redisContainer = new GenericContainer<>("redis:5.0.3-alpine").withExposedPorts(6379);

    @RegisterExtension
    FlushRedisExtension flushRedisExtension = new FlushRedisExtension(redisContainer.getHost(), redisContainer.getFirstMappedPort());

    private LettuceConnectionFactory lettuceConnectionFactory;
    private RedisOperations<String, String> redis;
    private SpringRedisCheckpointStorage storage;
    private ExecutorService executor;
    private String subscriptionId;
    private String versionKey;

    @BeforeEach
    void connect() {
        lettuceConnectionFactory = new LettuceConnectionFactory(redisContainer.getHost(), redisContainer.getFirstMappedPort());
        lettuceConnectionFactory.afterPropertiesSet();
        redis = initialized(new StringRedisTemplate());
        storage = new SpringRedisCheckpointStorage(redis);
        executor = Executors.newSingleThreadExecutor();
        subscriptionId = UUID.randomUUID().toString();
        versionKey = SpringRedisCheckpointStorage.versionKey(subscriptionId);
    }

    @AfterEach
    void disconnect() throws InterruptedException {
        storage.shutdown();
        executor.shutdownNow();
        boolean terminated = executor.awaitTermination(10, TimeUnit.SECONDS);
        lettuceConnectionFactory.destroy();
        assertThat(terminated).as("call thread ended").isTrue();
    }

    enum VersionReadingCall {
        SAVE_NOT_OLDER_THAN("old", (storage, id) -> storage.save(id, checkpoint("new"), CheckpointWriteCondition.notOlderThan(100))),
        SAVE_IF_ABSENT_OVER_ANOTHER_CHECKPOINT("old", (storage, id) -> storage.save(id, checkpoint("new"), CheckpointWriteCondition.ifAbsent())),
        WRITE_VERSION("old", (storage, id) -> storage.writeVersion(id)),
        STORE_WRITE_VERSION("old", (storage, id) -> storage.storeWriteVersion(id, 100)),
        RESOLVE_FIRST_CHECKPOINT_RACE(null, (storage, id) -> storage.resolveFirstCheckpointRace(id, checkpoint("new"), 100)),
        RESOLVE_FIRST_CHECKPOINT_RACE_WITHOUT_CREATING_A_CHECKPOINT("new", (storage, id) -> storage.resolveFirstCheckpointRaceWithoutCreatingACheckpoint(id, checkpoint("new"), 100));

        private final String storedCheckpoint;
        private final BiFunction<SpringRedisCheckpointStorage, String, Object> call;

        VersionReadingCall(String storedCheckpoint, BiFunction<SpringRedisCheckpointStorage, String, Object> call) {
            this.storedCheckpoint = storedCheckpoint;
            this.call = call;
        }
    }

    // "ab" is shorter than the offered version, so a comparison of length and digits alone would overwrite it
    @ParameterizedTest
    @EnumSource(VersionReadingCall.class)
    void a_call_that_reads_an_unreadable_version_fails_without_retrying_and_writes_nothing(VersionReadingCall versionReadingCall) {
        redis.opsForValue().set(versionKey, "ab");
        if (versionReadingCall.storedCheckpoint != null) {
            redis.opsForValue().set(subscriptionId, versionReadingCall.storedCheckpoint);
        }

        Throwable failure = failureOf(() -> versionReadingCall.call.apply(storage, subscriptionId));

        assertUnreadableVersion(failure);
        assertStored(versionReadingCall.storedCheckpoint, "ab");
    }

    // GET answers a key of another type with an error rather than a value, and a retried error never returns
    @ParameterizedTest
    @EnumSource(VersionReadingCall.class)
    void a_call_that_reads_a_version_key_of_another_redis_type_fails_without_retrying_and_writes_nothing(VersionReadingCall versionReadingCall) {
        redis.opsForHash().put(versionKey, "field", "value");
        if (versionReadingCall.storedCheckpoint != null) {
            redis.opsForValue().set(subscriptionId, versionReadingCall.storedCheckpoint);
        }

        Throwable failure = failureOf(() -> versionReadingCall.call.apply(storage, subscriptionId));

        assertAll(
                () -> assertUnreadableVersion(failure),
                () -> assertThat(redis.opsForValue().get(subscriptionId)).as("checkpoint key").isEqualTo(versionReadingCall.storedCheckpoint),
                () -> assertThat(redis.opsForHash().entries(versionKey)).as("version key").isEqualTo(Map.of("field", "value"))
        );
    }

    // "-1" and "-2" are also how a script could spell an answer of its own
    @ParameterizedTest
    @ValueSource(strings = {LEFTOVER_CHECKPOINT, "-1", "-2", "007", "9223372036854775808"})
    void a_value_that_is_not_a_version_is_neither_compared_nor_overwritten(String leftover) {
        redis.opsForValue().set(versionKey, leftover);
        redis.opsForValue().set(subscriptionId, "old");

        Throwable failure = failureOf(() -> storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.notOlderThan(100)));

        assertUnreadableVersion(failure);
        assertStored("old", leftover);
    }

    @Test
    void an_if_absent_save_over_another_checkpoint_is_not_answered_with_success_by_a_version_key_holding_minus_one() {
        redis.opsForValue().set(versionKey, "-1");
        redis.opsForValue().set(subscriptionId, "old");

        Throwable failure = failureOf(() -> storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.ifAbsent()));

        assertUnreadableVersion(failure);
        assertStored("old", "-1");
    }

    @Test
    void write_version_does_not_answer_that_no_version_is_stored_for_a_version_key_holding_minus_two() {
        redis.opsForValue().set(versionKey, "-2");

        Throwable failure = failureOf(() -> storage.writeVersion(subscriptionId));

        assertUnreadableVersion(failure);
    }

    // The JDK serialization of "7" is 8 bytes, fewer than the digits of the offered version
    @Test
    void a_leftover_written_by_a_jdk_value_serializer_is_not_overwritten_by_a_version_with_more_digits() {
        RedisOperations<String, String> jdkRedis = initialized(new RedisTemplate<>());
        SpringRedisCheckpointStorage jdkStorage = new SpringRedisCheckpointStorage(jdkRedis);
        jdkRedis.opsForValue().set(versionKey, "7");

        try {
            Throwable failure = failureOf(() -> jdkStorage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.notOlderThan(100_000_000)));

            assertAll(
                    () -> assertUnreadableVersion(failure),
                    () -> assertThat(jdkRedis.hasKey(subscriptionId)).as("checkpoint key").isFalse(),
                    () -> assertThat(jdkRedis.opsForValue().get(versionKey)).as("version key").isEqualTo("7")
            );
        } finally {
            jdkStorage.shutdown();
        }
    }

    @Test
    void an_unconditional_save_writes_and_leaves_an_unreadable_version_as_it_is() {
        redis.opsForValue().set(versionKey, "ab");

        storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.any());

        assertStored("new", "ab");
    }

    @Test
    void an_if_absent_save_with_no_checkpoint_stored_writes_and_leaves_an_unreadable_version_as_it_is() {
        redis.opsForValue().set(versionKey, "ab");

        storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.ifAbsent());

        assertStored("new", "ab");
    }

    @Test
    void an_if_absent_save_of_the_checkpoint_already_stored_succeeds_despite_an_unreadable_version() {
        redis.opsForValue().set(versionKey, "ab");
        redis.opsForValue().set(subscriptionId, "new");

        Checkpoint answer = storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.ifAbsent());

        assertThat(answer.asString()).isEqualTo("new");
        assertStored("new", "ab");
    }

    enum DeletePath {
        ONE_SERVER,
        // Redis Cluster answers CROSSSLOT, so delete removes one key at a time
        SEPARATE_DELETES
    }

    @ParameterizedTest
    @MethodSource("deletePathsAndTextThatIsNotAVersion")
    void a_delete_over_text_that_is_not_a_version_fails_without_retrying_and_removes_nothing(DeletePath deletePath, String leftover) {
        use(deletePath);
        redis.opsForValue().set(versionKey, leftover);
        redis.opsForValue().set(subscriptionId, "old");

        Throwable failure = failureOf(this::delete);

        assertAll(
                () -> assertUnreadableVersion(failure),
                () -> assertStored("old", leftover)
        );
    }

    @ParameterizedTest
    @EnumSource(DeletePath.class)
    void a_delete_over_a_version_key_of_another_redis_type_fails_without_retrying_and_removes_nothing(DeletePath deletePath) {
        use(deletePath);
        redis.opsForList().rightPush(versionKey, "5");
        redis.opsForValue().set(subscriptionId, "old");

        Throwable failure = failureOf(this::delete);

        assertAll(
                () -> assertUnreadableVersion(failure),
                () -> assertThat(redis.opsForValue().get(subscriptionId)).as("checkpoint key").isEqualTo("old"),
                () -> assertThat(redis.opsForList().range(versionKey, 0, -1)).as("version key").containsExactly("5")
        );
    }

    @ParameterizedTest
    @MethodSource("deletePathsAndVersions")
    void a_delete_removes_the_checkpoint_and_the_version_if_one_is_stored(DeletePath deletePath, @Nullable String version) {
        RedisOperations<String, String> operations = use(deletePath);
        if (version != null) {
            redis.opsForValue().set(versionKey, version);
        }
        redis.opsForValue().set(subscriptionId, "old");

        Throwable failure = failureOf(this::delete);

        assertThat(failure).as("failure of delete").isNull();
        assertStored(null, null);
        if (deletePath == DeletePath.SEPARATE_DELETES) {
            // Shows that the fallback was reached
            then(operations).should().delete(subscriptionId);
        }
    }

    // The default RedisTemplate serializes with the JDK, while the version stays plain digits
    @Test
    void a_delete_through_a_jdk_value_serializer_removes_the_checkpoint_and_the_version() {
        RedisOperations<String, String> jdkRedis = initialized(new RedisTemplate<>());
        storage = new SpringRedisCheckpointStorage(jdkRedis);
        storage.save(subscriptionId, checkpoint("old"), CheckpointWriteCondition.notOlderThan(7));
        assertThat(jdkRedis.hasKey(versionKey)).as("version key before delete").isTrue();

        Throwable failure = failureOf(this::delete);

        assertThat(failure).as("failure of delete").isNull();
        assertAll(
                () -> assertThat(jdkRedis.hasKey(subscriptionId)).as("checkpoint key").isFalse(),
                () -> assertThat(jdkRedis.hasKey(versionKey)).as("version key").isFalse()
        );
    }

    private static Stream<Arguments> deletePathsAndTextThatIsNotAVersion() {
        return Arrays.stream(DeletePath.values()).flatMap(path ->
                Stream.of("ab", "", "-1", "007", "9223372036854775808").map(text -> arguments(path, text)));
    }

    private static Stream<Arguments> deletePathsAndVersions() {
        return Arrays.stream(DeletePath.values()).flatMap(path ->
                Stream.of(null, "0", Long.toString(Long.MAX_VALUE)).map(version -> arguments(path, version)));
    }

    // Replaces the storage under test, so that the cleanup shuts it down
    private RedisOperations<String, String> use(DeletePath deletePath) {
        RedisTemplate<String, String> template = spy(new StringRedisTemplate(lettuceConnectionFactory));
        if (deletePath == DeletePath.SEPARATE_DELETES) {
            willThrow(new RedisSystemException("Redis exception", new RedisCommandExecutionException("CROSSSLOT Keys in request don't hash to the same slot")))
                    .given(template).delete(anyList());
        }
        storage = new SpringRedisCheckpointStorage(template);
        return template;
    }

    private @Nullable Void delete() {
        storage.delete(subscriptionId);
        return null;
    }

    @Test
    void the_largest_long_is_a_version_that_refuses_an_older_one_and_accepts_an_equal_one() {
        String largest = Long.toString(Long.MAX_VALUE);
        redis.opsForValue().set(versionKey, largest);
        redis.opsForValue().set(subscriptionId, "old");

        Throwable refusal = failureOf(() -> storage.save(subscriptionId, checkpoint("older"), CheckpointWriteCondition.notOlderThan(Long.MAX_VALUE - 1)));

        assertThat(refusal).cause().isInstanceOfSatisfying(CheckpointWriteConditionNotFulfilledException.class,
                e -> assertThat(e.storedVersion).hasValue(Long.MAX_VALUE));
        assertStored("old", largest);
        assertThat(storage.writeVersion(subscriptionId)).hasValue(Long.MAX_VALUE);

        storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.notOlderThan(Long.MAX_VALUE));

        assertStored("new", largest);
    }

    @Test
    void zero_is_a_version() {
        storage.save(subscriptionId, checkpoint("old"), CheckpointWriteCondition.notOlderThan(0));

        storage.save(subscriptionId, checkpoint("new"), CheckpointWriteCondition.notOlderThan(0));

        assertStored("new", "0");
        assertThat(storage.writeVersion(subscriptionId)).hasValue(0L);
    }

    // A checkpoint is handed back after the status of the script, whatever it is spelled like
    @ParameterizedTest
    @ValueSource(strings = {"w", "r5", "s", "n", "u", "-1"})
    void store_write_version_answers_a_checkpoint_spelled_like_a_script_answer_as_stored(String stored) {
        redis.opsForValue().set(subscriptionId, stored);

        assertThat(storage.storeWriteVersion(subscriptionId, 2))
                .hasValueSatisfying(answer -> assertThat(answer.asString()).isEqualTo(stored));
    }

    private Throwable failureOf(Callable<?> call) {
        Future<?> result = executor.submit(call);
        return catchThrowable(() -> result.get(10, TimeUnit.SECONDS));
    }

    private void assertUnreadableVersion(Throwable failure) {
        assertThat(failure)
                .isInstanceOf(ExecutionException.class)
                .cause()
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("subscription \"" + subscriptionId + "\"")
                .hasMessageContaining("key \"" + versionKey + "\"");
    }

    private void assertStored(String checkpoint, String version) {
        assertAll(
                () -> assertThat(redis.opsForValue().get(subscriptionId)).as("checkpoint key").isEqualTo(checkpoint),
                () -> assertThat(redis.opsForValue().get(versionKey)).as("version key").isEqualTo(version)
        );
    }

    private RedisOperations<String, String> initialized(RedisTemplate<String, String> template) {
        template.setConnectionFactory(lettuceConnectionFactory);
        template.afterPropertiesSet();
        return template;
    }

    private static Checkpoint checkpoint(String value) {
        return new StringBasedCheckpoint(value);
    }
}
