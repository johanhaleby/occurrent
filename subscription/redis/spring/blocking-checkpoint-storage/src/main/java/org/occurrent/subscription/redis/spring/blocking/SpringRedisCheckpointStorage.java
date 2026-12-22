/*
 * Copyright 2021 Johan Haleby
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

import jakarta.annotation.PreDestroy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.serializer.RedisSerializer;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;

import static java.util.Objects.requireNonNull;
import static org.occurrent.retry.internal.RetryExecution.executeWithRetry;

/**
 * A Spring implementation of {@link CheckpointStorage} that stores {@link Checkpoint} in Redis.
 * <p>
 * The checkpoint itself is an unprefixed, plain string value at a key named after the subscription id, exactly as it
 * has been since this storage shipped. A {@link CheckpointWriteCondition} needs somewhere to remember the version it
 * was judged against, and that goes in a second key, prefixed to keep it out of the checkpoint's own namespace. A
 * node on 0.32.0 or earlier only ever does a plain {@code GET} against the first key, and that value has not changed
 * shape, so a rolling deploy from 0.32.0 stays safe. A node on 0.33.0 or 0.34.0 runs the conditional scripts too, and
 * compares two versions above 2^53 as Lua numbers, so until every node runs this release such a node can accept a
 * {@code notOlderThan} write older than the stored version.
 * <p>
 * Because the checkpoint key is a caller-chosen subscription id with no prefix of its own, a subscription could in
 * principle choose an id equal to the exact text of some other subscription's version key, and land its own
 * checkpoint on that other subscription's stored version. {@link #read(String)}, {@link #save(String, Checkpoint,
 * CheckpointWriteCondition)}, {@link #resolveFirstCheckpointRace(String, Checkpoint, long)},
 * {@link #resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String, Checkpoint, long)},
 * {@link #storeWriteVersion(String, long)}, {@link #delete(String)}, and {@link #exists(String)} all refuse a
 * subscription id
 * that starts with the version key's own prefix, which every version key does and no id a real caller would pick
 * does by accident, closing that off entirely rather than leaving it as a documented risk.
 * <p>
 * {@link CheckpointWriteCondition#notOlderThan(long)} and {@link CheckpointWriteCondition#ifAbsent()} are evaluated
 * by a Lua script that compares the stored version and writes both keys in one round trip, so no other writer can
 * land between the comparison and the write. {@link CheckpointWriteCondition#any()} needs no comparison and keeps
 * writing through {@code opsForValue().set}, exactly as before, leaving the version key untouched.
 * {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} runs one Lua script the same way. When the stored
 * version isn't newer, it stores the candidate and the version when no checkpoint is stored, and the version alone
 * when the candidate is the checkpoint stored. It writes nothing otherwise.
 * {@link #resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String, Checkpoint, long)} runs the same script without
 * the write when no checkpoint is stored. {@link #storeWriteVersion(String, long)}
 * runs one Lua script too, and stores the version alone when a checkpoint is stored and the stored version isn't
 * newer.
 * <p>
 * A version key can hold something that isn't a version, for example a checkpoint that 0.32.0 or earlier stored for a
 * subscription id equal to that key. A call that reads the version then throws an {@link IllegalStateException}
 * naming the subscription id and the key, writes nothing and isn't retried. {@link #delete(String)} checks the version
 * key before it removes anything, so it throws the same way and removes neither key. A checkpoint stored as a whole
 * number from 0 to 9223372036854775807 without leading zeros reads as a version, so it isn't reported.
 * <p>
 * <strong>Redis Cluster.</strong> The version key carries a hash tag built from whatever the checkpoint key itself
 * hashes on, so Cluster places both keys in the same slot and the scripts above are never refused for crossing
 * slots. The two-key {@code DEL} in {@link #delete(String)} is not covered by that same guarantee. It still refuses
 * a subscription id in the version key's own namespace, same as every method above, but not the one shape below a
 * conditional {@link #save(String, Checkpoint, CheckpointWriteCondition) save} refuses for slot alignment, so it
 * falls back to two single-key deletes when Cluster refuses that shape's two-key {@code DEL} for crossing slots.
 * A subscription id with no braces of its own hashes
 * on its full text either way, and one that already contains a matched, non-empty pair hashes on the text between
 * them, the same substring Cluster would use for the checkpoint key. A SHA-256 digest of the full subscription id
 * follows the tag, outside its braces where Cluster never looks once it has found the closing one, so two ids that
 * happen to share a hash tag, two ids tenant-scoped under the same {@code "{tenant}"} for instance, still get
 * distinct version keys instead of silently sharing one fencing version. The digest, not a raw or delimited copy of
 * the id, is what makes that collision-resistant. The tag can equal the whole subscription id (see the first shape
 * below), so a raw copy sitting next to it lets one id's own text be misread as a different id's tag plus copy.
 * Two earlier constructions built this way, a plain separator and a length prefix, both broke on exactly that
 * doubling during review.
 * <p>
 * One shape this cannot help is a subscription id where Cluster itself falls back to hashing the whole id (no brace
 * pair, an unmatched brace, or an empty pair like {@code {}}) and that whole id is either empty or contains a
 * closing brace somewhere in it, for example {@code ""}, {@code "{}orders"} or {@code "a}b{c"}. Wrapping such text
 * in a fresh hash tag only reproduces it when the text has no closing brace of its own, since Cluster stops at the
 * first one it finds, and that is then the wrap's own or an earlier one already inside the id, not the one this
 * class appended. This library's own tests use ids of that shape deliberately, to exercise the refusal below, but
 * no subscription id a real caller would choose takes it by accident.
 * <p>
 * <strong>Two modes.</strong> The constructors below build the Cluster-safe mode this class has always had, where
 * {@link #save(String, Checkpoint, CheckpointWriteCondition)} refuses an id of that shape outright, with an
 * {@link IllegalArgumentException} naming the reason, whenever the condition is {@link CheckpointWriteCondition#notOlderThan(long)}
 * or {@link CheckpointWriteCondition#ifAbsent()}. That refusal is what keeps {@link #evaluatesWriteConditions()}
 * true without exception in that mode, rather than true for every id except the one shape Cluster would otherwise
 * refuse two calls downstream, and {@link #evaluatesWriteConditionsFor(String)} answers {@code false} for that shape
 * (and for the version key's own reserved namespace below, in both modes) and {@code true} for every other id.
 * {@link #forStandalone(RedisOperations)} builds the other mode instead, for a deployment that is standalone or
 * replicated rather than Cluster, where slot alignment is not a concept a server has, so nothing needs protecting
 * from it. There, a conditional write accepts every subscription id the Cluster-safe mode refuses for slot
 * alignment, and {@link #evaluatesWriteConditionsFor(String)} agrees, answering {@code true} for that shape too.
 * {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} and
 * {@link #resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String, Checkpoint, long)} write nothing for an id of
 * that shape in Cluster-safe mode. Each throws when the stored version is newer and answers empty otherwise, and each settles that id like any other
 * in the standalone mode.
 * {@link CheckpointWriteCondition#any()} never refuses an id for slot alignment in either mode, since it writes only
 * the checkpoint key and never touches the version key at all.
 * <p>
 * {@link #delete(String)} doesn't refuse an id for that shape, in either mode, though what the {@code CROSSSLOT}
 * fallback finds differs between them. Cluster-safe mode's own conditional writes already refuse a subscription id of this shape
 * before touching Redis at all, so a version key this mode itself wrote for one never exists. One can still be
 * there if the same Redis data was written earlier through {@link #forStandalone(RedisOperations)}, which does
 * accept this shape, the case of standalone Redis later migrated into Cluster with the same subscription ids
 * carried over. The fallback deletes both keys as two single-key commands regardless, which removes a version
 * key when one is there and is a no-op against one that never was. {@link #forStandalone(RedisOperations)}
 * carries no refusal of its own, so a conditional {@code notOlderThan} write against it does write a version key
 * for this shape directly. {@code ifAbsent} never writes the version key, in either mode. It may read the
 * stored version to report it back on a refusal, but the checkpoint key is the only one it ever sets. Against
 * a standalone or replicated server, {@code delete} never even reaches {@code CROSSSLOT} in the first place.
 * Such a server has no slots to cross, so the two-key {@code DEL} always succeeds and the fallback above never runs.
 * The checkpoint key is deleted first regardless, a defensive ordering rather than one either mode's safety
 * depends on. If a version key ever did exist here, deleting it first and failing before the checkpoint would
 * leave a checkpoint with no stored version, which a later {@code notOlderThan} write would then accept
 * unconditionally, letting a lease-holder that has already moved on win a write it should have lost.
 * <p>
 * This also assumes the {@link RedisOperations} passed in serializes a key to its own literal bytes, the same
 * assumption the checkpoint's plain {@code GET} already makes. A key serializer that reshapes the string changes
 * what Cluster actually hashes, and nothing in this class can see that reshaping to compensate for it.
 * <p>
 * <strong>Failover.</strong> Redis acknowledges a write before its replicas have it, and this class doesn't wait for a
 * replica to catch up. When the primary fails and a replica takes its place, every write that replica hadn't received
 * is gone, and so is a write the old primary still acknowledges after the replica took over. That holds for every
 * write this class makes:
 * <ul>
 * <li>A lost {@link #save(String, Checkpoint) save}, under any condition, means the stored checkpoint is older than
 * the position the subscription had reached. A subscription that restarts resumes from it and gets the events after it
 * again, which a subscription already has to handle.</li>
 * <li>A lost {@link #delete(String) delete} brings the checkpoint back. The next start of that subscription id resumes
 * from it instead of from the start position it was given.</li>
 * <li>A {@code notOlderThan} save and {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} are judged
 * against the version key, and an {@code ifAbsent} save against the checkpoint key. A failover can roll either key
 * back, and a write the condition refused before the failover can then be accepted after it.</li>
 * <li>A read can be stale. For a short while after a replica has taken its place, the old primary can still answer
 * {@link #read(String)}, {@link #exists(String)} or {@link #writeVersion(String)} with a value the new primary doesn't
 * have.</li>
 * </ul>
 */
@NullMarked
public class SpringRedisCheckpointStorage implements CheckpointStorage {

    private static final String VERSION_KEY_PREFIX = "occurrent:checkpoint-version:";

    // A non-negative long in plain decimal digits without leading zeros, once MAX_VERSION bounds it
    private static final Pattern VERSION = Pattern.compile("0|[1-9][0-9]{0,18}");
    private static final String MAX_VERSION = Long.toString(Long.MAX_VALUE);

    // Every script below answers with one of these status bytes first, and any stored value it hands back comes after
    // the status, so no stored value can be read as an answer
    private static final byte WRITTEN = 'w';
    // Followed by the stored version, or by nothing when IF_ABSENT_SCRIPT refused and no version is stored
    private static final byte REFUSED = 'r';
    // Another checkpoint is stored
    private static final byte ALREADY_STORED = 's';
    // No checkpoint is stored, or no version when READ_VERSION_SCRIPT answers it
    private static final byte NOTHING_STORED = 'n';
    // Followed by the stored version
    private static final byte VERSION_STORED = 'v';
    // The version key holds something that isn't a version, see isVersion
    private static final byte UNREADABLE_VERSION = 'u';

    // Lua's tonumber turns a version into a double, which holds every integer only up to 2^53, so two versions above
    // that can compare equal. Every version this storage writes is a non-negative long in plain decimal digits
    // without leading zeros, so the longer string is the greater version, and two of the same length compare digit by
    // digit. The digits are compared as bytes, since Lua compares strings with the server's collation locale.
    // A version is what this storage writes and nothing else, up to the largest long. Every script checks the stored
    // one before it compares or writes, so a key that holds something else is left as it is. A key of another Redis
    // type answers GET with WRONGTYPE, which counts as something else. readVersion hands every other error back for
    // the script to return, so that it is retried. Only the leading error code is matched, since the rest of a message
    // can quote a name that contains WRONGTYPE
    private static final String VERSION_FUNCTIONS = """
            local function versionIsGreater(a, b)
                if #a ~= #b then
                    return #a > #b
                end
                for i = 1, #a do
                    local x, y = string.byte(a, i), string.byte(b, i)
                    if x ~= y then
                        return x > y
                    end
                end
                return false
            end
            local function isVersion(v)
                if type(v) ~= 'string' then
                    return false
                end
                if v ~= '0' and not string.find(v, '^[1-9][0-9]*$') then
                    return false
                end
                return not versionIsGreater(v, '9223372036854775807')
            end
            local function readVersion(key)
                local v = redis.pcall('GET', key)
                if type(v) == 'table' and not string.find(v.err, '^%-?WRONGTYPE') then
                    return false, v
                end
                return v
            end
            """;

    // KEYS[1] = checkpoint key, KEYS[2] = version key. ARGV[1] = checkpoint value, ARGV[2] = write version as
    // plain decimal digits. Nothing is stored is accepted, since that is a checkpoint written before this
    // condition existed. Otherwise the write is accepted when the stored version is not greater than the one
    // offered, and refused with the stored version otherwise.
    // Returns 'w' when it wrote, 'r' followed by the stored version, or 'u'
    private static final RedisScript<byte[]> NOT_OLDER_THAN_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            local storedVersion, failure = readVersion(KEYS[2])
            if failure then
                return failure
            end
            if storedVersion and not isVersion(storedVersion) then
                return 'u'
            end
            if storedVersion and versionIsGreater(storedVersion, ARGV[2]) then
                return 'r' .. storedVersion
            end
            redis.call('SET', KEYS[1], ARGV[1])
            redis.call('SET', KEYS[2], ARGV[2])
            return 'w'
            """, byte[].class);

    // KEYS[1] = checkpoint key, KEYS[2] = version key. ARGV[1] = checkpoint value. Accepted only when the
    // checkpoint key does not exist yet, whatever version would be stored. The version key is left untouched
    // either way, since ifAbsent is about whether a checkpoint is stored, not a version. A stored checkpoint equal to
    // ARGV[1] counts as written, since a retry whose first attempt wrote and lost its reply finds it, and the MongoDB
    // storages answer the same.
    // Returns 'w' when the checkpoint is stored as asked, 'r' followed by the stored version if there is one, or 'u'
    private static final RedisScript<byte[]> IF_ABSENT_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            if redis.call('EXISTS', KEYS[1]) == 1 then
                if redis.call('GET', KEYS[1]) == ARGV[1] then
                    return 'w'
                end
                local storedVersion, failure = readVersion(KEYS[2])
                if failure then
                    return failure
                end
                if not storedVersion then
                    return 'r'
                end
                if not isVersion(storedVersion) then
                    return 'u'
                end
                return 'r' .. storedVersion
            end
            redis.call('SET', KEYS[1], ARGV[1])
            return 'w'
            """, byte[].class);

    // KEYS[1] = version key. No ARGV. The version comes back as the string it is stored as, since an integer reply
    // would go through a Lua number and lose precision above 2^53.
    // Returns 'v' followed by the stored version, 'n' when none is stored, or 'u'
    private static final RedisScript<byte[]> READ_VERSION_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            local storedVersion, failure = readVersion(KEYS[1])
            if failure then
                return failure
            end
            if not storedVersion then
                return 'n'
            end
            if not isVersion(storedVersion) then
                return 'u'
            end
            return 'v' .. storedVersion
            """, byte[].class);

    // KEYS[1] = checkpoint key, KEYS[2] = version key. ARGV[1] = candidate checkpoint value, ARGV[2] = write version as
    // plain decimal digits. A stored version greater than the one offered refuses the call and nothing is written,
    // whatever checkpoint is stored. Otherwise the candidate and the version are stored when no checkpoint is, the
    // version alone when the candidate is the checkpoint stored, and any other checkpoint stored is left as it is.
    // Returns 'r' followed by the stored version, 's' when another checkpoint is stored, 'w' when it wrote, or 'u'
    private static final RedisScript<byte[]> FIRST_CHECKPOINT_RACE_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            local storedVersion, failure = readVersion(KEYS[2])
            if failure then
                return failure
            end
            if storedVersion and not isVersion(storedVersion) then
                return 'u'
            end
            if storedVersion and versionIsGreater(storedVersion, ARGV[2]) then
                return 'r' .. storedVersion
            end
            local storedCheckpoint = redis.call('GET', KEYS[1])
            if storedCheckpoint and storedCheckpoint ~= ARGV[1] then
                return 's'
            end
            if not storedCheckpoint then
                redis.call('SET', KEYS[1], ARGV[1])
            end
            redis.call('SET', KEYS[2], ARGV[2])
            return 'w'
            """, byte[].class);

    // FIRST_CHECKPOINT_RACE_SCRIPT without the write when no checkpoint is stored. KEYS and ARGV are the same. Returns
    // 'r' followed by the stored version, 'n' when no checkpoint is stored, 's' when another checkpoint is stored,
    // 'w' when it stored the version with the candidate, or 'u'
    private static final RedisScript<byte[]> FIRST_CHECKPOINT_RACE_OVER_A_STORED_CHECKPOINT_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            local storedVersion, failure = readVersion(KEYS[2])
            if failure then
                return failure
            end
            if storedVersion and not isVersion(storedVersion) then
                return 'u'
            end
            if storedVersion and versionIsGreater(storedVersion, ARGV[2]) then
                return 'r' .. storedVersion
            end
            local storedCheckpoint = redis.call('GET', KEYS[1])
            if not storedCheckpoint then
                return 'n'
            end
            if storedCheckpoint ~= ARGV[1] then
                return 's'
            end
            redis.call('SET', KEYS[2], ARGV[2])
            return 'w'
            """, byte[].class);

    // KEYS[1] = checkpoint key, KEYS[2] = version key. ARGV[1] = write version as plain decimal digits. A stored
    // version greater than the one offered refuses the call and nothing is written. Otherwise the version is stored
    // when a checkpoint is, and nothing is written when none is.
    // Returns 'r' followed by the stored version, 'n' when no checkpoint is stored, 'w' followed by the stored
    // checkpoint value when it wrote, or 'u'
    private static final RedisScript<byte[]> STORE_WRITE_VERSION_SCRIPT = RedisScript.of(VERSION_FUNCTIONS + """
            local storedVersion, failure = readVersion(KEYS[2])
            if failure then
                return failure
            end
            if storedVersion and not isVersion(storedVersion) then
                return 'u'
            end
            if storedVersion and versionIsGreater(storedVersion, ARGV[1]) then
                return 'r' .. storedVersion
            end
            local storedCheckpoint = redis.call('GET', KEYS[1])
            if not storedCheckpoint then
                return 'n'
            end
            redis.call('SET', KEYS[2], ARGV[1])
            return 'w' .. storedCheckpoint
            """, byte[].class);

    private final RedisOperations<String, String> redis;
    private final RetryStrategy retryStrategy;

    // Encodes a script's ARGV. A checkpoint value is handed to the RedisOperations' own value serializer, the same
    // one opsForValue().set(..) uses, since a byte-identical encoding there is what keeps a plain GET reading it
    // correctly. Everything else this storage passes as a script argument is already-encoded plain digits, handed
    // through unchanged, since the scripts compare them as decimal strings and nothing requires the value serializer
    // to produce a decimal string.
    private final RedisSerializer<Object> conditionArgsSerializer;

    // false for every constructor below, so an existing caller keeps the Cluster-safe id-shape restriction it always
    // had. true only for an instance forStandalone builds, where that restriction is lifted since a standalone or
    // replicated server has no slot to protect it from.
    private final boolean standalone;

    private volatile boolean shutdown;

    /**
     * Create a {@link CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in Redis.
     * It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between
     * each retry when reading/saving/deleting the checkpoint.
     * <p>
     * Cluster-safe. A conditional write refuses the one subscription id shape the class javadoc names, whether or
     * not this instance ever runs against Cluster. Use {@link #forStandalone(RedisOperations)} instead for a
     * standalone or replicated deployment that needs a conditional write to accept every id.
     *
     * @param redis The {@link RedisOperations} that'll be used to store the checkpoint
     */
    public SpringRedisCheckpointStorage(RedisOperations<String, String> redis) {
        this(redis, RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f));
    }

    /**
     * Create a {@link CheckpointStorage} that uses the Native sync Java MongoDB driver to persists the checkpoint in Redis.
     * <p>
     * Cluster-safe. A conditional write refuses the one subscription id shape the class javadoc names, whether or
     * not this instance ever runs against Cluster. Use {@link #forStandalone(RedisOperations, RetryStrategy)}
     * instead for a standalone or replicated deployment that needs a conditional write to accept every id.
     *
     * @param redis         The {@link RedisOperations} that'll be used to store the checkpoint
     * @param retryStrategy A custom retry strategy to use if there's a problem reading/saving/deleting the checkpoint to the Redis storage.
     */
    public SpringRedisCheckpointStorage(RedisOperations<String, String> redis, RetryStrategy retryStrategy) {
        this(redis, retryStrategy, false);
    }

    /**
     * Create a {@link CheckpointStorage} for a standalone or replicated Redis deployment, where a conditional write
     * accepts every subscription id outside the version key's own reserved namespace (see the class javadoc),
     * including the one shape a conditional write refuses in Cluster-safe mode.
     * It will by default use a {@link RetryStrategy} for retries, with exponential backoff starting with 100 ms
     * and progressively go up to max 2 seconds wait time between each retry when reading/saving/deleting the
     * checkpoint.
     * <p>
     * Do not use this against a Cluster deployment. Nothing here can tell one apart from a standalone or replicated
     * server, and a conditional write for one of the ids this mode accepts fails against Cluster with a
     * {@code CROSSSLOT} error, from Redis itself rather than from this class, instead of the refusal the class
     * javadoc describes for the other constructors.
     *
     * @param redis The {@link RedisOperations} that'll be used to store the checkpoint
     * @return A {@link CheckpointStorage} that accepts every subscription id outside the reserved namespace for a
     * conditional write
     */
    public static SpringRedisCheckpointStorage forStandalone(RedisOperations<String, String> redis) {
        return new SpringRedisCheckpointStorage(redis, RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f), true);
    }

    /**
     * Create a {@link CheckpointStorage} for a standalone or replicated Redis deployment, where a conditional write
     * accepts every subscription id outside the version key's own reserved namespace (see the class javadoc),
     * including the one shape a conditional write refuses in Cluster-safe mode.
     * <p>
     * Do not use this against a Cluster deployment. Nothing here can tell one apart from a standalone or replicated
     * server, and a conditional write for one of the ids this mode accepts fails against Cluster with a
     * {@code CROSSSLOT} error, from Redis itself rather than from this class, instead of the refusal the class
     * javadoc describes for the other constructors.
     *
     * @param redis         The {@link RedisOperations} that'll be used to store the checkpoint
     * @param retryStrategy A custom retry strategy to use if there's a problem reading/saving/deleting the checkpoint to the Redis storage.
     * @return A {@link CheckpointStorage} that accepts every subscription id outside the reserved namespace for a
     * conditional write
     */
    public static SpringRedisCheckpointStorage forStandalone(RedisOperations<String, String> redis, RetryStrategy retryStrategy) {
        return new SpringRedisCheckpointStorage(redis, retryStrategy, true);
    }

    private SpringRedisCheckpointStorage(RedisOperations<String, String> redis, RetryStrategy retryStrategy, boolean standalone) {
        requireNonNull(redis, "Redis operations cannot be null");
        requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
        this.retryStrategy = retryStrategy;
        this.redis = redis;
        this.conditionArgsSerializer = conditionArgsSerializer(redis);
        this.standalone = standalone;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                   its own version keys, see the class javadoc. Specific to this
     *                                   implementation, not part of the {@link CheckpointStorage} contract.
     */
    @Nullable
    @Override
    public Checkpoint read(String subscriptionId) {
        requireOutsideVersionKeyNamespace(subscriptionId);
        Supplier<@Nullable Checkpoint> read = () -> {
            String checkpoint = redis.opsForValue().get(subscriptionId);
            if (checkpoint == null) {
                return null;
            }
            return new StringBasedCheckpoint(checkpoint);
        };

        return executeWithRetry(read, __ -> !shutdown, retryStrategy).get();
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                  its own version keys, see the class javadoc, or if {@code condition} is
     *                                  {@link CheckpointWriteCondition#notOlderThan(long)} or
     *                                  {@link CheckpointWriteCondition#ifAbsent()} and {@code subscriptionId} is
     *                                  one of the shapes the class javadoc names Redis Cluster cannot align a slot
     *                                  for. Neither is part of the {@link CheckpointStorage} contract, since no
     *                                  other storage this library ships has an analogous reserved namespace or
     *                                  unsupported shape.
     * @throws IllegalStateException    if the version key holds something that isn't a version and the condition has
     *                                  to read it. Nothing is written and the call isn't retried.
     *                                  {@link CheckpointWriteCondition#notOlderThan(long)} always reads it,
     *                                  {@link CheckpointWriteCondition#ifAbsent()} only when another checkpoint is
     *                                  stored, and {@link CheckpointWriteCondition#any()} never does.
     */
    @Override
    public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        requireNonNull(checkpoint, Checkpoint.class.getSimpleName() + " cannot be null");
        requireNonNull(condition, CheckpointWriteCondition.class.getSimpleName() + " cannot be null");
        requireOutsideVersionKeyNamespace(subscriptionId);
        return switch (condition) {
            case CheckpointWriteCondition.Any ignored -> saveUnconditionally(subscriptionId, checkpoint);
            case CheckpointWriteCondition.NotOlderThan notOlderThan -> saveConditionally(subscriptionId, checkpoint, condition, NOT_OLDER_THAN_SCRIPT,
                    Long.toString(notOlderThan.writeVersion()).getBytes(StandardCharsets.UTF_8));
            case CheckpointWriteCondition.IfAbsent ignored -> saveConditionally(subscriptionId, checkpoint, condition, IF_ABSENT_SCRIPT);
        };
    }

    private Checkpoint saveUnconditionally(String subscriptionId, Checkpoint checkpoint) {
        Supplier<Checkpoint> save = () -> {
            redis.opsForValue().set(subscriptionId, checkpoint.asString());
            return checkpoint;
        };
        return requireNonNull(executeWithRetry(save, __ -> !shutdown, retryStrategy).get());
    }

    /**
     * Runs a write script and turns its reply into either the saved checkpoint, a refusal or an unreadable version.
     * <p>
     * The refusal, an unreadable version and a Cluster {@code CROSSSLOT} failure are all excluded from the retry
     * strategy's own predicate, not merely allowed to exhaust it. This storage's default {@link RetryStrategy} is
     * {@code exponentialBackoff}, whose default max attempts is infinite, so any of them left inside the ordinary
     * retry path would retry a write that can never succeed and hang the delivery thread forever. Excluding the
     * refusal is what {@link CheckpointWriteConditionNotFulfilledException}'s javadoc means by "must never be
     * retried on the path that threw it", and a slot mismatch is the same kind of failure, just reported by Cluster
     * instead of by this class.
     */
    private Checkpoint saveConditionally(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition, RedisScript<byte[]> script, byte[]... extraArgs) {
        // Standalone mode has no slot to protect, so it skips this restriction entirely rather than narrowing it.
        if (!standalone) {
            requireClusterSlotAlignable(subscriptionId);
        }
        Supplier<Checkpoint> save = () -> {
            Object[] args = new Object[1 + extraArgs.length];
            args[0] = checkpoint.asString();
            System.arraycopy(extraArgs, 0, args, 1, extraArgs.length);

            byte[] reply = requireNonNull(redis.execute(script, conditionArgsSerializer, RedisSerializer.byteArray(),
                    List.of(subscriptionId, versionKey(subscriptionId)), args));
            if (reply[0] == WRITTEN) {
                return checkpoint;
            }
            requireReadableVersion(reply, subscriptionId);
            throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, versionIn(reply), condition);
        };

        Predicate<Throwable> retryUnlessShutdownOrFinal = e -> !shutdown && !(e instanceof CheckpointWriteConditionNotFulfilledException)
                && !(e instanceof UnreadableVersionException) && !isClusterSlotMismatch(e);
        return requireNonNull(executeWithRetry(save, retryUnlessShutdownOrFinal, retryStrategy).get());
    }

    private void requireReadableVersion(byte[] reply, String subscriptionId) {
        if (reply[0] == UNREADABLE_VERSION) {
            throw new UnreadableVersionException(subscriptionId, versionKey(subscriptionId));
        }
    }

    // The version that follows the status byte, empty when nothing follows it
    private static OptionalLong versionIn(byte[] reply) {
        return reply.length == 1 ? OptionalLong.empty() : OptionalLong.of(Long.parseLong(new String(reply, 1, reply.length - 1, StandardCharsets.UTF_8)));
    }

    // A type of its own only so that the retry predicate can tell it from an IllegalStateException that may pass
    private static final class UnreadableVersionException extends IllegalStateException {
        private UnreadableVersionException(String subscriptionId, String versionKey) {
            super("Cannot read the write version of subscription \"" + subscriptionId + "\", since what the key \"" + versionKey + "\" holds isn't a version. Nothing was written.");
        }
    }

    /**
     * Settles the first position in one Lua script that compares the stored version and writes both keys, the way a
     * conditional {@link #save(String, Checkpoint, CheckpointWriteCondition) save} does. When no checkpoint is stored,
     * {@code candidate} is stored with {@code writeVersion} and answered. When the checkpoint stored is
     * {@code candidate} itself, {@code writeVersion} is stored with it and it is answered, which is also how a retry
     * whose first attempt wrote and lost its reply ends. This storage can't tell which of two positions is earlier, so
     * when another checkpoint is stored, nothing is written and this answers empty.
     * <p>
     * In Cluster-safe mode, for the subscription id shape the class javadoc names Redis Cluster cannot align a slot
     * for, this writes nothing. It reads the stored version on its own, throws when that is newer, and answers empty
     * otherwise. A conditional {@code save} throws {@link IllegalArgumentException} for that id, and
     * {@link #evaluatesWriteConditionsFor(String)} answers {@code false} for it.
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                  its own version keys, see the class javadoc, or if {@code writeVersion} is
     *                                  negative. The prefix isn't part of the {@link CheckpointStorage} contract.
     * @throws IllegalStateException    if the version key holds something that isn't a version. Nothing is written
     *                                  and the call isn't retried.
     */
    @Override
    public Optional<Checkpoint> resolveFirstCheckpointRace(String subscriptionId, Checkpoint candidate, long writeVersion) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        requireNonNull(candidate, Checkpoint.class.getSimpleName() + " cannot be null");
        CheckpointWriteCondition condition = CheckpointWriteCondition.notOlderThan(writeVersion);
        requireOutsideVersionKeyNamespace(subscriptionId);
        if (!standalone && !isClusterSlotAlignable(subscriptionId)) {
            // The version key is in another slot, so a script can't read it with the checkpoint key
            OptionalLong storedVersion = writeVersion(subscriptionId);
            if (storedVersion.isPresent() && storedVersion.getAsLong() > writeVersion) {
                throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, storedVersion, condition);
            }
            return Optional.empty();
        }
        Supplier<byte @Nullable []> resolve = () -> redis.execute(FIRST_CHECKPOINT_RACE_SCRIPT, conditionArgsSerializer, RedisSerializer.byteArray(),
                List.of(subscriptionId, versionKey(subscriptionId)), candidate.asString(), Long.toString(writeVersion).getBytes(StandardCharsets.UTF_8));
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        byte[] reply = requireNonNull(executeWithRetry(resolve, e -> !shutdown && !isClusterSlotMismatch(e), retryStrategy).get());
        requireReadableVersion(reply, subscriptionId);
        if (reply[0] == REFUSED) {
            throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, versionIn(reply), condition);
        }
        return reply[0] == ALREADY_STORED ? Optional.empty() : Optional.of(candidate);
    }

    /**
     * Stores {@code writeVersion} with the checkpoint stored when it is {@code candidate} itself, and answers it, in
     * one Lua script that compares the stored version, the way
     * {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} does. When no checkpoint is stored, nothing is
     * written and this answers empty. This storage can't tell which of two positions is earlier, so when another
     * checkpoint is stored, nothing is written and this answers empty too.
     * <p>
     * In Cluster-safe mode, for the subscription id shape the class javadoc names Redis Cluster cannot align a slot
     * for, this writes nothing. It reads the stored version on its own, throws when that is newer, and answers empty
     * otherwise, as {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} does for that id.
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                  its own version keys, see the class javadoc, or if {@code writeVersion} is
     *                                  negative. The prefix isn't part of the {@link CheckpointStorage} contract.
     * @throws IllegalStateException    if the version key holds something that isn't a version. Nothing is written
     *                                  and the call isn't retried.
     */
    @Override
    public Optional<Checkpoint> resolveFirstCheckpointRaceWithoutCreatingACheckpoint(String subscriptionId, Checkpoint candidate, long writeVersion) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        requireNonNull(candidate, Checkpoint.class.getSimpleName() + " cannot be null");
        CheckpointWriteCondition condition = CheckpointWriteCondition.notOlderThan(writeVersion);
        requireOutsideVersionKeyNamespace(subscriptionId);
        if (!standalone && !isClusterSlotAlignable(subscriptionId)) {
            // The version key is in another slot, so a script can't read it with the checkpoint key
            OptionalLong storedVersion = writeVersion(subscriptionId);
            if (storedVersion.isPresent() && storedVersion.getAsLong() > writeVersion) {
                throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, storedVersion, condition);
            }
            return Optional.empty();
        }
        Supplier<byte @Nullable []> resolve = () -> redis.execute(FIRST_CHECKPOINT_RACE_OVER_A_STORED_CHECKPOINT_SCRIPT, conditionArgsSerializer, RedisSerializer.byteArray(),
                List.of(subscriptionId, versionKey(subscriptionId)), candidate.asString(), Long.toString(writeVersion).getBytes(StandardCharsets.UTF_8));
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        byte[] reply = requireNonNull(executeWithRetry(resolve, e -> !shutdown && !isClusterSlotMismatch(e), retryStrategy).get());
        requireReadableVersion(reply, subscriptionId);
        if (reply[0] == REFUSED) {
            throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, versionIn(reply), condition);
        }
        return reply[0] == ALREADY_STORED || reply[0] == NOTHING_STORED ? Optional.empty() : Optional.of(candidate);
    }

    /**
     * Stores {@code writeVersion} with the checkpoint stored in one Lua script that compares the stored version and
     * reads the checkpoint key, and answers that checkpoint. When nothing is stored, nothing is written and this
     * answers empty. A retry whose first attempt wrote and lost its reply writes the same version again and answers
     * the same checkpoint.
     * <p>
     * In Cluster-safe mode, for the subscription id shape the class javadoc names Redis Cluster cannot align a slot
     * for, this writes nothing. It reads the stored version on its own, throws when that is newer, and answers empty
     * otherwise, as {@link #resolveFirstCheckpointRace(String, Checkpoint, long)} does for that id.
     *
     * @throws CheckpointWriteConditionNotFulfilledException if the stored version is newer than {@code writeVersion},
     *                                                       and then nothing is written
     * @throws IllegalArgumentException                      if {@code subscriptionId} starts with the prefix this
     *                                                       storage reserves for its own version keys, see the class
     *                                                       javadoc, or if {@code writeVersion} is negative. The
     *                                                       prefix isn't part of the {@link CheckpointStorage}
     *                                                       contract.
     * @throws IllegalStateException                         if the version key holds something that isn't a version,
     *                                                       and then nothing is written and the call isn't retried
     */
    @Override
    public Optional<Checkpoint> storeWriteVersion(String subscriptionId, long writeVersion) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        CheckpointWriteCondition condition = CheckpointWriteCondition.notOlderThan(writeVersion);
        requireOutsideVersionKeyNamespace(subscriptionId);
        if (!standalone && !isClusterSlotAlignable(subscriptionId)) {
            // The version key is in another slot, so a script can't read it with the checkpoint key
            OptionalLong storedVersion = writeVersion(subscriptionId);
            if (storedVersion.isPresent() && storedVersion.getAsLong() > writeVersion) {
                throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, storedVersion, condition);
            }
            return Optional.empty();
        }
        Supplier<byte @Nullable []> store = () -> redis.execute(STORE_WRITE_VERSION_SCRIPT, conditionArgsSerializer, RedisSerializer.byteArray(),
                List.of(subscriptionId, versionKey(subscriptionId)), Long.toString(writeVersion).getBytes(StandardCharsets.UTF_8));
        // Interpreted outside the retried supplier, so a refusal is thrown once and never retried
        byte[] reply = requireNonNull(executeWithRetry(store, e -> !shutdown && !isClusterSlotMismatch(e), retryStrategy).get());
        requireReadableVersion(reply, subscriptionId);
        if (reply[0] == REFUSED) {
            throw new CheckpointWriteConditionNotFulfilledException(subscriptionId, versionIn(reply), condition);
        }
        if (reply[0] == NOTHING_STORED) {
            return Optional.empty();
        }
        // Decoded with the value serializer opsForValue().get(..) uses, so this answers what read(..) would
        Object stored = redis.getValueSerializer().deserialize(Arrays.copyOfRange(reply, 1, reply.length));
        return Optional.of(new StringBasedCheckpoint((String) requireNonNull(stored)));
    }

    // The checkpoint key is subscriptionId itself, unprefixed, and every version key starts with VERSION_KEY_PREFIX,
    // so a subscription id that starts with it too could be the exact text of some other subscription's version
    // key. A save, delete, or read against that id would then land on the wrong subscription's stored version
    // instead of its own checkpoint. Refusing the prefix outright is enough to rule that out entirely, since no
    // version key this class ever builds starts with anything else.
    private static void requireOutsideVersionKeyNamespace(String subscriptionId) {
        if (subscriptionId.startsWith(VERSION_KEY_PREFIX)) {
            throw new IllegalArgumentException("Subscription id \"" + subscriptionId + "\" cannot be used, since it starts with \"" + VERSION_KEY_PREFIX + "\", the prefix this storage reserves for its own version keys, and could otherwise be the exact key some other subscription's version is stored under.");
        }
    }

    // False for the one subscription id shape the class javadoc names, where clusterHashTag falls back to the whole
    // id and that fallback text is empty or itself contains a closing brace. True otherwise. Shared by the throwing
    // path below and by evaluatesWriteConditionsFor, so the two can never drift apart on which ids they mean.
    private static boolean isClusterSlotAlignable(String subscriptionId) {
        String tag = clusterHashTag(subscriptionId);
        return !tag.isEmpty() && !tag.contains("}");
    }

    // Refused here, immediately and by name, rather than left to surface as Cluster's own crossed-slots error, which
    // is what makes evaluatesWriteConditions() true without exception in Cluster-safe mode for every subscription id
    // a conditional write actually accepts there. No caller in this library, or a realistic one, needs an id of this
    // shape. Only called in Cluster-safe mode. Standalone mode skips it, see saveConditionally.
    private static void requireClusterSlotAlignable(String subscriptionId) {
        if (!isClusterSlotAlignable(subscriptionId)) {
            throw new IllegalArgumentException("Subscription id \"" + subscriptionId + "\" cannot be used with a conditional write, since Redis Cluster would hash the checkpoint key and this storage's version key for it to different slots and refuse the write for crossing slots.");
        }
    }

    // Cluster reports two script keys in different slots as CROSSSLOT, a deterministic failure no retry turns into
    // a success. Neither Lettuce nor Spring Data Redis gives this its own exception type, so this walks the cause
    // chain for the stable error-code word Redis itself puts at the start of the reply.
    private static boolean isClusterSlotMismatch(Throwable e) {
        return hasErrorCode(e, "CROSSSLOT");
    }

    private static boolean hasErrorCode(Throwable e, String errorCode) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (message != null && message.startsWith(errorCode)) {
                return true;
            }
        }
        return false;
    }

    // True unconditionally, in both modes. The comparison is real on a standalone server, a replicated one, and on
    // Cluster, since versionKey's hash tag keeps both keys the script touches in the same slot for every
    // subscription id a conditional write accepts. In Cluster-safe mode, the one shape it does not accept,
    // requireClusterSlotAlignable refuses outright before either key is touched, so true never quietly stops being
    // true for an id this class lets through there. evaluatesWriteConditionsFor is the precise, per-id answer for
    // that one shape. In standalone mode every id is let through, so the two methods agree everywhere.
    @Override
    public boolean evaluatesWriteConditions() {
        return true;
    }

    /**
     * {@inheritDoc}
     * <p>
     * Answers {@code false} for a subscription id in the version key's own reserved namespace, in either mode,
     * since {@link #save(String, Checkpoint, CheckpointWriteCondition)} refuses that id outright before it looks at
     * {@code condition} at all, {@code any()} included. Otherwise answers {@code true} for every subscription id in
     * standalone mode ({@link #forStandalone(RedisOperations)}). In Cluster-safe mode (the other constructors),
     * answers {@code false} for exactly the one subscription id shape the class javadoc names Redis Cluster cannot
     * align a slot for, and {@code true} for every other id.
     */
    @Override
    public boolean evaluatesWriteConditionsFor(String subscriptionId) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        if (subscriptionId.startsWith(VERSION_KEY_PREFIX)) {
            return false;
        }
        return standalone || isClusterSlotAlignable(subscriptionId);
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException if the version key holds something that isn't a version. The call isn't retried.
     */
    @Override
    public OptionalLong writeVersion(String subscriptionId) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        Supplier<byte @Nullable []> read = () -> redis.execute(READ_VERSION_SCRIPT, RedisSerializer.string(), RedisSerializer.byteArray(),
                List.of(versionKey(subscriptionId)));
        byte[] reply = requireNonNull(executeWithRetry(read, __ -> !shutdown, retryStrategy).get());
        requireReadableVersion(reply, subscriptionId);
        return reply[0] == VERSION_STORED ? versionIn(reply) : OptionalLong.empty();
    }

    /**
     * {@inheritDoc}
     * <p>
     * Unlike {@link #save(String, Checkpoint, CheckpointWriteCondition)}, this doesn't refuse a subscription id
     * for having a shape Redis Cluster cannot align a slot for, see the class javadoc.
     * <p>
     * It reads the version key before it removes anything, with a plain {@code GET} and no script. The read and the
     * delete are separate commands, so a value written to the version key between them is removed.
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                  its own version keys, see the class javadoc. Specific to this
     *                                  implementation, not part of the {@link CheckpointStorage} contract.
     * @throws IllegalStateException    if the version key holds something that isn't a version. Neither key is
     *                                  removed and the call isn't retried.
     */
    @Override
    public void delete(String subscriptionId) {
        requireNonNull(subscriptionId, "Subscription id cannot be null");
        requireOutsideVersionKeyNamespace(subscriptionId);
        Supplier<Long> deleteBoth = () -> {
            requireVersionOrNothing(subscriptionId);
            try {
                return redis.delete(List.of(subscriptionId, versionKey(subscriptionId)));
            } catch (RuntimeException e) {
                if (!isClusterSlotMismatch(e)) {
                    throw e;
                }
                // This branch is Cluster-safe-mode-only in practice. A standalone or replicated server behind
                // forStandalone(..) has no slots to cross, so it never returns CROSSSLOT here in the first place.
                // In Cluster-safe mode, only the one subscription id shape requireClusterSlotAlignable refuses can
                // land here. This mode's own conditional writes already refuse that shape before ever writing a
                // version key, but the same Redis data can carry one in from an earlier forStandalone(..) call to
                // notOlderThan against it, for example after migrating standalone Redis into Cluster. The two
                // deletes below remove it when it is there and no-op against it otherwise. The checkpoint is
                // still deleted first, defensively. If a version key ever did exist, deleting it first and
                // failing before the checkpoint would leave a checkpoint with no stored version, which a later
                // notOlderThan write would then accept unconditionally.
                redis.delete(subscriptionId);
                redis.delete(versionKey(subscriptionId));
                return 0L;
            }
        };
        executeWithRetry(deleteBoth, e -> !shutdown && !(e instanceof UnreadableVersionException), retryStrategy).get();
    }

    // What isVersion and readVersion check in the scripts, without running one, so that a Redis user who may not run
    // scripts can still delete. The bytes are read as they are, past the template's value serializer
    @SuppressWarnings("unchecked")
    private void requireVersionOrNothing(String subscriptionId) {
        String versionKey = versionKey(subscriptionId);
        byte[] stored;
        try {
            stored = redis.execute((RedisCallback<byte[]>) connection -> connection.stringCommands()
                    .get(requireNonNull(((RedisSerializer<String>) redis.getKeySerializer()).serialize(versionKey))));
        } catch (RuntimeException e) {
            // A key of another Redis type
            if (hasErrorCode(e, "WRONGTYPE")) {
                throw new UnreadableVersionException(subscriptionId, versionKey);
            }
            throw e;
        }
        if (stored != null && !isVersion(new String(stored, StandardCharsets.US_ASCII))) {
            throw new UnreadableVersionException(subscriptionId, versionKey);
        }
    }

    private static boolean isVersion(String value) {
        return VERSION.matcher(value).matches() && (value.length() < MAX_VERSION.length() || value.compareTo(MAX_VERSION) <= 0);
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException if {@code subscriptionId} starts with the prefix this storage reserves for
     *                                  its own version keys, see the class javadoc. Specific to this
     *                                  implementation, not part of the {@link CheckpointStorage} contract.
     */
    @Override
    public boolean exists(String subscriptionId) {
        requireOutsideVersionKeyNamespace(subscriptionId);
        Supplier<Boolean> exists = () -> {
            Boolean result = redis.hasKey(subscriptionId);
            return result != null && result;
        };
        return Boolean.TRUE.equals(executeWithRetry(exists, __ -> !shutdown, retryStrategy).get());
    }

    // The hash tag wraps the same substring Redis Cluster's own slot algorithm would pick out of the checkpoint key
    // (subscriptionId itself, unprefixed), so the two keys the write scripts touch land in the same slot. A SHA-256
    // digest of the full subscription id follows it, outside the braces, where Cluster never looks once it has
    // found the hash tag's closing brace, so two ids that share a hash tag (two tenant-scoped ids under the same
    // "{tenant}" tag, for instance) still get distinct version keys instead of silently sharing one fencing
    // version. The digest, not the raw id or a length-prefixed copy of it, is what makes this collision-resistant.
    // The tag can equal the whole subscription id (the fallback branch in clusterHashTag), so a raw or delimited
    // copy of the id sitting next to that tag lets one subscription id's own text be read as a completely different
    // subscription id's tag-plus-copy. Two adversarially constructed pairs broke that this way in review, a plain
    // "}:" separator ("a}:{a" vs "{a}:a}:{a") and a length-prefixed one ("a}12:{a" vs "{a}7:a}12:{a"), both
    // exploiting the same doubling. A digest carries none of the id's own structure for an adversary to reuse.
    // Package-private, not private, so a test can compute it against an independent Cluster slot implementation.
    static String versionKey(String subscriptionId) {
        return VERSION_KEY_PREFIX + "{" + clusterHashTag(subscriptionId) + "}" + sha256Hex(subscriptionId);
    }

    // SHA-256 is a JDK-guaranteed algorithm (Java Cryptography Architecture Standard Algorithm Names), so this can
    // never actually throw. Hex, not the raw digest bytes, because this key is a Java String, and hex keeps it to
    // characters any reasonable key serializer round-trips cleanly, rather than raw bytes that decode to arbitrary
    // code points.
    private static String sha256Hex(String s) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(s.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is a mandatory algorithm for every Java implementation", e);
        }
    }

    // Redis Cluster's own slot algorithm (CLUSTER-SPEC, "Keys hash tags"): the first '{', then the first '}' after
    // it; the whole key stands in for the tag when either brace is missing or none of the key sits between them.
    // Mirrored here, rather than pulled from a client library, because keeping it beside versionKey is what makes it
    // obvious the two must never drift apart.
    private static String clusterHashTag(String key) {
        int openBrace = key.indexOf('{');
        if (openBrace < 0) {
            return key;
        }
        int closeBrace = key.indexOf('}', openBrace + 1);
        if (closeBrace < 0 || closeBrace == openBrace + 1) {
            return key;
        }
        return key.substring(openBrace + 1, closeBrace);
    }

    @SuppressWarnings("unchecked")
    private static RedisSerializer<Object> conditionArgsSerializer(RedisOperations<String, String> redis) {
        RedisSerializer<Object> checkpointValueSerializer = (RedisSerializer<Object>) redis.getValueSerializer();
        return new RedisSerializer<Object>() {
            @Override
            public byte @Nullable [] serialize(@Nullable Object value) {
                // A write version arrives pre-encoded as plain decimal digits, passed through unchanged so the
                // scripts can compare it as a decimal string. Anything else is a checkpoint value, encoded the same way
                // opsForValue().set(..) would encode it.
                return value instanceof byte[] alreadyEncoded ? alreadyEncoded : checkpointValueSerializer.serialize(value);
            }

            @Override
            public Object deserialize(byte @Nullable [] bytes) {
                throw new UnsupportedOperationException(getClass().getName() + " only encodes script arguments, it never decodes a script result.");
            }
        };
    }

    @PreDestroy
    void shutdown() {
        this.shutdown = true;
    }
}
