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

package org.occurrent.dsl.saga;

import org.jspecify.annotations.Nullable;
import org.occurrent.dsl.saga.codec.StoredSaga;

import java.util.List;
import java.util.Optional;

/**
 * The capability a {@link SagaStateStore} needs for quarantine and for an event that arrives before its instance
 * starts. A quarantined instance records here every input it skips, together with the skipped event, and a release
 * replays those events and deletes the records. The runner checks for this with {@code instanceof} on the saga's store,
 * the way {@link SagaInstances} checks for {@link SagaStateStoreQueries}, and refuses to start a saga when its store does
 * not implement it, unless the saga turns off both quarantine, which is on by default, and keeping the events that reach
 * an instance before its start event, which is off by default.
 * <p>
 * A store persists the {@link SkippedInput#event() event} of a record with it and returns it from
 * {@link #findSkippedInputs(String, String, int)}, for a release to replay. A release converts the event again, so a
 * store returns the event as it was delivered, with the same attributes, the same data class, the same values of the
 * same Java classes at any depth, the same bytes, and the extensions with the same values and the same classes. The one
 * exception is an extension that is a {@code Number} of a class the store can't hold as that class, such as an
 * {@code AtomicLong}. A store hands back a subclass of {@code BigInteger} or {@code BigDecimal} as a plain
 * {@code BigInteger} or {@code BigDecimal} with its value, and a {@code BigDecimal} keeps its scale. It hands back any
 * other such number as a {@code Long} when the decimal its {@code toString} writes is an integer that fits in one, and
 * otherwise as a {@code BigDecimal} with the value and scale of that decimal. When {@code toString} doesn't write a
 * decimal, as for {@code NaN} or an infinity, the store hands back its {@code doubleValue} as a {@code Double}. A store
 * may log a warning that names both classes, never the value, and then only for an input it writes the record of. A
 * store that writes in a transaction of the caller's may log it before the caller commits, so a rollback can leave a
 * warning for a record that was never kept. A call that throws may log none, even when the record was written. A map or
 * a list inside the data may come back as another implementation of {@code Map} or {@code List}. A store that can't
 * hold the data that way may hold its bytes instead, and then returns a {@code JsonCloudEventData} read from those
 * bytes with the same JSON value for data that was one, and a {@code BytesCloudEventData} with the same bytes for data
 * of any other class. A number in the JSON keeps its value but not always its node class, so {@code 1.10} may come back
 * as {@code 1.1}. The saga keeps no other copy of a skipped event.
 * <p>
 * Every write of a record is one of the three {@code compareAndSave} methods here, and each writes the instance and its
 * records together, in one atomic write. The instance is saved only when its stored version is the expected one, and
 * when it is not, the method returns {@code false} and writes nothing at all, neither the instance nor a record. So the
 * records under a quarantine id change only in a write that also changes the version of the instance. A release reads
 * the instance and its first record with {@link #findWithFirstSkippedInput(String)}, or with
 * {@link #findWithFirstSkippedInputKey(String)} when that read failed, and every write it makes for them expects the
 * version that read returned, so a write that wins was made on the records the read saw.
 * <p>
 * A call that returns normally has made its write survive a failover, because the executor acknowledges the input right
 * after it. On a replicated database that means the write is on a majority of the members, in their journals, before
 * the call returns. The reads of the store, those here and those of {@link SagaStateStore}, return only writes that
 * survive a failover, so the executor never acknowledges an input because it read a write that a failover can roll back.
 * A read can still miss a write acknowledged before it, such as on a new primary right after a failover, except where
 * {@link SagaStateStore#find(String)} says it can't. The executor acts on any other read through a compare-and-set,
 * which a read that missed a write loses, or on the next poll.
 * Inside a transaction the caller opened, the three methods and {@link SagaStateStore#delete(String)}
 * are atomic through that transaction, and the write concern of its commit decides whether the write survives a
 * failover.
 * <p>
 * Two reads can each miss a different write, so a read of the records made after a read of the instance can return
 * a record that a later version of the instance deleted, or miss one it recorded. A release would then send the
 * commands of a record another release applied already, and when that replay fails, quarantine the instance again on a
 * record that is gone, with a compare-and-set on the version it read that still wins. So
 * {@link #findWithFirstSkippedInput(String)} and {@link #findWithFirstSkippedInputKey(String)} return the instance and
 * its first record as one write left them, and a release reads them with nothing else.
 * <p>
 * A store that implements this removes, in {@link SagaStateStore#delete(String)}, the records under the quarantine id of
 * the instance it deletes, in the same atomic write as the instance. It has to persist the quarantine id and the skip
 * count of an instance, which are fields of the {@link StoredSaga} it is given. A store
 * that keeps that {@code StoredSaga} as it is does so already, while a store that maps each field to a column of its own
 * has to add both. {@link org.occurrent.dsl.saga.codec.SagaCodec} refuses to read an instance stored as quarantined
 * without either of them.
 * <p>
 * The runner sees only the store it is given, so a decorator around a store that implements this has to implement it
 * too and pass each call on. A saga with a decorator that does not refuses to start, as above.
 * <p>
 * The interface takes no state type parameter, since its members take an instance as a {@link StoredSaga}, which holds
 * the state encoded already.
 * <p>
 * When the saga keeps the events that reach an instance before its start event, an instance that has not started keeps
 * here every other event it receives, under
 * {@link #HOLD_ID} in place of a quarantine id, with the same methods and under the same rules. The source acknowledges
 * such an event only once its record is written. Once the start event is applied, the runner applies the records of
 * each stream in stream version order and deletes each with {@link #compareAndSaveReplayed}.
 * While such an instance is quarantined, a new event goes under its quarantine id instead, and a release applies those
 * in the order they arrived, after the ones under {@link #HOLD_ID}.
 * {@link SagaStateStore#delete(String)} removes the records under {@link #HOLD_ID} of the instance it deletes too, in the
 * same atomic write as the instance.
 */
public interface SagaStateStoreSkippedInputs {

    /**
     * The id the records of an instance that has not started are written under, in place of a quarantine id. A
     * quarantine id is a UUID, so the two never meet.
     */
    String HOLD_ID = "held";

    /**
     * Throws when the store cannot write the three {@code compareAndSave} methods below atomically in the database it is
     * connected to. The runner calls it when it starts a saga, before the saga receives its first input. With quarantine
     * on, or with the saga keeping the events that reach an instance before its start event, a throw refuses the saga,
     * so a store that cannot write them fails at startup rather than when an instance is first quarantined or first
     * holds an event, see {@link #HOLD_ID}. With both off the saga starts anyway, unless
     * {@link #holdsEventsBeforeTheStart()} answers {@code true}, and the delivery of an input that an
     * instance quarantined earlier has to record as skipped fails, so the input is delivered again. An input it needs no record
     * for, such as a redelivery of one it applied before it was quarantined, is skipped and acknowledged.
     * {@code SagaSubscription.release(sagaId)}
     * then throws before it reads or writes anything, and the timer poller replays nothing, so an instance marked
     * releasing stays as it is and no command of a replayed input is dispatched. A store that can does nothing.
     *
     * @throws IllegalStateException when the store cannot write a transition atomically, with a message that says how
     *                               to run the saga anyway
     */
    void requireAtomicTransitions();

    /**
     * Whether the store holds a record under {@link #HOLD_ID} of any instance, started, not started or quarantined.
     * The runner asks only a store whose {@link #requireAtomicTransitions()} throws, when it starts a saga with
     * quarantine and keeping both off, and refuses the saga when the answer is {@code true}. Such a store never applies
     * a held event, and the event was acknowledged when its record was written, so the instance would go on without
     * it. A store that cannot write atomically writes no such record, so one it holds came from a store that can, such
     * as data restored from a MongoDB replica set onto a standalone server.
     * <p>
     * A store that always writes atomically can answer {@code false}, since the runner never asks it, and so can a
     * store that keeps no record. A store that may be unable to write atomically answers from what it holds. A
     * decorator passes the call on to the store it wraps, as it does {@link #requireAtomicTransitions()}. There is no
     * default, so that a decorator cannot answer {@code false} for a store that holds such records.
     */
    boolean holdsEventsBeforeTheStart();

    /**
     * The ids of instances that are releasing, in ascending id order, strictly after {@code after} and at most
     * {@code limit} of them. A releasing instance is {@link SagaStatus#QUARANTINED} and its failure record has
     * {@link SagaFailure#releasedAt()} set. The timer poller asks for them on every poll and goes on with their
     * release, which is what retries an input that failed during a release and what resumes a release a crash
     * interrupted.
     * <p>
     * The poller passes the last id of the previous page as {@code after}, and {@code null} to start over. That is
     * what gives every releasing instance a turn however many sit at the front. A store that ignores {@code after}
     * can return the same first ids on every poll, and the instances behind them never get continued.
     *
     * @param after only ids greater than {@code after} are returned, or all of them when {@code null}
     * @param limit how many ids to return at most, at least 1
     */
    List<String> findReleasingSagaIds(@Nullable String after, int limit);

    /**
     * The first {@code limit} records under the quarantine {@code quarantineId} of {@code sagaId}, in
     * {@link SkippedInput#ORDER}, by {@code seq} and then by {@code key}. Records under any other quarantine id are left
     * out.
     * <p>
     * No two records a skip wrote share a {@code seq}. A skip raises the instance's
     * {@link SagaEnvelope#quarantineSkipCount()} in the write that records the input, with the count it read as the
     * record's {@code seq}. A skip of a key that has a record already leaves that record as it is, so its count goes
     * unused and leaves a gap in the numbers. The order by {@code key} keeps the order the same on every read.
     * <p>
     * A release tells one record from another by its quarantine id, {@code seq} and {@code key}, and never compares
     * events. So a read can return a new event every time, decoded or copied, even though a byte array in it never
     * equals the byte array of an earlier read.
     *
     * @param limit how many records to return at most, at least 1
     */
    List<SkippedInput> findSkippedInputs(String sagaId, String quarantineId, int limit);

    /**
     * As {@link #findSkippedInputs(String, String, int)}, but with only the {@code seq} and {@code key} of each record,
     * and without reading its event. The runner picks the record an instance folds next from what it held before it
     * started this way, and reads that record alone with {@link #findSkippedInput(String, String, String)}. So a record
     * whose event no longer decodes, such as one whose chunks are missing, is charged with its own failure, and the
     * records ahead of it still fold.
     * <p>
     * The default reads the records with their events, which suits a store whose records always decode. A store whose
     * records can fail to decode reads only the two, and a decorator passes the call on.
     *
     * @param limit how many records to return at most, at least 1
     */
    default List<StoredSagaWithFirstSkippedInputKey.RecordKey> findSkippedInputKeys(String sagaId, String quarantineId, int limit) {
        return findSkippedInputs(sagaId, quarantineId, limit).stream().map(StoredSagaWithFirstSkippedInputKey.RecordKey::of).toList();
    }

    /**
     * The record of {@code key} under the quarantine {@code quarantineId} of {@code sagaId}, with its event, or empty
     * when there is none. Records under any other quarantine id are left out. Reading it reads no other record, so an
     * event of another record that no longer decodes doesn't fail it.
     * <p>
     * The default reads every record under {@code quarantineId} with its event, which suits a store whose records
     * always decode. A store whose records can fail to decode reads the one record, and a decorator passes the call on.
     */
    default Optional<SkippedInput> findSkippedInput(String sagaId, String quarantineId, String key) {
        return findSkippedInputs(sagaId, quarantineId, Integer.MAX_VALUE).stream().filter(record -> record.key().equals(key)).findFirst();
    }

    /**
     * The whole instance {@code sagaId} and the first record under its quarantine id, in {@link SkippedInput#ORDER},
     * as one write left them. The record is the one {@link #findSkippedInputs(String, String, int)} would have returned
     * first at the moment the instance had the version this returns, and {@code null} when the instance had no quarantine
     * id or no record under it then. A read of the instance and a read of the records made one after the other don't
     * give that, see the class javadoc.
     * <p>
     * An empty result holds every write acknowledged before the call started, under the rule of
     * {@link SagaStateStore#find(String)}. An instance this returns can be older than the one stored, and the release
     * acts on it through a compare-and-set on its version. The record never comes from another moment than the instance.
     * <p>
     * A store that can't read the two from one moment where it is called throws a {@link SagaReadRefusedException}
     * instead, before it reads anything. {@code SpringMongoSagaStateStore} throws one inside a MongoDB transaction of the
     * caller's, so a release runs outside one.
     *
     * @return the instance and its first record, or empty when the store does not hold the instance
     * @throws SagaReadRefusedException when the store can't read the two from one moment where it is called
     */
    Optional<StoredSagaWithFirstSkippedInput> findWithFirstSkippedInput(String sagaId);

    /**
     * As {@link #findWithFirstSkippedInput(String)}, under the same rules, but with only the {@code seq} and {@code key}
     * of the first record, and without reading its event. A release reads this when the read with the event failed,
     * such as on a record whose event no longer decodes or a state a replay saved that no longer does, so it can count
     * the failure against the budget of that record, or end the quarantine when no record is left. So the store decodes
     * nothing of the record but the two, and may leave out the state of the instance, since the release decodes the
     * instance without it.
     *
     * @return the instance and the {@code seq} and {@code key} of its first record, or empty when the store does not
     * hold the instance
     * @throws SagaReadRefusedException when the store can't read the two from one moment where it is called
     */
    Optional<StoredSagaWithFirstSkippedInputKey> findWithFirstSkippedInputKey(String sagaId);

    /**
     * Save {@code saga} and record that the quarantined instance skipped {@code input}, in one atomic write.
     * {@code saga} holds no state, and is saved under the rule of
     * {@link SagaStateStore#compareAndSaveWithoutState(StoredSaga, long)}, which leaves the stored state where it is.
     * {@code input} is recorded with its event under the quarantine {@code quarantineId}. A record of the same key under
     * that quarantine id is kept as it is, with its {@code seq} and event. The write that quarantines an instance uses
     * this method too, and records the input the instance was quarantined on, whose {@code expectedVersion} can be
     * {@code 0} for an instance the store does not hold yet.
     * <p>
     * A store whose writes have a size limit splits a record that goes over it, so that data of any class and any size
     * is recorded. {@code SpringMongoSagaStateStore} finds out whether it can hold the data with a round trip, encoding
     * the record to BSON, decoding it and reading the event back the way a release does, and writes the copy it checked.
     * A store holds a copy of the event that shares no byte array, map or list with {@code input}, so a change to
     * {@code input} after the check doesn't reach the record. A store throws an
     * {@link IllegalStateException} for an input it can't hold even so, such as one whose extension doesn't come back as
     * the same value, before it writes anything, so the instance and its records stay as they were.
     *
     * @return {@code true} when both are written, {@code false} when the stored version is not {@code expectedVersion},
     * and then neither is written
     */
    boolean compareAndSaveSkipped(StoredSaga saga, long expectedVersion, String quarantineId, SkippedInput input);

    /**
     * Save the whole {@code saga}, under the rule of {@link SagaStateStore#compareAndSave(StoredSaga, long)}, and delete
     * the record of {@code replayed}'s key under the quarantine {@code quarantineId}, in one atomic write. When
     * {@code saga} is completed, the write deletes every record under {@code quarantineId} instead, since a completed
     * instance replays nothing more. Both are written only while that key has a record with {@code replayed}'s
     * {@code seq}. A key with no record, or with a record of another {@code seq}, means another release applied
     * {@code replayed} already, so writing the instance would apply it a second time, and completing it would delete
     * records no release applied. A release calls this for every record it applies, and with {@code saga} one version
     * up and nothing else changed for a record the instance applied already.
     * <p>
     * {@code replayed} is the {@code seq} and {@code key} of the record alone, so the store reads no event to delete it.
     * The runner deletes a held record the instance applied already this way before it reads its event, so a record
     * whose event no longer decodes, such as one whose chunks are missing, is deleted rather than failing every
     * attempt to apply the held records, by a delivery or by a release.
     *
     * @return {@code true} when the instance is written and the records deleted, {@code false} when the stored version
     * is not {@code expectedVersion} or the record is gone, and then nothing is written or deleted
     */
    boolean compareAndSaveReplayed(StoredSaga saga, long expectedVersion, String quarantineId, StoredSagaWithFirstSkippedInputKey.RecordKey replayed);

    /**
     * Save {@code saga} and delete every record under the quarantine {@code quarantineId} of its saga id, in one atomic
     * write. {@code saga} holds no state, and is saved under the rule of
     * {@link SagaStateStore#compareAndSaveWithoutState(StoredSaga, long)}, which leaves the stored state where it is,
     * since ending a quarantine changes nothing of the state. So a release ends it on an instance whose state no longer
     * decodes too. A release calls this when it turns the instance active after {@link #findWithFirstSkippedInput(String)}
     * or {@link #findWithFirstSkippedInputKey(String)} returned no record. A replayed record that completes the instance
     * goes through {@link #compareAndSaveReplayed} instead.
     * <p>
     * The write takes place only while no record is under {@code quarantineId}. The store checks inside the atomic
     * write, against every record written before it, so the write never deletes an input the instance skipped and never
     * applied, whatever the read the release made before it returned.
     *
     * @return {@code true} when the instance is written, {@code false} when the stored version is not
     * {@code expectedVersion} or a record is under {@code quarantineId}, and then nothing is written or deleted
     */
    boolean compareAndSaveQuarantineEnded(StoredSaga saga, long expectedVersion, String quarantineId);

    /**
     * Whether the store can write {@code candidate}, the whole instance as a write the saga is about to make leaves it.
     * A live input asks on every compare-and-set attempt, before that attempt dispatches its commands. When the answer
     * is {@code false}, that attempt dispatches nothing and the input fails like any other failing input, while an
     * earlier attempt can have dispatched its commands already and then lost its compare-and-set, see {@code SagaRunner}. A live
     * input that fails asks it too before a failure record that inserts the instance. A release asks before every write it makes that writes the whole instance, and asks
     * {@link #fitsWithoutState(StoredSaga, long)} before every write that leaves the stored state where it is. For the
     * write that applies a record, the release asks before it dispatches the record's commands. When that write fails after them, the commands went out for an input the
     * instance never applied, and every later attempt sends them again. When the answer is {@code false}, that attempt
     * dispatches nothing, while an earlier attempt can have dispatched the record's commands already with a write
     * that then lost to another writer, and the release quarantines the instance again on the record, with the stream versions it applied trimmed
     * to the reorder window, or writes nothing when the store cannot take that either, see
     * {@code SagaSubscription.release(sagaId)}.
     * <p>
     * A store whose writes have a size limit answers {@code false} for an instance whose write would go over it. A store
     * with no limit answers {@code true} to every instance, as {@link InMemorySagaStateStore} does. A store with a limit
     * that answers {@code true} anyway makes a live input or a release dispatch the commands of an input whose write the
     * store then refuses, on every attempt. A release calls this outside a transaction, so an answer that depends on a
     * read of the database can be out of date when the write runs. A store that reads has to make the write a lost
     * compare-and-set when the stored instance no longer holds what the answer read, so an out of date answer never
     * dispatches the commands of a write the store then refuses as too large.
     */
    boolean fits(StoredSaga candidate);

    /**
     * Whether the store can write {@code saga} under the rule of
     * {@link SagaStateStore#compareAndSaveWithoutState(StoredSaga, long)}, which leaves the stored state where it is, on
     * the instance stored with {@code expectedVersion}. The answer is the one {@link #fits(StoredSaga)} gives for the
     * stored instance with the fields that write sets replaced by those of {@code saga}. A release asks before every
     * write it makes without the state, the one that starts it, the failure record, the one that quarantines the
     * instance again and the one that ends the quarantine. A live input that fails asks before its failure record, the
     * write that lists it as pending and the write that quarantines the instance, unless that write inserts the
     * instance, which it asks {@link #fits(StoredSaga)} about instead.
     * <p>
     * The store measures the instance as it holds it and decodes nothing of it, so an instance whose state no longer
     * decodes gets an answer too. A release asks this after a read of the instance failed, such as on a state that no
     * longer decodes, and a check that decoded the state would fail the same way. The failure would then never count
     * against the budget of its record, and a release with no record left would never end. An instance the store does
     * not hold, or holds with another version than {@code expectedVersion}, fits, since the compare-and-set refuses the
     * write anyway.
     * <p>
     * The answer depends on a read of the database, which a release makes outside a transaction. A store with no size
     * limit answers {@code true} without reading, as {@link InMemorySagaStateStore} does.
     *
     * @param saga            the instance without its state, as the write would be given it
     * @param expectedVersion the version the write expects
     */
    boolean fitsWithoutState(StoredSaga saga, long expectedVersion);
}
