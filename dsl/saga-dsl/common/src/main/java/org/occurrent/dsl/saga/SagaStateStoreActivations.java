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

/**
 * The capability a {@link SagaStateStore} needs so that a saga set to apply its history without effects updates its
 * state from the history it replays without sending its commands again. The blocking {@code SagaRunnerConfig} and the
 * {@code @Saga} annotation turn that on, and it's off by default. The runner checks for this with {@code instanceof} on
 * the saga's store, like {@link SagaStateStoreSkippedInputs}, and only for a saga that has it on.
 * <p>
 * A saga's start point is the moment its subscription first hands over from replaying history to live delivery. An
 * event delivered before that, by the history read of a subscription model that says when its catch-ups begin and end,
 * is history. The saga applies it with {@link Saga#evolve} only. It calls neither {@link Saga#onStart} nor
 * {@link Saga#react}, so it dispatches no command and arms no timer. An event the catch-up delivers after its history
 * read, and every event after the start point, is live and runs as before.
 * <p>
 * The store records which side of the start point the saga is on, so a restart in the middle of the first replay goes
 * on applying it as history, and a restart after it never treats a replayed event as history again. The runner records
 * the saga live as soon as the history read of its first catch-up ends, on the saga's timer thread, so the catch-up goes
 * on without waiting for the store. The blocking {@code SagaSubscription.isLive()} returns {@code true} once that write
 * has returned. A restart before the write reached the store, after a crash for example, applies its catch-up as
 * history again, so every writer of the saga's events stays stopped until {@code isLive()} returns {@code true}. A saga
 * closed after the history read waits for that write, and on restart applies an event written while it was down with
 * its effects. A restart from a checkpoint
 * the subscription model stored before the end of that history read replays the rest of it as live, as every replay
 * was in 0.34.0. It records it with the
 * instances, so a new subscription id, or a store emptied of its instances and its activation together, starts from
 * history again.
 * <p>
 * Without this capability, or behind a subscription model that doesn't tell the runner when its catch-ups begin and
 * end, every delivery is live and a replay dispatches the commands of every event it applies, as in 0.34.0.
 * <p>
 * The runner sees only the store it is given, so a decorator around a store that implements this has to implement it
 * too and pass each call on.
 */
public interface SagaStateStoreActivations {

    /**
     * Which side of its start point a saga is on.
     */
    enum SagaActivation {
        /**
         * The saga has not handed over to live delivery yet, so an event a catch-up replays is history.
         */
        HISTORY,
        /**
         * The saga has handed over to live delivery, and every event it receives from now on is live.
         */
        LIVE
    }

    /**
     * The activation recorded for {@code subscriptionId}, recording one first when there is none. A store that holds no
     * instance records {@link SagaActivation#HISTORY}, since a saga that has applied nothing has no live delivery to
     * keep. A store that holds an instance records {@link SagaActivation#LIVE}, since that instance was written by a saga
     * that ran before the store recorded activations, and its catch-up may deliver events it owes commands for. When two
     * callers record at once, both return what the first recorded. A call that returns has made its write survive a
     * failover, as the writes of {@link SagaStateStoreSkippedInputs} do.
     * <p>
     * The runner calls it as the saga starts, and then on each poll of the saga's timers until the saga is live, so a
     * node learns that another one recorded it.
     *
     * @param subscriptionId the id the saga subscribes under
     * @return the activation recorded for {@code subscriptionId}
     */
    SagaActivation activate(String subscriptionId);

    /**
     * Records {@link SagaActivation#LIVE} for {@code subscriptionId}. The runner calls it when the history read of the
     * saga's first catch-up ends, and again on the next delivery or timer poll if that call failed, and a call that
     * returns has made its write survive a failover. Calling it again does nothing.
     *
     * @param subscriptionId the id the saga subscribes under
     */
    void goLive(String subscriptionId);
}
