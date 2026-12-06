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

package org.occurrent.broker.kafka.blocking.internal;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Holds a Kafka source's consume loop back until its build has decided about it. A source starts its loop thread
 * before it calls {@code liveFeedReady()}, and the loop waits here before its first poll, so the consumer polls
 * nothing before that call was accepted. The build admits the source right after the call returned, or abandons it
 * when the build failed. The first decision is final, and a later one changes nothing.
 * <p>
 * Internal, not API.
 */
public final class KafkaAdmissionGate {

    private enum State {PENDING, ADMITTED, ABANDONED}

    // A ReentrantLock rather than a monitor, so a virtual thread waiting here doesn't pin its carrier
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition decided = lock.newCondition();
    private volatile State state = State.PENDING;

    /**
     * A gate the build has not decided about yet.
     */
    public static KafkaAdmissionGate pending() {
        return new KafkaAdmissionGate();
    }

    private KafkaAdmissionGate() {
    }

    /**
     * Waits until the build has decided, and returns {@code true} when it admitted the source and {@code false} when
     * it abandoned it. An interrupt does not end the wait, since the loop has no later poll to try again at, and
     * every build decides. A thread interrupted before or during the wait returns with its interrupt status set.
     */
    public boolean awaitDecision() {
        State current = state;
        if (current != State.PENDING) {
            return current == State.ADMITTED;
        }
        lock.lock();
        try {
            while (state == State.PENDING) {
                decided.awaitUninterruptibly();
            }
            return state == State.ADMITTED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Lets the loop go on and poll. Changes nothing when the gate was already decided. Throws nothing of its own.
     */
    public void admit() {
        decide(State.ADMITTED);
    }

    /**
     * Ends a waiting loop without a poll, and a loop that reaches the gate later. Changes nothing when the gate was
     * already decided. Throws nothing of its own.
     */
    public void abandon() {
        decide(State.ABANDONED);
    }

    /**
     * @return {@code true} once the build admitted the source.
     */
    public boolean isAdmitted() {
        return state == State.ADMITTED;
    }

    /**
     * @return {@code true} while a thread is waiting in {@link #awaitDecision()}.
     */
    public boolean hasWaitingThread() {
        lock.lock();
        try {
            return lock.hasWaiters(decided);
        } finally {
            lock.unlock();
        }
    }

    private void decide(State decision) {
        lock.lock();
        try {
            if (state == State.PENDING) {
                state = decision;
                decided.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }
}
