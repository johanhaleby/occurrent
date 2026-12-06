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

package org.occurrent.broker.rabbitmq.blocking.internal;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Holds a RabbitMQ source's poll back until its build has decided about it. A source starts its poll before it calls
 * {@code liveFeedReady()}, and the poll waits here, so nothing is consumed before that call was accepted. The build
 * admits the source right after the call returned, or abandons it when the attempt failed. The first decision is
 * final, and a later one changes nothing.
 * <p>
 * Internal, not API.
 */
public final class RabbitMqAdmissionGate {

    private enum State {PENDING, ADMITTED, ABANDONED}

    // A ReentrantLock rather than a monitor, so a virtual thread waiting here doesn't pin its carrier
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition decided = lock.newCondition();
    private volatile State state;

    private RabbitMqAdmissionGate(State state) {
        this.state = state;
    }

    /**
     * A gate the build has not decided about yet.
     */
    public static RabbitMqAdmissionGate pending() {
        return new RabbitMqAdmissionGate(State.PENDING);
    }

    /**
     * A gate that is already admitted, for a source that is not made by a build and so has no ready to wait for.
     */
    public static RabbitMqAdmissionGate admitted() {
        return new RabbitMqAdmissionGate(State.ADMITTED);
    }

    /**
     * Waits until the build has decided, and returns {@code true} when it admitted the source. Returns {@code false}
     * when it abandoned the source, or when the calling thread is interrupted while it waits. An interrupt counts as
     * abandoned for this call only, and the interrupt status of the thread is set again.
     */
    public boolean awaitDecision() {
        State current = state;
        if (current != State.PENDING) {
            return current == State.ADMITTED;
        }
        lock.lock();
        try {
            while (state == State.PENDING) {
                try {
                    decided.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            return state == State.ADMITTED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Lets the poll go on and consume. Changes nothing when the gate was already decided. Throws nothing of its own.
     */
    public void admit() {
        decide(State.ADMITTED);
    }

    /**
     * Ends a waiting poll without consuming, and every later one. Changes nothing when the gate was already decided.
     * Throws nothing of its own.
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
