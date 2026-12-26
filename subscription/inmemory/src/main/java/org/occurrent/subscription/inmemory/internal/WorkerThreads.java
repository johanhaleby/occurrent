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

package org.occurrent.subscription.inmemory.internal;

/**
 * Creates the thread that one in-memory subscription runs on. The subscription model starts the thread it gets back.
 * A test supplies its own to delay a worker or to wait for it to end.
 */
@FunctionalInterface
public interface WorkerThreads {

    /**
     * @param subscriptionId The id of the subscription the thread will run
     * @param worker         What the thread must run
     * @return A thread that is not started yet
     */
    Thread newWorker(String subscriptionId, Runnable worker);

    /**
     * One platform thread per subscription, named after it and not a daemon.
     */
    static WorkerThreads platform() {
        return (subscriptionId, worker) -> {
            Thread thread = new Thread(worker, "occurrent-in-memory-subscription-" + subscriptionId);
            thread.setDaemon(false);
            return thread;
        };
    }
}
