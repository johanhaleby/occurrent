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

package org.occurrent.subscription.blocking.durable.catchup;

import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.api.blocking.CheckpointWriteVersionSource;

import java.util.OptionalLong;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Answers no version, so every write is made as without a version source. Once told to, the next call for a
 * subscription waits for {@link #letTheHeldCallGo}.
 */
final class HoldingWriteVersionSource implements CheckpointWriteVersionSource {
    private final AtomicReference<@Nullable String> holdsTheNextCallFor = new AtomicReference<>();
    final CountDownLatch aCallIsHeld = new CountDownLatch(1);
    final CountDownLatch letTheHeldCallGo = new CountDownLatch(1);

    void holdTheNextCallFor(String subscriptionId) {
        holdsTheNextCallFor.set(subscriptionId);
    }

    @Override
    public OptionalLong writeVersion(String subscriptionId) {
        String held = holdsTheNextCallFor.get();
        if (subscriptionId.equals(held) && holdsTheNextCallFor.compareAndSet(held, null)) {
            aCallIsHeld.countDown();
            try {
                letTheHeldCallGo.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return OptionalLong.empty();
    }
}
