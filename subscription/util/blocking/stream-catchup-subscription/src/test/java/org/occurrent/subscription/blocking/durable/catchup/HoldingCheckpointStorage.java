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
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;

/**
 * Once told to, the next save that matches waits for {@link #letTheHeldCallGo}, before it writes or after, and so does
 * the next read of a subscription. Records every save as it begins, and counts the deletes.
 */
final class HoldingCheckpointStorage extends InMemoryCheckpointStorage {
    private final AtomicReference<@Nullable BiPredicate<String, Checkpoint>> holds = new AtomicReference<>();
    private volatile boolean holdsAfterItWrites;
    private final AtomicReference<@Nullable String> holdsTheNextReadOf = new AtomicReference<>();
    final CountDownLatch aCallIsHeld = new CountDownLatch(1);
    final CountDownLatch letTheHeldCallGo = new CountDownLatch(1);
    final List<Checkpoint> saves = new CopyOnWriteArrayList<>();
    final AtomicInteger deletes = new AtomicInteger();

    void holdTheNextSave(BiPredicate<String, Checkpoint> which, boolean afterItWrites) {
        holdsAfterItWrites = afterItWrites;
        holds.set(which);
    }

    void holdTheNextReadOf(String subscriptionId) {
        holdsTheNextReadOf.set(subscriptionId);
    }

    @Override
    public @Nullable Checkpoint read(String subscriptionId) {
        String held = holdsTheNextReadOf.get();
        if (subscriptionId.equals(held) && holdsTheNextReadOf.compareAndSet(held, null)) {
            held();
        }
        return super.read(subscriptionId);
    }

    @Override
    public Checkpoint save(String subscriptionId, Checkpoint checkpoint, CheckpointWriteCondition condition) {
        saves.add(checkpoint);
        BiPredicate<String, Checkpoint> which = holds.get();
        if (which == null || !which.test(subscriptionId, checkpoint) || !holds.compareAndSet(which, null)) {
            return super.save(subscriptionId, checkpoint, condition);
        }
        if (!holdsAfterItWrites) {
            held();
            return super.save(subscriptionId, checkpoint, condition);
        }
        Checkpoint saved = super.save(subscriptionId, checkpoint, condition);
        held();
        return saved;
    }

    @Override
    public void delete(String subscriptionId) {
        deletes.incrementAndGet();
        super.delete(subscriptionId);
    }

    private void held() {
        aCallIsHeld.countDown();
        try {
            letTheHeldCallGo.await(15, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
