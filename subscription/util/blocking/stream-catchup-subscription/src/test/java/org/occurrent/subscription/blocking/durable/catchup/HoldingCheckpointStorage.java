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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;

/**
 * Once told to, the next save that matches waits for {@link #letTheHeldCallGo}, before it writes or after, and so does
 * the next read of a subscription. The next save that matches can instead return a checkpoint whose string form waits
 * the first time a given method reads it. Every save that matches can fail. Records every save as it begins, and counts
 * the deletes and the failed saves.
 */
final class HoldingCheckpointStorage extends InMemoryCheckpointStorage {
    private final AtomicReference<@Nullable BiPredicate<String, Checkpoint>> holds = new AtomicReference<>();
    private volatile boolean holdsAfterItWrites;
    private final AtomicReference<@Nullable String> holdsTheNextReadOf = new AtomicReference<>();
    final CountDownLatch aCallIsHeld = new CountDownLatch(1);
    final CountDownLatch letTheHeldCallGo = new CountDownLatch(1);
    final List<Checkpoint> saves = new CopyOnWriteArrayList<>();
    final AtomicInteger deletes = new AtomicInteger();
    private final AtomicReference<@Nullable BiPredicate<String, Checkpoint>> holdsTheStringOf = new AtomicReference<>();
    private volatile String holdsTheStringReadIn = "";
    private volatile BiPredicate<String, Checkpoint> fails = (subscriptionId, checkpoint) -> false;
    final AtomicInteger failedSaves = new AtomicInteger();

    void holdTheNextSave(BiPredicate<String, Checkpoint> which, boolean afterItWrites) {
        holdsAfterItWrites = afterItWrites;
        holds.set(which);
    }

    void holdTheStringOfTheNextSaveReadIn(BiPredicate<String, Checkpoint> which, String methodName) {
        holdsTheStringReadIn = methodName;
        holdsTheStringOf.set(which);
    }

    void failEverySave(BiPredicate<String, Checkpoint> which) {
        fails = which;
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
        if (fails.test(subscriptionId, checkpoint)) {
            failedSaves.incrementAndGet();
            throw new IllegalStateException("storage refuses the save of " + checkpoint.asString());
        }
        BiPredicate<String, Checkpoint> holdsTheString = holdsTheStringOf.get();
        if (holdsTheString != null && holdsTheString.test(subscriptionId, checkpoint) && holdsTheStringOf.compareAndSet(holdsTheString, null)) {
            return new StringHeldIn(super.save(subscriptionId, checkpoint, condition), holdsTheStringReadIn);
        }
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

    // Waits once when methodName is on the stack as the string form is read
    private final class StringHeldIn implements Checkpoint {
        private final Checkpoint saved;
        private final String methodName;
        private final AtomicBoolean held = new AtomicBoolean();

        private StringHeldIn(Checkpoint saved, String methodName) {
            this.saved = saved;
            this.methodName = methodName;
        }

        @Override
        public String asString() {
            if (!held.get() && StackWalker.getInstance().walk(frames -> frames.anyMatch(frame -> frame.getMethodName().equals(methodName))) && held.compareAndSet(false, true)) {
                held();
            }
            return saved.asString();
        }

        @Override
        public String toString() {
            return saved.toString();
        }
    }
}
