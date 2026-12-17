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

import org.occurrent.subscription.api.blocking.Subscription;
import org.occurrent.subscription.blocking.durable.catchup.AbstractCatchupSubscriptionModel.LiveHandle;

import java.lang.reflect.Field;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Stands in for the future the handle of a replay under way waits on, completes {@link #asked} once a wait asks it,
 * and gives that wait until the handover completes the future it stands in for. A test then lets the handover go on
 * once a wait has asked the handle, instead of racing the slice the handle waits for.
 */
final class AskedLiveFuture extends CompletableFuture<Subscription> {
    private static final long LONGEST_WAIT_SECONDS = 10;

    final CompletableFuture<Void> asked = new CompletableFuture<>();
    private final CompletableFuture<Subscription> handedOver;

    private AskedLiveFuture(CompletableFuture<Subscription> handedOver) {
        this.handedOver = handedOver;
    }

    // Put in place of the live future of the handle of the replay that hands over on the calling thread, so called from
    // inside the live delegate's call of that handover
    static AskedLiveFuture standInForTheHandleOfTheHandoverOnThisThread() {
        try {
            Object attempt = ((ThreadLocal<?>) field(AbstractCatchupSubscriptionModel.class, "CURRENT_ATTEMPT").get(null)).get();
            if (attempt == null) {
                throw new AssertionError("No replay hands over on " + Thread.currentThread());
            }
            Object replay = field(attempt.getClass(), "replay").get(attempt);
            LiveHandle handle = (LiveHandle) field(replay.getClass(), "handle").get(replay);
            AskedLiveFuture standIn = new AskedLiveFuture(handle.live());
            field(LiveHandle.class, "live").set(handle, standIn);
            return standIn;
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Cannot stand in for the live future of the handle of the handover on " + Thread.currentThread(), e);
        }
    }

    @Override
    public Subscription get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
        asked.complete(null);
        return handedOver.get(LONGEST_WAIT_SECONDS, TimeUnit.SECONDS);
    }

    @Override
    public boolean isDone() {
        return handedOver.isDone();
    }

    private static Field field(Class<?> type, String name) throws NoSuchFieldException {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
