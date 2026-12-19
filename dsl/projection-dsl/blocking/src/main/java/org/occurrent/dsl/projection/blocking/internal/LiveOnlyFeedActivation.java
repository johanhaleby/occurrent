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

package org.occurrent.dsl.projection.blocking.internal;

import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static java.util.Objects.requireNonNull;

/**
 * The Spring starter's activation of one live-only registration. The feed attaches its drain and stop
 * operations once it has installed that registration.
 */
public final class LiveOnlyFeedActivation implements CatchUpWanted.PublicationGuard {
    private final BooleanSupplier contextOpen;
    private final CatchUpWanted.@Nullable PublicationGuard publicationGuard;
    private final AtomicReference<@Nullable Registration> registered = new AtomicReference<>();
    private volatile boolean cancelled;

    public LiveOnlyFeedActivation(BooleanSupplier contextOpen) {
        this(contextOpen, null);
    }

    /**
     * @param publicationGuard Publishes the registration in the same step as it checks whether the context is closing,
     *                         see {@link CatchUpWanted.PublicationGuard}. {@code null} publishes it without a check.
     */
    public LiveOnlyFeedActivation(BooleanSupplier contextOpen, CatchUpWanted.@Nullable PublicationGuard publicationGuard) {
        this.contextOpen = requireNonNull(contextOpen, "contextOpen cannot be null");
        this.publicationGuard = publicationGuard;
    }

    @Override
    public void publish(Runnable publish, Runnable stopIfClosing) {
        if (publicationGuard == null) {
            publish.run();
        } else {
            publicationGuard.publish(publish, stopIfClosing);
        }
    }

    public void attach(BooleanSupplier goLive, Runnable stop) {
        registered.set(new Registration(goLive, stop));
        if (!isWanted()) {
            cancel();
        }
    }

    public boolean isWanted() {
        return !cancelled && contextOpen.getAsBoolean();
    }

    public boolean goLive() {
        Registration registration = registered.get();
        return registration != null && isWanted() && registration.goLive().getAsBoolean();
    }

    public void cancel() {
        cancelled = true;
        CatchUpWanted.withdraw(this);
        Registration registration = registered.getAndSet(null);
        if (registration != null) {
            registration.stop().run();
        }
    }

    private record Registration(BooleanSupplier goLive, Runnable stop) {
    }
}
