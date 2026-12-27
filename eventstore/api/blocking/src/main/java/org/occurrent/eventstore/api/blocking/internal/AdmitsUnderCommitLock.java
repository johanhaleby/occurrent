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

package org.occurrent.eventstore.api.blocking.internal;

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.Consumer;

/**
 * Internal, not part of the public API. A store listener that can take a commit while the store still holds the lock
 * it commits under, through {@link #admitUnderCommitLock(List)} and not through {@code accept}.
 * <p>
 * The store recognizes only an instance of this type. A method reference or a lambda that wraps one is an ordinary
 * listener to the store.
 */
@NullMarked
public interface AdmitsUnderCommitLock extends Consumer<List<CloudEvent>> {

    /**
     * Called by the store for each commit while it holds the lock it commits under, so before the write returns, and
     * the writer gets what this throws. It runs no user code and never waits on another thread. It returns
     * {@code null} once it has admitted the commit. Otherwise it returns the delivery of the commit, which the store
     * runs once the lock is released, in commit order, in place of calling {@code accept} with the commit.
     */
    @Nullable Runnable admitUnderCommitLock(List<CloudEvent> cloudEvents);
}
