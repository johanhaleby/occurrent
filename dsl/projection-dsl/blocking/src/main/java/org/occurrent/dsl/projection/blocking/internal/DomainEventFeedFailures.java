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
import org.occurrent.dsl.projection.blocking.DomainEventFeed;

import java.util.Objects;
import java.util.function.Function;

/**
 * Internal, not part of the public API. Answers the failure that makes a {@link DomainEventFeed} refuse every event,
 * for the Spring Boot starter's {@code PushCatchupStatus}, without a public method on the feed that only the starter
 * calls.
 */
public final class DomainEventFeedFailures {

    // Set once, by the static initializer of DomainEventFeed, which has run by the time anyone holds a feed to ask about
    private static volatile @Nullable Function<DomainEventFeed<?>, @Nullable Throwable> reader;

    private DomainEventFeedFailures() {
    }

    /**
     * Sets how a feed's failure is read, for the static initializer of {@link DomainEventFeed}. Throws when it is
     * already set, so no later call can replace it.
     */
    public static synchronized void readWith(Function<DomainEventFeed<?>, @Nullable Throwable> reader) {
        Objects.requireNonNull(reader, "reader cannot be null");
        if (DomainEventFeedFailures.reader != null) {
            throw new IllegalStateException("How a DomainEventFeed failure is read is already set");
        }
        DomainEventFeedFailures.reader = reader;
    }

    /**
     * @return the failure that made {@code feed} refuse every event, the one decided first when more than one attempt
     * failed, or {@code null} while {@link DomainEventFeed#refusesPermanently()} answers {@code false}
     */
    public static @Nullable Throwable permanentFailure(DomainEventFeed<?> feed) {
        Objects.requireNonNull(feed, "feed cannot be null");
        return Objects.requireNonNull(reader, "DomainEventFeed is not initialized").apply(feed);
    }
}
