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

import java.util.Spliterator;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * Internal, not part of the public API. Marks, on the calling thread, that a store's overridable history read is being
 * made for a {@link CompleteHistoryReads} caller, so the store's own read turns partial results off. The mark is set
 * while the read runs and for every call the returned stream makes into the stream the read returned, since an
 * override can defer its call to the store until that stream is built, sized or traversed. A read made on another
 * thread is not marked and gets the store's own options.
 */
@NullMarked
public final class CompleteHistoryRead {

    private final ThreadLocal<Boolean> active = ThreadLocal.withInitial(() -> false);

    /**
     * @return {@code true} if the calling thread is inside {@link #around(Supplier)}, or inside a call the stream it
     * returned makes into the stream {@code read} returned.
     */
    public boolean isActive() {
        return active.get();
    }

    /**
     * Runs {@code read} with the mark set, and returns its stream with the mark set around every call into it.
     * Closing the returned stream closes the stream {@code read} returned. If building the returned stream fails after
     * {@code read} returned its stream, that stream is closed under the mark and the original failure is rethrown,
     * with any failure from the close added as suppressed unless it is the same instance, since no caller ever receives a stream to close.
     */
    public Stream<CloudEvent> around(Supplier<Stream<CloudEvent>> read) {
        Stream<CloudEvent> stream = marked(read);
        try {
            Spliterator<CloudEvent> spliterator = marked(stream::spliterator);
            return StreamSupport.stream(new Marked(spliterator), false).onClose(() -> closeSource(stream));
        } catch (Throwable failure) {
            try {
                closeSource(stream);
            } catch (Throwable closeFailure) {
                // addSuppressed throws IllegalArgumentException for the failure itself, and an override can throw one cached exception from both calls
                if (closeFailure != failure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            throw failure;
        }
    }

    private void closeSource(Stream<CloudEvent> stream) {
        marked(() -> {
            stream.close();
            return null;
        });
    }

    private <T> T marked(Supplier<T> call) {
        boolean previous = active.get();
        active.set(true);
        try {
            return call.get();
        } finally {
            if (previous) {
                active.set(true);
            } else {
                active.remove();
            }
        }
    }

    private final class Marked implements Spliterator<CloudEvent> {
        private final Spliterator<CloudEvent> delegate;

        private Marked(Spliterator<CloudEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean tryAdvance(Consumer<? super CloudEvent> action) {
            return marked(() -> delegate.tryAdvance(action));
        }

        @Override
        public void forEachRemaining(Consumer<? super CloudEvent> action) {
            marked(() -> {
                delegate.forEachRemaining(action);
                return null;
            });
        }

        @Override
        public @Nullable Spliterator<CloudEvent> trySplit() {
            return null;
        }

        @Override
        public long estimateSize() {
            return marked(delegate::estimateSize);
        }

        @Override
        public long getExactSizeIfKnown() {
            return marked(delegate::getExactSizeIfKnown);
        }

        // A sorted spliterator has to supply its comparator, which this wrapper does not
        @Override
        public int characteristics() {
            return marked(delegate::characteristics) & ~Spliterator.SORTED;
        }
    }
}
