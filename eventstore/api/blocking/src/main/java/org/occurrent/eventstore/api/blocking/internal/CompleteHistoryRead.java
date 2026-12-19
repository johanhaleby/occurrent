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
 * while the read runs and while its stream is traversed, since an override can defer its call to the store until the
 * stream is traversed. A read made on another thread is not marked and gets the store's own options.
 */
@NullMarked
public final class CompleteHistoryRead {

    private final ThreadLocal<Boolean> active = ThreadLocal.withInitial(() -> false);

    /**
     * @return {@code true} if the calling thread is inside {@link #around(Supplier)}, or traversing a stream it returned.
     */
    public boolean isActive() {
        return active.get();
    }

    /**
     * Runs {@code read} with the mark set, and returns its stream with the mark set around every traversal step. Closing
     * the returned stream closes the stream {@code read} returned.
     */
    public Stream<CloudEvent> around(Supplier<Stream<CloudEvent>> read) {
        boolean previous = active.get();
        active.set(true);
        Stream<CloudEvent> stream;
        try {
            stream = read.get();
        } finally {
            restore(previous);
        }
        return StreamSupport.stream(new Marked(stream.spliterator()), false).onClose(stream::close);
    }

    private void restore(boolean previous) {
        if (previous) {
            active.set(true);
        } else {
            active.remove();
        }
    }

    private final class Marked implements Spliterator<CloudEvent> {
        private final Spliterator<CloudEvent> delegate;

        private Marked(Spliterator<CloudEvent> delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean tryAdvance(Consumer<? super CloudEvent> action) {
            boolean previous = active.get();
            active.set(true);
            try {
                return delegate.tryAdvance(action);
            } finally {
                restore(previous);
            }
        }

        @Override
        public void forEachRemaining(Consumer<? super CloudEvent> action) {
            boolean previous = active.get();
            active.set(true);
            try {
                delegate.forEachRemaining(action);
            } finally {
                restore(previous);
            }
        }

        @Override
        public @Nullable Spliterator<CloudEvent> trySplit() {
            return null;
        }

        @Override
        public long estimateSize() {
            return delegate.estimateSize();
        }

        // A sorted spliterator has to supply its comparator, which this wrapper does not
        @Override
        public int characteristics() {
            return delegate.characteristics() & ~Spliterator.SORTED;
        }
    }
}
