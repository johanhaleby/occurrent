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

import io.cloudevents.CloudEvent;
import org.jspecify.annotations.Nullable;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.blocking.EventStoreQueries;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.api.blocking.internal.CatchupReadScope;
import org.occurrent.eventstore.api.blocking.internal.CatchupReads;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filter.Filter;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Counts the read scopes the replays open, and once told to, holds each one opened from then on until
 * {@link #letTheHeldReplaysGo}, so a replay neither reads nor hands over meanwhile.
 */
final class ReplayCountingReads implements EventStoreQueries, CatchupReads, PositionOrderedReader {
    private final InMemoryEventStore delegate;
    private final AtomicBoolean holds = new AtomicBoolean();
    final AtomicInteger scopesOpened = new AtomicInteger();
    final List<String> openedOn = new CopyOnWriteArrayList<>();
    final CountDownLatch letTheHeldReplaysGo = new CountDownLatch(1);

    ReplayCountingReads(InMemoryEventStore delegate) {
        this.delegate = delegate;
    }

    void holdEveryReplayFromNowOn() {
        holds.set(true);
    }

    @Override
    public CatchupReadScope openCatchupReadScope(@Nullable String notBefore) {
        scopesOpened.incrementAndGet();
        openedOn.add(Thread.currentThread().getName());
        if (holds.get()) {
            try {
                letTheHeldReplaysGo.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        return delegate.openCatchupReadScope(notBefore);
    }

    @Override
    public Stream<CloudEvent> query(Filter filter, int skip, int limit, SortBy sortBy) {
        return delegate.query(filter, skip, limit, sortBy);
    }

    @Override
    public long count(Filter filter) {
        return delegate.count(filter);
    }

    @Override
    public boolean exists(Filter filter) {
        return delegate.exists(filter);
    }

    @Override
    public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
        return delegate.readInPositionOrder(filter, range);
    }

    @Override
    public long currentPosition() {
        return delegate.currentPosition();
    }

    @Override
    public boolean writesPosition() {
        return delegate.writesPosition();
    }
}
