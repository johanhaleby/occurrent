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

package org.occurrent.broker.rabbitmq.blocking;

import io.cloudevents.CloudEvent;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;

import java.time.Duration;
import java.util.Iterator;
import java.util.Spliterators;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

/**
 * The reader a catch-up reads the event store through in the tests of the sources. Its latch is counted down on the
 * first read, which is how a test knows that a catch-up has passed the live feed fence and the owner now refuses a
 * second {@code liveFeedReady()}.
 */
public final class FirstReadLatchReader implements PositionOrderedReader {

    private final PositionOrderedReader delegate;
    private final CountDownLatch firstRead = new CountDownLatch(1);
    private final AtomicBoolean firstReadHooked = new AtomicBoolean();
    private volatile Runnable afterFirstPull = () -> {
    };

    public FirstReadLatchReader(PositionOrderedReader delegate) {
        this.delegate = delegate;
    }

    /**
     * Runs {@code hook}, on the catch-up's thread, once the first read has pulled its first element or found none,
     * before that element is served. An event stored and published in the hook is past the cutoff of the read,
     * whether the store fixes it when the stream is made or at the first pull.
     */
    public void afterTheFirstReadHasPulled(Runnable hook) {
        this.afterFirstPull = hook;
    }

    public boolean hasRead() {
        return firstRead.getCount() == 0;
    }

    public boolean awaitFirstRead(Duration timeout) throws InterruptedException {
        return firstRead.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
        boolean first = firstReadHooked.compareAndSet(false, true);
        firstRead.countDown();
        Stream<CloudEvent> events = delegate.readInPositionOrder(filter, range);
        if (!first) {
            return events;
        }
        Iterator<CloudEvent> source = events.iterator();
        Iterator<CloudEvent> hooked = new Iterator<>() {
            private boolean hookRan;

            @Override
            public boolean hasNext() {
                boolean hasNext = source.hasNext();
                if (!hookRan) {
                    hookRan = true;
                    afterFirstPull.run();
                }
                return hasNext;
            }

            @Override
            public CloudEvent next() {
                return source.next();
            }
        };
        return StreamSupport.stream(Spliterators.spliteratorUnknownSize(hooked, 0), false).onClose(events::close);
    }

    @Override
    public long currentPosition() {
        firstRead.countDown();
        return delegate.currentPosition();
    }

    @Override
    public boolean writesPosition() {
        return delegate.writesPosition();
    }
}
