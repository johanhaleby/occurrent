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

package org.occurrent.subscription.mongodb.nativedriver.blocking;

import com.mongodb.MongoCommandException;
import com.mongodb.event.CommandFailedEvent;
import com.mongodb.event.CommandListener;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Holds the thread that sent a command the server refused with error 280, after the reply came and before the
 * subscription model sees the error, until the test lets it go. So a test can pause and resume a subscription while a
 * refusal of its resume token is in flight. Holds only the first {@code count} such refusals. Register it on the client
 * the subscription model uses.
 */
final class RefusalHold implements CommandListener {
    private static final int RESUME_TOKEN_NOT_FOUND = 280;
    // Bounded, so a test that fails before it lets a refusal go doesn't leave the thread held
    private static final Duration LONGEST_HOLD = Duration.ofSeconds(30);

    private final AtomicInteger left;
    private final BlockingQueue<CountDownLatch> held = new LinkedBlockingQueue<>();
    private final List<CountDownLatch> every = new CopyOnWriteArrayList<>();

    RefusalHold(int count) {
        this.left = new AtomicInteger(count);
    }

    @Override
    public void commandFailed(CommandFailedEvent event) {
        if (!(event.getThrowable() instanceof MongoCommandException e) || e.getErrorCode() != RESUME_TOKEN_NOT_FOUND || left.getAndDecrement() <= 0) {
            return;
        }
        CountDownLatch letGo = new CountDownLatch(1);
        every.add(letGo);
        held.add(letGo);
        try {
            letGo.await(LONGEST_HOLD.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * @return What lets go the next refusal held, once a thread is held on it, or {@code null} when none is within {@code within}
     */
    CountDownLatch nextHeld(Duration within) throws InterruptedException {
        return held.poll(within.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Lets go every refusal held, and holds no more */
    void letEveryRefusalGo() {
        left.set(0);
        every.forEach(CountDownLatch::countDown);
    }
}
