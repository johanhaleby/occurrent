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

package org.occurrent.subscription.api.blocking.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.CatchupThenLiveOptions;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A catch-up asked from a fold of another handover on a live handover, whose marker lookup throws after a
 * {@code stopIfNotCatchingUp()} came after the ask, issue #1605. The stop made the ask ineligible, so the throw ends
 * the run as a stop and the handover goes on delivering.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class BlockingHandoverStoppedAskTest {

    @Test
    void a_marker_lookup_of_an_asked_catch_up_that_throws_after_a_stop_leaves_a_live_handover_delivering() throws Exception {
        // Given
        List<String> foldedByT = new CopyOnWriteArrayList<>();
        List<Thread> askRunners = new CopyOnWriteArrayList<>();
        BlockingHandover<String, String> t = new BlockingHandover<>(foldedByT::add, payload -> payload,
                CatchupThenLiveOptions.defaults(), "T", null, thread -> {
            askRunners.add(thread);
            thread.start();
        });
        LookupThatThrowsOnceReleased history = new LookupThatThrowsOnceReleased();
        BlockingHandover<String, String> a = new BlockingHandover<>(payload -> t.catchUp(history), payload -> payload,
                CatchupThenLiveOptions.defaults(), "A", null, Thread::start);
        assertThat(a.catchUp(new AlreadyCaughtUp())).as("A went live").isTrue();
        assertThat(t.catchUp(new AlreadyCaughtUp())).as("T went live").isTrue();
        feedOnANewThread(a, "trigger");
        awaitLatch(history.inLookup);

        // When
        t.stopIfNotCatchingUp();
        history.release.countDown();
        joinAll(askRunners);

        // Then
        assertThat(t.refusesPermanently()).as("T refuses for good after a lookup that threw once a stop came after the ask").isFalse();
        t.accept("L2");
        assertThat(foldedByT).as("what T folded").containsExactly("L2");
    }

    private static void feedOnANewThread(BlockingHandover<String, String> handover, String payload) {
        FutureTask<Void> feeding = new FutureTask<>(() -> handover.accept(payload), null);
        Thread thread = new Thread(feeding, "feeds-" + payload);
        thread.setDaemon(true);
        thread.start();
        assertThat(feeding).as("the fold of " + payload).succeedsWithin(Duration.ofSeconds(5));
    }

    private static void joinAll(List<Thread> threads) throws InterruptedException {
        assertThat(threads).as("threads started for the ask").hasSize(1);
        for (Thread thread : threads) {
            assertThat(thread.join(Duration.ofSeconds(5))).as(thread.getName() + " ended").isTrue();
        }
    }

    private static void awaitLatch(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch released within 5 seconds").isTrue();
    }

    private static final class LookupThatThrowsOnceReleased implements BlockingHandover.Source<String> {
        final CountDownLatch inLookup = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean thrown = new AtomicBoolean();

        @Override
        public boolean isAlreadyCaughtUp() {
            if (thrown.compareAndSet(false, true)) {
                inLookup.countDown();
                try {
                    if (!release.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("lookup not released within 5 seconds");
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                throw new IllegalStateException("marker lookup failed");
            }
            return false;
        }

        @Override
        public Stream<String> replay() {
            return Stream.of("H1");
        }

        @Override
        public void markCaughtUp() {
        }
    }

    private static final class AlreadyCaughtUp implements BlockingHandover.Source<String> {
        @Override
        public boolean isAlreadyCaughtUp() {
            return true;
        }

        @Override
        public Stream<String> replay() {
            throw new AssertionError("already caught up");
        }

        @Override
        public void markCaughtUp() {
        }
    }
}
