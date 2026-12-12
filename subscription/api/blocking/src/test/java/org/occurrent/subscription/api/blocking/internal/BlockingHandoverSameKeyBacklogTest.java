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
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.Spliterators;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A drain that reports a backlog of copies of one key to the replay's source answers each copy in constant time, so
 * the backlog costs no more than as many copies of distinct keys.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(300)
class BlockingHandoverSameKeyBacklogTest {

    private static final int COPIES = 600_000;
    private static final int WARM_UP_COPIES = 20_000;
    private static final long BOUND = 10;

    @Test
    @SuppressWarnings("unchecked")
    void settling_distinct_keys_never_checks_unrelated_copies_and_releases_each_buffer_slot() throws Exception {
        int keys = 64;
        BlockingHandover<Integer, Integer> handover = BlockingHandover.create(event -> {
        }, event -> event, new CatchupThenLiveOptions(keys, keys), "handover");
        for (int key = 0; key < keys; key++) {
            assertThat(handover.acceptReportingDelivery(key)).isTrue();
        }

        // Count the copies checked for membership in each key's set while the handover is idle.
        var index = BlockingHandover.class.getDeclaredField("heldByKey");
        index.setAccessible(true);
        Map<Integer, Set<Object>> byKey = (Map<Integer, Set<Object>>) index.get(handover);
        AtomicInteger unrelated = new AtomicInteger();
        byKey.replaceAll((key, copies) -> new LinkedHashSet<>(copies) {
            @Override
            public boolean contains(Object copy) {
                boolean belongs = super.contains(copy);
                if (!belongs) {
                    unrelated.incrementAndGet();
                }
                return belongs;
            }
        });
        var settle = BlockingHandover.class.getDeclaredMethod("settleUnderLock", Object.class);
        settle.setAccessible(true);
        for (int key = 0; key < keys; key++) {
            settle.invoke(handover, key);
            assertThat(handover.acceptReportingDelivery(key + keys)).isTrue();
        }

        assertThat(unrelated).as("unrelated copies checked while settling %d keys", keys).hasValue(0);
        assertThat(byKey).hasSize(keys);
    }

    // Red on 4ae743a27a: answering a copy took it out of a list of every copy of its key, so a backlog of one key
    // costs time quadratic in its length under the lock
    @Test
    void a_drain_reports_a_backlog_of_copies_of_one_key_within_a_small_multiple_of_the_time_one_copy_each_of_as_many_keys_takes() {
        // Given
        drainNanos(WARM_UP_COPIES, copy -> "k");
        drainNanos(WARM_UP_COPIES, copy -> "k" + copy);

        // When
        long ofOneKey = drainNanos(COPIES, copy -> "k");
        long ofDistinctKeys = drainNanos(COPIES, copy -> "k" + copy);

        // Then
        assertThat(Duration.ofNanos(ofOneKey))
                .as("time to report %d copies of one key, against %s for one copy each of %d keys", COPIES, Duration.ofNanos(ofDistinctKeys), COPIES)
                .isLessThan(Duration.ofNanos(ofDistinctKeys * BOUND));
    }

    // Feeds copies without waiting while the replay, having applied the key of every copy, is held before its end, and
    // answers how long the drain took to report them
    private static long drainNanos(int copies, IntFunction<String> keyOfCopy) {
        List<String> history = IntStream.range(0, copies).mapToObj(keyOfCopy).distinct().toList();
        BlockingHandover<String, String> handover = BlockingHandover.create(payload -> {
        }, payload -> payload, new CatchupThenLiveOptions(copies + 1, copies + 1), "handover");
        HeldBeforeTheEndOfItsHistory source = new HeldBeforeTheEndOfItsHistory(history);
        FutureTask<Boolean> catchUp = new FutureTask<>(() -> handover.catchUp(source));
        Thread catchingUp = new Thread(catchUp, "catches-up");
        catchingUp.setDaemon(true);
        catchingUp.start();
        awaitLatch(source.heldAtTheEnd);
        int buffered = 0;
        for (int copy = 0; copy < copies; copy++) {
            if (handover.acceptReportingDelivery(keyOfCopy.apply(copy))) {
                buffered++;
            }
        }
        assertThat(buffered).as("copies buffered").isEqualTo(copies);

        long start = System.nanoTime();
        source.release.countDown();
        assertThat(catchUp).as("the catch-up").succeedsWithin(Duration.ofMinutes(2));
        long took = System.nanoTime() - start;

        assertThat(source.reported).as("copies reported to the source as already delivered by the replay").hasValue(copies);
        return took;
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).as("latch released within 10 seconds").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static final class HeldBeforeTheEndOfItsHistory implements BlockingHandover.Source<String> {
        private final List<String> history;
        final CountDownLatch heldAtTheEnd = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger reported = new AtomicInteger();

        private HeldBeforeTheEndOfItsHistory(List<String> history) {
            this.history = history;
        }

        @Override
        public boolean isAlreadyCaughtUp() {
            return false;
        }

        @Override
        public Stream<String> replay() {
            Iterator<String> it = history.iterator();
            Iterator<String> heldAtItsEnd = new Iterator<>() {
                @Override
                public boolean hasNext() {
                    if (it.hasNext()) {
                        return true;
                    }
                    heldAtTheEnd.countDown();
                    awaitLatch(release);
                    return false;
                }

                @Override
                public String next() {
                    if (!it.hasNext()) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }
            };
            return StreamSupport.stream(Spliterators.spliteratorUnknownSize(heldAtItsEnd, 0), false);
        }

        @Override
        public void markCaughtUp() {
        }

        @Override
        public void alreadyDeliveredByReplay(String payload) {
            reported.incrementAndGet();
        }
    }
}
