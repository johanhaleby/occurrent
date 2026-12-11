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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * One pass that compacts a list moves each element at most once, however the dropped elements are spread.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class InOrderCompactionTest {

    private static final int[] SIZES = {0, 1, 10, 1000};

    @Test
    void sublist_clear_reaches_the_removeRange_of_the_list_it_was_taken_from() {
        // Given
        CountingList list = new CountingList(IntStream.range(0, 10).boxed().toList());

        // When
        list.subList(2, 5).clear();

        // Then
        assertThat(list.removeRangeCalls).as("removeRange calls").isEqualTo(1);
        assertThat(list.removeCalls).as("remove(int) calls").isZero();
        assertThat(list).containsExactly(0, 1, 5, 6, 7, 8, 9);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void keeping_every_element_moves_each_at_most_once_and_cuts_nothing(int size) {
        // Given
        Run run = new Run(size, 0, i -> true);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
        assertThat(run.list.removeRangeCalls).as("removeRange calls").isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void dropping_every_element_cuts_them_in_one_range_without_moving_any(int size) {
        // Given
        Run run = new Run(size, 0, i -> false);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
        assertThat(run.list.sets).as("set calls").isZero();
        assertThat(run.list).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void dropping_every_other_element_moves_each_kept_one_once(int size) {
        // Given
        Run run = new Run(size, 0, i -> i % 2 == 0);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void dropping_a_run_at_the_front_moves_each_kept_one_once(int size) {
        // Given
        Run run = new Run(size, 0, i -> i >= size / 2);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void dropping_a_run_at_the_back_moves_no_kept_element(int size) {
        // Given
        Run run = new Run(size, 0, i -> i < size / 2);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
        assertThat(run.list.shifted).as("elements shifted by the cut").isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void starting_after_the_front_leaves_the_elements_before_it_untouched(int size) {
        // Given
        int from = size / 3;
        Run run = new Run(size, from, i -> i % 3 == 0);

        // When
        run.executeToTheEnd();

        // Then
        run.assertCompacted();
        assertThat(run.list.subList(0, from)).as("elements before the start").isEqualTo(run.original.subList(0, from));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 10, 1000})
    void stopping_in_the_middle_leaves_the_rest_in_place_behind_the_kept_ones(int size) {
        // Given
        int stopAt = size / 2;
        Run run = new Run(size, 0, i -> i % 2 == 0);

        // When
        run.executeUntil(stopAt);

        // Then
        run.assertCompacted();
        assertThat(run.list.subList(run.compaction.kept(), run.list.size())).as("elements the pass did not reach")
                .isEqualTo(run.original.subList(stopAt, size));
    }

    private static final class Run {
        final List<Integer> original;
        final CountingList list;
        final InOrderCompaction<Integer> compaction;
        final int size;
        final int from;
        final IntPredicate keepIt;
        final List<Integer> dropped = new ArrayList<>();
        int stoppedAt;

        Run(int size, int from, IntPredicate keepIt) {
            this.size = size;
            this.from = from;
            this.keepIt = keepIt;
            this.original = IntStream.range(0, size).boxed().toList();
            this.list = new CountingList(original);
            this.compaction = new InOrderCompaction<>(list, from);
            this.stoppedAt = size;
        }

        void executeToTheEnd() {
            executeUntil(size);
        }

        void executeUntil(int stopAt) {
            stoppedAt = stopAt;
            list.resetCounts();
            while (compaction.next() < stopAt) {
                Integer x = compaction.peek();
                if (keepIt.test(x)) {
                    compaction.keep();
                } else {
                    dropped.add(x);
                    compaction.drop();
                }
            }
            compaction.cut();
        }

        void assertCompacted() {
            List<Integer> expectedDropped = IntStream.range(from, stoppedAt).filter(i -> !keepIt.test(i)).boxed().toList();
            List<Integer> expected = new ArrayList<>(original.subList(0, from));
            IntStream.range(from, stoppedAt).filter(keepIt).forEach(expected::add);
            expected.addAll(original.subList(stoppedAt, size));
            int touched = Math.max(stoppedAt - from, 0);

            assertThat(dropped).as("dropped elements in order").isEqualTo(expectedDropped);
            assertThat(list).as("list after the cut, kept ones in order").isEqualTo(expected);
            assertThat(compaction.kept()).as("kept from the start of the list").isEqualTo(expected.size() - (size - stoppedAt));
            assertThat(list.removeCalls).as("remove(int) calls").isZero();
            assertThat(list.sets).as("set calls").isLessThanOrEqualTo(touched);
            assertThat(list.shifted).as("elements shifted by the cut").isLessThanOrEqualTo(size);
            assertThat(list.removeRangeCalls).as("removeRange calls").isLessThanOrEqualTo(1);
        }
    }

    private static final class CountingList extends ArrayList<Integer> {
        int sets;
        int removeCalls;
        int removeRangeCalls;
        long shifted;

        CountingList(List<Integer> content) {
            super(content);
        }

        void resetCounts() {
            sets = 0;
            removeCalls = 0;
            removeRangeCalls = 0;
            shifted = 0;
        }

        @Override
        public Integer set(int index, Integer element) {
            sets++;
            return super.set(index, element);
        }

        @Override
        public Integer remove(int index) {
            removeCalls++;
            return super.remove(index);
        }

        @Override
        protected void removeRange(int fromIndex, int toIndex) {
            removeRangeCalls++;
            shifted += size() - toIndex;
            super.removeRange(fromIndex, toIndex);
        }
    }
}
