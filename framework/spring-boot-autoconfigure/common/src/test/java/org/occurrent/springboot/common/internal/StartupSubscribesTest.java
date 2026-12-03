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
package org.occurrent.springboot.common.internal;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class StartupSubscribesTest {

    @Test
    void a_start_registered_before_start_does_not_run_until_start() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<String> ran = new ArrayList<>();

        startupSubscribes.run(() -> ran.add("held back"));

        assertThat(ran).as("[runs before start()]").isEmpty();

        startupSubscribes.start();

        assertThat(ran).as("[runs after start()]").containsExactly("held back");
    }

    @Test
    void the_held_back_starts_run_in_the_order_they_were_registered_each_finishing_before_the_next() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<String> ran = new ArrayList<>();
        startupSubscribes.run(() -> {
            ran.add("first begins");
            ran.add("first ends");
        });
        startupSubscribes.run(() -> {
            ran.add("second begins");
            ran.add("second ends");
        });
        startupSubscribes.run(() -> ran.add("third"));

        startupSubscribes.start();

        assertThat(ran).as("[order of the held back starts]").containsExactly("first begins", "first ends", "second begins", "second ends", "third");
    }

    @Test
    void the_held_back_starts_run_on_the_thread_that_calls_start() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<Thread> ranOn = new ArrayList<>();
        startupSubscribes.run(() -> ranOn.add(Thread.currentThread()));

        startupSubscribes.start();

        assertThat(ranOn).as("[threads the held back start ran on]").containsExactly(Thread.currentThread());
    }

    @Test
    void a_start_registered_after_start_runs_at_once() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        startupSubscribes.start();
        List<String> ran = new ArrayList<>();

        startupSubscribes.run(() -> ran.add("at once"));

        assertThat(ran).as("[runs when registered after start()]").containsExactly("at once");
    }

    @Test
    void a_start_registered_by_a_held_back_start_runs_after_it_ends_and_after_the_starts_already_waiting_and_nothing_runs_twice() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<String> ran = new ArrayList<>();
        startupSubscribes.run(() -> {
            ran.add("outer begins");
            startupSubscribes.run(() -> ran.add("inner"));
            ran.add("outer ends");
        });
        startupSubscribes.run(() -> ran.add("already waiting"));

        startupSubscribes.start();
        startupSubscribes.start();

        assertThat(ran).as("[order and count of runs]").containsExactly("outer begins", "outer ends", "already waiting", "inner");
    }

    @Test
    void a_start_registered_by_a_held_back_start_is_told_it_was_held_back() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<String> told = new ArrayList<>();
        startupSubscribes.runTellingWhetherHeldBack(outerHeldBack -> {
            told.add("outer " + outerHeldBack);
            startupSubscribes.runTellingWhetherHeldBack(innerHeldBack -> told.add("inner " + innerHeldBack));
        });

        startupSubscribes.start();

        assertThat(told).as("[held back flags of the outer and the nested start]").containsExactly("outer true", "inner true");
    }

    @Test
    void a_start_registered_from_another_thread_while_a_held_back_start_runs_runs_at_once_on_that_thread_and_is_told_it_was_not_held_back() throws Exception {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<String> ran = new CopyOnWriteArrayList<>();
        AtomicReference<Thread> otherThread = new AtomicReference<>();
        AtomicReference<Thread> ranOn = new AtomicReference<>();
        AtomicReference<Boolean> told = new AtomicReference<>();
        CountDownLatch otherRan = new CountDownLatch(1);
        startupSubscribes.run(() -> {
            ran.add("outer begins");
            Thread thread = new Thread(() -> startupSubscribes.runTellingWhetherHeldBack(heldBack -> {
                ranOn.set(Thread.currentThread());
                told.set(heldBack);
                ran.add("other");
                otherRan.countDown();
            }));
            otherThread.set(thread);
            thread.start();
            await(otherRan);
            ran.add("outer ends");
        });

        startupSubscribes.start();
        otherThread.get().join();

        assertThat(ran).as("[the start from the other thread ran before the outer one ended]").containsExactly("outer begins", "other", "outer ends");
        assertThat(ranOn.get()).as("[thread the start from the other thread ran on]").isSameAs(otherThread.get());
        assertThat(told.get()).as("[held back flag of the start from the other thread]").isFalse();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertThat(latch.await(10, TimeUnit.SECONDS)).as("[latch opened within the timeout]").isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void a_start_registered_before_start_is_told_it_was_held_back() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        List<Boolean> heldBack = new ArrayList<>();
        startupSubscribes.runTellingWhetherHeldBack(heldBack::add);

        startupSubscribes.start();

        assertThat(heldBack).as("[held back flag of a start registered before start()]").containsExactly(true);
    }

    @Test
    void a_start_registered_after_start_is_told_it_was_not_held_back() {
        StartupSubscribes startupSubscribes = new StartupSubscribes();
        startupSubscribes.start();
        List<Boolean> heldBack = new ArrayList<>();

        startupSubscribes.runTellingWhetherHeldBack(heldBack::add);

        assertThat(heldBack).as("[held back flag of a start registered after start()]").containsExactly(false);
    }
}
