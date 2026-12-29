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

package org.occurrent.subscription.internal;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupListener;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupListenersTest {

    private static final String ID = "id";
    private static final Object EPISODE = new Object();

    private final List<String> heard = new ArrayList<>();
    private final CatchupListeners listeners = new CatchupListeners();

    @Test
    void a_listener_hears_nothing_before_a_subscribe_of_its_id_is_accepted() {
        listeners.add(ID, heard("first"), false);

        assertThat(listeners.get(ID)).isNull();
    }

    @Test
    void a_listener_is_told_once_a_subscribe_of_its_id_is_accepted() {
        listeners.add(ID, heard("first"), false);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void a_subscribe_accepted_for_another_id_tells_nothing() {
        listeners.add(ID, heard("first"), false);

        listeners.subscriptionAccepted("other");

        assertThat(listeners.get(ID)).isNull();
    }

    @Test
    void a_listener_added_while_its_id_is_subscribed_waits_for_the_next_catch_up() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"), true);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void the_next_accepted_subscribe_tells_the_listeners_waiting_for_it_instead_of_those_told_before() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"), false);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("second");
    }

    @Test
    void a_listener_waiting_on_an_id_joins_at_a_resume_and_the_told_listener_stays() {
        listeners.add(ID, heard("running"), false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("waiting"), true);

        // A resume of the running subscription starts its next catch-up
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("running", "waiting");
    }

    @Test
    void a_listener_told_and_added_again_is_told_once_after_the_next_catch_up_starts() {
        CatchupListener running = heard("running");
        listeners.add(ID, running, false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, running, true);

        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("running");
    }

    @Test
    void a_subscribe_accepted_with_no_listener_waiting_keeps_telling_those_told_before() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void listeners_added_for_the_same_subscribe_are_told_in_the_order_they_were_added() {
        listeners.add(ID, heard("first"), false);
        listeners.add(ID, heard("second"), false);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first", "second");
    }

    @Test
    void a_listener_added_twice_is_told_once() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.add(ID, first, false);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void a_listener_told_and_added_again_keeps_being_told_after_the_next_subscribe() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, first, false);
        listeners.add(ID, heard("second"), true);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first", "second");
    }

    @Test
    void a_removed_waiting_listener_is_not_told_after_the_next_subscribe() {
        CatchupListener refused = heard("refused");
        listeners.add(ID, heard("running"), false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, refused, true);

        listeners.remove(ID, refused);
        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("running");
    }

    @Test
    void a_removed_told_listener_is_not_told_and_the_others_are() {
        CatchupListener removed = heard("removed");
        listeners.add(ID, removed, false);
        listeners.add(ID, heard("kept"), false);
        listeners.subscriptionAccepted(ID);

        listeners.remove(ID, removed);
        tellStarted();

        assertThat(heard).containsExactly("kept");
    }

    @Test
    void removing_compares_by_identity() {
        listeners.add(ID, new Named("same", heard), false);
        listeners.subscriptionAccepted(ID);

        listeners.remove(ID, new Named("same", heard));
        tellStarted();

        assertThat(heard).containsExactly("same");
    }

    @Test
    void a_listener_that_throws_does_not_keep_the_next_one_from_being_told_and_its_failure_is_thrown() {
        IllegalStateException failure = new IllegalStateException("first failed");
        listeners.add(ID, throwing(failure), false);
        listeners.add(ID, heard("second"), false);
        listeners.subscriptionAccepted(ID);

        Throwable thrown = catchThrowable(this::tellStarted);

        assertThat(thrown).isSameAs(failure);
        assertThat(heard).containsExactly("second");
    }

    @Test
    void a_second_failure_is_suppressed_in_the_first() {
        IllegalStateException first = new IllegalStateException("first failed");
        AssertionError second = new AssertionError("second failed");
        listeners.add(ID, throwing(first), false);
        listeners.add(ID, throwing(second), false);
        listeners.subscriptionAccepted(ID);

        Throwable thrown = catchThrowable(this::tellStarted);

        assertThat(thrown).isSameAs(first);
        assertThat(thrown.getSuppressed()).containsExactly(second);
    }

    @Test
    void clear_removes_every_listener() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        listeners.clear();

        assertThat(listeners.get(ID)).isNull();
    }

    @Test
    void a_listener_added_while_its_id_does_not_run_replaces_the_told_one_from_the_next_catch_up() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"), false);

        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("second");
    }

    @Test
    void a_replaced_listener_that_throws_on_every_call_is_not_called_after_the_next_catch_up_starts() {
        CatchupListener broken = new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                throw new IllegalStateException("catchupStarted");
            }

            @Override
            public void historyRead(Object episode) {
                throw new IllegalStateException("historyRead");
            }
        };
        listeners.add(ID, broken, false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"), false);

        listeners.catchupStarting(ID);

        assertThatCode(() -> {
            tellStarted();
            listeners.get(ID).historyRead(EPISODE);
        }).doesNotThrowAnyException();
        assertThat(heard).containsExactly("second");
    }

    @Test
    void removing_a_replacing_listener_before_the_next_catch_up_keeps_the_told_one() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);
        CatchupListener refused = heard("refused");
        listeners.add(ID, refused, false);

        listeners.remove(ID, refused);
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void a_listener_added_while_its_id_runs_never_replaces_the_told_one() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);
        CatchupListener second = heard("second");
        listeners.add(ID, second, true);
        listeners.catchupStarting(ID);
        tellStarted();

        listeners.remove(ID, second);
        tellStarted();

        assertThat(heard).containsExactly("first", "second", "first");
    }

    @Test
    void a_listener_added_once_keeps_being_told_across_a_cancel_and_a_new_subscribe() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        // A cancel calls nothing here
        listeners.subscriptionAccepted(ID);
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void the_told_listener_is_still_returned_until_the_next_catch_up_of_a_replacing_one_starts() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"), false);

        assertThat(listeners.get(ID)).isSameAs(first);
    }

    @Test
    void the_told_listener_added_again_while_its_id_does_not_run_is_still_returned_unless_replaced() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, first, false);

        assertThat(listeners.getUnlessReplaced(ID)).isSameAs(first);
    }

    @Test
    void no_listener_is_returned_unless_replaced_while_another_one_waits_to_replace_the_told_one() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"), false);

        assertThat(listeners.getUnlessReplaced(ID)).isNull();
    }

    @Test
    void a_told_listener_added_again_while_its_id_does_not_run_does_not_drop_another_told_one() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.add(ID, heard("third"), false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, first, false);
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("first", "third");
    }

    @Test
    void only_the_told_listeners_added_again_are_returned_unless_replaced_while_a_replacing_one_waits() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.add(ID, heard("third"), false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"), false);
        listeners.add(ID, first, false);

        CatchupListener notReplaced = listeners.getUnlessReplaced(ID);
        assertThat(notReplaced).as("a listener not replaced").isNotNull();
        notReplaced.catchupStarted(EPISODE);
        listeners.catchupStarting(ID);
        tellStarted();

        // "first" from the listeners not replaced, then the ones told from the next catch-up start
        assertThat(heard).containsExactly("first", "second", "first");
    }

    @Test
    void no_listener_is_returned_as_replaced_when_none_added_while_its_id_did_not_run_waits() {
        listeners.add(ID, heard("first"), false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"), true);

        assertThat(listeners.getReplacedAndKept(ID).replaced()).isNull();
    }

    @Test
    void the_told_listener_is_returned_as_replaced_while_another_one_waits_to_replace_it() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"), false);

        assertThat(listeners.getReplacedAndKept(ID).replaced()).isSameAs(first);
    }

    @Test
    void the_told_listener_added_again_is_not_returned_as_replaced_while_another_one_waits_to_replace_it() {
        CatchupListener first = heard("first");
        listeners.add(ID, first, false);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"), false);

        listeners.add(ID, first, false);

        assertThat(listeners.getReplacedAndKept(ID).replaced()).isNull();
    }

    @Test
    void no_listener_is_returned_as_replaced_for_an_id_with_no_listeners() {
        assertThat(listeners.getReplacedAndKept(ID).replaced()).isNull();
    }

    @Test
    void a_listener_added_again_while_the_replaced_and_kept_ones_are_read_is_in_only_one_of_them() throws InterruptedException {
        // Repeated because the two threads only sometimes overlap
        for (int i = 0; i < 10_000; i++) {
            CatchupListeners racing = new CatchupListeners();
            AtomicInteger historyReads = new AtomicInteger();
            CatchupListener first = countingHistoryReads(historyReads);
            racing.add(ID, first, false);
            racing.subscriptionAccepted(ID);
            racing.add(ID, heard("second"), false);
            AtomicInteger arrived = new AtomicInteger();
            Thread addingAgain = new Thread(() -> {
                awaitBoth(arrived);
                racing.add(ID, first, false);
            });
            addingAgain.start();

            awaitBoth(arrived);
            CatchupListeners.ReplacedAndKept read = racing.getReplacedAndKept(ID);
            addingAgain.join();
            tellHistoryRead(read.replaced());
            tellHistoryRead(read.kept());

            assertThat(historyReads).hasValueLessThanOrEqualTo(1);
            assertThat(read).isIn(new CatchupListeners.ReplacedAndKept(first, null), new CatchupListeners.ReplacedAndKept(null, first));
        }
    }

    @Test
    void refusing_the_second_of_two_subscribes_racing_for_an_id_that_does_not_run_keeps_telling_the_first() {
        CatchupListener refused = heard("refused");
        listeners.add(ID, heard("first"), false);
        listeners.add(ID, refused, false);
        listeners.subscriptionAccepted(ID);

        listeners.remove(ID, refused);
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    private void tellStarted() {
        CatchupListener told = listeners.get(ID);
        assertThat(told).as("a listener to tell").isNotNull();
        told.catchupStarted(EPISODE);
    }

    private CatchupListener heard(String name) {
        return new Named(name, heard);
    }

    // Spins so both threads leave at nearly the same instant
    private static void awaitBoth(AtomicInteger arrived) {
        arrived.incrementAndGet();
        while (arrived.get() < 2) {
            Thread.onSpinWait();
        }
    }

    private static void tellHistoryRead(@Nullable CatchupListener listener) {
        if (listener != null) {
            listener.historyRead(EPISODE);
        }
    }

    private static CatchupListener countingHistoryReads(AtomicInteger historyReads) {
        return new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
                historyReads.incrementAndGet();
            }
        };
    }

    private static CatchupListener throwing(Throwable failure) {
        return new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
                if (failure instanceof RuntimeException e) {
                    throw e;
                }
                throw (Error) failure;
            }

            @Override
            public void historyRead(Object episode) {
            }
        };
    }

    // Equal by name, so a test can tell identity from equality
    private record Named(String name, List<String> heard) implements CatchupListener {
        @Override
        public void catchupStarted(Object episode) {
            heard.add(name);
        }

        @Override
        public void historyRead(Object episode) {
        }
    }
}
