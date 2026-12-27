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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupListener;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupListenersTest {

    private static final String ID = "id";
    private static final Object EPISODE = new Object();

    private final List<String> heard = new ArrayList<>();
    private final CatchupListeners listeners = new CatchupListeners();

    @Test
    void a_listener_hears_nothing_before_a_subscribe_of_its_id_is_accepted() {
        listeners.add(ID, heard("first"));

        assertThat(listeners.get(ID)).isNull();
    }

    @Test
    void a_listener_is_told_once_a_subscribe_of_its_id_is_accepted() {
        listeners.add(ID, heard("first"));

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void a_subscribe_accepted_for_another_id_tells_nothing() {
        listeners.add(ID, heard("first"));

        listeners.subscriptionAccepted("other");

        assertThat(listeners.get(ID)).isNull();
    }

    @Test
    void a_listener_added_while_its_id_is_subscribed_waits_for_the_next_catch_up() {
        listeners.add(ID, heard("first"));
        listeners.subscriptionAccepted(ID);

        listeners.add(ID, heard("second"));
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void the_next_accepted_subscribe_tells_the_listeners_waiting_for_it_instead_of_those_told_before() {
        listeners.add(ID, heard("first"));
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("second"));

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("second");
    }

    @Test
    void a_listener_waiting_on_an_id_joins_at_a_resume_and_the_told_listener_stays() {
        listeners.add(ID, heard("running"));
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, heard("waiting"));

        // A resume of the running subscription starts its next catch-up
        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("running", "waiting");
    }

    @Test
    void a_listener_told_and_added_again_is_told_once_after_the_next_catch_up_starts() {
        CatchupListener running = heard("running");
        listeners.add(ID, running);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, running);

        listeners.catchupStarting(ID);
        tellStarted();

        assertThat(heard).containsExactly("running");
    }

    @Test
    void a_subscribe_accepted_with_no_listener_waiting_keeps_telling_those_told_before() {
        listeners.add(ID, heard("first"));
        listeners.subscriptionAccepted(ID);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void listeners_added_for_the_same_subscribe_are_told_in_the_order_they_were_added() {
        listeners.add(ID, heard("first"));
        listeners.add(ID, heard("second"));

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first", "second");
    }

    @Test
    void a_listener_added_twice_is_told_once() {
        CatchupListener first = heard("first");
        listeners.add(ID, first);
        listeners.add(ID, first);

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first");
    }

    @Test
    void a_listener_told_and_added_again_keeps_being_told_after_the_next_subscribe() {
        CatchupListener first = heard("first");
        listeners.add(ID, first);
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, first);
        listeners.add(ID, heard("second"));

        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("first", "second");
    }

    @Test
    void a_removed_waiting_listener_is_not_told_after_the_next_subscribe() {
        CatchupListener refused = heard("refused");
        listeners.add(ID, heard("running"));
        listeners.subscriptionAccepted(ID);
        listeners.add(ID, refused);

        listeners.remove(ID, refused);
        listeners.subscriptionAccepted(ID);
        tellStarted();

        assertThat(heard).containsExactly("running");
    }

    @Test
    void a_removed_told_listener_is_not_told_and_the_others_are() {
        CatchupListener removed = heard("removed");
        listeners.add(ID, removed);
        listeners.add(ID, heard("kept"));
        listeners.subscriptionAccepted(ID);

        listeners.remove(ID, removed);
        tellStarted();

        assertThat(heard).containsExactly("kept");
    }

    @Test
    void removing_compares_by_identity() {
        listeners.add(ID, new Named("same", heard));
        listeners.subscriptionAccepted(ID);

        listeners.remove(ID, new Named("same", heard));
        tellStarted();

        assertThat(heard).containsExactly("same");
    }

    @Test
    void a_listener_that_throws_does_not_keep_the_next_one_from_being_told_and_its_failure_is_thrown() {
        IllegalStateException failure = new IllegalStateException("first failed");
        listeners.add(ID, throwing(failure));
        listeners.add(ID, heard("second"));
        listeners.subscriptionAccepted(ID);

        Throwable thrown = catchThrowable(this::tellStarted);

        assertThat(thrown).isSameAs(failure);
        assertThat(heard).containsExactly("second");
    }

    @Test
    void a_second_failure_is_suppressed_in_the_first() {
        IllegalStateException first = new IllegalStateException("first failed");
        AssertionError second = new AssertionError("second failed");
        listeners.add(ID, throwing(first));
        listeners.add(ID, throwing(second));
        listeners.subscriptionAccepted(ID);

        Throwable thrown = catchThrowable(this::tellStarted);

        assertThat(thrown).isSameAs(first);
        assertThat(thrown.getSuppressed()).containsExactly(second);
    }

    @Test
    void clear_removes_every_listener() {
        listeners.add(ID, heard("first"));
        listeners.subscriptionAccepted(ID);

        listeners.clear();

        assertThat(listeners.get(ID)).isNull();
    }

    private void tellStarted() {
        CatchupListener told = listeners.get(ID);
        assertThat(told).as("a listener to tell").isNotNull();
        told.catchupStarted(EPISODE);
    }

    private CatchupListener heard(String name) {
        return new Named(name, heard);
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
