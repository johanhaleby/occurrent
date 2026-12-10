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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Scope;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.occurrent.subscription.internal.AcknowledgedEvidence.MAX_ENCODED_LENGTH;

@DisplayNameGeneration(ReplaceUnderscores.class)
class AcknowledgedEventsTest {

    private static final Scope SCOPE = new Scope("subscription", "route", "feed", "selection");

    @Nested
    class Count_bound {

        @Test
        void drops_the_oldest_event_past_the_count() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 2);

            events.add(key("a"));
            events.add(key("b"));
            events.add(key("c"));

            assertThat(events.all().keys()).containsExactly(key("b"), key("c"));
            assertThat(events.contains(key("a"))).isFalse();
        }

        @Test
        void an_event_added_again_becomes_the_newest() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 2);

            events.add(key("a"));
            events.add(key("b"));
            events.add(key("a"));
            events.add(key("c"));

            assertThat(events.all().keys()).containsExactly(key("a"), key("c"));
        }

        @Test
        void holds_at_most_the_count_of_the_events_it_starts_with() {
            AcknowledgedEvidence initial = AcknowledgedEvidence.none(SCOPE).with(key("a"), 10).with(key("b"), 10).with(key("c"), 10);

            AcknowledgedEvents events = new AcknowledgedEvents(initial, 2);

            assertThat(events.all().keys()).containsExactly(key("b"), key("c"));
        }

        @Test
        void holds_every_event_it_starts_with_when_it_only_removes_events() {
            AcknowledgedEvents events = AcknowledgedEvents.of(evidenceOf("a", "b", "c", "d"));

            assertThat(events.all().keys()).containsExactly(largeKey("a"), largeKey("b"), largeKey("c"), largeKey("d"));
        }

        @Test
        void refuses_a_count_of_zero() {
            assertThatThrownBy(() -> new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 0)).isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class Size_of_the_events_held {

        @Test
        void contains_every_event_added_within_the_count_also_past_the_encoded_length_of_a_checkpoint() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);

            for (String name : new String[]{"a", "b", "c", "d"}) {
                events.add(largeKey(name));
            }

            assertThat(events.contains(largeKey("a"))).isTrue();
            assertThat(events.contains(largeKey("d"))).isTrue();
        }

        @Test
        void all_returns_every_event_held_past_the_encoded_length_of_a_checkpoint() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);

            for (String name : new String[]{"a", "b", "c", "d"}) {
                events.add(largeKey(name));
            }

            assertThat(events.all().keys()).containsExactly(largeKey("a"), largeKey("b"), largeKey("c"), largeKey("d"));
        }

        @Test
        void evidence_holds_the_newest_events_that_fit_in_a_checkpoint() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);

            for (String name : new String[]{"a", "b", "c", "d"}) {
                events.add(largeKey(name));
            }

            assertThat(events.evidence().keys()).containsExactly(largeKey("b"), largeKey("c"), largeKey("d"));
            assertThat(events.evidence().encode().length()).isLessThanOrEqualTo(MAX_ENCODED_LENGTH);
        }

        @Test
        void evidence_holds_the_newest_events_that_fit_in_a_checkpoint_when_it_starts_with_more_events() {
            AcknowledgedEvents events = new AcknowledgedEvents(evidenceOf("a", "b", "c", "d"), 1000);

            assertThat(events.evidence().keys()).containsExactly(largeKey("b"), largeKey("c"), largeKey("d"));
        }
    }

    @Nested
    class Removing_an_event {

        @Test
        void answers_whether_the_event_was_held() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 10);
            events.add(key("a"));

            assertThat(events.remove(key("a"))).isTrue();
            assertThat(events.remove(key("a"))).isFalse();
            assertThat(events.remove(key("never added"))).isFalse();
        }

        @Test
        void lets_an_older_event_that_now_fits_back_into_the_evidence() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);
            for (String name : new String[]{"a", "b", "c", "d"}) {
                events.add(largeKey(name));
            }

            events.remove(largeKey("d"));

            assertThat(events.evidence().keys()).containsExactly(largeKey("a"), largeKey("b"), largeKey("c"));
        }

        @Test
        void leaves_the_evidence_as_it_was_when_the_event_did_not_fit_in_it() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);
            for (String name : new String[]{"a", "b", "c", "d"}) {
                events.add(largeKey(name));
            }

            events.remove(largeKey("a"));

            assertThat(events.evidence().keys()).containsExactly(largeKey("b"), largeKey("c"), largeKey("d"));
            assertThat(events.contains(largeKey("a"))).isFalse();
        }

        @Test
        void is_empty_once_every_event_is_removed() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 10);
            events.add(key("a"));

            events.remove(key("a"));

            assertThat(events.isEmpty()).isTrue();
            assertThat(events.evidence().isEmpty()).isTrue();
        }
    }

    @Test
    void clear_removes_every_event() {
        AcknowledgedEvents events = new AcknowledgedEvents(evidenceOf("a", "b", "c", "d"), 1000);

        events.clear();

        assertThat(events.isEmpty()).isTrue();
        assertThat(events.contains(largeKey("a"))).isFalse();
        assertThat(events.all().isEmpty()).isTrue();
        assertThat(events.evidence().isEmpty()).isTrue();
        assertThat(events.evidence().scope()).isEqualTo(SCOPE);
    }

    @Nested
    class Evidence_with_an_event {

        @Test
        void holds_the_event_as_the_newest_without_adding_it() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 10);
            events.add(key("a"));

            AcknowledgedEvidence evidence = events.evidenceWith(key("b"));

            assertThat(evidence.keys()).containsExactly(key("a"), key("b"));
            assertThat(events.contains(key("b"))).isFalse();
            assertThat(events.all().keys()).containsExactly(key("a"));
            assertThat(events.evidence().keys()).containsExactly(key("a"));
        }

        @Test
        void is_bound_by_the_count() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 2);
            events.add(key("a"));
            events.add(key("b"));

            assertThat(events.evidenceWith(key("c")).keys()).containsExactly(key("b"), key("c"));
        }

        @Test
        void holds_the_newest_events_that_fit_in_a_checkpoint() {
            AcknowledgedEvents events = new AcknowledgedEvents(AcknowledgedEvidence.none(SCOPE), 1000);
            for (String name : new String[]{"a", "b", "c"}) {
                events.add(largeKey(name));
            }

            AcknowledgedEvidence evidence = events.evidenceWith(largeKey("d"));

            assertThat(evidence.keys()).containsExactly(largeKey("b"), largeKey("c"), largeKey("d"));
            assertThat(evidence.encode().length()).isLessThanOrEqualTo(MAX_ENCODED_LENGTH);
        }
    }

    // Four of them are more than the encoded length of a checkpoint allows, and three fit
    private static Key largeKey(String name) {
        return new Key(name + "x".repeat(10_000), "urn:test");
    }

    private static AcknowledgedEvidence evidenceOf(String... names) {
        AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE);
        for (String name : names) {
            evidence = evidence.with(largeKey(name), Integer.MAX_VALUE);
        }
        return evidence;
    }

    private static Key key(String id) {
        return new Key(id, "urn:test");
    }
}
