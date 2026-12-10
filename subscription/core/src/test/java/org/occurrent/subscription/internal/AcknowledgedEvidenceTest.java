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

import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Scope;

import java.net.URI;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.internal.AcknowledgedEvidence.MAX_ENCODED_LENGTH;

@DisplayNameGeneration(ReplaceUnderscores.class)
class AcknowledgedEvidenceTest {

    private static final Scope SCOPE = new Scope("subscription", "route", "feed", "selection");

    @Nested
    class Identity {

        @Test
        void an_event_is_known_by_the_exact_text_of_its_source() {
            Key upperCaseHost = Key.of(CloudEventBuilder.v1().withId("1").withSource(URI.create("https://EXAMPLE.test/a")).withType("type").build());
            Key lowerCaseHost = Key.of(CloudEventBuilder.v1().withId("1").withSource(URI.create("https://example.test/a")).withType("type").build());

            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE).with(upperCaseHost, 10);

            assertThat(evidence.contains(new Key("1", "https://EXAMPLE.test/a"))).isTrue();
            assertThat(evidence.contains(lowerCaseHost)).isFalse();
        }
    }

    @Nested
    class Count_bound {

        @Test
        void drops_the_oldest_identity_past_the_count() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE)
                    .with(key("a"), 2)
                    .with(key("b"), 2)
                    .with(key("c"), 2);

            assertThat(evidence.keys()).containsExactly(key("b"), key("c"));
        }

        @Test
        void an_identity_acknowledged_again_becomes_the_newest() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE)
                    .with(key("a"), 2)
                    .with(key("b"), 2)
                    .with(key("a"), 2)
                    .with(key("c"), 2);

            assertThat(evidence.keys()).containsExactly(key("a"), key("c"));
        }
    }

    @Nested
    class Size_bound {

        @Test
        void does_not_limit_the_identities_held_in_memory() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE);
            for (String name : new String[]{"a", "b", "c", "d"}) {
                evidence = evidence.with(largeKey(name), 1000);
            }

            assertThat(evidence.keys()).containsExactly(largeKey("a"), largeKey("b"), largeKey("c"), largeKey("d"));
        }

        @Test
        void fitted_holds_the_newest_identities_that_fit_in_the_encoded_length() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE);
            for (String name : new String[]{"a", "b", "c", "d"}) {
                evidence = evidence.with(largeKey(name), 1000);
            }

            assertThat(evidence.fitted().keys()).containsExactly(largeKey("b"), largeKey("c"), largeKey("d"));
            assertThat(evidence.fitted().encode().length()).isLessThanOrEqualTo(MAX_ENCODED_LENGTH);
        }

        @Test
        void fitted_is_the_evidence_itself_when_every_identity_fits() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE).with(key("a"), 10).with(key("b"), 10);

            assertThat(evidence.fitted()).isSameAs(evidence);
        }

        @Test
        void encodes_the_newest_identities_that_fit_in_the_encoded_length() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE);
            for (String name : new String[]{"a", "b", "c", "d"}) {
                evidence = evidence.with(largeKey(name), 1000);
            }

            String encoded = evidence.encode();

            assertThat(encoded.length()).isLessThanOrEqualTo(MAX_ENCODED_LENGTH);
            assertThat(AcknowledgedEvidence.decode(encoded).map(AcknowledgedEvidence::keys)).contains(List.of(largeKey("b"), largeKey("c"), largeKey("d")));
        }

        @Test
        void many_small_identities_are_read_back_as_the_fitted_evidence() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE);
            for (int i = 0; i < 800; i++) {
                evidence = evidence.with(new Key(i + "x".repeat(200), "urn:test"), 1000);
            }

            assertThat(evidence.keys()).hasSize(800);
            assertThat(evidence.fitted().keys()).hasSizeLessThan(800).isNotEmpty();
            assertThat(AcknowledgedEvidence.decode(evidence.encode())).contains(evidence.fitted());
        }

        @Test
        void leaves_an_identity_that_does_not_fit_on_its_own_out_of_the_encoding() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE).with(new Key("x".repeat(MAX_ENCODED_LENGTH), "urn:test"), 10);

            assertThat(evidence.isEmpty()).isFalse();
            assertThat(evidence.fitted().isEmpty()).isTrue();
            assertThat(AcknowledgedEvidence.decode(evidence.encode()).map(AcknowledgedEvidence::isEmpty)).contains(true);
        }
    }

    @Nested
    class Encoding {

        @Test
        void reads_back_what_it_wrote() {
            AcknowledgedEvidence evidence = AcknowledgedEvidence.none(SCOPE).with(key("a"), 10).with(new Key("b", "https://EXAMPLE.test/a"), 10);

            assertThat(AcknowledgedEvidence.decode(evidence.encode())).contains(evidence);
        }

        @Test
        void holds_neither_field_name_a_change_stream_position_is_stored_under() {
            String encoded = AcknowledgedEvidence.none(SCOPE).with(new Key("resumeToken", "operationTime"), 10).encode();

            assertThat(encoded).matches("[0-9a-f]+");
        }

        @Test
        void reads_nothing_from_text_it_did_not_write() {
            String encoded = AcknowledgedEvidence.none(SCOPE).with(key("a"), 10).encode();

            assertThat(AcknowledgedEvidence.decode("not evidence")).isEmpty();
            assertThat(AcknowledgedEvidence.decode(encoded + "00")).isEmpty();
            assertThat(AcknowledgedEvidence.decode(encoded.substring(0, encoded.length() - 2))).isEmpty();
            assertThat(AcknowledgedEvidence.decode("02" + encoded.substring(2))).isEmpty();
        }
    }

    private static Key key(String id) {
        return new Key(id, "urn:test");
    }

    // Four of them are more than the encoded length allows, and three fit
    private static Key largeKey(String name) {
        return new Key(name + "x".repeat(10_000), "urn:test");
    }
}
