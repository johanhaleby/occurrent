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

package org.occurrent.subscription.mongodb.internal;

import org.bson.Document;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class SelectionFingerprintTest {

    @Nested
    class Pipelines_that_select_the_same_events {

        @Test
        void get_the_same_digest_when_the_values_of_in_come_in_another_order() {
            assertThat(SelectionFingerprint.of(match(field("fullDocument.type", "$in", List.of("A", "B", "C")))))
                    .isEqualTo(SelectionFingerprint.of(match(field("fullDocument.type", "$in", List.of("C", "A", "B")))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_nin_come_in_another_order() {
            assertThat(SelectionFingerprint.of(match(field("fullDocument.type", "$nin", List.of("A", "B", "C")))))
                    .isEqualTo(SelectionFingerprint.of(match(field("fullDocument.type", "$nin", List.of("C", "B", "A")))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_all_come_in_another_order() {
            assertThat(SelectionFingerprint.of(match(field("fullDocument.tags", "$all", List.of("A", "B", "C")))))
                    .isEqualTo(SelectionFingerprint.of(match(field("fullDocument.tags", "$all", List.of("B", "C", "A")))));
        }

        @Test
        void get_the_same_digest_when_the_alternatives_of_or_come_in_another_order() {
            Document first = field("fullDocument.type", "$eq", "A");
            Document second = field("fullDocument.source", "$in", List.of("urn:a", "urn:b"));

            assertThat(SelectionFingerprint.of(match(new Document("$or", List.of(first, second)))))
                    .isEqualTo(SelectionFingerprint.of(match(new Document("$or", List.of(second, first)))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_in_inside_an_alternative_of_or_come_in_another_order() {
            Document type = field("fullDocument.type", "$in", List.of("A", "B"));
            Document reorderedType = field("fullDocument.type", "$in", List.of("B", "A"));
            Document subject = field("fullDocument.subject", "$eq", "s");

            assertThat(SelectionFingerprint.of(match(new Document("$or", List.of(type, subject)))))
                    .isEqualTo(SelectionFingerprint.of(match(new Document("$or", List.of(subject, reorderedType)))));
        }
    }

    @Nested
    class Pipelines_that_select_other_events {

        @Test
        void get_another_digest_when_the_values_of_in_differ() {
            assertThat(SelectionFingerprint.of(match(field("fullDocument.type", "$in", List.of("A", "B")))))
                    .isNotEqualTo(SelectionFingerprint.of(match(field("fullDocument.type", "$in", List.of("A", "C")))));
        }

        @Test
        void get_another_digest_when_an_array_inside_expr_comes_in_another_order() {
            Document expression = new Document("$expr", new Document("$in", List.of("$fullDocument.type", List.of("A", "B"))));
            Document reordered = new Document("$expr", new Document("$in", List.of("$fullDocument.type", List.of("B", "A"))));

            assertThat(SelectionFingerprint.of(match(expression))).isNotEqualTo(SelectionFingerprint.of(match(reordered)));
        }

        @Test
        void get_another_digest_when_an_embedded_document_compared_by_equality_has_its_fields_in_another_order() {
            Document first = new Document("fullDocument.data", new Document("x", 1).append("y", 2));
            Document second = new Document("fullDocument.data", new Document("y", 2).append("x", 1));

            assertThat(SelectionFingerprint.of(match(first))).isNotEqualTo(SelectionFingerprint.of(match(second)));
        }

        @Test
        void get_another_digest_when_the_array_a_field_is_compared_with_comes_in_another_order() {
            Document first = new Document("fullDocument.tags", List.of("A", "B"));
            Document second = new Document("fullDocument.tags", List.of("B", "A"));

            assertThat(SelectionFingerprint.of(match(first))).isNotEqualTo(SelectionFingerprint.of(match(second)));
        }
    }

    @Test
    void a_digest_is_the_lowercase_hex_of_a_sha_256() {
        assertThat(SelectionFingerprint.of(match(field("fullDocument.type", "$in", List.of("A"))))).matches("[0-9a-f]{64}");
    }

    private static List<Document> match(Document query) {
        return List.of(new Document("$match", query));
    }

    private static Document field(String name, String operator, Object operand) {
        return new Document(name, new Document(operator, operand));
    }
}
