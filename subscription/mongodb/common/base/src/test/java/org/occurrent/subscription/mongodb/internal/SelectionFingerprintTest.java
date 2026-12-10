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

import com.mongodb.MongoClientSettings;
import org.bson.BsonBinarySubType;
import org.bson.BsonBinaryWriter;
import org.bson.BsonRegularExpression;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Binary;
import org.bson.types.Code;
import org.bson.types.CodeWithScope;
import org.bson.types.Decimal128;
import org.bson.types.MaxKey;
import org.bson.types.MinKey;
import org.bson.types.ObjectId;
import org.bson.types.Symbol;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HexFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.function.Function;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class SelectionFingerprintTest {

    @Nested
    class Pipelines_that_select_the_same_events {

        @Test
        void get_the_same_digest_when_the_values_of_in_come_in_another_order() {
            assertThat(fingerprint(match(field("fullDocument.type", "$in", List.of("A", "B", "C")))))
                    .isEqualTo(fingerprint(match(field("fullDocument.type", "$in", List.of("C", "A", "B")))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_nin_come_in_another_order() {
            assertThat(fingerprint(match(field("fullDocument.type", "$nin", List.of("A", "B", "C")))))
                    .isEqualTo(fingerprint(match(field("fullDocument.type", "$nin", List.of("C", "B", "A")))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_all_come_in_another_order() {
            assertThat(fingerprint(match(field("fullDocument.tags", "$all", List.of("A", "B", "C")))))
                    .isEqualTo(fingerprint(match(field("fullDocument.tags", "$all", List.of("B", "C", "A")))));
        }

        @Test
        void get_the_same_digest_when_the_alternatives_of_or_come_in_another_order() {
            Document first = field("fullDocument.type", "$eq", "A");
            Document second = field("fullDocument.source", "$in", List.of("urn:a", "urn:b"));

            assertThat(fingerprint(match(new Document("$or", List.of(first, second)))))
                    .isEqualTo(fingerprint(match(new Document("$or", List.of(second, first)))));
        }

        @Test
        void get_the_same_digest_when_the_values_of_in_inside_an_alternative_of_or_come_in_another_order() {
            Document type = field("fullDocument.type", "$in", List.of("A", "B"));
            Document reorderedType = field("fullDocument.type", "$in", List.of("B", "A"));
            Document subject = field("fullDocument.subject", "$eq", "s");

            assertThat(fingerprint(match(new Document("$or", List.of(type, subject)))))
                    .isEqualTo(fingerprint(match(new Document("$or", List.of(subject, reorderedType)))));
        }
    }

    @Nested
    class A_null_among_the_values {

        @Test
        void a_null_among_the_values_of_in_does_not_stop_the_fingerprint() {
            assertThat(fingerprint(match(field("fullDocument.subject", "$in", Arrays.asList(null, "abc")))))
                    .matches("[0-9a-f]{64}");
        }

        @Test
        void a_null_among_the_values_of_in_gets_the_same_digest_in_another_order() {
            assertThat(fingerprint(match(field("fullDocument.subject", "$in", Arrays.asList(null, "abc")))))
                    .isEqualTo(fingerprint(match(field("fullDocument.subject", "$in", Arrays.asList("abc", null)))));
        }

        @Test
        void a_null_among_the_values_of_in_gets_another_digest_than_the_values_without_it() {
            assertThat(fingerprint(match(field("fullDocument.subject", "$in", Arrays.asList(null, "abc")))))
                    .isNotEqualTo(fingerprint(match(field("fullDocument.subject", "$in", List.of("abc")))));
        }
    }

    @Nested
    class Pipelines_that_select_other_events {

        @Test
        void get_another_digest_when_the_values_of_in_differ() {
            assertThat(fingerprint(match(field("fullDocument.type", "$in", List.of("A", "B")))))
                    .isNotEqualTo(fingerprint(match(field("fullDocument.type", "$in", List.of("A", "C")))));
        }

        @Test
        void get_another_digest_when_an_array_inside_expr_comes_in_another_order() {
            Document expression = new Document("$expr", new Document("$in", List.of("$fullDocument.type", List.of("A", "B"))));
            Document reordered = new Document("$expr", new Document("$in", List.of("$fullDocument.type", List.of("B", "A"))));

            assertThat(fingerprint(match(expression))).isNotEqualTo(fingerprint(match(reordered)));
        }

        @Test
        void get_another_digest_when_an_embedded_document_compared_by_equality_has_its_fields_in_another_order() {
            Document first = new Document("fullDocument.data", new Document("x", 1).append("y", 2));
            Document second = new Document("fullDocument.data", new Document("y", 2).append("x", 1));

            assertThat(fingerprint(match(first))).isNotEqualTo(fingerprint(match(second)));
        }

        @Test
        void get_another_digest_when_the_array_a_field_is_compared_with_comes_in_another_order() {
            Document first = new Document("fullDocument.tags", List.of("A", "B"));
            Document second = new Document("fullDocument.tags", List.of("B", "A"));

            assertThat(fingerprint(match(first))).isNotEqualTo(fingerprint(match(second)));
        }
    }

    @Test
    void a_digest_is_the_lowercase_hex_of_a_sha_256() {
        assertThat(fingerprint(match(field("fullDocument.type", "$in", List.of("A"))))).matches("[0-9a-f]{64}");
    }

    @Nested
    class Operands_of_every_bson_value_type {
        private static final long SEED = 20260610L;
        private static final int CASES = 20;
        private static final String HEX = "[0-9a-f]{64}";

        // Whether the order of the operand list is irrelevant to the events a pipeline selects
        private record Shape(String name, boolean orderInsensitive, Function<List<Object>, List<Document>> pipeline) {
        }

        private static final List<Shape> SHAPES = List.of(
                new Shape("$in", true, values -> match(field("fullDocument.f", "$in", values))),
                new Shape("$nin", true, values -> match(field("fullDocument.f", "$nin", values))),
                new Shape("$all", true, values -> match(field("fullDocument.f", "$all", values))),
                new Shape("$elemMatch operators", true, values -> match(field("fullDocument.f", "$elemMatch", new Document("$in", values)))),
                new Shape("$elemMatch query", true, values -> match(field("fullDocument.f", "$elemMatch", new Document("sub", new Document("$in", values))))),
                new Shape("$not operators", true, values -> match(field("fullDocument.f", "$not", new Document("$in", values)))),
                new Shape("$not query", true, values -> match(field("fullDocument.f", "$not", new Document("$elemMatch", new Document("sub", new Document("$nin", values)))))),
                new Shape("$and", true, values -> match(new Document("$and", alternatives(values)))),
                new Shape("$or", true, values -> match(new Document("$or", alternatives(values)))),
                new Shape("$nor", true, values -> match(new Document("$nor", alternatives(values)))),
                new Shape("$expr", false, values -> match(new Document("$expr", new Document("$in", Arrays.asList("$fullDocument.f", values))))));

        private static final Map<String, Function<Random, Object>> TYPES = types();

        @TestFactory
        List<DynamicTest> of_never_throws_and_ignores_the_order_of_the_values_but_not_their_identity() {
            List<DynamicTest> tests = new ArrayList<>();
            TYPES.forEach((type, generator) -> SHAPES.forEach(shape -> tests.add(DynamicTest.dynamicTest(type + " under " + shape.name(), () -> {
                long seed = SEED ^ (type + shape.name()).hashCode();
                Random random = new Random(seed);
                for (int i = 0; i < CASES; i++) {
                    List<Object> operand = operand(generator, random);
                    String label = "seed=" + seed + " case=" + i + " type=" + type + " shape=" + shape.name() + " operand=" + describe(operand);
                    String digest = digest(shape.pipeline().apply(operand), label);
                    assertThat(digest).as(label).matches(HEX);

                    for (int shuffle = 0; shuffle < 5; shuffle++) {
                        List<Object> shuffled = new ArrayList<>(operand);
                        Collections.shuffle(shuffled, random);
                        String shuffledLabel = label + " shuffled=" + describe(shuffled);
                        String shuffledDigest = digest(shape.pipeline().apply(shuffled), shuffledLabel);
                        if (shape.orderInsensitive()) {
                            assertThat(shuffledDigest).as(shuffledLabel).isEqualTo(digest);
                        } else if (!describe(shuffled).equals(describe(operand))) {
                            assertThat(shuffledDigest).as(shuffledLabel).isNotEqualTo(digest);
                        }
                    }

                    List<Object> replaced = new ArrayList<>(operand);
                    replaced.set(random.nextInt(replaced.size()), differentFrom(operand, generator, random));
                    String replacedLabel = label + " replaced=" + describe(replaced);
                    assertThat(digest(shape.pipeline().apply(replaced), replacedLabel)).as(replacedLabel).isNotEqualTo(digest);
                }
            }))));
            return tests;
        }

        @TestFactory
        List<DynamicTest> swapping_two_fields_of_a_document_changes_the_digest() {
            Map<String, Function<List<Object>, List<Document>>> original = new LinkedHashMap<>();
            Map<String, Function<List<Object>, List<Document>>> swapped = new LinkedHashMap<>();
            original.put("a document compared by equality", pair -> match(new Document("fullDocument.data", new Document("a", pair.get(0)).append("b", pair.get(1)))));
            swapped.put("a document compared by equality", pair -> match(new Document("fullDocument.data", new Document("b", pair.get(1)).append("a", pair.get(0)))));
            original.put("a document inside $expr", pair -> match(new Document("$expr", new Document("$eq", Arrays.asList("$fullDocument.data", new Document("a", pair.get(0)).append("b", pair.get(1)))))));
            swapped.put("a document inside $expr", pair -> match(new Document("$expr", new Document("$eq", Arrays.asList("$fullDocument.data", new Document("b", pair.get(1)).append("a", pair.get(0)))))));
            original.put("the fields of $expr", pair -> match(new Document("$expr", new Document("x", pair.get(0)).append("y", pair.get(1)))));
            swapped.put("the fields of $expr", pair -> match(new Document("$expr", new Document("y", pair.get(1)).append("x", pair.get(0)))));
            original.put("a document inside $in", pair -> match(field("fullDocument.f", "$in", List.of(new Document("a", pair.get(0)).append("b", pair.get(1))))));
            swapped.put("a document inside $in", pair -> match(field("fullDocument.f", "$in", List.of(new Document("b", pair.get(1)).append("a", pair.get(0))))));

            List<DynamicTest> tests = new ArrayList<>();
            TYPES.forEach((type, generator) -> original.forEach((shape, build) -> tests.add(DynamicTest.dynamicTest(type + " in " + shape, () -> {
                long seed = SEED ^ (type + shape).hashCode();
                Random random = new Random(seed);
                for (int i = 0; i < CASES; i++) {
                    List<Object> operand = operand(generator, random);
                    List<Object> pair = Arrays.asList(operand.get(0), operand.get(1));
                    String label = "seed=" + seed + " case=" + i + " type=" + type + " shape=" + shape + " pair=" + describe(pair);
                    assertThat(digest(swapped.get(shape).apply(pair), label + " swapped")).as(label).isNotEqualTo(digest(build.apply(pair), label));
                }
            }))));
            return tests;
        }

        private static List<Document> alternatives(List<Object> values) {
            return values.stream().map(value -> new Document("fullDocument.f", value)).toList();
        }

        private static String digest(List<Document> pipeline, String label) {
            try {
                return fingerprint(pipeline);
            } catch (RuntimeException e) {
                throw new AssertionError(label + " threw " + e, e);
            }
        }

        // Two to five distinct values, topped up with strings for a type that has fewer
        private static List<Object> operand(Function<Random, Object> generator, Random random) {
            int size = 2 + random.nextInt(4);
            List<Object> values = new ArrayList<>();
            for (int attempt = 0; values.size() < size && attempt < 100; attempt++) {
                Object candidate = generator.apply(random);
                if (!clashes(values, candidate)) {
                    values.add(candidate);
                }
            }
            while (values.size() < 2) {
                values.add("filler-" + values.size());
            }
            return values;
        }

        private static Object differentFrom(List<Object> values, Function<Random, Object> generator, Random random) {
            for (int attempt = 0; attempt < 100; attempt++) {
                Object candidate = generator.apply(random);
                if (!clashes(values, candidate)) {
                    return candidate;
                }
            }
            return "replacement-" + random.nextInt();
        }

        // Equal, or numerically equal, to one of the values
        private static boolean clashes(List<Object> values, Object candidate) {
            return values.stream().anyMatch(value -> describe(value).equals(describe(candidate)) || numericallyEqual(value, candidate));
        }

        private static boolean numericallyEqual(Object first, Object second) {
            Double a = asDouble(first);
            Double b = asDouble(second);
            return a != null && b != null && (a.equals(b) || a.doubleValue() == b.doubleValue());
        }

        private static Double asDouble(Object value) {
            if (value instanceof Decimal128 decimal) {
                if (decimal.isNaN()) {
                    return Double.NaN;
                } else if (decimal.isInfinite()) {
                    return decimal.isNegative() ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
                }
                return decimal.equals(Decimal128.NEGATIVE_ZERO) ? Double.valueOf(-0.0d) : Double.valueOf(decimal.bigDecimalValue().doubleValue());
            }
            return value instanceof Number number ? number.doubleValue() : null;
        }

        private static String describe(Object value) {
            try {
                return new Document("v", value).toJson();
            } catch (RuntimeException e) {
                return String.valueOf(value) + " (no json: " + e + ")";
            }
        }

        private static Map<String, Function<Random, Object>> types() {
            Map<String, Function<Random, Object>> types = new LinkedHashMap<>();
            types.put("null", random -> random.nextInt(3) == 0 ? null : "s" + random.nextInt(1000));
            types.put("String", random -> "s" + random.nextInt(100_000));
            types.put("Boolean", random -> random.nextBoolean());
            types.put("Int32", random -> random.nextInt());
            types.put("Int64", random -> random.nextLong());
            types.put("Double", random -> switch (random.nextInt(10)) {
                case 0 -> Double.NaN;
                case 1 -> Double.POSITIVE_INFINITY;
                case 2 -> Double.NEGATIVE_INFINITY;
                case 3 -> -0.0d;
                case 4 -> 0.0d;
                default -> random.nextDouble() * 1000;
            });
            types.put("Decimal128", random -> switch (random.nextInt(8)) {
                case 0 -> Decimal128.NaN;
                case 1 -> Decimal128.POSITIVE_INFINITY;
                case 2 -> Decimal128.NEGATIVE_INFINITY;
                case 3 -> Decimal128.NEGATIVE_ZERO;
                default -> new Decimal128(new BigDecimal(BigInteger.valueOf(random.nextLong()), random.nextInt(10)));
            });
            types.put("BigDecimal", random -> new BigDecimal(BigInteger.valueOf(random.nextLong()), random.nextInt(10)));
            types.put("Date", random -> new Date(random.nextInt(2_000_000_000) * 1000L + random.nextInt(1000)));
            types.put("Instant", random -> Instant.ofEpochMilli(random.nextInt(2_000_000_000) * 1000L + random.nextInt(1000)));
            types.put("ObjectId", random -> new ObjectId(new Date(random.nextInt(2_000_000_000) * 1000L), random.nextInt(0xFFFFFF)));
            types.put("UUID", random -> new UUID(random.nextLong(), random.nextLong()));
            types.put("byte[]", random -> bytes(random));
            types.put("Binary", random -> new Binary((byte) random.nextInt(3), bytes(random)));
            types.put("Pattern", random -> Pattern.compile("p" + random.nextInt(1000), random.nextBoolean() ? Pattern.CASE_INSENSITIVE : 0));
            types.put("BsonRegularExpression", random -> new BsonRegularExpression("p" + random.nextInt(1000), random.nextBoolean() ? "i" : "m"));
            types.put("BsonTimestamp", random -> new BsonTimestamp(random.nextInt(Integer.MAX_VALUE), random.nextInt(1000)));
            types.put("MinKey", random -> new MinKey());
            types.put("MaxKey", random -> new MaxKey());
            types.put("Symbol", random -> new Symbol("sym" + random.nextInt(100_000)));
            types.put("Code", random -> new Code("f" + random.nextInt(100_000) + "()"));
            types.put("CodeWithScope", random -> new CodeWithScope("f" + random.nextInt(100_000) + "()", new Document("x", random.nextInt(1000))));
            types.put("Document", random -> new Document("a", random.nextInt(100_000)).append("b", "s" + random.nextInt(1000)));
            types.put("Document holding null", random -> new Document("a", random.nextInt(100_000)).append("n", null));
            types.put("List", random -> List.of("s" + random.nextInt(100_000), random.nextInt(1000), new Document("a", random.nextInt(1000))));
            types.put("List holding null", random -> Arrays.asList("s" + random.nextInt(100_000), null, random.nextInt(1000), List.of(random.nextInt(1000))));
            List<Function<Random, Object>> generators = new ArrayList<>(types.values());
            types.put("mixed", random -> generators.get(random.nextInt(generators.size())).apply(random));
            types.put("mixed list", random -> {
                List<Object> list = new ArrayList<>();
                int size = 1 + random.nextInt(4);
                for (int i = 0; i < size; i++) {
                    list.add(generators.get(random.nextInt(generators.size())).apply(random));
                }
                return list;
            });
            return types;
        }

        private static byte[] bytes(Random random) {
            byte[] bytes = new byte[1 + random.nextInt(8)];
            random.nextBytes(bytes);
            return bytes;
        }
    }

    @Nested
    class Operands_that_encode_differently {
        private static final long SEED = 20261210L;
        private static final int PER_TYPE = 6;
        private static final CodecRegistry REGISTRY = CodecRegistries.withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.STANDARD);

        @Test
        void an_instant_and_a_document_with_the_key_date_get_three_different_digests_alone_and_together() {
            Instant instant = Instant.parse("2025-01-01T00:00:00Z");
            Document instantValue = new Document("t", instant);
            Document lookalike = new Document("t", new Document("$date", "2025-01-01T00:00:00Z"));

            String onlyInstant = fingerprint(inOf(instantValue));
            String onlyLookalike = fingerprint(inOf(lookalike));
            String both = fingerprint(inOf(instantValue, lookalike));

            assertThat(onlyInstant).as("$in [{t: Instant}] against $in [{t: {$date: String}}]").isNotEqualTo(onlyLookalike);
            assertThat(onlyInstant).as("$in [{t: Instant}] against $in with both").isNotEqualTo(both);
            assertThat(onlyLookalike).as("$in [{t: {$date: String}}] against $in with both").isNotEqualTo(both);
        }

        @Test
        void an_in_with_one_operand_gets_another_digest_than_an_in_with_any_operand_of_another_encoding() {
            List<Object> operands = operands();
            Map<String, Object> bySeenDigest = new LinkedHashMap<>();
            Map<String, String> encodingOfDigest = new LinkedHashMap<>();
            int distinctEncodings = 0;

            for (Object operand : operands) {
                String encoding = HexFormat.of().formatHex(encode(operand));
                String digest = fingerprint(inOf(operand));
                String earlierEncoding = encodingOfDigest.putIfAbsent(digest, encoding);
                if (earlierEncoding == null) {
                    bySeenDigest.put(digest, operand);
                    distinctEncodings++;
                } else {
                    assertThat(encoding)
                            .as("$in [%s] and $in [%s] have the same fingerprint, so a pipeline that selects one would be taken for one that selects the other, though the BSON encodings %s and %s differ",
                                    describe(bySeenDigest.get(digest)), describe(operand), earlierEncoding, encoding)
                            .isEqualTo(earlierEncoding);
                }
            }

            assertThat(distinctEncodings).as("the generated operands cover many encodings").isGreaterThan(100);
        }

        @Test
        void an_in_with_two_operands_of_another_encoding_each_gets_a_digest_unlike_the_in_with_either_alone() {
            List<Object> lookalikes = lookalikePairs();
            for (int i = 0; i < lookalikes.size(); i += 2) {
                Object typed = lookalikes.get(i);
                Object imitation = lookalikes.get(i + 1);
                String both = fingerprint(inOf(typed, imitation));
                assertThat(both)
                        .as("$in [%s, %s] against $in [%s]", describe(typed), describe(imitation), describe(typed))
                        .isNotEqualTo(fingerprint(inOf(typed)));
                assertThat(both)
                        .as("$in [%s, %s] against $in [%s]", describe(typed), describe(imitation), describe(imitation))
                        .isNotEqualTo(fingerprint(inOf(imitation)));
                assertThat(fingerprint(inOf(imitation, typed)))
                        .as("$in [%s, %s] against the same operands in the other order", describe(imitation), describe(typed))
                        .isEqualTo(both);
            }
        }

        // The typed value of each extended JSON wrapper followed by the document that imitates it
        private static List<Object> lookalikePairs() {
            UUID uuid = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
            ObjectId objectId = new ObjectId("507f1f77bcf86cd799439011");
            return List.of(
                    Instant.parse("2025-01-01T00:00:00Z"), new Document("$date", "2025-01-01T00:00:00Z"),
                    new Date(1735689600000L), new Document("$date", new Document("$numberLong", "1735689600000")),
                    objectId, new Document("$oid", "507f1f77bcf86cd799439011"),
                    123L, new Document("$numberLong", "123"),
                    new Decimal128(new BigDecimal("1.5")), new Document("$numberDecimal", "1.5"),
                    new Binary((byte) 0, new byte[]{1, 2, 3}), new Document("$binary", new Document("base64", "AQID").append("subType", "00")),
                    new Binary((byte) 0, new byte[]{1, 2, 3}), new Document("$binary", "AQID").append("$type", "00"),
                    new BsonRegularExpression("p", "i"), new Document("$regularExpression", new Document("pattern", "p").append("options", "i")),
                    new BsonTimestamp(1, 2), new Document("$timestamp", new Document("t", 1).append("i", 2)),
                    new MinKey(), new Document("$minKey", 1),
                    new MaxKey(), new Document("$maxKey", 1),
                    new Symbol("sym"), new Document("$symbol", "sym"),
                    new Code("f()"), new Document("$code", "f()"),
                    new CodeWithScope("f()", new Document("x", 1)), new Document("$code", "f()").append("$scope", new Document("x", 1)),
                    uuid, new Document("$uuid", uuid.toString()),
                    new Document("t", Instant.parse("2025-01-01T00:00:00Z")), new Document("t", new Document("$date", "2025-01-01T00:00:00Z")),
                    new Document("t", objectId), new Document("t", new Document("$oid", "507f1f77bcf86cd799439011")),
                    new Document("t", uuid), new Document("t", new Document("$uuid", uuid.toString())));
        }

        // Every generated type a few times, each wrapped in a document and a list as well, and the lookalikes
        private static List<Object> operands() {
            List<Object> operands = new ArrayList<>(lookalikePairs());
            TYPES().forEach((type, generator) -> {
                Random random = new Random(SEED ^ type.hashCode());
                for (int i = 0; i < PER_TYPE; i++) {
                    Object value = generator.apply(random);
                    operands.add(value);
                    operands.add(new Document("t", value));
                    operands.add(Arrays.asList(value, value));
                }
            });
            return operands;
        }

        private static Map<String, Function<Random, Object>> TYPES() {
            return Operands_of_every_bson_value_type.types();
        }

        private static List<Document> inOf(Object... operands) {
            return match(field("fullDocument.f", "$in", Arrays.asList(operands)));
        }

        // Independent of the class under test, so it does not share a mistake with it
        private static byte[] encode(Object operand) {
            BasicOutputBuffer buffer = new BasicOutputBuffer();
            try (BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
                REGISTRY.get(Document.class).encode(writer, new Document("v", operand), EncoderContext.builder().build());
            }
            return buffer.toByteArray();
        }

        private static String describe(Object value) {
            return String.valueOf(value) + " (" + (value == null ? "null" : value.getClass().getSimpleName()) + ")";
        }
    }

    private static final CodecRegistry STANDARD = CodecRegistries.withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.STANDARD);
    private static final CodecRegistry JAVA_LEGACY = CodecRegistries.withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.JAVA_LEGACY);

    private static String fingerprint(List<Document> pipeline) {
        return SelectionFingerprint.of(pipeline, STANDARD);
    }

    private static List<Document> inUuid(Object operand) {
        return match(field("fullDocument.id", "$in", List.of(operand)));
    }

    private static Binary standardSubtype4(UUID uuid) {
        ByteBuffer bytes = ByteBuffer.allocate(16).putLong(uuid.getMostSignificantBits()).putLong(uuid.getLeastSignificantBits());
        return new Binary(BsonBinarySubType.UUID_STANDARD, bytes.array());
    }

    @Test
    void a_uuid_and_the_same_uuid_as_a_subtype_4_binary_get_different_digests_under_a_java_legacy_registry() {
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

        String asUuid = SelectionFingerprint.of(inUuid(uuid), JAVA_LEGACY);
        String asBinary = SelectionFingerprint.of(inUuid(standardSubtype4(uuid)), JAVA_LEGACY);

        assertThat(asUuid)
                .as("$in [UUID %s] against $in [the same UUID as a subtype 4 Binary] under a JAVA_LEGACY registry, which sends the UUID as subtype 3 and the Binary as subtype 4, so MongoDB matches different documents", uuid)
                .isNotEqualTo(asBinary);
    }

    @Test
    void the_same_two_pipelines_get_the_same_digest_under_a_standard_registry() {
        UUID uuid = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");

        assertThat(SelectionFingerprint.of(inUuid(uuid), STANDARD))
                .as("$in [UUID %s] against $in [the same UUID as a subtype 4 Binary] under a STANDARD registry, which sends both as subtype 4", uuid)
                .isEqualTo(SelectionFingerprint.of(inUuid(standardSubtype4(uuid)), STANDARD));
    }

    private static List<Document> match(Document query) {
        return List.of(new Document("$match", query));
    }

    private static Document field(String name, String operator, Object operand) {
        return new Document(name, new Document(operator, operand));
    }
}
