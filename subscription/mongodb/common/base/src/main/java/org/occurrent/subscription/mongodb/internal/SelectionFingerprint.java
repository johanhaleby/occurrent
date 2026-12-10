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
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.json.JsonWriterSettings;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static java.util.Objects.requireNonNull;

/**
 * Internal, not part of the public API. A SHA-256 digest of a change stream pipeline, which two pipelines that select the
 * same events get when they differ only in the order of the values of {@code $in}, {@code $nin} or {@code $all} on a
 * field, or of the alternatives of {@code $and}, {@code $or} or {@code $nor}, in a {@code $match} stage. A filter built
 * from a {@link java.util.Set} writes those into the pipeline in the set's iteration order, which can change from one
 * JVM to the next.
 * <p>
 * Every other part of the pipeline counts as it is, including {@code $expr}, the value a field is compared with, and the
 * order of the fields in a document.
 */
@NullMarked
public final class SelectionFingerprint {
    private static final Set<String> ALTERNATIVES = Set.of("$and", "$or", "$nor");
    private static final Set<String> VALUE_SETS = Set.of("$in", "$nin", "$all");

    private static final DocumentCodec CODEC = new DocumentCodec(CodecRegistries.withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.STANDARD));

    private SelectionFingerprint() {
    }

    /**
     * The digest of {@code pipeline} as lowercase hex.
     */
    public static String of(List<Document> pipeline) {
        requireNonNull(pipeline, "pipeline cannot be null");
        StringBuilder json = new StringBuilder();
        pipeline.forEach(stage -> json.append(json(canonicalStage(stage))));
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(json.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is a mandatory algorithm for every Java implementation", e);
        }
    }

    private static Document canonicalStage(Document stage) {
        Document canonical = new Document();
        stage.forEach((name, value) -> canonical.put(name, name.equals("$match") && value instanceof Document query ? canonicalQuery(query) : value));
        return canonical;
    }

    private static Document canonicalQuery(Document query) {
        Document canonical = new Document();
        query.forEach((name, value) -> canonical.put(name, canonicalClause(name, value)));
        return canonical;
    }

    private static @Nullable Object canonicalClause(String name, @Nullable Object value) {
        if (ALTERNATIVES.contains(name) && value instanceof Collection<?> alternatives) {
            return sorted(alternatives.stream().map(alternative -> alternative instanceof Document query ? canonicalQuery(query) : alternative).toList());
        }
        if (!name.startsWith("$") && value instanceof Document operators && isOperators(operators)) {
            return canonicalOperators(operators);
        }
        return value;
    }

    private static Document canonicalOperators(Document operators) {
        Document canonical = new Document();
        operators.forEach((operator, operand) -> canonical.put(operator, canonicalOperand(operator, operand)));
        return canonical;
    }

    private static @Nullable Object canonicalOperand(String operator, @Nullable Object operand) {
        if (VALUE_SETS.contains(operator) && operand instanceof Collection<?> values) {
            return sorted(values);
        } else if (operator.equals("$not") && operand instanceof Document operators && isOperators(operators)) {
            return canonicalOperators(operators);
        } else if (operator.equals("$elemMatch") && operand instanceof Document query) {
            return isOperators(query) ? canonicalOperators(query) : canonicalQuery(query);
        }
        return operand;
    }

    // A document whose every key is an operator, such as {$in: [...]}, and not a document a field is compared with
    private static boolean isOperators(Document document) {
        return !document.isEmpty() && document.keySet().stream().allMatch(key -> key.startsWith("$"));
    }

    // Each element once, ordered by its JSON
    private static List<?> sorted(Collection<?> elements) {
        TreeMap<String, @Nullable Object> byJson = new TreeMap<>();
        elements.forEach(element -> byJson.put(json(new Document("v", element)), element));
        // Not List.copyOf, since a BSON null is a null element
        return Collections.unmodifiableList(new ArrayList<>(byJson.values()));
    }

    // The registry a change stream takes a pipeline with, so a type it accepts, such as Instant, does not stop the fingerprint.
    // Document.toJson() has a registry of its own that lacks those. The UUID representation only has to be fixed, not the driver's.
    private static String json(Document document) {
        return document.toJson(JsonWriterSettings.builder().build(), CODEC);
    }
}
