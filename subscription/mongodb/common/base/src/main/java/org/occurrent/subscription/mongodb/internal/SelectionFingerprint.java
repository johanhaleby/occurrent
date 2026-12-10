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
import org.bson.BsonArray;
import org.bson.BsonBinaryReader;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDocument;
import org.bson.BsonValue;
import org.bson.Document;
import org.bson.UuidRepresentation;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.EncoderContext;
import org.bson.codecs.configuration.CodecRegistries;
import org.bson.codecs.configuration.CodecRegistry;
import org.bson.io.BasicOutputBuffer;
import org.jspecify.annotations.NullMarked;

import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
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
 * The digest is taken over the BSON encoding of the pipeline, not over its JSON text, since JSON cannot tell a
 * date from a document with the key {@code $date}. Those values and alternatives are ordered by their encoded bytes, the
 * type byte included, and each is kept once. Two pipelines get the same digest exactly when their encodings are equal
 * after that.
 * <p>
 * Every other part of the pipeline counts as it is, including {@code $expr}, the value a field is compared with, and the
 * order of the fields in a document.
 */
@NullMarked
public final class SelectionFingerprint {
    private static final Set<String> ALTERNATIVES = Set.of("$and", "$or", "$nor");
    private static final Set<String> VALUE_SETS = Set.of("$in", "$nin", "$all");

    // The registry a change stream takes a pipeline with, so a type it accepts, such as Instant, does not stop the fingerprint.
    // The UUID representation only has to be fixed, not the driver's.
    private static final CodecRegistry REGISTRY = CodecRegistries.withUuidRepresentation(MongoClientSettings.getDefaultCodecRegistry(), UuidRepresentation.STANDARD);
    private static final BsonDocumentCodec BSON_DOCUMENT_CODEC = new BsonDocumentCodec();

    private SelectionFingerprint() {
    }

    /**
     * The digest of {@code pipeline} as lowercase hex.
     */
    public static String of(List<Document> pipeline) {
        requireNonNull(pipeline, "pipeline cannot be null");
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            // An encoded stage starts with its length, so the stages cannot run together
            pipeline.forEach(stage -> digest.update(encode(canonicalStage(toBson(stage)))));
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is a mandatory algorithm for every Java implementation", e);
        }
    }

    private static BsonDocument canonicalStage(BsonDocument stage) {
        BsonDocument canonical = new BsonDocument();
        stage.forEach((name, value) -> canonical.put(name, name.equals("$match") && value.isDocument() ? canonicalQuery(value.asDocument()) : value));
        return canonical;
    }

    private static BsonDocument canonicalQuery(BsonDocument query) {
        BsonDocument canonical = new BsonDocument();
        query.forEach((name, value) -> canonical.put(name, canonicalClause(name, value)));
        return canonical;
    }

    private static BsonValue canonicalClause(String name, BsonValue value) {
        if (ALTERNATIVES.contains(name) && value.isArray()) {
            BsonArray alternatives = new BsonArray();
            value.asArray().forEach(alternative -> alternatives.add(alternative.isDocument() ? canonicalQuery(alternative.asDocument()) : alternative));
            return sorted(alternatives);
        }
        if (!name.startsWith("$") && value.isDocument() && isOperators(value.asDocument())) {
            return canonicalOperators(value.asDocument());
        }
        return value;
    }

    private static BsonDocument canonicalOperators(BsonDocument operators) {
        BsonDocument canonical = new BsonDocument();
        operators.forEach((operator, operand) -> canonical.put(operator, canonicalOperand(operator, operand)));
        return canonical;
    }

    private static BsonValue canonicalOperand(String operator, BsonValue operand) {
        if (VALUE_SETS.contains(operator) && operand.isArray()) {
            return sorted(operand.asArray());
        } else if (operator.equals("$not") && operand.isDocument() && isOperators(operand.asDocument())) {
            return canonicalOperators(operand.asDocument());
        } else if (operator.equals("$elemMatch") && operand.isDocument()) {
            BsonDocument query = operand.asDocument();
            return isOperators(query) ? canonicalOperators(query) : canonicalQuery(query);
        }
        return operand;
    }

    // A document whose every key is an operator, such as {$in: [...]}, and not a document a field is compared with
    private static boolean isOperators(BsonDocument document) {
        return !document.isEmpty() && document.keySet().stream().allMatch(key -> key.startsWith("$"));
    }

    // Each element once, ordered by its encoding
    private static BsonArray sorted(BsonArray elements) {
        TreeMap<byte[], BsonValue> byEncoding = new TreeMap<>(Arrays::compareUnsigned);
        // A BSON value only encodes inside a document, which also puts its type byte in the bytes that are compared
        elements.forEach(element -> byEncoding.put(encode(new BsonDocument("v", element)), element));
        return new BsonArray(List.copyOf(byEncoding.values()));
    }

    private static BsonDocument toBson(Document document) {
        BasicOutputBuffer buffer = new BasicOutputBuffer();
        try (BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
            REGISTRY.get(Document.class).encode(writer, document, EncoderContext.builder().build());
        }
        // Read back into BsonValues, so nothing is left to a lazy wrapper around the Document
        try (BsonBinaryReader reader = new BsonBinaryReader(ByteBuffer.wrap(buffer.toByteArray()))) {
            return BSON_DOCUMENT_CODEC.decode(reader, DecoderContext.builder().build());
        }
    }

    private static byte[] encode(BsonDocument document) {
        BasicOutputBuffer buffer = new BasicOutputBuffer();
        try (BsonBinaryWriter writer = new BsonBinaryWriter(buffer)) {
            BSON_DOCUMENT_CODEC.encode(writer, document, EncoderContext.builder().build());
        }
        return buffer.toByteArray();
    }
}
