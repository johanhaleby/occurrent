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

import org.bson.BsonDocument;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.bson.Document;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedCheckpoint;
import org.occurrent.subscription.internal.AcknowledgedEvidence;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Key;
import org.occurrent.subscription.internal.AcknowledgedEvidence.Scope;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoCommonsAcknowledgedCheckpointTest {

    private static final MongoResumeTokenCheckpoint RESUME_TOKEN = new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("82ABCDEF")));
    private static final MongoOperationTimeCheckpoint OPERATION_TIME = new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1));
    private static final AcknowledgedEvidence EVIDENCE = AcknowledgedEvidence.none(new Scope("subscription-1", "stream", "events", "selection"))
            .with(new Key("1", "https://EXAMPLE.test/a"), 10);

    @Nested
    class A_live_checkpoint_with_evidence {

        @Test
        void keeps_the_resume_token_where_a_version_without_evidence_reads_it() {
            Document document = MongoCommons.generateCheckpointDocument("subscription-1", AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE));

            assertThat(document.get(MongoCommons.RESUME_TOKEN)).isEqualTo(RESUME_TOKEN.resumeToken);
            assertThat(document.getString(AcknowledgedCheckpoint.FIELD)).isEqualTo(EVIDENCE.encode());
        }

        @Test
        void is_read_back_with_its_evidence_from_a_resume_token() {
            Checkpoint checkpoint = AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE);

            Checkpoint readBack = readBack(checkpoint);

            assertThat(readBack).isEqualTo(checkpoint);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).contains(EVIDENCE);
            assertThat(AcknowledgedCheckpoint.cursorOf(readBack)).isEqualTo(RESUME_TOKEN);
        }

        @Test
        void is_read_back_with_its_evidence_from_an_operation_time() {
            Checkpoint checkpoint = AcknowledgedCheckpoint.of(OPERATION_TIME, EVIDENCE);

            Checkpoint readBack = readBack(checkpoint);

            assertThat(readBack).isEqualTo(checkpoint);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).contains(EVIDENCE);
            assertThat(AcknowledgedCheckpoint.cursorOf(readBack)).isEqualTo(OPERATION_TIME);
        }

        @Test
        void keeps_its_evidence_in_its_string_form() {
            StringBasedCheckpoint asString = new StringBasedCheckpoint(AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE).asString());

            assertThat(AcknowledgedCheckpoint.evidenceOf(asString)).contains(EVIDENCE);
            assertThat(AcknowledgedCheckpoint.cursorOf(asString).asString()).isEqualTo(RESUME_TOKEN.asString());
        }

        @Test
        void opens_the_change_stream_at_the_native_resume_token() {
            assertThat(openedAt(AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE))).containsExactly(RESUME_TOKEN.resumeToken);
        }

        @Test
        void opens_the_change_stream_at_the_native_resume_token_from_its_string_form() {
            assertThat(openedAt(new StringBasedCheckpoint(AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE).asString()))).containsExactly(RESUME_TOKEN.resumeToken);
        }
    }

    @Nested
    class A_replay_checkpoint_with_evidence_on_its_live_start {

        @Test
        void keeps_the_evidence_with_the_live_start() {
            GlobalCheckpoint checkpoint = GlobalCheckpoint.of(42, AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE), 7, 40);

            Document document = MongoCommons.generateCheckpointDocument("subscription-1", checkpoint);

            assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("position:42");
            assertThat(document).doesNotContainKeys(MongoCommons.RESUME_TOKEN, AcknowledgedCheckpoint.FIELD);
            assertThat(document.get(MongoCommons.CATCHUP_LIVE_FROM, Document.class))
                    .isEqualTo(new Document(MongoCommons.RESUME_TOKEN, RESUME_TOKEN.resumeToken).append(AcknowledgedCheckpoint.FIELD, EVIDENCE.encode()));
        }

        @Test
        void is_read_back_with_its_evidence() {
            GlobalCheckpoint checkpoint = GlobalCheckpoint.of(42, AcknowledgedCheckpoint.of(OPERATION_TIME, EVIDENCE), 7, 40);

            Checkpoint readBack = readBack(checkpoint);

            assertThat(readBack).isEqualTo(checkpoint);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).contains(EVIDENCE);
        }

        @Test
        void is_read_back_with_its_evidence_when_stored_from_its_string_form() {
            GlobalCheckpoint checkpoint = GlobalCheckpoint.of(42, AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE), 7, 40);

            Checkpoint readBack = readBack(new StringBasedCheckpoint(checkpoint.asString()));

            assertThat(readBack).isEqualTo(checkpoint);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).contains(EVIDENCE);
            assertThat(AcknowledgedCheckpoint.cursorOf(((GlobalCheckpoint) readBack).liveFrom().orElseThrow())).isEqualTo(RESUME_TOKEN);
        }
    }

    @Nested
    class A_checkpoint_without_evidence {

        @Test
        void is_stored_as_a_plain_resume_token() {
            Document document = MongoCommons.generateCheckpointDocument("subscription-1", AcknowledgedCheckpoint.of(RESUME_TOKEN, AcknowledgedEvidence.none(EVIDENCE.scope())));

            assertThat(document).doesNotContainKey(AcknowledgedCheckpoint.FIELD);
            assertThat(readBack(RESUME_TOKEN)).isEqualTo(RESUME_TOKEN);
        }

        @Test
        void is_read_from_a_document_without_the_field_as_before() {
            Document document = MongoCommons.generateCheckpointDocument("subscription-1", AcknowledgedCheckpoint.of(RESUME_TOKEN, EVIDENCE));
            document.remove(AcknowledgedCheckpoint.FIELD);

            Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));

            assertThat(readBack).isEqualTo(RESUME_TOKEN);
        }
    }

    @Nested
    class Evidence_that_names_the_fields_of_a_change_stream_position {

        private final AcknowledgedEvidence namingTheFields = AcknowledgedEvidence.none(EVIDENCE.scope()).with(new Key("resumeToken", "operationTime"), 10);

        @Test
        void opens_an_operation_time_from_its_string_form_as_an_operation_time() {
            List<BsonTimestamp> appliedOperationTimes = new ArrayList<>();
            StringBasedCheckpoint asString = new StringBasedCheckpoint(AcknowledgedCheckpoint.of(OPERATION_TIME, namingTheFields).asString());

            List<BsonDocument> appliedResumeTokens = openedAt(asString, appliedOperationTimes);

            assertThat(appliedResumeTokens).isEmpty();
            assertThat(appliedOperationTimes).containsExactly(OPERATION_TIME.operationTime);
            assertThat(AcknowledgedCheckpoint.evidenceOf(asString)).contains(namingTheFields);
        }

        @Test
        void reads_an_operation_time_back_as_an_operation_time() {
            Checkpoint readBack = readBack(AcknowledgedCheckpoint.of(OPERATION_TIME, namingTheFields));

            assertThat(AcknowledgedCheckpoint.cursorOf(readBack)).isEqualTo(OPERATION_TIME);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).contains(namingTheFields);
        }
    }

    @Nested
    class Evidence_this_version_cannot_read {

        @Test
        void resumes_from_the_native_position_without_evidence() {
            Document document = MongoCommons.generateResumeTokenStreamPositionDocument("subscription-1", RESUME_TOKEN.resumeToken);
            document.put(AcknowledgedCheckpoint.FIELD, "02ff");

            Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));

            assertThat(AcknowledgedCheckpoint.cursorOf(readBack)).isEqualTo(RESUME_TOKEN);
            assertThat(AcknowledgedCheckpoint.evidenceOf(readBack)).isEmpty();
            assertThat(AcknowledgedCheckpoint.holdsUnreadableEvidence(readBack)).isTrue();
        }

        @Test
        void is_written_back_as_it_was_stored() {
            Document document = MongoCommons.generateResumeTokenStreamPositionDocument("subscription-1", RESUME_TOKEN.resumeToken);
            document.put(AcknowledgedCheckpoint.FIELD, "02ff");

            Document writtenBack = MongoCommons.generateCheckpointDocument("subscription-1", MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document)));

            assertThat(writtenBack.getString(AcknowledgedCheckpoint.FIELD)).isEqualTo("02ff");
        }

        @Test
        void that_is_not_a_string_is_ignored() {
            Document document = MongoCommons.generateResumeTokenStreamPositionDocument("subscription-1", RESUME_TOKEN.resumeToken);
            document.put(AcknowledgedCheckpoint.FIELD, 42);

            assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(RESUME_TOKEN);
        }
    }

    private static Checkpoint readBack(Checkpoint checkpoint) {
        return MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(MongoCommons.generateCheckpointDocument("subscription-1", checkpoint)));
    }

    private static List<BsonDocument> openedAt(Checkpoint checkpoint) {
        return openedAt(checkpoint, new ArrayList<>());
    }

    private static List<BsonDocument> openedAt(Checkpoint checkpoint, List<BsonTimestamp> appliedOperationTimes) {
        List<BsonDocument> appliedResumeTokens = new ArrayList<>();
        MongoCommons.applyStartPosition("options", (options, token) -> {
            appliedResumeTokens.add(token);
            return options;
        }, (options, time) -> {
            appliedOperationTimes.add(time);
            return options;
        }, StartAt.checkpoint(checkpoint), new SubscriptionModelContext(MongoCommonsAcknowledgedCheckpointTest.class));
        return appliedResumeTokens;
    }

    private static Document asStored(Document document) {
        return Document.parse(document.toJson());
    }
}
