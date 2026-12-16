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

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.StartAtCheckpoint;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons.OpenedAt;
import org.occurrent.subscription.mongodb.internal.MongoCommons.RefusedResumeTokens;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoCommonsResumeTokenTest {

    // 0x82, seconds 0x65f1a2b3 and increment 0x00000007, then the rest of a key string
    private static final String READABLE = "8265F1A2B300000007" + "46645F69640064" + "5A10";
    private static final BsonTimestamp READABLE_TIME = new BsonTimestamp(0x65f1a2b3, 7);

    @Test
    void a_readable_token_gives_the_exact_seconds_and_increment_it_holds() {
        assertThat(MongoCommons.clusterTimeOf(token(READABLE))).isEqualTo(READABLE_TIME);
    }

    @Test
    void the_bytes_after_the_cluster_time_are_not_read() {
        assertThat(MongoCommons.clusterTimeOf(token("8265F1A2B300000007"))).isEqualTo(READABLE_TIME);
        assertThat(MongoCommons.clusterTimeOf(token("8265F1A2B300000007zz not hex at all"))).isEqualTo(READABLE_TIME);
    }

    @Test
    void lower_and_upper_case_hex_give_the_same_time() {
        assertThat(MongoCommons.clusterTimeOf(token(READABLE.toLowerCase()))).isEqualTo(READABLE_TIME);
        assertThat(MongoCommons.clusterTimeOf(token(READABLE.toUpperCase()))).isEqualTo(READABLE_TIME);
    }

    @Test
    void the_largest_increment_and_seconds_are_read_as_unsigned() {
        assertThat(MongoCommons.clusterTimeOf(token("82FFFFFFFFFFFFFFFF"))).isEqualTo(new BsonTimestamp(-1, -1));
    }

    @Test
    void a_token_that_is_not_hex_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(token("not hex at all, nor long"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("8265F1A2B30000000G"))).isNull();
    }

    @Test
    void a_token_that_does_not_start_with_the_timestamp_byte_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(token("8165F1A2B300000007"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("0065F1A2B300000007"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("8365F1A2B300000007"))).isNull();
    }

    @Test
    void a_token_shorter_than_the_type_byte_and_eight_bytes_of_time_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(token(""))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("82"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("8265F1A2B3000000"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("8265F1A2B30000000"))).isNull();
    }

    @Test
    void a_token_without_data_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(new BsonDocument())).isNull();
        assertThat(MongoCommons.clusterTimeOf(new BsonDocument("data", new BsonString(READABLE)))).isNull();
    }

    @Test
    void a_token_whose_data_is_not_a_string_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(new BsonDocument("_data", new BsonInt32(1)))).isNull();
        assertThat(MongoCommons.clusterTimeOf(new BsonDocument("_data", new BsonTimestamp(READABLE_TIME.getValue())))).isNull();
    }

    @Test
    void a_token_with_zero_seconds_gives_null_whatever_the_increment() {
        assertThat(MongoCommons.clusterTimeOf(token("820000000000000000"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(token("820000000000000007" + "5A10"))).isNull();
    }

    @Test
    void a_checkpoint_gives_the_time_of_its_token_however_it_is_stored() {
        MongoResumeTokenCheckpoint checkpoint = new MongoResumeTokenCheckpoint(token(READABLE));

        assertThat(MongoCommons.clusterTimeOf(checkpoint)).isEqualTo(READABLE_TIME);
        assertThat(MongoCommons.clusterTimeOf(new StringBasedCheckpoint(checkpoint.asString()))).isEqualTo(READABLE_TIME);
    }

    @Test
    void a_checkpoint_without_a_resume_token_or_with_an_unreadable_one_gives_null() {
        assertThat(MongoCommons.clusterTimeOf(new MongoOperationTimeCheckpoint(READABLE_TIME))).isNull();
        assertThat(MongoCommons.clusterTimeOf(new StringBasedCheckpoint("position:3"))).isNull();
        assertThat(MongoCommons.clusterTimeOf(new MongoResumeTokenCheckpoint(token("00")))).isNull();
    }

    @Test
    void refusedResumeToken_is_the_token_an_opening_at_it_sent_when_mongodb_refuses_it_with_280_before_reading_anything() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.refusedResumeToken(commandError(280), new OpenedAt(opened, opened), false)).isEqualTo(token(withTail("1")));
    }

    @Test
    void refusedResumeToken_finds_a_280_that_spring_wraps_in_an_exception_of_its_own() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.refusedResumeToken(new IllegalStateException("translated", commandError(280)), new OpenedAt(opened, opened), false)).isEqualTo(token(withTail("1")));
    }

    @Test
    void refusedResumeToken_is_null_for_any_error_but_280() {
        StartAt opened = atToken("1");
        OpenedAt openedAt = new OpenedAt(opened, opened);

        assertThat(MongoCommons.refusedResumeToken(commandError(286), openedAt, false)).isNull();
        assertThat(MongoCommons.refusedResumeToken(commandError(136), openedAt, false)).isNull();
        assertThat(MongoCommons.refusedResumeToken(new IllegalStateException("not mongo"), openedAt, false)).isNull();
    }

    @Test
    void refusedResumeToken_is_null_once_the_opening_has_read_since_it_opened() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.refusedResumeToken(commandError(280), new OpenedAt(opened, opened), true)).isNull();
    }

    @Test
    void refusedResumeToken_is_null_for_an_opening_mapped_to_the_time_inside_a_token_refused_before() {
        StartAt opened = atToken("1");
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), READABLE_TIME);

        assertThat(MongoCommons.refusedResumeToken(commandError(280), OpenedAt.of(opened, opened, refused), false)).isNull();
    }

    @Test
    void refusedResumeToken_is_null_for_an_opening_at_a_time_or_at_the_present() {
        StartAt time = StartAt.checkpoint(new MongoOperationTimeCheckpoint(READABLE_TIME));

        assertThat(MongoCommons.refusedResumeToken(commandError(280), new OpenedAt(time, time), false)).isNull();
        assertThat(MongoCommons.refusedResumeToken(commandError(280), new OpenedAt(StartAt.now(), StartAt.now()), false)).isNull();
    }

    @Test
    void refusedResumeToken_is_null_when_nothing_is_known_about_the_opening() {
        assertThat(MongoCommons.refusedResumeToken(commandError(280), null, false)).isNull();
    }

    @Test
    void an_opening_at_a_token_mongodb_has_not_refused_opens_at_that_token() {
        StartAt opened = atToken("1");
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("2")), READABLE_TIME);

        OpenedAt openedAt = OpenedAt.of(opened, opened, refused);

        assertThat(openedAt.changeStreamPosition()).isSameAs(opened);
        assertThat(openedAt.refusedTokenTime()).isNull();
        assertThat(openedAt.resumeToken()).isEqualTo(token(withTail("1")));
    }

    @Test
    void an_opening_at_a_token_mongodb_refused_opens_at_the_time_inside_it_and_keeps_the_token_as_its_position() {
        StartAt opened = atToken("1");
        BsonTimestamp refusedAt = new BsonTimestamp(0x65f1a2b3, 9);
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), refusedAt);

        OpenedAt openedAt = OpenedAt.of(opened, opened, refused);

        assertThat(openedAt.changeStreamPosition()).isInstanceOfSatisfying(StartAtCheckpoint.class, position -> assertThat(position.checkpoint).isEqualTo(new MongoOperationTimeCheckpoint(refusedAt)));
        assertThat(openedAt.refusedTokenTime()).isEqualTo(refusedAt);
        assertThat(openedAt.openingPosition()).isSameAs(opened);
        assertThat(openedAt.resumeToken()).isEqualTo(token(withTail("1")));
    }

    @Test
    void an_opening_at_a_time_or_at_the_present_opens_there_whatever_was_refused() {
        StartAt time = StartAt.checkpoint(new MongoOperationTimeCheckpoint(READABLE_TIME));
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), READABLE_TIME);

        assertThat(OpenedAt.of(time, time, refused).changeStreamPosition()).isSameAs(time);
        assertThat(OpenedAt.of(StartAt.now(), StartAt.now(), refused).changeStreamPosition()).isInstanceOf(StartAt.Now.class);
    }

    @Test
    void a_refused_token_is_added_once_and_keeps_the_time_it_was_first_added_with() {
        RefusedResumeTokens refused = new RefusedResumeTokens();
        BsonTimestamp later = new BsonTimestamp(0x65f1a2b3, 8);

        assertThat(refused.add(token(withTail("1")), READABLE_TIME)).isTrue();
        assertThat(refused.add(token(withTail("1")), later)).isFalse();
        assertThat(refused.timeOf(token(withTail("1")))).isEqualTo(READABLE_TIME);
    }

    @Test
    void a_refused_token_is_found_under_the_value_it_had_when_added_after_the_caller_changes_it() {
        RefusedResumeTokens refused = new RefusedResumeTokens();
        BsonDocument added = token(withTail("1"));
        refused.add(added, READABLE_TIME);

        added.put("_data", new BsonString(withTail("2")));

        assertThat(refused.timeOf(token(withTail("1")))).isEqualTo(READABLE_TIME);
        assertThat(refused.timeOf(token(withTail("2")))).isNull();
    }

    @Test
    void the_refused_token_record_keeps_only_the_last_64_distinct_tokens() {
        RefusedResumeTokens refused = new RefusedResumeTokens();
        int attempts = 256;
        for (int attempt = 0; attempt < attempts; attempt++) {
            refused.add(token(withTail("%04X".formatted(attempt))), READABLE_TIME);
        }

        for (int attempt = 0; attempt < attempts; attempt++) {
            BsonTimestamp remembered = refused.timeOf(token(withTail("%04X".formatted(attempt))));
            assertThat(remembered).as("cluster time remembered for token %d", attempt)
                    .isEqualTo(attempt >= attempts - 64 ? READABLE_TIME : null);
        }
    }

    @Test
    void a_token_never_refused_and_no_token_have_no_refused_time() {
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), READABLE_TIME);

        assertThat(refused.timeOf(token(withTail("2")))).isNull();
        assertThat(refused.timeOf(null)).isNull();
    }

    @Test
    void a_loss_of_history_on_an_opening_mapped_to_the_time_of_a_refused_token_names_the_token() {
        StartAt opened = atToken("1");
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), READABLE_TIME);

        assertThat(MongoCommons.lostFrom(opened, OpenedAt.of(opened, opened, refused))).isEqualTo(new MongoResumeTokenCheckpoint(token(withTail("1"))));
    }

    @Test
    void a_loss_of_history_on_a_dynamic_opening_mapped_to_the_time_of_a_refused_token_names_the_token_without_asking_the_function_again() {
        StartAt opened = atToken("1");
        int[] evaluations = {0};
        StartAt dynamic = StartAt.dynamic(() -> {
            evaluations[0]++;
            return opened;
        });
        RefusedResumeTokens refused = new RefusedResumeTokens();
        refused.add(token(withTail("1")), READABLE_TIME);

        assertThat(MongoCommons.lostFrom(dynamic, OpenedAt.of(opened, dynamic, refused))).isEqualTo(new MongoResumeTokenCheckpoint(token(withTail("1"))));
        assertThat(evaluations[0]).isZero();
    }

    @Test
    void an_unreadable_token_error_explains_how_to_replay_the_gap_for_a_named_subscription() {
        String message = MongoCommons.unreadableResumeTokenRefusedMessage("orders", token("820000000000000000"));

        assertThat(message).contains("orders", "280", "820000000000000000", "MongoOperationTimeCheckpoint", "before the first missing event",
                "A new subscription id starts at the present by default", "oplog", "event store").doesNotContain("replays the history");
    }

    @Test
    void an_unreadable_token_error_for_a_flux_explains_replay_without_assuming_a_subscription_id() {
        String message = MongoCommons.unreadableResumeTokenRefusedMessage(null, token("820000000000000000"));

        assertThat(message).contains("MongoOperationTimeCheckpoint", "before the first missing event", "oplog", "event store")
                .doesNotContain("subscription id");
    }

    private static MongoCommandException commandError(int code) {
        return new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code)).append("errmsg", new BsonString("error " + code)), new ServerAddress());
    }

    private static String withTail(String tail) {
        return READABLE + tail;
    }

    private static StartAt atToken(String tail) {
        return StartAt.checkpoint(new MongoResumeTokenCheckpoint(token(withTail(tail))));
    }

    private static BsonDocument token(String data) {
        return new BsonDocument("_data", new BsonString(data));
    }
}
