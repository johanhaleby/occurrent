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
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.BsonTimestamp;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;
import org.occurrent.subscription.mongodb.internal.MongoCommons.OpenedAt;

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
    void resumeTokenItOpenedAt_is_null_when_nothing_is_known_about_the_opening() {
        assertThat(MongoCommons.resumeTokenItOpenedAt(atToken("1"), null)).isNull();
    }

    @Test
    void resumeTokenItOpenedAt_is_null_for_a_stream_that_opened_at_a_time_or_at_the_present() {
        StartAt time = StartAt.checkpoint(new MongoOperationTimeCheckpoint(READABLE_TIME));

        assertThat(MongoCommons.resumeTokenItOpenedAt(time, new OpenedAt(time, time))).isNull();
        assertThat(MongoCommons.resumeTokenItOpenedAt(StartAt.now(), new OpenedAt(StartAt.now(), StartAt.now()))).isNull();
    }

    @Test
    void resumeTokenItOpenedAt_is_the_token_while_the_subscription_still_tracks_the_position_it_opened_at() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.resumeTokenItOpenedAt(opened, new OpenedAt(opened, opened))).isEqualTo(token(withTail("1")));
    }

    @Test
    void resumeTokenItOpenedAt_is_the_token_when_the_current_position_is_an_equal_position_and_not_the_same_instance() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.resumeTokenItOpenedAt(atToken("1"), new OpenedAt(opened, atToken("2")))).isEqualTo(token(withTail("1")));
    }

    @Test
    void resumeTokenItOpenedAt_is_null_once_the_subscription_has_moved_on_to_a_token_it_read() {
        StartAt opened = atToken("1");

        assertThat(MongoCommons.resumeTokenItOpenedAt(atToken("2"), new OpenedAt(opened, opened))).isNull();
    }

    @Test
    void resumeTokenItOpenedAt_is_null_once_the_subscription_has_moved_on_to_a_time() {
        StartAt opened = atToken("1");
        StartAt moved = StartAt.checkpoint(new MongoOperationTimeCheckpoint(READABLE_TIME));

        assertThat(MongoCommons.resumeTokenItOpenedAt(moved, new OpenedAt(opened, opened))).isNull();
    }

    @Test
    void resumeTokenItOpenedAt_does_not_evaluate_a_dynamic_current_position() {
        StartAt opened = atToken("1");
        int[] evaluations = {0};
        StartAt dynamic = StartAt.dynamic(() -> {
            evaluations[0]++;
            return opened;
        });

        assertThat(MongoCommons.resumeTokenItOpenedAt(dynamic, new OpenedAt(opened, atToken("2")))).isNull();
        assertThat(evaluations[0]).isZero();
    }

    @Test
    void resumeTokenItOpenedAt_is_the_token_for_the_dynamic_position_that_opened_the_stream() {
        StartAt opened = atToken("1");
        StartAt dynamic = StartAt.dynamic(() -> opened);

        assertThat(MongoCommons.resumeTokenItOpenedAt(dynamic, new OpenedAt(opened, dynamic))).isEqualTo(token(withTail("1")));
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
