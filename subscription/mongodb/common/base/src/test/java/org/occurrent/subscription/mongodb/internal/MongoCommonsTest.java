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
import org.bson.Document;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.subscription.CatchupTimeCheckpoint;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StringBasedCheckpoint;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.mongodb.MongoOperationTimeCheckpoint;
import org.occurrent.subscription.mongodb.MongoResumeTokenCheckpoint;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

@DisplayNameGeneration(ReplaceUnderscores.class)
class MongoCommonsTest {

    @Test
    void is_catchup_position_is_true_for_the_positions_a_catchup_subscription_model_stores() {
        assertAll(
                () -> assertThat(MongoCommons.isCatchupPosition(StartAt.checkpoint(GlobalCheckpoint.of(7)))).isTrue(),
                () -> assertThat(MongoCommons.isCatchupPosition(StartAt.checkpoint(CatchupTimeCheckpoint.of("2026-01-01T00:00:00Z", GlobalCheckpoint.of(7), "2026-01-01T00:00:00Z")))).isTrue()
        );
    }

    @Test
    void is_catchup_position_is_false_for_the_present_a_resume_token_and_null() {
        assertAll(
                () -> assertThat(MongoCommons.isCatchupPosition(StartAt.now())).isFalse(),
                () -> assertThat(MongoCommons.isCatchupPosition(StartAt.checkpoint(new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("token")))))).isFalse(),
                () -> assertThat(MongoCommons.isCatchupPosition(null)).isFalse()
        );
    }

    @Test
    void extract_write_version_returns_empty_when_document_is_null() {
        OptionalLong result = MongoCommons.extractWriteVersion(null);

        assertThat(result).isEmpty();
    }

    @Test
    void extract_write_version_returns_empty_when_key_is_absent() {
        Document document = new Document("_id", "subscription-1");

        OptionalLong result = MongoCommons.extractWriteVersion(document);

        assertThat(result).isEmpty();
    }

    @Test
    void extract_write_version_returns_empty_when_value_is_null() {
        Document document = new Document("_id", "subscription-1")
                .append(MongoCommons.WRITE_VERSION, null);

        OptionalLong result = MongoCommons.extractWriteVersion(document);

        assertThat(result).isEmpty();
    }

    @Test
    void extract_write_version_returns_the_value_when_present() {
        Document document = new Document("_id", "subscription-1")
                .append(MongoCommons.WRITE_VERSION, 42L);

        OptionalLong result = MongoCommons.extractWriteVersion(document);

        assertThat(result).hasValue(42L);
    }

    private static final SubscriptionModelContext CONTEXT = new SubscriptionModelContext(MongoCommonsTest.class);
    private static final BsonTimestamp OPERATION_TIME = new BsonTimestamp(1_700_000_000, 7);
    private static final StartAt RESUME_TOKEN_POSITION = StartAt.checkpoint(new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("8263"))));

    // Keyed by name, since the toString of a checkpoint with no operation time throws
    private static Map<String, StartAt> checkpointsWithoutAPayload() {
        return Map.of("resume token", StartAt.checkpoint(new MongoResumeTokenCheckpoint(null)), "operation time", StartAt.checkpoint(new MongoOperationTimeCheckpoint(null)));
    }

    @Test
    void a_checkpoint_whose_payload_is_null_is_a_missing_position() {
        checkpointsWithoutAPayload().forEach((name, position) ->
                assertThat(MongoCommons.isMissingPosition(position)).as("is missing for the " + name + " checkpoint").isTrue());
    }

    @Test
    void the_present_the_default_a_catchup_position_an_unrecognized_checkpoint_null_and_real_positions_are_not_a_missing_position() {
        List<StartAt> positions = new ArrayList<>(List.of(StartAt.now(), StartAt.subscriptionModelDefault(), StartAt.checkpoint(GlobalCheckpoint.of(7)), StartAt.checkpoint(new StringBasedCheckpoint("unrecognized")),
                RESUME_TOKEN_POSITION, StartAt.checkpoint(new MongoOperationTimeCheckpoint(OPERATION_TIME))));
        positions.add(null);

        for (StartAt position : positions) {
            assertThat(MongoCommons.isMissingPosition(position)).as("is missing for " + position).isFalse();
        }
    }

    @Test
    void decoding_a_checkpoint_whose_payload_is_null_is_refused_instead_of_decoded_to_the_present() {
        checkpointsWithoutAPayload().forEach((name, position) -> {
            Throwable thrown = catchThrowable(() -> MongoCommons.decodeStartPosition(position, CONTEXT));

            assertThat(thrown).as("decoding the " + name + " checkpoint").isInstanceOfSatisfying(UnsupportedStartAtException.class, e -> assertThat(e.startAt()).isSameAs(position));
        });
    }

    @Test
    void a_fixed_checkpoint_string_with_a_null_operation_time_does_not_open_a_change_stream() {
        StartAt answered = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));

        assertNullOperationTimePreventsOpening(answered, answered);
    }

    @Test
    void a_dynamic_checkpoint_string_with_a_null_operation_time_does_not_open_a_change_stream() {
        StartAt answered = StartAt.checkpoint(new StringBasedCheckpoint("{\"operationTime\":null}"));
        AtomicInteger asked = new AtomicInteger();
        StartAt dynamic = StartAt.dynamic(ctx -> {
            asked.incrementAndGet();
            return answered;
        });

        assertNullOperationTimePreventsOpening(dynamic, answered);
        assertThat(asked).hasValue(1);
    }

    private static void assertNullOperationTimePreventsOpening(StartAt startAt, StartAt answered) {
        AtomicBoolean opened = new AtomicBoolean();
        Throwable thrown = catchThrowable(() -> {
            MongoCommons.decodeStartPosition(startAt, CONTEXT);
            opened.set(true);
        });

        assertAll(
                () -> assertThat(opened).as("change stream opening reached after decoding").isFalse(),
                () -> assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class)
                        .satisfies(refusal -> {
                            UnsupportedStartAtException unsupported = (UnsupportedStartAtException) refusal;
                            assertThat(unsupported.startAt()).isSameAs(answered);
                            assertThat(MongoCommons.isStartPositionRefusal(unsupported)).isTrue();
                        })
        );
    }

    @Test
    void a_history_probe_does_not_open_a_change_stream_for_a_checkpoint_string_with_a_null_operation_time() {
        Checkpoint checkpoint = new StringBasedCheckpoint("{\"operationTime\":null}");
        AtomicBoolean commandSent = new AtomicBoolean();

        Throwable thrown = catchThrowable(() -> MongoCommons.canResumeFrom("events", checkpoint, command -> {
            commandSent.set(true);
            return new Document();
        }));

        assertAll(
                () -> assertThat(commandSent).as("aggregate command sent").isFalse(),
                () -> assertThat(thrown).isExactlyInstanceOf(UnsupportedStartAtException.class)
        );
    }

    @Test
    void applying_a_checkpoint_whose_payload_is_null_is_refused_and_calls_no_setter() {
        checkpointsWithoutAPayload().forEach((name, position) -> {
            List<String> calls = new ArrayList<>();

            Throwable thrown = catchThrowable(() -> MongoCommons.applyStartPosition("start", (t, token) -> {
                calls.add("resumeToken=" + token);
                return "wrong";
            }, (t, time) -> {
                calls.add("operationTime=" + time);
                return "wrong";
            }, position, CONTEXT));

            assertAll(
                    () -> assertThat(thrown).as("applying the " + name + " checkpoint").isInstanceOf(UnsupportedStartAtException.class),
                    () -> assertThat(calls).as("setters called for the " + name + " checkpoint").isEmpty()
            );
        });
    }

    @Test
    void checking_a_checkpoint_whose_payload_is_null_is_refused() {
        checkpointsWithoutAPayload().forEach((name, position) ->
                assertThatThrownBy(() -> MongoCommons.checkStartPosition(position, CONTEXT)).as("checking the " + name + " checkpoint").isInstanceOf(UnsupportedStartAtException.class));
    }

    @Test
    void a_start_position_that_is_dynamic_is_not_refused_when_it_is_checked() {
        StartAt dynamic = StartAt.dynamic(ctx -> StartAt.checkpoint(new MongoResumeTokenCheckpoint(null)));

        assertThatCode(() -> MongoCommons.checkStartPosition(dynamic, CONTEXT)).doesNotThrowAnyException();
    }

    @Test
    void not_after_refuses_a_checkpoint_whose_payload_is_null_when_there_is_a_refused_time() {
        checkpointsWithoutAPayload().forEach((name, position) ->
                assertThatThrownBy(() -> MongoCommons.notAfter(position, OPERATION_TIME, null)).as("not after for the " + name + " checkpoint").isInstanceOf(UnsupportedStartAtException.class));
    }

    @Test
    void a_start_position_that_sets_no_driver_position_decodes_to_an_empty_position_and_applies_nothing() {
        List<StartAt> positions = new ArrayList<>(List.of(StartAt.now(), StartAt.subscriptionModelDefault(), StartAt.checkpoint(GlobalCheckpoint.of(7)), StartAt.checkpoint(new StringBasedCheckpoint("unrecognized"))));
        positions.add(null);

        for (StartAt position : positions) {
            MongoCommons.DecodedStartPosition decoded = MongoCommons.decodeStartPosition(position, CONTEXT);
            List<String> calls = new ArrayList<>();
            String result = decoded.applyTo("start", (t, token) -> {
                calls.add("resumeToken");
                return "wrong";
            }, (t, time) -> {
                calls.add("operationTime");
                return "wrong";
            });

            assertAll(
                    () -> assertThat(decoded.resumeToken()).as("resume token for " + position).isNull(),
                    () -> assertThat(decoded.operationTime()).as("operation time for " + position).isNull(),
                    () -> assertThat(calls).as("setters called for " + position).isEmpty(),
                    () -> assertThat(result).isEqualTo("start")
            );
        }
    }

    @Test
    void a_resume_token_and_an_operation_time_that_are_not_null_are_applied_as_they_were_before() {
        BsonDocument token = new BsonDocument("_data", new BsonString("8263"));
        MongoCommons.DecodedStartPosition withToken = MongoCommons.decodeStartPosition(StartAt.checkpoint(new MongoResumeTokenCheckpoint(token)), CONTEXT);
        MongoCommons.DecodedStartPosition withTime = MongoCommons.decodeStartPosition(StartAt.checkpoint(new MongoOperationTimeCheckpoint(OPERATION_TIME)), CONTEXT);

        assertAll(
                () -> assertThat(withToken.<Object>applyTo("start", (t, applied) -> applied, (t, time) -> "wrong")).isEqualTo(token),
                () -> assertThat(withTime.<Object>applyTo("start", (t, applied) -> "wrong", (t, time) -> time)).isEqualTo(OPERATION_TIME)
        );
    }

    @Test
    void operation_time_after_is_one_increment_past_the_reply_operation_time() {
        Document reply = new Document("ok", 1.0).append(MongoCommons.OPERATION_TIME, OPERATION_TIME);

        BsonTimestamp result = MongoCommons.operationTimeAfter(reply);

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_000, 8));
    }

    @Test
    void operation_time_after_is_null_when_the_reply_carries_none() {
        BsonTimestamp result = MongoCommons.operationTimeAfter(new Document("ok", 1.0));

        assertThat(result).isNull();
    }

    @Test
    void operation_time_as_of_is_the_start_of_the_second_the_server_clock_showed_the_elapsed_time_before_the_reply() {
        // 1_700_000_001.200 at the reply, 150 ms after the moment, so 1_700_000_001.049 at the moment
        Document reply = new Document("ok", 1.0).append("localTime", new Date(1_700_000_001_200L));

        BsonTimestamp result = MongoCommons.operationTimeAsOf(reply, TimeUnit.MILLISECONDS.toNanos(150));

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_001, 0));
    }

    @Test
    void operation_time_as_of_falls_in_the_previous_second_when_the_elapsed_time_crosses_a_second() {
        Document reply = new Document("ok", 1.0).append("localTime", new Date(1_700_000_001_200L));

        BsonTimestamp result = MongoCommons.operationTimeAsOf(reply, TimeUnit.MILLISECONDS.toNanos(200));

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_000, 0));
    }

    @Test
    void operation_time_as_of_is_null_when_the_reply_has_no_local_time() {
        BsonTimestamp result = MongoCommons.operationTimeAsOf(new Document("ok", 1.0), 0);

        assertThat(result).isNull();
    }

    private static final BsonTimestamp HELLO_START = new BsonTimestamp(1_700_000_020, 0);
    private static final Duration MAX_AGE = Duration.ofSeconds(15);

    @Test
    void start_of_is_the_hello_start_when_no_cluster_time_is_known() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, null, MAX_AGE);

        assertThat(result).isEqualTo(HELLO_START);
    }

    @Test
    void start_of_is_the_hello_start_when_the_known_cluster_time_is_more_than_max_age_older() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, new BsonTimestamp(1_700_000_004, 9), MAX_AGE);

        assertThat(result).isEqualTo(HELLO_START);
    }

    @Test
    void start_of_is_just_after_the_known_cluster_time_when_it_is_exactly_max_age_older() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, new BsonTimestamp(1_700_000_005, 9), MAX_AGE);

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_005, 10));
    }

    @Test
    void start_of_is_just_after_a_fresh_known_cluster_time_that_is_before_the_hello_start() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, new BsonTimestamp(1_700_000_017, 3), MAX_AGE);

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_017, 4));
    }

    @Test
    void start_of_moves_to_the_next_second_when_the_known_increment_is_at_its_maximum() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, new BsonTimestamp(1_700_000_017, Integer.MAX_VALUE), MAX_AGE);

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_018, 0));
    }

    @Test
    void start_of_is_never_later_than_the_hello_start_when_the_known_cluster_time_is_ahead_of_it() {
        BsonTimestamp result = MongoCommons.startOf(HELLO_START, new BsonTimestamp(1_700_000_025, 1), MAX_AGE);

        assertThat(result).isEqualTo(HELLO_START);
    }

    @Test
    void start_of_is_the_hello_start_when_just_after_the_known_cluster_time_is_the_hello_start() {
        BsonTimestamp result = MongoCommons.startOf(new BsonTimestamp(1_700_000_020, 5), new BsonTimestamp(1_700_000_020, 4), MAX_AGE);

        assertThat(result).isEqualTo(new BsonTimestamp(1_700_000_020, 5));
    }

    @Test
    void resolving_the_present_pins_it_to_the_operation_time_before_the_stream_opens() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.now());

        StartAt opening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));

        assertThat(checkpointOf(opening)).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
        assertThat(checkpointOf(currentStartAt.get())).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
    }

    @Test
    void resolving_a_pinned_position_again_asks_the_server_nothing_and_opens_where_it_first_opened() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.subscriptionModelDefault());
        StartAt firstOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));
        AtomicInteger asked = new AtomicInteger();

        StartAt secondOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> {
            asked.incrementAndGet();
            return new MongoOperationTimeCheckpoint(new BsonTimestamp(1_800_000_000, 1));
        });

        assertThat(checkpointOf(secondOpening)).isEqualTo(checkpointOf(firstOpening));
        assertThat(asked).hasValue(0);
    }

    @Test
    void resolving_leaves_a_resume_token_alone_and_asks_the_server_nothing() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(RESUME_TOKEN_POSITION);
        AtomicInteger asked = new AtomicInteger();

        StartAt opening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> {
            asked.incrementAndGet();
            return new MongoOperationTimeCheckpoint(OPERATION_TIME);
        });

        assertThat(opening).isSameAs(RESUME_TOKEN_POSITION);
        assertThat(currentStartAt.get()).isSameAs(RESUME_TOKEN_POSITION);
        assertThat(asked).hasValue(0);
    }

    @Test
    void a_checkpoint_set_while_the_server_is_asked_wins_over_the_pin() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.now());

        StartAt opening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> {
            currentStartAt.set(RESUME_TOKEN_POSITION);
            return new MongoOperationTimeCheckpoint(OPERATION_TIME);
        });

        assertThat(opening).isSameAs(RESUME_TOKEN_POSITION);
        assertThat(currentStartAt.get()).isSameAs(RESUME_TOKEN_POSITION);
    }

    @Test
    void a_checkpoint_this_model_does_not_recognize_is_pinned_like_the_present() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.checkpoint(new StringBasedCheckpoint("somewhere-else")));

        StartAt opening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));

        assertThat(checkpointOf(opening)).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
    }

    @Test
    void a_position_that_cannot_be_answered_records_nothing_and_the_exception_reaches_the_caller() {
        StartAt now = StartAt.now();
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(now);
        IllegalStateException noPosition = new IllegalStateException("no position at the present");

        Throwable thrown = catchThrowable(() -> MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> {
            throw noPosition;
        }));

        assertThat(thrown).isSameAs(noPosition);
        assertThat(currentStartAt.get()).isSameAs(now);
    }

    @Test
    void a_position_that_is_answered_as_null_is_never_recorded_or_opened_at() {
        StartAt now = StartAt.now();
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(now);

        Throwable thrown = catchThrowable(() -> MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> null));

        assertThat(thrown).isInstanceOf(NullPointerException.class);
        assertThat(currentStartAt.get()).isSameAs(now);
    }

    @Test
    void a_pinned_dynamic_position_still_answers_its_own_checkpoint_once_it_has_one() {
        AtomicReference<StartAt> answer = new AtomicReference<>(StartAt.subscriptionModelDefault());
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.dynamic(answer::get));
        StartAt firstOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));

        answer.set(RESUME_TOKEN_POSITION);
        StartAt secondOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));

        assertThat(checkpointOf(firstOpening)).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
        assertThat(secondOpening).isSameAs(RESUME_TOKEN_POSITION);
    }

    @Test
    void a_pinned_dynamic_position_answers_the_pin_where_it_would_have_answered_the_present() {
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(StartAt.dynamic(StartAt::now));
        StartAt firstOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(OPERATION_TIME));

        StartAt secondOpening = MongoCommons.resolveOpeningPosition(currentStartAt, CONTEXT, () -> new MongoOperationTimeCheckpoint(new BsonTimestamp(1_800_000_000, 1)));

        assertThat(checkpointOf(secondOpening)).isEqualTo(checkpointOf(firstOpening));
    }

    @Test
    void record_where_it_opened_replaces_a_dynamic_position_with_the_resume_token_it_opened_at() {
        StartAt tracked = StartAt.dynamic(StartAt::now);
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(tracked);

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(RESUME_TOKEN_POSITION, tracked), currentStartAt::compareAndSet);

        assertThat(recorded).isTrue();
        assertThat(currentStartAt.get()).isSameAs(RESUME_TOKEN_POSITION);
    }

    @Test
    void record_where_it_opened_replaces_a_dynamic_position_with_the_operation_time_it_opened_at() {
        StartAt tracked = StartAt.dynamic(StartAt::now);
        StartAt operationTimePosition = StartAt.checkpoint(new MongoOperationTimeCheckpoint(OPERATION_TIME));
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(tracked);

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(operationTimePosition, tracked), currentStartAt::compareAndSet);

        assertThat(recorded).isTrue();
        assertThat(checkpointOf(currentStartAt.get())).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
    }

    @Test
    void record_where_it_opened_leaves_a_position_that_is_not_dynamic_alone_without_asking_the_predicate() {
        StartAt tracked = StartAt.checkpoint(new MongoOperationTimeCheckpoint(OPERATION_TIME));
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(tracked);
        AtomicInteger asked = new AtomicInteger();

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(RESUME_TOKEN_POSITION, tracked), (expected, update) -> {
            asked.incrementAndGet();
            return currentStartAt.compareAndSet(expected, update);
        });

        assertThat(recorded).isFalse();
        assertThat(asked).hasValue(0);
        assertThat(currentStartAt.get()).isSameAs(tracked);
    }

    @Test
    void record_where_it_opened_records_nothing_for_an_opening_at_the_present() {
        StartAt tracked = StartAt.dynamic(StartAt::now);
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(tracked);

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(StartAt.now(), tracked), currentStartAt::compareAndSet);

        assertThat(recorded).isFalse();
        assertThat(currentStartAt.get()).isSameAs(tracked);
    }

    @Test
    void record_where_it_opened_keeps_a_checkpoint_another_writer_set_after_it_read_the_tracked_position() {
        StartAt tracked = StartAt.dynamic(StartAt::now);
        StartAt writtenByAnotherThread = StartAt.checkpoint(new MongoOperationTimeCheckpoint(new BsonTimestamp(1_700_000_100, 1)));
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(writtenByAnotherThread);

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(RESUME_TOKEN_POSITION, tracked), currentStartAt::compareAndSet);

        assertThat(recorded).isFalse();
        assertThat(currentStartAt.get()).isSameAs(writtenByAnotherThread);
    }

    @Test
    void record_where_it_opened_replaces_a_position_pinned_to_an_operation_time_with_that_operation_time() {
        StartAt tracked = MongoCommons.pinnedTo(StartAt.dynamic(StartAt::now), new MongoOperationTimeCheckpoint(OPERATION_TIME));
        StartAt operationTimePosition = StartAt.checkpoint(new MongoOperationTimeCheckpoint(OPERATION_TIME));
        AtomicReference<StartAt> currentStartAt = new AtomicReference<>(tracked);

        boolean recorded = MongoCommons.recordWhereItOpened(new MongoCommons.OpenedAt(operationTimePosition, tracked), currentStartAt::compareAndSet);

        assertThat(recorded).isTrue();
        assertThat(currentStartAt.get().isDynamic()).isFalse();
        assertThat(checkpointOf(currentStartAt.get())).isEqualTo(new MongoOperationTimeCheckpoint(OPERATION_TIME));
    }

    @Test
    void a_catch_up_position_keeps_its_live_start_out_of_the_fields_a_change_stream_position_is_read_from() {
        MongoOperationTimeCheckpoint liveStart = new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1));
        GlobalCheckpoint checkpoint = GlobalCheckpoint.of(42, liveStart, 7, 40);

        Document document = MongoCommons.generateCheckpointDocument("subscription-1", checkpoint);

        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("position:42");
        assertThat(document).doesNotContainKeys(MongoCommons.OPERATION_TIME, MongoCommons.RESUME_TOKEN);
        assertThat(document.get(MongoCommons.CATCHUP_LIVE_FROM, Document.class)).isEqualTo(new Document(MongoCommons.OPERATION_TIME, liveStart.operationTime));
        assertThat(document.get(MongoCommons.CATCHUP_REPLAY_ORIGIN)).isEqualTo(7L);
        assertThat(document.get(MongoCommons.CATCHUP_REPLAY_TO)).isEqualTo(40L);
        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(checkpoint);
    }

    @Test
    void a_catch_up_position_stored_with_a_live_start_but_no_replay_end_is_read_back_as_a_plain_position() {
        Document document = MongoCommons.generateCheckpointDocument("subscription-1", GlobalCheckpoint.of(42, new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), 7, 40));
        document.remove(MongoCommons.CATCHUP_REPLAY_TO);

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("position:42"));
    }

    @Test
    void a_catch_up_position_read_back_as_a_string_is_stored_the_same_way() {
        MongoResumeTokenCheckpoint liveStart = new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("82ABCDEF")));
        GlobalCheckpoint checkpoint = GlobalCheckpoint.of(42, liveStart, 7, 40);

        Document document = MongoCommons.generateCheckpointDocument("subscription-1", new StringBasedCheckpoint(checkpoint.asString()));

        assertThat(document).doesNotContainKeys(MongoCommons.OPERATION_TIME, MongoCommons.RESUME_TOKEN);
        Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));
        assertThat(readBack).isEqualTo(checkpoint);
        assertThat(((GlobalCheckpoint) readBack).liveFrom()).containsInstanceOf(MongoResumeTokenCheckpoint.class);
    }

    @Test
    void a_catch_up_position_without_a_live_start_is_stored_as_before() {
        Document document = MongoCommons.generateCheckpointDocument("subscription-1", GlobalCheckpoint.of(42));

        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("position:42");
        assertThat(document).doesNotContainKeys(MongoCommons.CATCHUP_LIVE_FROM, MongoCommons.CATCHUP_REPLAY_ORIGIN, MongoCommons.CATCHUP_REPLAY_TO);
        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("position:42"));
    }

    @Test
    void a_change_stream_given_a_catch_up_position_opens_at_the_present_whether_or_not_it_has_a_live_start() {
        GlobalCheckpoint withLiveStart = GlobalCheckpoint.of(42, new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), 7, 40);

        assertThat(MongoCommons.opensAtThePresent(StartAt.checkpoint(GlobalCheckpoint.of(42)))).isTrue();
        assertThat(MongoCommons.opensAtThePresent(StartAt.checkpoint(withLiveStart))).isTrue();
        assertThat(MongoCommons.opensAtThePresent(StartAt.checkpoint(new StringBasedCheckpoint(withLiveStart.asString())))).isTrue();
    }

    @Test
    void a_catch_up_time_with_a_resume_token_live_start_keeps_the_live_start_out_of_the_fields_a_change_stream_position_is_read_from() {
        MongoResumeTokenCheckpoint liveStart = new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("82ABCDEF")));
        CatchupTimeCheckpoint checkpoint = CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", liveStart, "2026-01-01T10:00:00Z");

        Document document = MongoCommons.generateCheckpointDocument("subscription-1", checkpoint);

        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("2026-01-01T10:00:05.123Z");
        assertThat(document).doesNotContainKeys(MongoCommons.OPERATION_TIME, MongoCommons.RESUME_TOKEN, MongoCommons.CATCHUP_REPLAY_TO);
        Document liveFrom = document.get(MongoCommons.CATCHUP_LIVE_FROM, Document.class);
        assertThat(liveFrom).isEqualTo(new Document(MongoCommons.RESUME_TOKEN, liveStart.resumeToken));
        assertThat(liveFrom).doesNotContainKey("_id");
        assertThat(document.get(MongoCommons.CATCHUP_REPLAY_ORIGIN)).isEqualTo("2026-01-01T10:00:00Z");
        Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));
        assertThat(readBack).isEqualTo(checkpoint);
        assertThat(((CatchupTimeCheckpoint) readBack).liveFrom()).isInstanceOf(MongoResumeTokenCheckpoint.class);
    }

    @Test
    void a_catch_up_time_with_an_operation_time_live_start_keeps_the_live_start_out_of_the_fields_a_change_stream_position_is_read_from() {
        MongoOperationTimeCheckpoint liveStart = new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1));
        CatchupTimeCheckpoint checkpoint = CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", liveStart, "1970-01-01T00:00:00Z");

        Document document = MongoCommons.generateCheckpointDocument("subscription-1", checkpoint);

        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("2026-01-01T10:00:05.123Z");
        assertThat(document).doesNotContainKeys(MongoCommons.OPERATION_TIME, MongoCommons.RESUME_TOKEN, MongoCommons.CATCHUP_REPLAY_TO);
        Document liveFrom = document.get(MongoCommons.CATCHUP_LIVE_FROM, Document.class);
        assertThat(liveFrom).isEqualTo(new Document(MongoCommons.OPERATION_TIME, liveStart.operationTime));
        assertThat(liveFrom).doesNotContainKey("_id");
        assertThat(document.get(MongoCommons.CATCHUP_REPLAY_ORIGIN)).isEqualTo("1970-01-01T00:00:00Z");
        Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));
        assertThat(readBack).isEqualTo(checkpoint);
        assertThat(((CatchupTimeCheckpoint) readBack).liveFrom()).isInstanceOf(MongoOperationTimeCheckpoint.class);
    }

    @Test
    void a_catch_up_time_read_back_as_a_string_is_stored_the_same_way() {
        MongoResumeTokenCheckpoint liveStart = new MongoResumeTokenCheckpoint(new BsonDocument("_data", new BsonString("82ABCDEF")));
        CatchupTimeCheckpoint checkpoint = CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", liveStart, "2026-01-01T10:00:00Z");

        Document document = MongoCommons.generateCheckpointDocument("subscription-1", new StringBasedCheckpoint(checkpoint.asString()));

        assertThat(document).doesNotContainKeys(MongoCommons.OPERATION_TIME, MongoCommons.RESUME_TOKEN, MongoCommons.CATCHUP_REPLAY_TO);
        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("2026-01-01T10:00:05.123Z");
        Checkpoint readBack = MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document));
        assertThat(readBack).isEqualTo(checkpoint);
        assertThat(((CatchupTimeCheckpoint) readBack).liveFrom()).isInstanceOf(MongoResumeTokenCheckpoint.class);
    }

    @Test
    void a_time_without_a_live_start_is_stored_as_before() {
        Document document = MongoCommons.generateCheckpointDocument("subscription-1", new StringBasedCheckpoint("2026-01-01T10:00:05.123Z"));

        assertThat(document.getString(MongoCommons.GENERIC_CHECKPOINT)).isEqualTo("2026-01-01T10:00:05.123Z");
        assertThat(document).doesNotContainKeys(MongoCommons.CATCHUP_LIVE_FROM, MongoCommons.CATCHUP_REPLAY_ORIGIN, MongoCommons.CATCHUP_REPLAY_TO);
        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("2026-01-01T10:00:05.123Z"));
    }

    @Test
    void a_time_stored_with_a_live_start_and_a_replay_end_is_read_back_as_a_plain_time() {
        // Only a position catch-up stores a replay end, so a document holding both is read as the time it stores
        Document document = MongoCommons.generateCheckpointDocument("subscription-1",
                CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), "2026-01-01T10:00:00Z"));
        document.put(MongoCommons.CATCHUP_REPLAY_TO, 40L);

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("2026-01-01T10:00:05.123Z"));
    }

    @Test
    void a_time_stored_with_a_live_start_but_a_numeric_replay_origin_is_read_back_as_a_plain_time() {
        Document document = MongoCommons.generateCheckpointDocument("subscription-1",
                CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), "2026-01-01T10:00:00Z"));
        document.put(MongoCommons.CATCHUP_REPLAY_ORIGIN, 7L);

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("2026-01-01T10:00:05.123Z"));
    }

    @Test
    void a_time_stored_with_a_replay_origin_but_no_live_start_is_read_back_as_a_plain_time() {
        Document document = MongoCommons.generateCheckpointDocument("subscription-1",
                CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), "2026-01-01T10:00:00Z"));
        document.remove(MongoCommons.CATCHUP_LIVE_FROM);

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("2026-01-01T10:00:05.123Z"));
    }

    @Test
    void a_position_stored_with_a_live_start_and_a_time_as_replay_origin_is_read_back_as_a_plain_position() {
        // The fields of a time catch-up beside a position, which no version writes
        Document document = MongoCommons.generateGenericCheckpointDocument("subscription-1", "position:42");
        document.put(MongoCommons.CATCHUP_LIVE_FROM, new Document(MongoCommons.OPERATION_TIME, new BsonTimestamp(1735689600, 1)));
        document.put(MongoCommons.CATCHUP_REPLAY_ORIGIN, "2026-01-01T10:00:00Z");

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("position:42"));
    }

    @Test
    void a_position_stored_with_a_live_start_and_a_time_as_replay_origin_and_a_replay_end_is_read_back_as_a_plain_position() {
        Document document = MongoCommons.generateGenericCheckpointDocument("subscription-1", "position:42");
        document.put(MongoCommons.CATCHUP_LIVE_FROM, new Document(MongoCommons.OPERATION_TIME, new BsonTimestamp(1735689600, 1)));
        document.put(MongoCommons.CATCHUP_REPLAY_ORIGIN, "2026-01-01T10:00:00Z");
        document.put(MongoCommons.CATCHUP_REPLAY_TO, 40L);

        assertThat(MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isEqualTo(new StringBasedCheckpoint("position:42"));
    }

    @Test
    void a_time_stored_with_a_live_start_and_a_replay_origin_but_a_value_that_is_not_a_time_fails_when_read() {
        Document document = MongoCommons.generateGenericCheckpointDocument("subscription-1", "garbage");
        document.put(MongoCommons.CATCHUP_LIVE_FROM, new Document(MongoCommons.OPERATION_TIME, new BsonTimestamp(1735689600, 1)));
        document.put(MongoCommons.CATCHUP_REPLAY_ORIGIN, "2026-01-01T10:00:00Z");

        assertThatThrownBy(() -> MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_time_stored_with_a_live_start_and_a_replay_origin_that_is_not_a_time_fails_when_read() {
        Document document = MongoCommons.generateGenericCheckpointDocument("subscription-1", "2026-01-01T10:00:05.123Z");
        document.put(MongoCommons.CATCHUP_LIVE_FROM, new Document(MongoCommons.OPERATION_TIME, new BsonTimestamp(1735689600, 1)));
        document.put(MongoCommons.CATCHUP_REPLAY_ORIGIN, "garbage");

        assertThatThrownBy(() -> MongoCommons.calculateCheckpointFromMongoStreamPositionDocument(asStored(document))).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_change_stream_given_a_catch_up_time_opens_at_the_present() {
        CatchupTimeCheckpoint checkpoint = CatchupTimeCheckpoint.of("2026-01-01T10:00:05.123Z", new MongoOperationTimeCheckpoint(new BsonTimestamp(1735689600, 1)), "2026-01-01T10:00:00Z");

        assertThat(MongoCommons.opensAtThePresent(StartAt.checkpoint(checkpoint))).isTrue();
        assertThat(MongoCommons.opensAtThePresent(StartAt.checkpoint(new StringBasedCheckpoint(checkpoint.asString())))).isTrue();
    }

    // What a storage reads back once MongoDB has the document, where a nested BsonDocument comes back as a Document
    private static Document asStored(Document document) {
        return Document.parse(document.toJson());
    }

    private static Checkpoint checkpointOf(StartAt startAt) {
        return ((StartAt.StartAtCheckpoint) startAt).checkpoint;
    }

    @Test
    void refusing_catchup_position_until_opened_leaves_a_start_that_is_not_dynamic_as_it_is() {
        // Given
        StartAt startAt = StartAt.checkpoint(GlobalCheckpoint.of(0));

        // When
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(startAt, "id", () -> false);

        // Then
        assertThat(wrapped).isSameAs(startAt);
    }

    @Test
    void refusing_catchup_position_until_opened_refuses_a_global_checkpoint_answer_naming_the_subscription_and_the_checkpoint() {
        // Given
        StartAt answer = StartAt.checkpoint(GlobalCheckpoint.of(0));
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> answer), "mySubscription", () -> false);

        // When
        Throwable throwable = catchThrowable(() -> wrapped.get(new SubscriptionModelContext(MongoCommonsTest.class)));

        // Then
        assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class)
                .hasMessageContaining("subscription \"mySubscription\"")
                .hasMessageContaining("\"" + GlobalCheckpoint.of(0).asString() + "\"")
                .hasMessageContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT);
        assertThat(((UnsupportedStartAtException) throwable).startAt()).isSameAs(answer);
    }

    @Test
    void refusing_catchup_position_until_opened_refuses_a_catchup_time_checkpoint_answer() {
        // Given
        CatchupTimeCheckpoint checkpoint = CatchupTimeCheckpoint.of("2026-01-01T00:00:00Z", GlobalCheckpoint.of(3), "2026-01-01T00:00:00Z");
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> StartAt.checkpoint(checkpoint)), "id", () -> false);

        // When
        Throwable throwable = catchThrowable(() -> wrapped.get(new SubscriptionModelContext(MongoCommonsTest.class)));

        // Then
        assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("\"" + checkpoint.asString() + "\"");
    }

    @Test
    void refusing_catchup_position_until_opened_names_no_subscription_when_there_is_no_id() {
        // Given
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> StartAt.checkpoint(GlobalCheckpoint.of(0))), null, () -> false);

        // When
        Throwable throwable = catchThrowable(() -> wrapped.get(new SubscriptionModelContext(MongoCommonsTest.class)));

        // Then
        assertThat(throwable).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("a subscription")
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_WHEN_SEVERAL_INSTANCES_RUN_IT)
                .hasMessageNotContaining(SharedStorageMessages.CHECKPOINT_DELETE_WHEN_SEVERAL_INSTANCES_RUN_IT);
    }

    @Test
    void refusing_catchup_position_until_opened_still_refuses_a_catchup_answer_after_an_earlier_answer_was_accepted_while_nothing_has_opened() {
        // Given
        AtomicInteger asked = new AtomicInteger();
        StartAt accepted = StartAt.checkpoint(new StringBasedCheckpoint("2026-01-01T00:00:00Z"));
        StartAt catchup = StartAt.checkpoint(GlobalCheckpoint.of(0));
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> asked.getAndIncrement() == 0 ? accepted : catchup), "id", () -> false);
        SubscriptionModelContext context = new SubscriptionModelContext(MongoCommonsTest.class);

        // When
        StartAt first = wrapped.get(context);
        Throwable second = catchThrowable(() -> wrapped.get(context));

        // Then
        assertThat(first).isSameAs(accepted);
        assertThat(second).isExactlyInstanceOf(UnsupportedStartAtException.class).hasMessageContaining("\"" + GlobalCheckpoint.of(0).asString() + "\"");
        assertThat(((UnsupportedStartAtException) second).startAt()).isSameAs(catchup);
    }

    @Test
    void refusing_catchup_position_until_opened_passes_on_a_catchup_answer_once_a_change_stream_has_opened() {
        // Given
        AtomicBoolean opened = new AtomicBoolean();
        StartAt catchup = StartAt.checkpoint(GlobalCheckpoint.of(0));
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> catchup), "id", opened::get);
        SubscriptionModelContext context = new SubscriptionModelContext(MongoCommonsTest.class);
        Throwable beforeItOpened = catchThrowable(() -> wrapped.get(context));

        // When
        opened.set(true);
        StartAt afterItOpened = wrapped.get(context);

        // Then
        assertThat(beforeItOpened).isExactlyInstanceOf(UnsupportedStartAtException.class);
        assertThat(afterItOpened).isSameAs(catchup);
    }

    @Test
    void refusing_catchup_position_until_opened_passes_on_an_answer_that_is_not_a_catchup_position() {
        // Given
        StartAt answer = StartAt.checkpoint(new StringBasedCheckpoint("2026-01-01T00:00:00Z"));
        StartAt wrapped = MongoCommons.refusingCatchupPositionUntilOpened(StartAt.dynamic(ctx -> answer), "id", () -> false);

        // When
        StartAt resolved = wrapped.get(new SubscriptionModelContext(MongoCommonsTest.class));

        // Then
        assertThat(resolved).isSameAs(answer);
    }

    @Test
    void is_mongos_is_true_when_hello_answers_isdbgrid() {
        List<Document> sent = new ArrayList<>();

        boolean mongos = MongoCommons.isMongos(recording(sent, command -> new Document("msg", "isdbgrid")));

        assertThat(mongos).isTrue();
        assertThat(sent).containsExactly(new Document("hello", 1));
    }

    @Test
    void is_mongos_is_false_when_hello_answers_a_replica_set() {
        List<Document> sent = new ArrayList<>();

        boolean mongos = MongoCommons.isMongos(recording(sent, command -> new Document("setName", "rs0")));

        assertThat(mongos).isFalse();
        assertThat(sent).containsExactly(new Document("hello", 1));
    }

    @Test
    void is_mongos_falls_back_to_isMaster_when_hello_fails_with_command_not_found_and_is_true_when_it_answers_isdbgrid() {
        List<Document> sent = new ArrayList<>();
        AtomicReference<Boolean> mongos = new AtomicReference<>();

        assertThatCode(() -> mongos.set(MongoCommons.isMongos(oldServerAnswering(sent, new Document("msg", "isdbgrid")))))
                .as("MongoDB 4.2.0 to 4.2.9 answer hello with code 59, and the check must not fail on that")
                .doesNotThrowAnyException();

        assertThat(sent).containsExactly(new Document("hello", 1), new Document("isMaster", 1));
        assertThat(mongos).as("the isMaster answer is from a mongos").hasValue(true);
    }

    @Test
    void is_mongos_falls_back_to_isMaster_when_hello_fails_with_command_not_found_and_is_false_when_it_answers_a_replica_set() {
        List<Document> sent = new ArrayList<>();
        AtomicReference<Boolean> mongos = new AtomicReference<>();

        assertThatCode(() -> mongos.set(MongoCommons.isMongos(oldServerAnswering(sent, new Document("setName", "rs0")))))
                .doesNotThrowAnyException();

        assertThat(sent).containsExactly(new Document("hello", 1), new Document("isMaster", 1));
        assertThat(mongos).as("the isMaster answer is from a replica set").hasValue(false);
    }

    @Test
    void is_mongos_propagates_a_failure_of_hello_that_is_not_command_not_found_without_asking_isMaster() {
        MongoCommandException unauthorized = commandFailed(13);
        List<Document> sent = new ArrayList<>();

        Throwable thrown = catchThrowable(() -> MongoCommons.isMongos(recording(sent, command -> {
            throw unauthorized;
        })));

        assertThat(thrown).isSameAs(unauthorized);
        assertThat(sent).containsExactly(new Document("hello", 1));
    }

    // A server that fails hello with code 59, as MongoDB 4.2.0 to 4.2.9 do, and answers isMaster
    private static Function<Document, Document> oldServerAnswering(List<Document> sent, Document isMasterAnswer) {
        return recording(sent, command -> {
            if (command.containsKey("hello")) {
                throw commandFailed(MongoCommons.COMMAND_NOT_FOUND_ERROR_CODE);
            }
            return isMasterAnswer;
        });
    }

    private static Function<Document, Document> recording(List<Document> sent, Function<Document, Document> server) {
        return command -> {
            sent.add(command);
            return server.apply(command);
        };
    }

    private static MongoCommandException commandFailed(int code) {
        BsonDocument response = new BsonDocument("ok", new BsonInt32(0))
                .append("errmsg", new BsonString("command failed"))
                .append("code", new BsonInt32(code));
        return new MongoCommandException(response, new ServerAddress());
    }
}
