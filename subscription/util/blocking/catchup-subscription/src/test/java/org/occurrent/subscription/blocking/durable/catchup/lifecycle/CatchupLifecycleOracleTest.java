package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import io.cloudevents.CloudEvent;
import net.jqwik.api.Example;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.CatchupLifecycleSpec.Observed;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.CatchupLifecycleSpec.Phase;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.CatchupLifecycleSpec.Step;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.CatchupLifecycleSpec.Timing;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Kind;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Scenario;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * Checks of the two oracles of the harness on hand-made input: the reference model's merge, and the monitor of S2.
 */
class CatchupLifecycleOracleTest {

    private static final CloudEvent EVENT = cloudEvent("1");

    private static LifecycleCall call(Kind kind, String id) {
        return LifecycleCall.of(kind, id);
    }

    private static Timing timing(long[] invoked0, long[] returned0, long[] invoked1, long[] returned1) {
        return new Timing(List.of(invoked0, invoked1), List.of(returned0, returned1));
    }

    private static final Scenario SUBSCRIBE_THEN_CANCEL = new Scenario(false, 0, 0, List.of(List.of(call(Kind.SUBSCRIBE, "a")), List.of(call(Kind.CANCEL, "a"))));
    private static final List<List<String>> BOTH_OK = List.of(List.of("ok"), List.of("ok"));
    private static final Observed A_IS_RUNNING = new Observed(true, Map.of("a", true, "b", false), Map.of("a", false, "b", false));

    @Example
    void a_run_that_ends_with_a_running_a_is_rejected_when_subscribe_a_returned_before_cancel_a_began() {
        Timing subscribeReturnedFirst = timing(new long[]{1}, new long[]{2}, new long[]{3}, new long[]{4});
        assertThat(CatchupLifecycleSpec.accepts(SUBSCRIBE_THEN_CANCEL, BOTH_OK, subscribeReturnedFirst, A_IS_RUNNING, Set.of("a", "b")))
                .as("a cancel that began after the subscribe returned cannot be ordered before it").isFalse();
    }

    @Example
    void a_run_that_ends_with_a_running_a_is_accepted_when_cancel_a_overlapped_subscribe_a() {
        Timing overlapping = timing(new long[]{1}, new long[]{4}, new long[]{2}, new long[]{3});
        assertThat(CatchupLifecycleSpec.accepts(SUBSCRIBE_THEN_CANCEL, BOTH_OK, overlapping, A_IS_RUNNING, Set.of("a", "b")))
                .as("a cancel that overlapped the subscribe can take effect first").isTrue();
    }

    @Example
    void a_pause_of_a_replaying_subscription_holds_it_like_a_parked_one() {
        Step paused = CatchupLifecycleSpec.apply(CatchupLifecycleSpec.initial().with("a", Phase.REPLAYING), call(Kind.PAUSE, "a"));
        assertThat(paused.outcome()).isEqualTo(CatchupLifecycleSpec.OK);
        assertThat(paused.next().subscriptions().get("a")).isEqualTo(Phase.PARKED);
        assertThat(CatchupLifecycleSpec.apply(paused.next(), call(Kind.PAUSE, "a")).outcome()).isEqualTo(CatchupLifecycleSpec.NOT_RUNNING);
    }

    @Example
    void a_resume_that_found_the_id_cancelled_is_accepted_when_the_model_start_of_the_resume_came_before_the_cancel() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(
                List.of(call(Kind.RESUME, "b")),
                List.of(call(Kind.STOP, null), call(Kind.SUBSCRIBE, "b"), call(Kind.CANCEL, "b"))));
        List<List<String>> outcomes = List.of(List.of(CatchupLifecycleSpec.UNKNOWN), List.of(CatchupLifecycleSpec.OK, CatchupLifecycleSpec.OK, CatchupLifecycleSpec.OK));
        Timing resumeOverlappingAll = timing(new long[]{1}, new long[]{8}, new long[]{2, 4, 6}, new long[]{3, 5, 7});
        Observed modelRunningWithNothingLeft = new Observed(true, Map.of("b", false), Map.of("b", false));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, resumeOverlappingAll, modelRunningWithNothingLeft, Set.of("b")))
                .as("the resume starts the stopped model, the cancel lands, and the resume then finds the id gone").isTrue();
    }

    @Example
    void a_resume_that_found_the_id_cancelled_is_rejected_when_a_stop_would_have_to_fall_between_its_model_start_and_its_claim_of_the_id() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(
                List.of(call(Kind.RESUME, "b")),
                List.of(call(Kind.STOP, null), call(Kind.SUBSCRIBE, "b"), call(Kind.SUBSCRIBE, "c"), call(Kind.PAUSE, "c"), call(Kind.STOP, null), call(Kind.CANCEL, "b"))));
        String ok = CatchupLifecycleSpec.OK;
        List<List<String>> outcomes = List.of(List.of(CatchupLifecycleSpec.UNKNOWN), List.of(ok, ok, ok, ok, ok, ok));
        Timing resumeOverlappingAll = timing(new long[]{1}, new long[]{100}, new long[]{2, 4, 6, 8, 10, 12}, new long[]{3, 5, 7, 9, 11, 13});
        Observed stoppedWithCPaused = new Observed(false, Map.of("b", false, "c", false), Map.of("b", false, "c", true));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, resumeOverlappingAll, stoppedWithCPaused, Set.of("b", "c")))
                .as("c can only be paused after the resume started the model, and the resume runs alone against the second stop").isFalse();
    }

    @Example
    void a_resume_that_found_the_id_cancelled_is_rejected_when_another_resume_would_have_to_fall_between_its_model_start_and_its_claim_of_the_id() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(
                List.of(call(Kind.RESUME, "b")),
                List.of(call(Kind.STOP, null), call(Kind.SUBSCRIBE, "b"), call(Kind.SUBSCRIBE, "c"), call(Kind.PAUSE, "c"), call(Kind.RESUME, "c"), call(Kind.CANCEL, "b"))));
        String ok = CatchupLifecycleSpec.OK;
        List<List<String>> outcomes = List.of(List.of(CatchupLifecycleSpec.UNKNOWN), List.of(ok, ok, ok, ok, ok, ok));
        Timing resumeOverlappingAll = timing(new long[]{1}, new long[]{100}, new long[]{2, 4, 6, 8, 10, 12}, new long[]{3, 5, 7, 9, 11, 13});
        Observed runningWithCResumed = new Observed(true, Map.of("b", false, "c", true), Map.of("b", false, "c", false));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, resumeOverlappingAll, runningWithCResumed, Set.of("b", "c")))
                .as("c can only be paused after the resume started the model, and the second resume waits for the model lock the first one holds").isFalse();
    }

    @Example
    void a_run_in_which_a_resume_returned_ok_and_the_model_ends_stopped_with_no_stop_after_it_is_rejected() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(List.of(call(Kind.STOP, null), call(Kind.SUBSCRIBE, "b"), call(Kind.RESUME, "b"))));
        List<List<String>> outcomes = List.of(List.of(CatchupLifecycleSpec.OK, CatchupLifecycleSpec.OK, CatchupLifecycleSpec.OK));
        Timing inOrder = new Timing(List.of(new long[]{1, 3, 5}), List.of(new long[]{2, 4, 6}));
        Observed stoppedWithBRunning = new Observed(false, Map.of("b", true), Map.of("b", false));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, inOrder, stoppedWithBRunning, Set.of("b")))
                .as("a resume that returned ok started the model, and nothing stopped it again").isFalse();
    }

    @Example
    void a_resume_that_failed_after_its_model_start_is_accepted_when_the_cancel_of_its_id_and_a_subscribe_fell_between_its_read_of_the_id_and_its_model_start() {
        LifecycleCall resumeFailingAfterTheModelStarted = new LifecycleCall(Kind.RESUME, "a", StartFailure.AFTER_EFFECT);
        Scenario scenario = new Scenario(false, 0, 0, List.of(
                List.of(call(Kind.STOP, null)),
                List.of(call(Kind.SUBSCRIBE, "a"), call(Kind.CANCEL, "a"), call(Kind.SUBSCRIBE, "b")),
                List.of(call(Kind.SUBSCRIBE, "a"), resumeFailingAfterTheModelStarted, call(Kind.SUBSCRIBE, "b"))));
        String duplicate = CatchupLifecycleSpec.DUPLICATE;
        String ok = CatchupLifecycleSpec.OK;
        List<List<String>> outcomes = List.of(List.of(ok), List.of(duplicate, ok, ok), List.of(ok, CatchupLifecycleSpec.INJECTED, duplicate));
        Timing resumeOverlappingTheOtherThreadsCalls = new Timing(
                List.of(new long[]{1}, new long[]{5, 7, 9}, new long[]{3, 5, 13}),
                List.of(new long[]{2}, new long[]{6, 8, 10}, new long[]{4, 12, 14}));
        Observed modelRunningWithBParked = new Observed(true, Map.of("a", false, "b", false), Map.of("a", false, "b", true));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, resumeOverlappingTheOtherThreadsCalls, modelRunningWithBParked, Set.of("a", "b")))
                .as("the resume reads a parked, the other thread cancels a and parks b, and the resume then starts the model and throws").isTrue();
    }

    @Example
    void a_resume_that_found_the_id_cancelled_is_accepted_when_the_cancel_of_its_id_and_a_subscribe_fell_between_its_read_of_the_id_and_its_model_start() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(
                List.of(call(Kind.STOP, null)),
                List.of(call(Kind.SUBSCRIBE, "a"), call(Kind.CANCEL, "a"), call(Kind.SUBSCRIBE, "b")),
                List.of(call(Kind.SUBSCRIBE, "a"), call(Kind.RESUME, "a"), call(Kind.SUBSCRIBE, "b"))));
        String duplicate = CatchupLifecycleSpec.DUPLICATE;
        String ok = CatchupLifecycleSpec.OK;
        List<List<String>> outcomes = List.of(List.of(ok), List.of(duplicate, ok, ok), List.of(ok, CatchupLifecycleSpec.UNKNOWN, duplicate));
        Timing resumeOverlappingTheOtherThreadsCalls = new Timing(
                List.of(new long[]{1}, new long[]{5, 7, 9}, new long[]{3, 5, 13}),
                List.of(new long[]{2}, new long[]{6, 8, 10}, new long[]{4, 12, 14}));
        Observed modelRunningWithBParked = new Observed(true, Map.of("a", false, "b", false), Map.of("a", false, "b", true));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, resumeOverlappingTheOtherThreadsCalls, modelRunningWithBParked, Set.of("a", "b")))
                .as("the resume reads a parked, the other thread cancels a and parks b, and the resume then starts the model and finds a gone").isTrue();
    }

    @Example
    void a_resume_that_failed_after_its_model_start_is_rejected_when_its_id_was_never_parked_or_paused_while_the_model_was_stopped() {
        Scenario scenario = new Scenario(false, 0, 0, List.of(List.of(
                call(Kind.SUBSCRIBE, "a"), call(Kind.STOP, null), call(Kind.CANCEL, "a"), new LifecycleCall(Kind.RESUME, "a", StartFailure.AFTER_EFFECT))));
        String ok = CatchupLifecycleSpec.OK;
        List<List<String>> outcomes = List.of(List.of(ok, ok, ok, CatchupLifecycleSpec.INJECTED));
        Timing inOrder = new Timing(List.of(new long[]{1, 3, 5, 7}), List.of(new long[]{2, 4, 6, 8}));
        Observed modelRunningWithNothingLeft = new Observed(true, Map.of("a", false), Map.of("a", false));
        assertThat(CatchupLifecycleSpec.accepts(scenario, outcomes, inOrder, modelRunningWithNothingLeft, Set.of("a")))
                .as("a resume of a cancelled id gives unknown, so it cannot have started the model").isFalse();
    }

    private static final LifecycleCall SUBSCRIBE_A = call(Kind.SUBSCRIBE, "a");
    private static final LifecycleCall PAUSE_A = call(Kind.PAUSE, "a");
    private static final LifecycleCall RESUME_A = call(Kind.RESUME, "a");
    private static final LifecycleCall STOP = call(Kind.STOP, null);
    private static final LifecycleCall START_TRUE_FAILING_BEFORE_ITS_EFFECT = new LifecycleCall(Kind.START_TRUE, null, StartFailure.BEFORE_EFFECT);
    private static final LifecycleCall RESUME_FAILING_AFTER_THE_MODEL_STARTED = new LifecycleCall(Kind.RESUME, "a", StartFailure.AFTER_EFFECT);

    private static ExclusiveAction.Generation subscribed(ExclusiveAction monitor) {
        ExclusiveAction.Generation generation = monitor.newGeneration("a");
        monitor.begin(SUBSCRIBE_A);
        monitor.end(SUBSCRIBE_A, generation, true);
        return generation;
    }

    private static void callToCompletion(ExclusiveAction monitor, LifecycleCall call, boolean returned) {
        monitor.begin(call);
        monitor.end(call, null, returned);
    }

    @Example
    void a_stop_that_returned_bars_the_action_until_a_resume_takes_effect() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).hasSize(1);
    }

    @Example
    void a_start_true_that_failed_before_its_effect_leaves_a_stop_in_force() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        callToCompletion(monitor, START_TRUE_FAILING_BEFORE_ITS_EFFECT, false);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).as("an action after a stop that no start(true) undid").hasSize(1);
    }

    @Example
    void a_start_true_that_failed_before_its_effect_on_a_model_that_already_ran_lifts_a_stop() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        monitor.begin(START_TRUE_FAILING_BEFORE_ITS_EFFECT);
        monitor.end(START_TRUE_FAILING_BEFORE_ITS_EFFECT, null, false, true);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).isEmpty();
    }

    @Example
    void a_start_true_that_ended_without_returning_and_had_no_injected_failure_leaves_a_stop_in_force() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        callToCompletion(monitor, LifecycleCall.of(Kind.START_TRUE, null), false);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).as("an action after a stop that no start(true) undid").hasSize(1);
    }

    @Example
    void a_start_true_that_failed_after_its_effect_lifts_a_stop() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        callToCompletion(monitor, new LifecycleCall(Kind.START_TRUE, null, StartFailure.AFTER_EFFECT), false);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).isEmpty();
    }

    @Example
    void a_resume_whose_model_start_failed_after_it_took_effect_leaves_a_pause_in_force() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, PAUSE_A, true);
        callToCompletion(monitor, RESUME_FAILING_AFTER_THE_MODEL_STARTED, false);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).as("an action after a pause that no resume undid").hasSize(1);
    }

    @Example
    void a_start_true_that_returned_lifts_a_stop() {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, STOP, true);
        callToCompletion(monitor, LifecycleCall.of(Kind.START_TRUE, null), true);
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).isEmpty();
    }

    @Example
    void a_pause_that_a_resume_overlapped_from_its_beginning_to_its_return_bars_nothing() throws Exception {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        ExecutorService pausing = Executors.newSingleThreadExecutor();
        try {
            pausing.submit(() -> monitor.begin(PAUSE_A)).get();
            callToCompletion(monitor, RESUME_A, true);
            pausing.submit(() -> monitor.end(PAUSE_A, null, true)).get();
        } finally {
            pausing.shutdown();
        }
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).as("the resume can have taken effect after the pause").isEmpty();
    }

    @Example
    void a_pause_that_no_enabling_call_overlapped_bars_the_action() throws Exception {
        ExclusiveAction monitor = new ExclusiveAction(Set.of("a"));
        ExclusiveAction.Generation generation = subscribed(monitor);
        callToCompletion(monitor, RESUME_A, true);
        ExecutorService pausing = Executors.newSingleThreadExecutor();
        try {
            pausing.submit(() -> monitor.begin(PAUSE_A)).get();
            pausing.submit(() -> monitor.end(PAUSE_A, null, true)).get();
        } finally {
            pausing.shutdown();
        }
        monitor.actionOf(generation).accept(EVENT);
        assertThat(monitor.s2Violations).hasSize(1);
    }

    private static final Scenario CANCEL_A_THEN_SUBSCRIBE_A_AND_SUBSCRIBE_B = new Scenario(false, 0, 0,
            List.of(List.of(call(Kind.CANCEL, "a"), call(Kind.SUBSCRIBE, "a")), List.of(call(Kind.SUBSCRIBE, "b"))));

    @Example
    void an_id_is_known_at_the_end_when_every_cancel_of_it_returned_before_its_subscribe_was_made() {
        Timing cancelReturnedFirst = timing(new long[]{1, 3}, new long[]{2, 4}, new long[]{5}, new long[]{6});
        assertThat(InterleavingRunner.subscribedAfterEveryCancel(CANCEL_A_THEN_SUBSCRIBE_A_AND_SUBSCRIBE_B, List.of(List.of("ok", "ok"), List.of("ok")), cancelReturnedFirst))
                .containsExactly("a", "b");
    }

    @Example
    void an_id_is_not_required_when_a_cancel_of_it_overlapped_its_subscribe() {
        Timing overlapping = timing(new long[]{1}, new long[]{4}, new long[]{2}, new long[]{3});
        assertThat(InterleavingRunner.subscribedAfterEveryCancel(SUBSCRIBE_THEN_CANCEL, BOTH_OK, overlapping)).isEmpty();
    }

    @Example
    void an_id_is_not_required_when_a_cancel_of_it_never_returned() {
        Timing cancelHung = timing(new long[]{1}, new long[]{2}, new long[]{3}, new long[]{Long.MAX_VALUE});
        assertThat(InterleavingRunner.subscribedAfterEveryCancel(SUBSCRIBE_THEN_CANCEL, List.of(List.of("ok"), List.of("hung")), cancelHung)).isEmpty();
    }

    @Example
    void an_id_is_not_required_when_no_subscribe_of_it_returned_ok() {
        Timing serial = timing(new long[]{1}, new long[]{2}, new long[]{3}, new long[]{4});
        assertThat(InterleavingRunner.subscribedAfterEveryCancel(SUBSCRIBE_THEN_CANCEL, List.of(List.of("IllegalStateException"), List.of("ok")), serial)).isEmpty();
    }
}
