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

package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.InterleavingRunner.Run;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Kind;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.Scenario;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two histories the lifecycle properties found, kept as fixed tests. Each is a cancel and then a resume of one id
 * beside a {@code start(true)} on another thread, where the resume threw
 * {@link org.occurrent.subscription.SubscriptionAlreadyRunningException} after the cancel, an outcome no serial order of
 * the calls gives. Each runs many times in every model and with every
 * delay the properties draw, so the runs reach the interleaving the properties found.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(600)
class CatchupLifecycleResumeAfterACancelBesideAStartTest {

    private static final int RUNS_PER_SETTING = 25;
    private static final List<Integer> DELAYS_MICROS = List.of(0, 300);

    @Test
    void subscribe_cancel_and_resume_of_a_beside_subscribe_of_b_and_a_start_true_end_equal_to_some_serial_order() {
        // Given the history of seed 8519733926413804097 of mixed_calls_without_pause_end_equal_to_some_serial_order
        List<List<LifecycleCall>> threads = List.of(
                List.of(call(Kind.SUBSCRIBE, "a"), call(Kind.CANCEL, "a"), call(Kind.RESUME, "a")),
                List.of(call(Kind.SUBSCRIBE, "b"), call(Kind.START_TRUE, null)));

        // When it runs many times in every setting
        List<String> failed = runsThatEndInNoSerialOrder(threads);

        // Then every run ends as some serial order of its calls does
        assertThat(failed).as("the runs of %s that end as no serial order does, out of %d", threads, runs()).isEmpty();
    }

    @Test
    void subscribe_of_b_and_a_start_true_beside_a_cancel_and_a_resume_of_b_end_equal_to_some_serial_order() {
        // Given the shrunk history of seed 5139126408642855427 of mixed_calls_without_pause_nor_a_stop_together_with_a_start_or_a_resume_nor_a_start_true_that_throws_after_it_took_effect_end_equal_to_some_serial_order
        List<List<LifecycleCall>> threads = List.of(
                List.of(call(Kind.SUBSCRIBE, "b"), call(Kind.START_TRUE, null)),
                List.of(call(Kind.CANCEL, "b"), call(Kind.RESUME, "b")));

        // When it runs many times in every setting
        List<String> failed = runsThatEndInNoSerialOrder(threads);

        // Then every run ends as some serial order of its calls does
        assertThat(failed).as("the runs of %s that end as no serial order does, out of %d", threads, runs()).isEmpty();
    }

    // Checked as the properties check a run
    private static List<String> runsThatEndInNoSerialOrder(List<List<LifecycleCall>> threads) {
        List<String> failed = new ArrayList<>();
        for (boolean composite : List.of(false, true)) {
            for (int historyDelay : DELAYS_MICROS) {
                for (int startDelay : DELAYS_MICROS) {
                    Scenario scenario = new Scenario(composite, historyDelay, startDelay, threads);
                    for (int i = 0; i < RUNS_PER_SETTING; i++) {
                        Run run = InterleavingRunner.run(scenario, false);
                        if (!run.notes.isEmpty() || !CatchupLifecycleSpec.accepts(scenario, run.outcomes, run.timing(), run.observed, InterleavingRunner.IDS)) {
                            failed.add(run.toString());
                        }
                    }
                }
            }
        }
        return failed;
    }

    private static int runs() {
        return 2 * DELAYS_MICROS.size() * DELAYS_MICROS.size() * RUNS_PER_SETTING;
    }

    private static LifecycleCall call(Kind kind, @Nullable String id) {
        return LifecycleCall.of(kind, id);
    }
}
