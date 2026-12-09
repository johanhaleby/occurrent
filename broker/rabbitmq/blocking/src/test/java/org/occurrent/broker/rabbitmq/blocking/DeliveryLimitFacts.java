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

package org.occurrent.broker.rabbitmq.blocking;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqPremiseProbeTest.DeliveryRec;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqPremiseProbeTest.Run;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqPremiseProbeTest.Scenario;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * What the delivery limit probes of {@link RabbitMqQuorumPremiseProbeTest} record about one run, and how a long run of equal returns is printed.
 * Every label it counts is free of run specific values such as queue names, so equal outcomes aggregate over the runs.
 */
final class DeliveryLimitFacts {
    private static final long DEAD_LETTER_WAIT_MS = 3_000;

    private DeliveryLimitFacts() {
    }

    /**
     * Records the outcome of a run that returned d1 over and over.
     *
     * @param attempts     the nacks or channel closes that were sent
     * @param stoppedAfter the attempt after which d1 did not come back within the bound, 0 when it came back every time
     * @param deadLetters  the dead-letter queue to read, or null when the queue has no dead-letter exchange
     */
    static void record(Scenario s, Run run, Channel admin, String label, int attempts, int stoppedAfter, String deadLetters) throws Exception {
        run.quiet();
        List<DeliveryRec> all = run.deliveriesOf(label, "d1");
        List<DeliveryRec> returns = all.isEmpty() ? List.of() : all.subList(1, all.size());
        s.count("first delivery of d1", all.isEmpty() ? "none" : "tag=" + all.get(0).tag() + " redelivered=" + all.get(0).redelivered()
                + " x-delivery-count=" + all.get(0).deliveryCount(), run);
        s.count("returns of d1 that arrived", String.valueOf(returns.size()), run);
        s.count("tag, redelivered and x-delivery-count of each return", compress(returns), run);
        s.count("d1 stopped coming back", stoppedAfter == 0 ? "no, it came back after each of " + attempts + " attempts"
                : "yes, not after attempt " + stoppedAfter + " of " + attempts, run);
        long others = run.on(label).stream().filter(r -> !r.id().equals("d1") && !List.of("d2", "d3").contains(r.id())).count();
        s.count("deliveries other than d1 d2 d3 after setup", others == 0 ? "none" : run.on(label).stream()
                .filter(r -> !r.id().equals("d1") && !List.of("d2", "d3").contains(r.id())).map(RabbitMqPremiseProbeTest::describe).toList().toString(), run);
        s.count("ready count of the queue after the run", String.valueOf(run.state().getMessageCount()), run);
        s.count("d1 where it ended", stoppedAfter != 0 ? "not delivered again" : "delivered again and not settled, tag=" + returns.get(returns.size() - 1).tag(), run);
        if (deadLetters == null) {
            s.count("dead-letter queue", "none declared", run);
        } else {
            s.count("dead-letter queue", readDeadLetters(admin, deadLetters, stoppedAfter != 0), run);
        }
    }

    /**
     * Groups consecutive returns whose x-delivery-count stays equal or rises by one at a time with the same redelivered flag,
     * so thirty such returns print as one range.
     */
    static String compress(List<DeliveryRec> returns) {
        if (returns.isEmpty()) {
            return "no returns";
        }
        List<String> groups = new ArrayList<>();
        int start = 0;
        while (start < returns.size()) {
            int end = start + 1;
            Boolean steps = null;
            while (end < returns.size() && continues(returns.get(end - 1), returns.get(end), steps)) {
                steps = isStep(returns.get(end - 1), returns.get(end));
                end++;
            }
            DeliveryRec first = returns.get(start);
            DeliveryRec last = returns.get(end - 1);
            String where = end - start == 1 ? "return " + (start + 1) : "returns " + (start + 1) + "-" + end;
            String tags = end - start == 1 ? "tag " + first.tag() : "tags " + first.tag() + ".." + last.tag();
            String counts = end - start == 1 || first.deliveryCount().equals(last.deliveryCount()) ? first.deliveryCount()
                    : first.deliveryCount() + ".." + last.deliveryCount();
            groups.add(where + " " + tags + " redelivered=" + first.redelivered() + " x-delivery-count=" + counts);
            start = end;
        }
        return String.join("; ", groups);
    }

    private static boolean continues(DeliveryRec previous, DeliveryRec next, Boolean steps) {
        if (previous.redelivered() != next.redelivered()) {
            return false;
        }
        boolean equal = previous.deliveryCount().equals(next.deliveryCount());
        boolean step = isStep(previous, next);
        return steps == null ? equal || step : steps ? step : equal;
    }

    private static boolean isStep(DeliveryRec previous, DeliveryRec next) {
        try {
            return Long.parseLong(next.deliveryCount()) == Long.parseLong(previous.deliveryCount()) + 1;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    /**
     * The messages on the dead-letter queue with the reason and count of their first x-death entry. Waits for the first one only when one is expected.
     */
    private static String readDeadLetters(Channel admin, String queue, boolean expected) throws Exception {
        List<String> found = new ArrayList<>();
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(DEAD_LETTER_WAIT_MS);
        while (true) {
            GetResponse response = admin.basicGet(queue, true);
            if (response != null) {
                found.add(response.getProps().getMessageId() + " " + xDeath(response.getProps().getHeaders()));
                continue;
            }
            if (!found.isEmpty() || !expected || System.nanoTime() >= end) {
                break;
            }
            Thread.sleep(50);
        }
        return found.isEmpty() ? "nothing on it" : String.join(", ", found);
    }

    private static String xDeath(Map<String, Object> headers) {
        Object deaths = headers == null ? null : headers.get("x-death");
        if (!(deaths instanceof List<?> list) || list.isEmpty() || !(list.get(0) instanceof Map<?, ?> first)) {
            return "x-death absent";
        }
        return "x-death[reason=" + first.get("reason") + " count=" + first.get("count") + "]";
    }
}
