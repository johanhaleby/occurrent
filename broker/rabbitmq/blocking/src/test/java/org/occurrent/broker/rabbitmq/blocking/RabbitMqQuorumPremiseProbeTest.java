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
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.Queue;

/**
 * Every probe of {@link RabbitMqPremiseProbeTest} on a quorum queue, plus the delivery limit probes only a quorum queue raises.
 * The inherited probes write {@code target/premise-probes/quorum-<probe>.txt}, the delivery limit probes one
 * {@code quorum-deliveryLimit...-<variant>.txt} per variant. Skipped unless run with {@code -Doccurrent.premiseProbes=true}.
 * <p>
 * What a queue does at a delivery limit is measured here, never assumed: the variants without an {@code x-delivery-limit}
 * argument exist to see what the broker does when none is declared.
 */
@Tag("premise-probe")
@EnabledIfSystemProperty(named = "occurrent.premiseProbes", matches = "true")
class RabbitMqQuorumPremiseProbeTest extends RabbitMqPremiseProbeTest {

    private static final int ATTEMPTS = 30;
    private static final long RETURN_WAIT_MS = 3_000;

    /**
     * One queue configuration of the delivery limit probes.
     */
    record Variant(String name, Integer deliveryLimit, boolean deadLetter) {
    }

    private static final List<Variant> NACK_VARIANTS = List.of(
            new Variant("noLimit", null, false),
            new Variant("limit5", 5, false),
            new Variant("limit5-deadLetter", 5, true),
            new Variant("noLimit-deadLetter", null, true));
    private static final List<Variant> CLOSE_VARIANTS = NACK_VARIANTS.subList(0, 3);

    private volatile Variant variant = new Variant("plain", null, false);
    private final Queue<String> deadLetterNames = new ConcurrentLinkedQueue<>();

    @Override
    protected Map<String, Object> queueArguments(String queue) throws IOException {
        Map<String, Object> arguments = new HashMap<>();
        arguments.put("x-queue-type", "quorum");
        Variant current = variant;
        if (current.deliveryLimit() != null) {
            arguments.put("x-delivery-limit", current.deliveryLimit());
        }
        if (current.deadLetter()) {
            adminChannel.exchangeDeclare(exchangeOf(queue), "fanout", false, true, null);
            adminChannel.queueDeclare(deadLetterQueueOf(queue), false, false, true, null);
            adminChannel.queueBind(deadLetterQueueOf(queue), exchangeOf(queue), "");
            deadLetterNames.add(queue);
            arguments.put("x-dead-letter-exchange", exchangeOf(queue));
        }
        return arguments;
    }

    @Override
    protected String resultPrefix() {
        return "quorum-";
    }

    private static String exchangeOf(String queue) {
        return "dlx-" + queue;
    }

    private static String deadLetterQueueOf(String queue) {
        return "dlq-" + queue;
    }

    private void deleteDeadLetterTopology() {
        for (String queue; (queue = deadLetterNames.poll()) != null; ) {
            try {
                adminChannel.queueDelete(deadLetterQueueOf(queue));
                adminChannel.exchangeDelete(exchangeOf(queue));
            } catch (Exception ignored) {
                // gone already or the admin channel is closed
            }
        }
    }

    private String deadLettersOf(Run run) {
        return variant.deadLetter() ? deadLetterQueueOf(run.queue) : null;
    }

    // ---------------------------------------------------------------------------------------------------------
    // Delivery limit, return caused by an in place nack
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 60, unit = TimeUnit.MINUTES)
    void deliveryLimitInPlaceNack() throws Exception {
        Conn a = open("A");
        Conn pub = open("pub");
        for (Variant v : NACK_VARIANTS) {
            variant = v;
            ProbeReport report = new ProbeReport("deliveryLimitInPlaceNack-" + v.name());
            report.note("Quorum queue, prefetch 3 with d1 d2 d3 outstanding and d4 ready, d1 nacked in place with requeue=true up to " + ATTEMPTS + " times, "
                    + "x-delivery-limit=" + v.deliveryLimit() + ", dead-letter exchange=" + v.deadLetter() + ". Each nack is followed by a wait of at most " + RETURN_WAIT_MS + " ms for the return.");
            try {
                Scenario s = report.scenario("nack d1 in place " + ATTEMPTS + " times, variant " + v.name());
                iterate(s, controlIterations(), new Conn[]{a}, run -> {
                    Handle h = holdThree(run, a, pub);
                    DeliveryRec current = run.firstWith("A", "d1");
                    int attempts = 0;
                    int stoppedAfter = 0;
                    while (attempts < ATTEMPTS && stoppedAfter == 0) {
                        long sent = run.nack(h, current, true).sent;
                        attempts++;
                        DeliveryRec returned = awaitReturn(run, sent);
                        if (returned == null) {
                            stoppedAfter = attempts;
                        } else {
                            current = returned;
                        }
                    }
                    DeliveryLimitFacts.record(s, run, adminChannel, "A", attempts, stoppedAfter, deadLettersOf(run));
                });
            } finally {
                report.write();
                deleteDeadLetterTopology();
            }
        }
    }

    private static DeliveryRec awaitReturn(Run run, long afterSeq) throws Exception {
        run.tryAwait(() -> firstReturnAfter(run, afterSeq) != null, RETURN_WAIT_MS);
        return firstReturnAfter(run, afterSeq);
    }

    private static DeliveryRec firstReturnAfter(Run run, long afterSeq) {
        return run.after("A", afterSeq).stream().filter(r -> r.id().equals("d1")).findFirst().orElse(null);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Delivery limit, return caused by closing the channel
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 60, unit = TimeUnit.MINUTES)
    void deliveryLimitChannelClose() throws Exception {
        Conn a = open("A");
        Conn pub = open("pub");
        for (Variant v : CLOSE_VARIANTS) {
            variant = v;
            ProbeReport report = new ProbeReport("deliveryLimitChannelClose-" + v.name());
            report.note("Quorum queue, one message d1 at prefetch 1, the channel closed without cancel or settle and a new channel and consumer opened, up to "
                    + ATTEMPTS + " times, x-delivery-limit=" + v.deliveryLimit() + ", dead-letter exchange=" + v.deadLetter()
                    + ". Each close is followed by a wait of at most " + RETURN_WAIT_MS + " ms for the return.");
            try {
                Scenario s = report.scenario("close the channel holding d1 " + ATTEMPTS + " times, variant " + v.name());
                iterate(s, controlIterations(), new Conn[]{a}, run -> {
                    run.publish(pub, "d1");
                    Channel channel = run.openChannel(a, 1);
                    run.consumeOn(a, channel);
                    if (!run.tryAwait(() -> run.count("A") >= 1, WAIT_MS)) {
                        s.count("setup", "d1 was not delivered within 10 s", run);
                        return;
                    }
                    int attempts = 0;
                    int stoppedAfter = 0;
                    while (attempts < ATTEMPTS && stoppedAfter == 0) {
                        int before = run.count("A");
                        run.closeAndAwaitCloseOk(a, channel);
                        attempts++;
                        channel = run.openChannel(a, 1);
                        run.consumeOn(a, channel);
                        if (!run.tryAwait(() -> run.count("A") > before, RETURN_WAIT_MS)) {
                            stoppedAfter = attempts;
                        }
                    }
                    DeliveryLimitFacts.record(s, run, adminChannel, "A", attempts, stoppedAfter, deadLettersOf(run));
                });
            } finally {
                report.write();
                deleteDeadLetterTopology();
            }
        }
    }
}
