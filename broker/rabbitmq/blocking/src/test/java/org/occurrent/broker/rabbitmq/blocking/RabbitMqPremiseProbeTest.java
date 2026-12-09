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

import com.rabbitmq.client.AMQP;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Command;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Method;
import com.rabbitmq.client.TrafficListener;
import com.rabbitmq.client.impl.AMQChannel;
import com.rabbitmq.client.impl.ClientVersion;
import com.rabbitmq.client.impl.recovery.AutorecoveringChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * Measurement probes against a RabbitMQ broker container, for the facts a held-delivery design for prefetch above 1 rests on.
 * A probe logs outcome counts and fails only on a harness error, never on a surprising broker answer.
 * <p>
 * Skipped unless run with {@code -Doccurrent.premiseProbes=true}. The iteration count of the racy probes is
 * {@code -Dpremise.probe.iterations} (default 100) and the control scenarios run half of that.
 * Each probe prints its result with the line prefix {@code PROBE-RESULT} and writes it to
 * {@code target/premise-probes/<probe>.txt}, next to a {@code versions.txt} with the client and broker versions.
 */
@Tag("premise-probe")
@EnabledIfSystemProperty(named = "occurrent.premiseProbes", matches = "true")
class RabbitMqPremiseProbeTest extends RabbitMqTestSupport {

    static final long WAIT_MS = 10_000;
    private static final long QUIET_MS = 300;
    private static final String PREFIX = "PROBE-RESULT ";
    private static final Path OUTPUT_DIR = Path.of("target", "premise-probes");
    private static final List<String> FOUR = List.of("d1", "d2", "d3", "d4");
    // Delays in microseconds cycled over the iterations so a race is not always decided the same way.
    private static final long[] NACK_DELAYS_MICROS = {0, 250, 500, 750, 1000, 1500};
    private static final long[] CLOSE_DELAYS_MICROS = {0, 50, 100, 200, 400, 800};
    private static boolean versionsWritten;

    private final ExecutorService executor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "premise-probe-worker");
        thread.setDaemon(true);
        return thread;
    });
    private final List<Conn> conns = new ArrayList<>();

    /**
     * The arguments the probe queue named {@code queue} is declared with, null for a classic queue. Called once per iteration, before the declare.
     */
    protected Map<String, Object> queueArguments(String queue) throws IOException {
        return null;
    }

    /**
     * Prepended to every result file name, so a subclass on another queue type does not overwrite the classic results.
     */
    protected String resultPrefix() {
        return "";
    }

    @BeforeEach
    void writeVersionsOnce() throws Exception {
        synchronized (RabbitMqPremiseProbeTest.class) {
            if (versionsWritten) {
                return;
            }
            versionsWritten = true;
        }
        Map<String, Object> serverProperties = connection().getServerProperties();
        String text = "versions: amqp-client " + ClientVersion.VERSION + ", broker product=" + serverProperties.get("product")
                + " version=" + serverProperties.get("version") + ", image tag=" + imageTag();
        Files.createDirectories(OUTPUT_DIR);
        Files.writeString(OUTPUT_DIR.resolve("versions.txt"), PREFIX + text + "\n");
        System.out.println(PREFIX + text);
    }

    @AfterEach
    void closeProbeConnections() {
        executor.shutdownNow();
        for (Conn conn : conns) {
            conn.abortQuietly();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // P1 saturated in place nack
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void saturatedInPlaceNack() throws Exception {
        Conn a = open("A");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("saturatedInPlaceNack");
        report.note("This is configuration d) of partialCreditNackIsFirstReturn, prefetch 3 with three outstanding and one ready.");
        try {
            saturated(report, "P1 nack d1 in place requeue=true, prefetch 3 saturated", iterations(), a, pub, "d1", true);
            saturated(report, "P1 control nack d2 in place instead of d1", controlIterations(), a, pub, "d2", true);
            saturated(report, "P1 control nack d1 with requeue=false", controlIterations(), a, pub, "d1", false);
        } finally {
            report.write();
        }
    }

    private void saturated(ProbeReport report, String name, int n, Conn a, Conn pub, String nackId, boolean requeue) throws Exception {
        Scenario s = report.scenario(name);
        iterate(s, n, new Conn[]{a}, run -> {
            Handle h = holdThree(run, a, pub);
            DeliveryRec target = run.firstWith("A", nackId);
            NackResult nr = run.nack(h, target, requeue);
            run.tryAwait(() -> !run.after("A", nr.sent).isEmpty(), WAIT_MS);
            run.quiet();
            analyzeReturn(s, run, "A", target, nr);
            Map<String, Integer> acks = settle(run, h, FOUR);
            s.count("settlement", "acks per id " + acks + ", queue ready after=" + run.state().getMessageCount(), run);
        });
    }

    // ---------------------------------------------------------------------------------------------------------
    // P1a partial credit nack is first return
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void partialCreditNackIsFirstReturn() throws Exception {
        Conn a = open("A");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("partialCreditNackIsFirstReturn");
        report.note("Configuration d) is the saturated prefetch 3 scenario of saturatedInPlaceNack.");
        try {
            Scenario sa = report.scenario("P1a a) prefetch 1, d1 d2 d3 ready, d1 outstanding");
            iterate(sa, iterations(), new Conn[]{a}, run -> {
                run.publish(pub, "d1", "d2", "d3");
                Handle h = run.consume(a, 1);
                run.await("d1 delivered on A", () -> run.count("A") >= 1);
                run.quiet();
                run.require(run.count("A") == 1 && run.on("A").get(0).id().equals("d1"), "exactly d1 outstanding on A");
                DeliveryRec d1 = run.on("A").get(0);
                NackResult nr = run.nack(h, d1, true);
                run.tryAwait(() -> !run.after("A", nr.sent).isEmpty(), WAIT_MS);
                run.quiet();
                analyzeReturn(sa, run, "A", d1, nr);
            });

            Scenario sb = report.scenario("P1a b) prefetch 3 sparse, only d1 published");
            iterate(sb, iterations(), new Conn[]{a}, run -> {
                run.publish(pub, "d1");
                Handle h = run.consume(a, 3);
                run.await("d1 delivered on A", () -> run.count("A") >= 1);
                DeliveryRec d1 = run.on("A").get(0);
                NackResult nr = run.nack(h, d1, true);
                run.tryAwait(() -> !run.after("A", nr.sent).isEmpty(), WAIT_MS);
                run.quiet();
                analyzeReturn(sb, run, "A", d1, nr);
                sb.count("everything that arrived after the nack", describeAll(run.after("A", nr.sent)), run);
            });

            racingPublish(report, "P1a c1) prefetch 3, d2 published racing the nack, d2 callback held until nack returned", true, a, pub);
            racingPublish(report, "P1a c2) prefetch 3, d2 published racing the nack, ungated", false, a, pub);
        } finally {
            report.write();
        }
    }

    private void racingPublish(ProbeReport report, String name, boolean gated, Conn a, Conn pub) throws Exception {
        Scenario s = report.scenario(name);
        iterate(s, iterations(), new Conn[]{a}, run -> {
            run.publish(pub, "d1");
            Handle h = run.consume(a, 3);
            run.await("d1 outstanding on A", () -> run.count("A") >= 1);
            Channel racePublisher = run.openPublisher(pub);
            Gate gate = gated ? run.gate("d2 callback held until nack returned", r -> r.id().equals("d2")) : null;
            DeliveryRec d1 = run.on("A").get(0);
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            Future<Void> publisher = executor.submit(() -> {
                ready.countDown();
                go.await();
                run.mark("publish(d2) started");
                run.publishOn(racePublisher, "d2");
                run.mark("publish(d2) confirmed");
                return null;
            });
            long delay = NACK_DELAYS_MICROS[(run.iteration - 1) % NACK_DELAYS_MICROS.length];
            Future<NackResult> nacker = executor.submit(() -> {
                ready.countDown();
                go.await();
                run.spin(delay);
                return run.nack(h, d1, true);
            });
            run.require(ready.await(WAIT_MS, TimeUnit.MILLISECONDS), "both racing threads reached the start barrier");
            go.countDown();
            NackResult nr = run.get(nacker, "nack thread");
            if (gate != null) {
                gate.open();
            }
            run.get(publisher, "publisher thread");
            if (!run.tryAwait(() -> run.firstWith("A", "d2") != null && run.returnOf("A", d1) != null, WAIT_MS)) {
                s.count("setup", "d2 and the return of d1 did not both arrive within 10 s", run);
            }
            run.quiet();
            analyzeReturn(s, run, "A", d1, nr);
            analyzeRace(s, run, "A", d1, nr, "d2", delay);
        });
    }

    // ---------------------------------------------------------------------------------------------------------
    // Probe 3 hard case
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void redeliveredSuccessorIdentity() throws Exception {
        Conn x = open("X");
        Conn y = open("Y");
        Conn z = open("Z");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("redeliveredSuccessorIdentity");
        try {
            Scenario h1 = report.scenario("h1) d1 and d2 both redelivered after a first channel closed, prefetch 1");
            iterate(h1, iterations(), new Conn[]{x, y}, run -> {
                run.publish(pub, "d1", "d2");
                Handle hx = run.consume(x, 2);
                run.await("d1 and d2 outstanding on X", () -> run.count("X") >= 2);
                int before = x.closeOks.get();
                run.closeAsync(x, hx.channel());
                run.awaitCloseOk(x, before, true);
                run.await("d1 and d2 ready again", () -> run.state().getMessageCount() == 2);
                Handle hy = run.consume(y, 1);
                run.await("a first delivery on Y", () -> run.count("Y") >= 1);
                run.quiet();
                DeliveryRec first = run.on("Y").get(0);
                h1.count("first delivery on Y", describe(first), run);
                NackResult nr = run.nack(hy, first, true);
                run.tryAwait(() -> !run.after("Y", nr.sent).isEmpty(), WAIT_MS);
                run.quiet();
                analyzeReturn(h1, run, "Y", first, nr);
            });

            Scenario h2 = report.scenario("h2) d2 released by a competing channel racing the nack of d1, d2 callback held until nack returned");
            iterate(h2, iterations(), new Conn[]{y, z}, run -> {
                run.publish(pub, "d2");
                Handle hz = run.consume(z, 1);
                run.await("d2 outstanding on Z", () -> run.count("Z") >= 1);
                run.publish(pub, "d1");
                Handle hy = run.consume(y, 3);
                run.await("d1 outstanding on Y", () -> run.count("Y") >= 1);
                run.quiet();
                run.require(run.count("Y") == 1 && run.on("Y").get(0).id().equals("d1"), "exactly d1 outstanding on Y");
                DeliveryRec d1 = run.on("Y").get(0);
                Gate gate = run.gate("d2 callback on Y held until nack returned", r -> r.label().equals("Y") && r.id().equals("d2"));
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch go = new CountDownLatch(1);
                Future<Void> closer = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    run.mark("close(Z) called");
                    try {
                        hz.channel().close();
                        run.mark("close(Z) returned");
                    } catch (Exception e) {
                        run.mark("close(Z) threw " + e);
                    }
                    return null;
                });
                long delay = NACK_DELAYS_MICROS[(run.iteration - 1) % NACK_DELAYS_MICROS.length];
                Future<NackResult> nacker = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    run.spin(delay);
                    return run.nack(hy, d1, true);
                });
                run.require(ready.await(WAIT_MS, TimeUnit.MILLISECONDS), "both racing threads reached the start barrier");
                go.countDown();
                NackResult nr = run.get(nacker, "nack thread");
                gate.open();
                run.get(closer, "close thread");
                if (!run.tryAwait(() -> run.firstWith("Y", "d2") != null && run.returnOf("Y", d1) != null, WAIT_MS)) {
                    h2.count("setup", "d2 and the return of d1 did not both arrive within 10 s", run);
                }
                run.quiet();
                analyzeReturn(h2, run, "Y", d1, nr);
                analyzeRace(h2, run, "Y", d1, nr, "d2", delay);
            });
        } finally {
            report.write();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // P2 close without cancel
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void closeWithoutCancel() throws Exception {
        Conn a = open("A");
        Conn b = open("B");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("closeWithoutCancel");
        try {
            Scenario immediate = report.scenario("P2 close A without cancel, B consumes right after close-ok");
            iterate(immediate, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                run.consumeOn(b, bChannel);
                collectOrder(immediate, run, closeOk, false);
            });

            Scenario counted = report.scenario("P2 close A without cancel, consumer count read before B consumes");
            iterate(counted, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                counted.count("queue consumer count right after close-ok", String.valueOf(run.state().getConsumerCount()), run);
                run.consumeOn(b, bChannel);
                collectOrder(counted, run, closeOk, false);
            });

            Scenario control = report.scenario("P2 control B registered before A closes, d4 ready");
            iterate(control, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                run.consumeOn(b, bChannel);
                if (!run.tryAwait(() -> run.count("B") >= 1, WAIT_MS)) {
                    control.count("setup", "B received nothing within 10 s of registering", run);
                    return;
                }
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                collectOrder(control, run, closeOk, false);
            });
        } finally {
            report.write();
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // P2b close after retried hold
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void closeAfterRetriedHold() throws Exception {
        Conn a = open("A");
        Conn b = open("B");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("closeAfterRetriedHold");
        report.note("Queue position order is d1,d2,d3,d4 and current tag order is d2,d3,d1,d4.");
        try {
            Scenario i = report.scenario("P2b i) close A while the return callback of d1 is held");
            iterate(i, iterations(), new Conn[]{a, b}, run -> {
                run.gate("return of d1 on A", r -> r.label().equals("A") && r.id().equals("d1") && r.redelivered());
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                if (!retryOnce(i, run, h)) {
                    return;
                }
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                run.consumeOn(b, bChannel);
                collectOrder(i, run, closeOk, true);
            });

            Scenario ii = report.scenario("P2b ii) close A after the return callback of d1 ran");
            iterate(ii, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                if (!retryOnce(ii, run, h)) {
                    return;
                }
                if (!run.tryAwait(() -> run.returnOf("A", run.firstWith("A", "d1")) != null, WAIT_MS)) {
                    ii.count("setup", "return callback of d1 did not run within 10 s", run);
                    return;
                }
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                run.consumeOn(b, bChannel);
                collectOrder(ii, run, closeOk, true);
            });

            Scenario iii = report.scenario("P2b iii) nack the return of d1 too, wait for the second return, then close A");
            iterate(iii, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                if (!retryOnce(iii, run, h)) {
                    return;
                }
                DeliveryRec d1 = run.firstWith("A", "d1");
                if (!run.tryAwait(() -> run.returnOf("A", d1) != null, WAIT_MS)) {
                    iii.count("setup", "return callback of d1 did not run within 10 s", run);
                    return;
                }
                DeliveryRec d1Return = run.returnOf("A", d1);
                NackResult second = run.nack(h, d1Return, true);
                if (!run.tryAwait(() -> run.deliveriesOf("A", "d1").size() >= 3, WAIT_MS)) {
                    iii.count("setup", "second return of d1 did not arrive within 10 s after " + second.sent, run);
                    return;
                }
                iii.count("second return of d1", describe(run.deliveriesOf("A", "d1").get(2)), run);
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                run.consumeOn(b, bChannel);
                collectOrder(iii, run, closeOk, true);
            });

            Scenario iv = report.scenario("P2b iv) close A racing the nack of d1");
            iterate(iv, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                DeliveryRec d1 = run.firstWith("A", "d1");
                int before = a.closeOks.get();
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch go = new CountDownLatch(1);
                long delay = CLOSE_DELAYS_MICROS[(run.iteration - 1) % CLOSE_DELAYS_MICROS.length];
                Future<Void> closer = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    run.spin(delay);
                    run.mark("close(A) called");
                    try {
                        h.channel().close();
                        run.mark("close(A) returned");
                    } catch (Exception e) {
                        run.mark("close(A) threw " + e);
                    }
                    return null;
                });
                Future<NackResult> nacker = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    try {
                        return run.nack(h, d1, true);
                    } catch (Exception e) {
                        run.mark("nack threw " + e);
                        return null;
                    }
                });
                run.require(ready.await(WAIT_MS, TimeUnit.MILLISECONDS), "both racing threads reached the start barrier");
                go.countDown();
                Event closeOk = run.awaitCloseOk(a, before, true);
                run.get(closer, "close thread");
                NackResult nr = run.get(nacker, "nack thread");
                iv.count("nack call", nr == null ? "threw" : "returned", run);
                Event nackFrame = run.findEvent(Kind.OUT_NACK, "A", e -> true);
                Event closeFrame = run.findEvent(Kind.OUT_CLOSE, "A", e -> true);
                iv.count("nack frame against close frame", nackFrame == null ? "nack frame not written"
                        : closeFrame == null ? "close frame not written"
                        : nackFrame.seq() < closeFrame.seq() ? "nack frame written before the close frame" : "nack frame written after the close frame", run);
                Event returned = run.findEvent(Kind.IN_DELIVER, "A", e -> "d1".equals(e.id()) && e.tag() != d1.tag());
                iv.count("d1 return on A before close-ok", returned != null && returned.seq() < closeOk.seq()
                        ? "yes tag=" + returned.tag() : "no", run);
                iv.count("outcome by close delay", "close delayed " + delay + " us, nack " + (nr == null ? "threw" : "returned")
                        + ", d1 return before close-ok " + (returned != null && returned.seq() < closeOk.seq() ? "yes" : "no"), run);
                run.consumeOn(b, bChannel);
                collectOrder(iv, run, closeOk, true);
            });
        } finally {
            report.write();
        }
    }

    /**
     * Nacks d1 in place and waits for the Deliver frame of its return. False when it did not return, counted as setup.
     */
    private boolean retryOnce(Scenario s, Run run, Handle h) throws Exception {
        DeliveryRec d1 = run.firstWith("A", "d1");
        NackResult nr = run.nack(h, d1, true);
        boolean returned = run.tryAwait(() -> run.findEvent(Kind.IN_DELIVER, "A", e -> "d1".equals(e.id()) && e.seq() > nr.sent) != null, WAIT_MS);
        if (!returned) {
            s.count("setup", "d1 did not return after the nack within 10 s", run);
            return false;
        }
        Event frame = run.findEvent(Kind.IN_DELIVER, "A", e -> "d1".equals(e.id()) && e.seq() > nr.sent);
        s.count("tag the nacked d1 came back with", "tag=" + frame.tag() + " redelivered=" + frame.redelivered(), run);
        return true;
    }

    // ---------------------------------------------------------------------------------------------------------
    // P2a cancelled before close
    // ---------------------------------------------------------------------------------------------------------

    @Test
    @Timeout(value = 30, unit = TimeUnit.MINUTES)
    void cancelledBeforeClose() throws Exception {
        Conn a = open("A");
        Conn b = open("B");
        Conn pub = open("pub");
        ProbeReport report = new ProbeReport("cancelledBeforeClose");
        try {
            Scenario sa = report.scenario("P2a a) cancel and wait for cancel-ok, then close A, then B consumes");
            iterate(sa, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                run.mark("basicCancel called");
                h.channel().basicCancel(h.tag());
                run.mark("basicCancel returned after cancel-ok");
                Event closeOk = run.closeAndAwaitCloseOk(a, h.channel());
                run.consumeOn(b, bChannel);
                collectOrder(sa, run, closeOk, false);
            });

            Scenario sb = report.scenario("P2a b) raw Basic.Cancel followed at once by close, without waiting for cancel-ok");
            iterate(sb, iterations(), new Conn[]{a, b}, run -> {
                Handle h = holdThree(run, a, pub);
                Channel bChannel = run.openChannel(b, 0);
                AMQChannel raw;
                try {
                    raw = rawChannel(h.channel());
                } catch (RuntimeException e) {
                    sb.count("client capability", "cannot reach the AMQChannel: " + e, run);
                    return;
                }
                int before = a.closeOks.get();
                Future<String> caller = executor.submit(() -> {
                    try {
                        run.mark("transmit(Basic.Cancel) called");
                        raw.transmit(new AMQP.Basic.Cancel.Builder().consumerTag(h.tag()).nowait(false).build());
                        run.mark("transmit(Basic.Cancel) returned");
                        h.channel().close();
                        run.mark("close() returned");
                        return "transmit and close() returned normally";
                    } catch (Throwable t) {
                        run.mark("transmit or close() threw " + t);
                        return "threw " + t.getClass().getName();
                    }
                });
                Event closeOk = run.awaitCloseOk(a, before, false);
                String outcome;
                try {
                    outcome = caller.get(closeOk == null ? 1_000 : WAIT_MS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    outcome = "transmit or close() did not return within the bound";
                }
                sb.count("client call outcome", outcome, run);
                sb.count("wire order", wireOrder(run), run);
                if (closeOk == null) {
                    sb.count("inbound Channel.CloseOk", "none within 10 s", run);
                    return;
                }
                run.consumeOn(b, bChannel);
                collectOrder(sb, run, closeOk, false);
            });
        } finally {
            report.write();
        }
    }

    private static AMQChannel rawChannel(Channel channel) {
        Channel unwrapped = channel instanceof AutorecoveringChannel recovering ? recovering.getDelegate() : channel;
        return (AMQChannel) unwrapped;
    }

    private static String wireOrder(Run run) {
        List<Event> events = run.sortedEvents();
        List<String> names = new ArrayList<>();
        for (Event e : events) {
            switch (e.kind()) {
                case OUT_CANCEL -> names.add("out Cancel");
                case OUT_CLOSE -> names.add("out Close");
                case IN_CANCEL_OK -> names.add("in CancelOk");
                case IN_CLOSE_OK -> names.add("in CloseOk");
                case MARK -> {
                    if (e.text().equals("close() returned")) {
                        names.add("[close() returned]");
                    }
                }
                default -> {
                }
            }
        }
        return String.join(", ", names);
    }

    // ---------------------------------------------------------------------------------------------------------
    // Shared scenario steps and analysis
    // ---------------------------------------------------------------------------------------------------------

    /**
     * Publishes d1 to d4, consumes on A with prefetch 3 and waits until d1 to d3 are outstanding and d4 is ready.
     */
    Handle holdThree(Run run, Conn a, Conn pub) throws Exception {
        run.publish(pub, "d1", "d2", "d3", "d4");
        Handle h = run.consume(a, 3);
        run.await("d1, d2 and d3 outstanding on A", () -> run.count("A") >= 3);
        run.await("d4 ready and one consumer on the queue", () -> {
            AMQP.Queue.DeclareOk ok = run.state();
            return ok.getMessageCount() == 1 && ok.getConsumerCount() == 1;
        });
        List<String> ids = run.on("A").stream().map(DeliveryRec::id).toList();
        run.require(ids.equals(List.of("d1", "d2", "d3")), "d1, d2 and d3 were the outstanding deliveries, saw " + ids);
        return h;
    }

    private void collectOrder(Scenario s, Run run, Event closeOk, boolean classify) throws Exception {
        run.tryAwait(() -> run.count("B") >= 4, WAIT_MS);
        run.quiet();
        List<DeliveryRec> received = run.on("B");
        List<String> ids = received.stream().map(DeliveryRec::id).toList();
        s.count("order on B", String.join(",", ids) + (ids.size() < 4 ? " (only " + ids.size() + " of 4)" : ""), run);
        List<String> flags = new ArrayList<>();
        for (String id : FOUR) {
            DeliveryRec r = run.firstWith("B", id);
            flags.add(id + "=" + (r == null ? "absent" : r.redelivered()));
        }
        s.count("redelivered flags on B", String.join(" ", flags), run);
        int fourth = ids.indexOf("d4");
        boolean overtook = fourth >= 0 && ids.indexOf("d1") > fourth || fourth >= 0 && ids.indexOf("d2") > fourth || fourth >= 0 && ids.indexOf("d3") > fourth;
        s.count("ready message overtook an outstanding one", fourth < 0 ? "no, d4 not delivered" : overtook ? "yes, d4 arrived before an outstanding message" : "no", run);
        if (classify) {
            s.count("order class on B", ids.equals(List.of("d1", "d2", "d3", "d4")) ? "queue position order"
                    : ids.equals(List.of("d2", "d3", "d1", "d4")) ? "current tag order" : "some other order", run);
        }
        if (closeOk != null) {
            for (int k = 0; k < received.size(); k++) {
                s.metric("close-ok to B delivery " + (k + 1) + " (ms)", (received.get(k).nanos() - closeOk.nanos()) / 1e6);
            }
        }
    }

    /**
     * What came after a nack of {@code orig} on {@code label}, and how the return compares with the original.
     */
    private void analyzeReturn(Scenario s, Run run, String label, DeliveryRec orig, NackResult nr) {
        List<DeliveryRec> after = run.after(label, nr.sent);
        DeliveryRec returned = after.stream().filter(r -> r.id().equals(orig.id())).findFirst().orElse(null);
        s.count("next delivery after the nack", after.isEmpty() ? "none within the wait" : describe(after.get(0)), run);
        s.count("return of the nacked " + orig.id(), returned == null ? "no return" : "returned as " + describe(returned) + (after.get(0) == returned ? ", first" : ", not first"), run);
        boolean others = false;
        for (DeliveryRec r : after) {
            if (r.id().equals(orig.id())) {
                continue;
            }
            others = true;
            String tagOrder = returned == null ? "return absent" : r.tag() < returned.tag() ? "tag below the return's tag" : "tag above the return's tag";
            String callback = r.seq() > nr.returned ? "callback after nack returned" : "callback before nack returned";
            s.count("other deliveries after the nack", r.id() + " redelivered=" + r.redelivered() + ", " + tagOrder + ", " + callback, run);
        }
        if (!others) {
            s.count("other deliveries after the nack", "none", run);
        }
        if (returned != null) {
            s.count("redelivered flag of the return", String.valueOf(returned.redelivered()), run);
            s.count("x-delivery-count of the original and of the return", orig.deliveryCount() + " and " + returned.deliveryCount(), run);
            s.count("identity of the return", identity(orig, returned), run);
        }
    }

    /**
     * The race between the nack of {@code orig} and the arrival of {@code otherId}, judged on the wire and by tag.
     */
    private void analyzeRace(Scenario s, Run run, String label, DeliveryRec orig, NackResult nr, String otherId, long nackDelayMicros) {
        DeliveryRec other = run.firstWith(label, otherId);
        DeliveryRec ret = run.returnOf(label, orig);
        if (other == null || ret == null) {
            s.count("race outcome", "nack delayed " + nackDelayMicros + " us: " + (other == null ? otherId + " not delivered" : otherId + " delivered") + ", "
                    + (ret == null ? orig.id() + " return absent" : orig.id() + " return present"), run);
            return;
        }
        Event otherFrame = run.wireDeliver(label, other);
        Event retFrame = run.wireDeliver(label, ret);
        Event nackFrame = run.findEvent(Kind.OUT_NACK, label, e -> e.tag() == orig.tag());
        String arrival;
        if (otherFrame != null && retFrame != null) {
            arrival = otherFrame.seq() < retFrame.seq() ? otherId + " Deliver frame first" : orig.id() + " return Deliver frame first";
        } else {
            arrival = "Deliver frames not traced";
        }
        String tagOrder = other.tag() < ret.tag() ? otherId + " tag below the return's tag" : otherId + " tag above the return's tag";
        String frameVsNack = otherFrame == null || nackFrame == null ? "frame order untraced"
                : otherFrame.seq() < nackFrame.seq() ? otherId + " Deliver frame read before the Nack frame was written" : otherId + " Deliver frame read after the Nack frame was written";
        String callback = other.seq() < nr.returned ? otherId + " callback started before nack returned" : otherId + " callback started after nack returned";
        s.count("arrival order by Deliver frame", arrival, run);
        s.count("tag order", tagOrder, run);
        s.count("Deliver frame against Nack frame", frameVsNack, run);
        s.count("callback against nack return", callback, run);
        s.count("redelivered flags", otherId + "=" + other.redelivered() + " return=" + ret.redelivered(), run);
        s.count("race summary", arrival + ", " + tagOrder + ", " + callback, run);
        s.count("race summary by nack delay", "nack delayed " + nackDelayMicros + " us: " + arrival + ", " + tagOrder + ", " + frameVsNack, run);
    }

    private static String identity(DeliveryRec a, DeliveryRec b) {
        List<String> differences = new ArrayList<>();
        if (!Objects.equals(a.props().getMessageId(), b.props().getMessageId())) {
            differences.add("messageId");
        }
        if (!java.util.Arrays.equals(a.body(), b.body())) {
            differences.add("body");
        }
        differences.addAll(propertyDifferences(a.props(), b.props()));
        if (differences.isEmpty() && !a.props().equals(b.props())) {
            differences.add("properties differ in an unlisted way");
        }
        return differences.isEmpty() ? "identical messageId, properties and body" : "differs in " + differences;
    }

    private static List<String> propertyDifferences(AMQP.BasicProperties a, AMQP.BasicProperties b) {
        List<String> differences = new ArrayList<>();
        compare(differences, "contentType", a.getContentType(), b.getContentType());
        compare(differences, "contentEncoding", a.getContentEncoding(), b.getContentEncoding());
        compare(differences, "deliveryMode", a.getDeliveryMode(), b.getDeliveryMode());
        compare(differences, "priority", a.getPriority(), b.getPriority());
        compare(differences, "correlationId", a.getCorrelationId(), b.getCorrelationId());
        compare(differences, "replyTo", a.getReplyTo(), b.getReplyTo());
        compare(differences, "expiration", a.getExpiration(), b.getExpiration());
        compare(differences, "timestamp", a.getTimestamp(), b.getTimestamp());
        compare(differences, "type", a.getType(), b.getType());
        compare(differences, "userId", a.getUserId(), b.getUserId());
        compare(differences, "appId", a.getAppId(), b.getAppId());
        compare(differences, "clusterId", a.getClusterId(), b.getClusterId());
        Map<String, String> ha = headerStrings(a);
        Map<String, String> hb = headerStrings(b);
        Set<String> keys = new TreeSet<>(ha.keySet());
        keys.addAll(hb.keySet());
        for (String key : keys) {
            if (!Objects.equals(ha.get(key), hb.get(key))) {
                differences.add("header " + key + (ha.containsKey(key) ? "" : " added") + (hb.containsKey(key) ? "" : " removed"));
            }
        }
        return differences;
    }

    private static void compare(List<String> differences, String field, Object a, Object b) {
        if (!Objects.equals(a, b)) {
            differences.add(field);
        }
    }

    private static Map<String, String> headerStrings(AMQP.BasicProperties props) {
        Map<String, String> result = new TreeMap<>();
        if (props.getHeaders() != null) {
            props.getHeaders().forEach((k, v) -> result.put(k, String.valueOf(v)));
        }
        return result;
    }

    /**
     * Acks every delivery not nacked until nothing new arrives, returning how many acks each id got.
     */
    private Map<String, Integer> settle(Run run, Handle h, List<String> ids) throws Exception {
        Map<String, Integer> acks = new TreeMap<>();
        ids.forEach(id -> acks.put(id, 0));
        Set<Long> ackedTags = new HashSet<>();
        for (int round = 0; round < 6; round++) {
            boolean sent = false;
            for (DeliveryRec r : run.on(h.label())) {
                if (run.isNacked(h.label(), r.tag()) || !ackedTags.add(r.tag())) {
                    continue;
                }
                h.channel().basicAck(r.tag(), false);
                run.mark("ack(" + r.id() + " tag " + r.tag() + ") sent");
                acks.merge(r.id(), 1, Integer::sum);
                sent = true;
            }
            run.quiet();
            if (!sent) {
                break;
            }
        }
        return acks;
    }

    static String describe(DeliveryRec r) {
        return r.id() + "(tag=" + r.tag() + ",redelivered=" + r.redelivered() + ",x-delivery-count=" + r.deliveryCount() + ")";
    }

    private static String describeAll(List<DeliveryRec> records) {
        return records.isEmpty() ? "nothing" : records.stream().map(RabbitMqPremiseProbeTest::describe).collect(Collectors.joining(" "));
    }

    // ---------------------------------------------------------------------------------------------------------
    // Harness
    // ---------------------------------------------------------------------------------------------------------

    interface Body {
        void run(Run run) throws Exception;
    }

    void iterate(Scenario s, int n, Conn[] attach, Body body) {
        for (int i = 1; i <= n; i++) {
            Run run = null;
            try {
                run = new Run(s, i, attach);
                body.run(run);
                s.iterations++;
                s.captureTraceIfWanted(run);
            } catch (AssertionError e) {
                throw e;
            } catch (Exception e) {
                throw new AssertionError("Harness error in scenario '" + s.name + "' iteration " + i + ": " + e
                        + (run == null ? "" : "\n" + run.trace()), e);
            } finally {
                if (run != null) {
                    run.close();
                }
            }
        }
    }

    Conn open(String label) throws Exception {
        Conn conn = new Conn(label);
        conns.add(conn);
        return conn;
    }

    static int iterations() {
        return Math.max(1, Integer.getInteger("premise.probe.iterations", 100));
    }

    static int controlIterations() {
        return Math.max(1, iterations() / 2);
    }

    private static String imageTag() {
        String version = System.getProperty("test.rabbitmq.version");
        return "rabbitmq:" + (version == null || version.isBlank() ? "4.1" : version.trim());
    }

    enum Kind {DELIVERY, MARK, IN_DELIVER, IN_CLOSE_OK, IN_CANCEL_OK, OUT_NACK, OUT_CANCEL, OUT_CLOSE}

    record Event(long seq, long nanos, Kind kind, String where, long tag, String id, boolean redelivered, String text) {
    }

    record DeliveryRec(long seq, long nanos, String label, int channelNumber, long tag, boolean redelivered, String id,
                       AMQP.BasicProperties props, byte[] body) {

        /**
         * The {@code x-delivery-count} header as the broker sent it, "absent" when the header is not there.
         */
        String deliveryCount() {
            Object header = props.getHeaders() == null ? null : props.getHeaders().get("x-delivery-count");
            return header == null ? "absent" : String.valueOf(header);
        }
    }

    record Handle(Conn conn, Channel channel, String label, String tag) {
    }

    private record Gate(Predicate<DeliveryRec> matches, CountDownLatch latch) {
        void open() {
            latch.countDown();
        }
    }

    static final class NackResult {
        long sent;
        long returned;
    }

    /**
     * A probe connection with a traffic listener that feeds the run currently attached to it.
     */
    final class Conn {
        final String label;
        final AtomicInteger closeOks = new AtomicInteger();
        volatile Run run;
        volatile Connection connection;
        private final ConnectionFactory factory = new ConnectionFactory();

        Conn(String label) throws Exception {
            this.label = label;
            factory.setUri(amqpUrl());
            factory.setTrafficListener(new TrafficListener() {
                @Override
                public void write(Command command) {
                    onWrite(command);
                }

                @Override
                public void read(Command command) {
                    onRead(command);
                }
            });
            ensureOpen();
        }

        synchronized void ensureOpen() throws Exception {
            if (connection == null || !connection.isOpen()) {
                abortQuietly();
                connection = factory.newConnection("premise-probe-" + label);
            }
        }

        void abortQuietly() {
            Connection current = connection;
            if (current != null) {
                try {
                    current.abort(2_000);
                } catch (Exception ignored) {
                    // already closed or unreachable
                }
            }
        }

        private void onRead(Command command) {
            Method method = command.getMethod();
            Run current = run;
            if (method instanceof AMQP.Basic.Deliver deliver) {
                if (current != null) {
                    String id = command.getContentHeader() instanceof AMQP.BasicProperties props ? props.getMessageId() : null;
                    Object count = command.getContentHeader() instanceof AMQP.BasicProperties props && props.getHeaders() != null
                            ? props.getHeaders().get("x-delivery-count") : null;
                    current.wire(Kind.IN_DELIVER, label, deliver.getDeliveryTag(), id, deliver.getRedelivered(),
                            "wire in Deliver " + label + " " + id + " tag=" + deliver.getDeliveryTag() + " redelivered=" + deliver.getRedelivered()
                                    + " x-delivery-count=" + (count == null ? "absent" : count));
                }
            } else if (method instanceof AMQP.Channel.CloseOk) {
                if (current != null) {
                    current.wire(Kind.IN_CLOSE_OK, label, 0, null, false, "wire in Channel.CloseOk " + label);
                }
                closeOks.incrementAndGet();
            } else if (method instanceof AMQP.Basic.CancelOk) {
                if (current != null) {
                    current.wire(Kind.IN_CANCEL_OK, label, 0, null, false, "wire in Basic.CancelOk " + label);
                }
            }
        }

        private void onWrite(Command command) {
            Method method = command.getMethod();
            Run current = run;
            if (current == null) {
                return;
            }
            if (method instanceof AMQP.Basic.Nack nack) {
                current.wire(Kind.OUT_NACK, label, nack.getDeliveryTag(), null, false,
                        "wire out Nack " + label + " tag=" + nack.getDeliveryTag() + " multiple=" + nack.getMultiple() + " requeue=" + nack.getRequeue());
            } else if (method instanceof AMQP.Basic.Cancel) {
                current.wire(Kind.OUT_CANCEL, label, 0, null, false, "wire out Basic.Cancel " + label);
            } else if (method instanceof AMQP.Channel.Close) {
                current.wire(Kind.OUT_CLOSE, label, 0, null, false, "wire out Channel.Close " + label);
            }
        }
    }

    /**
     * One iteration of a scenario: a fresh queue, the deliveries and wire events seen, the gates and the channels opened.
     */
    final class Run implements AutoCloseable {
        final Scenario scenario;
        final int iteration;
        final String queue = "probe-" + UUID.randomUUID();
        private final AtomicLong seq = new AtomicLong();
        private final Queue<Event> events = new ConcurrentLinkedQueue<>();
        private final Queue<DeliveryRec> deliveries = new ConcurrentLinkedQueue<>();
        private final List<Gate> gates = new CopyOnWriteArrayList<>();
        private final Map<Channel, Conn> channels = Collections.synchronizedMap(new LinkedHashMap<>());
        private final Set<String> nacked = Collections.synchronizedSet(new HashSet<>());
        private final Conn[] attached;

        Run(Scenario scenario, int iteration, Conn[] attached) throws Exception {
            this.scenario = scenario;
            this.iteration = iteration;
            this.attached = attached;
            for (Conn conn : attached) {
                conn.ensureOpen();
                conn.run = this;
            }
            adminChannel.queueDeclare(queue, true, false, false, queueArguments(queue));
        }

        long mark(String text) {
            return add(Kind.MARK, "", 0, null, false, text);
        }

        void wire(Kind kind, String where, long tag, String id, boolean redelivered, String text) {
            add(kind, where, tag, id, redelivered, text);
        }

        private long add(Kind kind, String where, long tag, String id, boolean redelivered, String text) {
            long s = seq.incrementAndGet();
            events.add(new Event(s, System.nanoTime(), kind, where, tag, id, redelivered, text));
            return s;
        }

        private void onDelivery(Channel channel, String label, Delivery delivery) {
            long s = seq.incrementAndGet();
            long now = System.nanoTime();
            AMQP.BasicProperties props = delivery.getProperties();
            DeliveryRec rec = new DeliveryRec(s, now, label, channel.getChannelNumber(), delivery.getEnvelope().getDeliveryTag(),
                    delivery.getEnvelope().isRedeliver(), props.getMessageId(), props, delivery.getBody());
            deliveries.add(rec);
            events.add(new Event(s, now, Kind.DELIVERY, label, rec.tag(), rec.id(), rec.redelivered(),
                    "callback " + label + " ch#" + rec.channelNumber() + " " + rec.id() + " tag=" + rec.tag() + " redelivered=" + rec.redelivered()
                            + " x-delivery-count=" + rec.deliveryCount()));
            for (Gate gate : gates) {
                if (gate.matches().test(rec)) {
                    try {
                        gate.latch().await(WAIT_MS, TimeUnit.MILLISECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    mark("callback of " + rec.id() + " tag=" + rec.tag() + " released by its gate");
                }
            }
        }

        Gate gate(String name, Predicate<DeliveryRec> matches) {
            Gate gate = new Gate(matches, new CountDownLatch(1));
            gates.add(gate);
            mark("gate registered: " + name);
            return gate;
        }

        // queue state and publishing

        AMQP.Queue.DeclareOk state() throws IOException {
            return adminChannel.queueDeclarePassive(queue);
        }

        Channel openChannel(Conn conn, int prefetch) throws IOException {
            Channel channel = conn.connection.createChannel();
            channels.put(channel, conn);
            if (prefetch > 0) {
                channel.basicQos(prefetch);
            }
            return channel;
        }

        Channel openPublisher(Conn pub) throws IOException {
            Channel channel = openChannel(pub, 0);
            channel.confirmSelect();
            return channel;
        }

        void publish(Conn pub, String... ids) throws Exception {
            Channel channel = openPublisher(pub);
            for (String id : ids) {
                channel.basicPublish("", queue, properties(id), ("body-" + id).getBytes(StandardCharsets.UTF_8));
            }
            channel.waitForConfirmsOrDie(WAIT_MS);
        }

        void publishOn(Channel publisher, String id) throws Exception {
            publisher.basicPublish("", queue, properties(id), ("body-" + id).getBytes(StandardCharsets.UTF_8));
            publisher.waitForConfirmsOrDie(WAIT_MS);
        }

        private AMQP.BasicProperties properties(String id) {
            return new AMQP.BasicProperties.Builder().messageId(id).headers(Map.of("h", id)).contentType("text/plain")
                    .deliveryMode(2).timestamp(new Date()).build();
        }

        // consuming, nacking and closing

        Handle consume(Conn conn, int prefetch) throws Exception {
            return consumeOn(conn, openChannel(conn, prefetch));
        }

        Handle consumeOn(Conn conn, Channel channel) throws Exception {
            String label = conn.label;
            String tag = "ctag-" + label + "-" + UUID.randomUUID();
            mark("basicConsume(" + label + ") called");
            channel.basicConsume(queue, false, tag, (t, delivery) -> onDelivery(channel, label, delivery),
                    t -> mark("cancel callback on " + label));
            return new Handle(conn, channel, label, tag);
        }

        NackResult nack(Handle h, DeliveryRec rec, boolean requeue) throws IOException {
            NackResult result = new NackResult();
            nacked.add(h.label() + ":" + rec.tag());
            result.sent = mark("nack(" + rec.id() + " tag " + rec.tag() + ") sent");
            h.channel().basicNack(rec.tag(), false, requeue);
            result.returned = mark("nack returned");
            return result;
        }

        boolean isNacked(String label, long tag) {
            return nacked.contains(label + ":" + tag);
        }

        void closeAsync(Conn conn, Channel channel) {
            executor.submit(() -> {
                mark("close(" + conn.label + ") called");
                try {
                    channel.close();
                    mark("close(" + conn.label + ") returned");
                } catch (Exception e) {
                    mark("close(" + conn.label + ") threw " + e);
                }
                return null;
            });
        }

        Event closeAndAwaitCloseOk(Conn conn, Channel channel) throws Exception {
            int before = conn.closeOks.get();
            closeAsync(conn, channel);
            return awaitCloseOk(conn, before, true);
        }

        /**
         * The inbound Channel.CloseOk the traffic listener saw after {@code before} was read, or null when not required and none came.
         */
        Event awaitCloseOk(Conn conn, int before, boolean required) throws Exception {
            boolean seen = tryAwait(() -> conn.closeOks.get() > before, WAIT_MS);
            if (!seen) {
                if (required) {
                    fail("Harness precondition failed, no inbound Channel.CloseOk on " + conn.label + " within 10 s");
                }
                return null;
            }
            return findEvent(Kind.IN_CLOSE_OK, conn.label, e -> true);
        }

        <T> T get(Future<T> future, String what) {
            try {
                return future.get(WAIT_MS, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                throw failure(what + " did not finish within 10 s");
            } catch (ExecutionException e) {
                throw new AssertionError("Harness error in " + what + " in scenario '" + scenario.name + "' iteration " + iteration + ": " + e.getCause()
                        + "\n" + trace(), e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw failure(what + " was interrupted");
            }
        }

        // queries

        List<Event> sortedEvents() {
            List<Event> list = new ArrayList<>(events);
            list.sort(Comparator.comparingLong(Event::seq));
            return list;
        }

        List<DeliveryRec> on(String label) {
            List<DeliveryRec> list = new ArrayList<>();
            for (DeliveryRec r : deliveries) {
                if (r.label().equals(label)) {
                    list.add(r);
                }
            }
            list.sort(Comparator.comparingLong(DeliveryRec::seq));
            return list;
        }

        int count(String label) {
            return on(label).size();
        }

        List<DeliveryRec> after(String label, long seq) {
            return on(label).stream().filter(r -> r.seq() > seq).toList();
        }

        List<DeliveryRec> deliveriesOf(String label, String id) {
            return on(label).stream().filter(r -> r.id().equals(id)).toList();
        }

        DeliveryRec firstWith(String label, String id) {
            List<DeliveryRec> list = deliveriesOf(label, id);
            return list.isEmpty() ? null : list.get(0);
        }

        /**
         * The delivery of the same message id on the channel that is not the original one, or null.
         */
        DeliveryRec returnOf(String label, DeliveryRec original) {
            if (original == null) {
                return null;
            }
            return deliveriesOf(label, original.id()).stream().filter(r -> r.tag() != original.tag()).findFirst().orElse(null);
        }

        Event findEvent(Kind kind, String where, Predicate<Event> predicate) {
            return sortedEvents().stream().filter(e -> e.kind() == kind && e.where().equals(where) && predicate.test(e)).findFirst().orElse(null);
        }

        Event wireDeliver(String label, DeliveryRec rec) {
            return findEvent(Kind.IN_DELIVER, label, e -> e.tag() == rec.tag() && rec.id().equals(e.id()));
        }

        private int arrivals() {
            int total = deliveries.size();
            for (Event e : events) {
                if (e.kind() == Kind.IN_DELIVER) {
                    total++;
                }
            }
            return total;
        }

        // waiting

        void spin(long micros) {
            mark("starting after a delay of " + micros + " us");
            long end = System.nanoTime() + micros * 1_000;
            while (System.nanoTime() < end) {
                Thread.onSpinWait();
            }
        }

        boolean tryAwait(BooleanSupplier condition, long millis) throws Exception {
            long end = System.nanoTime() + millis * 1_000_000;
            while (true) {
                if (condition.getAsBoolean()) {
                    return true;
                }
                if (System.nanoTime() >= end) {
                    return false;
                }
                LockSupport.parkNanos(200_000);
            }
        }

        void await(String what, Callable<Boolean> condition) throws Exception {
            if (!tryAwait(() -> {
                try {
                    return condition.call();
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }, WAIT_MS)) {
                fail("Harness precondition failed, " + what + " did not come true within 10 s");
            }
        }

        void require(boolean condition, String what) {
            if (!condition) {
                fail("Harness precondition failed, " + what);
            }
        }

        /**
         * Waits until no delivery has arrived for a quiet period.
         */
        void quiet() throws InterruptedException {
            for (int i = 0; i < 30; i++) {
                int before = arrivals();
                Thread.sleep(QUIET_MS);
                if (before == arrivals()) {
                    return;
                }
            }
        }

        void fail(String message) {
            throw failure(message);
        }

        private AssertionError failure(String message) {
            return new AssertionError(message + " in scenario '" + scenario.name + "' iteration " + iteration + "\n" + trace());
        }

        String trace() {
            List<Event> list = sortedEvents();
            long t0 = list.isEmpty() ? 0 : list.get(0).nanos();
            StringBuilder sb = new StringBuilder();
            for (Event e : list) {
                sb.append('#').append(e.seq()).append(" +").append(String.format(Locale.ROOT, "%.3f", (e.nanos() - t0) / 1e6)).append("ms ").append(e.text()).append('\n');
            }
            return sb.toString();
        }

        @Override
        public void close() {
            for (Gate gate : gates) {
                gate.open();
            }
            for (Conn conn : attached) {
                conn.run = null;
            }
            List<Map.Entry<Channel, Conn>> open;
            synchronized (channels) {
                open = new ArrayList<>(channels.entrySet());
            }
            for (Map.Entry<Channel, Conn> entry : open) {
                Channel channel = entry.getKey();
                if (!channel.isOpen()) {
                    continue;
                }
                Future<?> closing = executor.submit(() -> {
                    try {
                        channel.close();
                    } catch (Exception ignored) {
                        // the iteration is over
                    }
                });
                try {
                    closing.get(WAIT_MS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException e) {
                    entry.getValue().abortQuietly();
                } catch (Exception ignored) {
                    // the iteration is over
                }
            }
            try {
                adminChannel.queueDelete(queue);
            } catch (Exception ignored) {
                // the queue is gone or the admin channel is closed
            }
        }
    }

    // ---------------------------------------------------------------------------------------------------------
    // Reporting
    // ---------------------------------------------------------------------------------------------------------

    static final class Scenario {
        final String name;
        int iterations;
        private final Map<String, Map<String, Integer>> counts = new LinkedHashMap<>();
        private final Map<String, Map<String, List<Integer>>> examples = new LinkedHashMap<>();
        private final Map<String, List<Double>> metrics = new LinkedHashMap<>();
        private final Set<Integer> wanted = new TreeSet<>();
        private final Map<Integer, String> traces = new TreeMap<>();

        Scenario(String name) {
            this.name = name;
        }

        void count(String dimension, String label, Run run) {
            counts.computeIfAbsent(dimension, k -> new LinkedHashMap<>()).merge(label, 1, Integer::sum);
            List<Integer> list = examples.computeIfAbsent(dimension, k -> new LinkedHashMap<>()).computeIfAbsent(label, k -> new ArrayList<>());
            if (list.size() < 3 && !list.contains(run.iteration)) {
                list.add(run.iteration);
                wanted.add(run.iteration);
            }
        }

        void metric(String name, double value) {
            metrics.computeIfAbsent(name, k -> new ArrayList<>()).add(value);
        }

        void captureTraceIfWanted(Run run) {
            if (wanted.contains(run.iteration)) {
                traces.put(run.iteration, run.trace());
            }
        }
    }

    final class ProbeReport {
        private final String probe;
        private final List<String> notes = new ArrayList<>();
        private final List<Scenario> scenarios = new ArrayList<>();

        ProbeReport(String probe) {
            this.probe = probe;
        }

        Scenario scenario(String name) {
            Scenario scenario = new Scenario(name);
            scenarios.add(scenario);
            return scenario;
        }

        void note(String note) {
            notes.add(note);
        }

        void write() throws IOException {
            List<String> lines = new ArrayList<>();
            lines.add("=== probe " + probe + " ===");
            notes.forEach(n -> lines.add("note: " + n));
            for (Scenario s : scenarios) {
                lines.add("scenario: " + s.name + " iterations=" + s.iterations);
                s.counts.forEach((dimension, labels) -> {
                    lines.add("  " + dimension);
                    labels.entrySet().stream().sorted(Map.Entry.<String, Integer>comparingByValue().reversed()).forEach(e ->
                            lines.add("    " + e.getValue() + " x " + e.getKey() + "   (example iterations " + s.examples.get(dimension).get(e.getKey()) + ")"));
                });
                s.metrics.forEach((name, values) -> {
                    List<Double> sorted = values.stream().sorted().toList();
                    lines.add(String.format(Locale.ROOT, "  metric %s: n=%d min=%.3f median=%.3f max=%.3f", name, sorted.size(),
                            sorted.get(0), sorted.get(sorted.size() / 2), sorted.get(sorted.size() - 1)));
                });
                s.traces.forEach((iteration, trace) -> {
                    lines.add("  trace of iteration " + iteration);
                    for (String line : trace.split("\n")) {
                        lines.add("    " + line);
                    }
                });
            }
            String text = lines.stream().map(l -> PREFIX + l).collect(Collectors.joining("\n")) + "\n";
            System.out.print(text);
            Files.createDirectories(OUTPUT_DIR);
            Files.writeString(OUTPUT_DIR.resolve(resultPrefix() + probe + ".txt"), text);
        }
    }
}
