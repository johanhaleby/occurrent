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

package org.occurrent.subscription.api.blocking.internal;

import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.Tuple;
import net.jqwik.api.statistics.Statistics;
import org.occurrent.subscription.CatchupThenLiveOptions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Random interleavings of catch-ups asked across three live handovers: folds that ask a handover, their own or
 * another, to catch up or go live, stops, fold returns, deliveries from a fold to a handover it asked, and a replay
 * whose {@code replayStarted()} asks another handover and whose history read is then held. A controller thread steps
 * each scenario and, after every step that can start a catch-up, waits until every thread it knows of has ended or is
 * parked in a held read, so each step sees the same state whatever the scheduling. A handover's asked catch-up thread
 * waiting for the front ask of its queue, made by a fold that is still open, counts as parked too, since the handover
 * answers no ask behind that one before the fold returns.
 * <p>
 * Checked: no callback of an asked source runs before the fold or callback that asked for it has returned, a fold's
 * delivery to a live handover it asked is applied, a catch-up asked from {@code replayStarted()} runs while that
 * replay's read is held unless an open fold asked that handover before it, in which case it does not run before that
 * fold returns, and every thread ends within a bound once every read is released and every fold returns.
 */
class BlockingHandoverCrossHandoverInterleavingTest {

    private static final int HANDOVERS = 3;
    private static final int MAX_OPEN_FOLDS = 3;

    enum Kind {OPEN_FOLD, ASK, DELIVER, STOP, RETURN_FOLD, HOLD_A_READ_THAT_ASKS, RELEASE_READ}

    enum AskKind {CATCH_UP, GO_LIVE, CATCH_UP_WITH_HELD_READ}

    record Step(Kind kind, int a, int b, int c) {
        @Override
        public String toString() {
            return kind + "(" + a + "," + b + "," + c + ")";
        }
    }

    @Provide
    Arbitrary<List<Step>> scenarios() {
        Arbitrary<Kind> kinds = Arbitraries.frequency(
                Tuple.of(4, Kind.OPEN_FOLD),
                Tuple.of(6, Kind.ASK),
                Tuple.of(2, Kind.DELIVER),
                Tuple.of(1, Kind.STOP),
                Tuple.of(4, Kind.RETURN_FOLD),
                Tuple.of(1, Kind.HOLD_A_READ_THAT_ASKS),
                Tuple.of(2, Kind.RELEASE_READ));
        Arbitrary<Integer> choice = Arbitraries.integers().between(0, 5);
        return Combinators.combine(kinds, choice, choice, choice).as(Step::new).list().ofMinSize(4).ofMaxSize(24);
    }

    @Property(tries = 300, seed = "1605")
    void no_ask_is_run_before_the_code_that_made_it_returns_or_held_up_by_another_handover_s_held_read(@ForAll("scenarios") List<Step> steps) {
        Scenario scenario = new Scenario();
        try {
            scenario.run(steps);
        } finally {
            scenario.endEverything();
        }
        Statistics.label("a fold returned while another open fold had asked the same handover").collect(scenario.returnedWhileAnotherFoldAskedTheSameHandover);
        Statistics.label("a read was held after its replayStarted() asked another handover").collect(scenario.heldAReadThatAsked);
        Statistics.label("that ask was behind an ask of an open fold").collect(scenario.heldAReadThatAskedBehindAnOpenFold);
        assertThat(scenario.violations).as(String.join("\n", scenario.trace)).isEmpty();
    }

    private static final class Scenario {
        final List<String> violations = new CopyOnWriteArrayList<>();
        final List<String> trace = new ArrayList<>();
        final List<BlockingHandover<String, String>> handovers = new ArrayList<>();
        // The threads a step can start: the handover's asked catch-up threads, those of returned folds and those of
        // the held replays
        final List<Thread> tracked = new CopyOnWriteArrayList<>();
        final Map<String, Fold> foldsByPayload = new ConcurrentHashMap<>();
        final List<Fold> openFolds = new ArrayList<>();
        final Object holds = new Object();
        // Guarded by holds
        final List<HeldRead> heldReads = new ArrayList<>();
        final Set<Thread> heldThreads = new LinkedHashSet<>();
        boolean releasingEveryRead;
        int ids;
        boolean returnedWhileAnotherFoldAskedTheSameHandover;
        boolean heldAReadThatAsked;
        boolean heldAReadThatAskedBehindAnOpenFold;

        Scenario() {
            for (int i = 0; i < HANDOVERS; i++) {
                handovers.add(new BlockingHandover<>(payload -> {
                    Fold fold = foldsByPayload.get(payload);
                    if (fold != null) {
                        fold.run();
                    }
                }, payload -> payload, CatchupThenLiveOptions.defaults(), "H" + i, null, thread -> {
                    tracked.add(thread);
                    thread.start();
                }));
            }
            for (BlockingHandover<String, String> handover : handovers) {
                handover.catchUp(new Probe("live", Asker.OUTSIDE, List.of(), true, -1));
            }
        }

        void run(List<Step> steps) {
            try {
                for (Step step : steps) {
                    trace.add(step + ": " + step(step));
                }
            } catch (Abort aborted) {
                trace.add("aborted");
            }
        }

        private String step(Step step) {
            switch (step.kind()) {
                case OPEN_FOLD -> {
                    int on = step.a() % HANDOVERS;
                    if (openFolds.size() >= MAX_OPEN_FOLDS || !live(on) || held(on)) {
                        return "skipped";
                    }
                    Fold fold = new Fold("F" + ++ids, on);
                    foldsByPayload.put(fold.name, fold);
                    fold.thread = new Thread(() -> {
                        try {
                            handovers.get(on).accept(fold.name);
                        } catch (Throwable e) {
                            violations.add(fold.name + "'s delivery to H" + on + " threw " + e);
                        }
                    }, fold.name);
                    fold.thread.setDaemon(true);
                    fold.thread.start();
                    awaitOrAbort(fold.entered, fold.name + " entering its fold on H" + on);
                    openFolds.add(fold);
                    return fold.name + " folds on H" + on;
                }
                case ASK -> {
                    if (openFolds.isEmpty()) {
                        return "skipped";
                    }
                    Fold fold = openFolds.get(step.a() % openFolds.size());
                    // Half the choices ask a handover another open fold has asked, when there is one
                    List<Integer> askedByOthers = openFolds.stream().filter(other -> other != fold)
                            .flatMap(other -> other.asked.stream()).distinct().toList();
                    int target = step.b() < HANDOVERS || askedByOthers.isEmpty()
                            ? step.b() % HANDOVERS : askedByOthers.get(step.b() % askedByOthers.size());
                    // One choice in five holds the read of the replay the ask starts
                    AskKind kind = switch (step.c() % 5) {
                        case 0, 1 -> AskKind.CATCH_UP;
                        case 2, 3 -> AskKind.GO_LIVE;
                        default -> AskKind.CATCH_UP_WITH_HELD_READ;
                    };
                    Probe asked = probe(kind, fold.asker, target);
                    send(fold, () -> handovers.get(target).catchUp(asked), fold.name + "'s ask on H" + target);
                    fold.asked.add(target);
                    return fold.name + " asks H" + target + " " + kind + " as " + asked.id;
                }
                case DELIVER -> {
                    List<Fold> asking = openFolds.stream().filter(fold -> !fold.asked.isEmpty()).toList();
                    if (asking.isEmpty()) {
                        return "skipped";
                    }
                    Fold fold = asking.get(step.a() % asking.size());
                    int target = new ArrayList<>(fold.asked).get(step.b() % fold.asked.size());
                    if (!live(target) || held(target)) {
                        return "skipped, H" + target + " is not live";
                    }
                    String payload = "d" + ++ids;
                    Object applied = send(fold, () -> handovers.get(target).acceptIfLive(payload), fold.name + "'s delivery to H" + target);
                    if (!Boolean.TRUE.equals(applied)) {
                        violations.add(fold.name + "'s delivery " + payload + " to H" + target + ", which it asked, was refused before its fold returned");
                    }
                    return fold.name + " delivers " + payload + " to H" + target + ": " + applied;
                }
                case STOP -> {
                    int target = step.a() % HANDOVERS;
                    handovers.get(target).stopIfNotCatchingUp();
                    return "stop H" + target;
                }
                case RETURN_FOLD -> {
                    if (openFolds.isEmpty()) {
                        return "skipped";
                    }
                    Fold fold = openFolds.get(step.a() % openFolds.size());
                    // A catch-up its asks start would wait for another fold on that handover or for its held replay
                    for (int target : fold.asked) {
                        if (held(target) || openFolds.stream().anyMatch(other -> other != fold && other.on == target)) {
                            return "skipped, H" + target + " is busy";
                        }
                    }
                    returnedWhileAnotherFoldAskedTheSameHandover |= openFolds.stream()
                            .anyMatch(other -> other != fold && other.asked.stream().anyMatch(fold.asked::contains));
                    returnFold(fold);
                    settle("returning " + fold.name);
                    return fold.name + " returns, live " + liveness();
                }
                case HOLD_A_READ_THAT_ASKS -> {
                    int on = step.a() % HANDOVERS;
                    int target = (on + 1 + step.b() % (HANDOVERS - 1)) % HANDOVERS;
                    AskKind kind = step.c() % 2 == 0 ? AskKind.CATCH_UP : AskKind.GO_LIVE;
                    if (held(on) || held(target) || hasOpenFold(on) || hasOpenFold(target)) {
                        return "skipped";
                    }
                    AsksOnReplayStarted source = new AsksOnReplayStarted("R" + ++ids, on, target, kind);
                    Thread thread = new Thread(() -> handovers.get(on).catchUp(source), source.id);
                    thread.setDaemon(true);
                    tracked.add(thread);
                    thread.start();
                    settle(source.id + " holding the read of H" + on);
                    heldAReadThatAsked = true;
                    if (!held(on)) {
                        violations.add("the replay " + source.id + " on H" + on + " did not reach its read");
                        throw new Abort();
                    }
                    Probe asked = source.asked;
                    // Behind an ask of a fold that has not returned, so it waits for that fold
                    boolean behindAnOpenFoldsAsk = openFolds.stream().anyMatch(fold -> fold.asked.contains(target));
                    if (behindAnOpenFoldsAsk) {
                        heldAReadThatAskedBehindAnOpenFold = true;
                        if (asked != null && asked.lookups.get() > 0) {
                            violations.add("the " + kind + " that " + source.id + "'s replayStarted() asked on H" + target + " ran ahead of an ask an open fold made before it");
                        }
                    } else if (asked == null || asked.lookups.get() == 0) {
                        violations.add("the " + kind + " that " + source.id + "'s replayStarted() asked on H" + target + " did not run while the read of H" + on + " was held");
                    } else if (kind == AskKind.CATCH_UP && asked.replays.get() != 1) {
                        violations.add("the history of " + asked.id + " replayed " + asked.replays.get() + " times while the read of H" + on + " was held");
                    }
                    if (!behindAnOpenFoldsAsk && !live(target)) {
                        violations.add("H" + target + " is not live after the " + kind + " " + source.id + "'s replayStarted() asked for, while the read of H" + on + " is held");
                    }
                    return source.id + " holds the read of H" + on + " after asking H" + target + " " + kind + ", live " + liveness();
                }
                case RELEASE_READ -> {
                    HeldRead held;
                    synchronized (holds) {
                        if (heldReads.isEmpty()) {
                            return "skipped";
                        }
                        held = heldReads.get(step.a() % heldReads.size());
                        unregister(held);
                    }
                    held.release.countDown();
                    settle("releasing " + held.what);
                    return "release " + held.what + " on H" + held.on + ", live " + liveness();
                }
            }
            throw new IllegalStateException(step.toString());
        }

        // Releases every read and returns every fold, then every thread has to end
        void endEverything() {
            List<HeldRead> released;
            synchronized (holds) {
                releasingEveryRead = true;
                released = new ArrayList<>(heldReads);
                released.forEach(this::unregister);
            }
            released.forEach(held -> held.release.countDown());
            for (Fold fold : List.copyOf(openFolds)) {
                returnFold(fold);
            }
            long deadline = System.nanoTime() + SECONDS.toNanos(10);
            while (true) {
                List<Thread> seen = List.copyOf(tracked);
                List<Thread> running = seen.stream().filter(Thread::isAlive).toList();
                if (running.isEmpty() && tracked.size() == seen.size()) {
                    return;
                }
                if (System.nanoTime() > deadline) {
                    violations.add("threads that did not end within 10 seconds of every read released and every fold returned: " + describe(running));
                    running.forEach(Thread::interrupt);
                    return;
                }
                Thread.onSpinWait();
            }
        }

        private void returnFold(Fold fold) {
            openFolds.remove(fold);
            tracked.add(fold.thread);
            Command returning = new Command(null);
            fold.commands.add(returning);
            try {
                returning.done.get(5, SECONDS);
            } catch (InterruptedException | ExecutionException | TimeoutException e) {
                violations.add(fold.name + "'s fold did not return within 5 seconds: " + e);
            }
        }

        private Object send(Fold fold, Callable<Object> action, String what) {
            Command command = new Command(action);
            fold.commands.add(command);
            try {
                return command.done.get(5, SECONDS);
            } catch (TimeoutException e) {
                violations.add(what + " did not return within 5 seconds");
            } catch (ExecutionException e) {
                violations.add(what + " threw " + e.getCause());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                violations.add(what + " was interrupted");
            }
            throw new Abort();
        }

        // Waits until every thread a step started has ended, is parked in a held read, or is an asked catch-up thread
        // waiting for the front ask of its handover while an open fold has asked that handover. A thread can start
        // another one and end after the list was read, so the list is read again and has to be unchanged.
        private void settle(String after) {
            long deadline = System.nanoTime() + SECONDS.toNanos(5);
            while (true) {
                List<Thread> seen = List.copyOf(tracked);
                List<Thread> busy;
                synchronized (holds) {
                    busy = seen.stream().filter(thread -> thread.isAlive() && !heldThreads.contains(thread) && !waitsForAnOpenFoldsAsk(thread)).toList();
                }
                if (busy.isEmpty() && tracked.size() == seen.size()) {
                    tracked.removeIf(thread -> !thread.isAlive());
                    return;
                }
                if (System.nanoTime() > deadline) {
                    violations.add("after " + after + ", threads that neither ended nor reached a held read within 5 seconds: " + describe(busy));
                    throw new Abort();
                }
                Thread.onSpinWait();
            }
        }

        // An ask made by a fold that is still open is not ready, and the handover's asked catch-up thread waits for it
        // rather than running the asks behind it. That fold's return ends the wait, which endEverything() checks.
        private boolean waitsForAnOpenFoldsAsk(Thread thread) {
            Thread.State state = thread.getState();
            if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) {
                return false;
            }
            for (int on = 0; on < HANDOVERS; on++) {
                int handover = on;
                if (thread.getName().equals("occurrent-asked-catch-up-H" + handover)
                    && openFolds.stream().anyMatch(fold -> fold.asked.contains(handover))) {
                    return Arrays.stream(thread.getStackTrace()).anyMatch(frame -> frame.getMethodName().equals("awaitReadyFrontUnderLock"));
                }
            }
            return false;
        }

        private void holdRead(int on, String what) {
            CountDownLatch release = new CountDownLatch(1);
            synchronized (holds) {
                if (releasingEveryRead) {
                    return;
                }
                heldReads.add(new HeldRead(on, Thread.currentThread(), release, what));
                heldThreads.add(Thread.currentThread());
            }
            try {
                if (!release.await(10, SECONDS)) {
                    violations.add("the read " + what + " on H" + on + " was not released within 10 seconds");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // Assumes holds is held. Taken out before the release, so a settle after it waits for the reader.
        private void unregister(HeldRead held) {
            heldReads.remove(held);
            heldThreads.remove(held.thread);
        }

        private boolean live(int handover) {
            return handovers.get(handover).isReadyForLiveDelivery();
        }

        private boolean held(int handover) {
            synchronized (holds) {
                return heldReads.stream().anyMatch(held -> held.on == handover);
            }
        }

        private boolean hasOpenFold(int handover) {
            return openFolds.stream().anyMatch(fold -> fold.on == handover);
        }

        private String liveness() {
            StringBuilder live = new StringBuilder();
            for (int i = 0; i < HANDOVERS; i++) {
                live.append(live(i) ? "L" : "-");
            }
            return live.toString();
        }

        private Probe probe(AskKind kind, Asker asker, int target) {
            String id = "S" + ++ids;
            return switch (kind) {
                case CATCH_UP -> new Probe(id, asker, List.of("x" + id), false, -1);
                case GO_LIVE -> new Probe(id, asker, List.of(), true, -1);
                case CATCH_UP_WITH_HELD_READ -> new Probe(id, asker, List.of("x" + id), false, target);
            };
        }

        private static String describe(List<Thread> threads) {
            return threads.stream().map(thread -> thread.getName() + " " + thread.getState()).collect(Collectors.joining(", "));
        }

        private void awaitOrAbort(CountDownLatch latch, String what) {
            try {
                if (latch.await(5, SECONDS)) {
                    return;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            violations.add(what + " did not happen within 5 seconds");
            throw new Abort();
        }

        private final class Fold {
            final String name;
            final int on;
            final Asker asker;
            final BlockingQueue<Command> commands = new LinkedBlockingQueue<>();
            final CountDownLatch entered = new CountDownLatch(1);
            final Set<Integer> asked = new LinkedHashSet<>();
            Thread thread;

            Fold(String name, int on) {
                this.name = name;
                this.on = on;
                this.asker = new Asker(name);
            }

            // Runs the commands the controller sends until it is told to return
            void run() {
                entered.countDown();
                Command returning = null;
                try {
                    while (returning == null) {
                        Command command = commands.poll(10, SECONDS);
                        if (command == null) {
                            violations.add(name + "'s fold got no command within 10 seconds");
                            return;
                        }
                        if (command.action == null) {
                            returning = command;
                        } else {
                            try {
                                command.done.complete(command.action.call());
                            } catch (Throwable e) {
                                command.done.completeExceptionally(e);
                            }
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    asker.returned = true;
                    if (returning != null) {
                        returning.done.complete(null);
                    }
                }
            }
        }

        // A source that records each callback made before the code that asked for it returned
        private final class Probe implements BlockingHandover.Source<String> {
            final String id;
            final Asker asker;
            final List<String> history;
            final boolean caughtUp;
            // The handover whose read this source holds, or -1 for none
            final int holdsReadOf;
            final AtomicInteger lookups = new AtomicInteger();
            final AtomicInteger replays = new AtomicInteger();

            Probe(String id, Asker asker, List<String> history, boolean caughtUp, int holdsReadOf) {
                this.id = id;
                this.asker = asker;
                this.history = history;
                this.caughtUp = caughtUp;
                this.holdsReadOf = holdsReadOf;
            }

            private void called(String callback) {
                if (!asker.returned) {
                    violations.add(callback + " of " + id + " ran while " + asker.name + ", which asked for it, had not returned");
                }
            }

            @Override
            public boolean isAlreadyCaughtUp() {
                called("isAlreadyCaughtUp()");
                lookups.incrementAndGet();
                return caughtUp;
            }

            @Override
            public Stream<String> replay() {
                called("replay()");
                replays.incrementAndGet();
                if (holdsReadOf >= 0) {
                    holdRead(holdsReadOf, id);
                }
                return history.stream();
            }

            @Override
            public void markCaughtUp() {
                called("markCaughtUp()");
            }

            @Override
            public boolean keepReplaying() {
                called("keepReplaying()");
                return true;
            }

            @Override
            public void replayStarted() {
                called("replayStarted()");
            }

            @Override
            public void replayCompleted() {
                called("replayCompleted()");
            }

            @Override
            public void replayAbandoned() {
                called("replayAbandoned()");
            }

            @Override
            public void historyDone() {
                called("historyDone()");
            }

            @Override
            public void alreadyDeliveredByReplay(String payload) {
                called("alreadyDeliveredByReplay(..)");
            }
        }

        // The source of a catch-up the controller starts. Its replayStarted() asks another handover, and its history
        // read is then held.
        private final class AsksOnReplayStarted implements BlockingHandover.Source<String> {
            final String id;
            final int on;
            final int target;
            final AskKind kind;
            final Asker replayStarted;
            volatile Probe asked;

            AsksOnReplayStarted(String id, int on, int target, AskKind kind) {
                this.id = id;
                this.on = on;
                this.target = target;
                this.kind = kind;
                this.replayStarted = new Asker(id + ".replayStarted()");
            }

            @Override
            public boolean isAlreadyCaughtUp() {
                return false;
            }

            @Override
            public void replayStarted() {
                try {
                    asked = probe(kind, replayStarted, target);
                    handovers.get(target).catchUp(asked);
                } finally {
                    replayStarted.returned = true;
                }
            }

            @Override
            public Stream<String> replay() {
                holdRead(on, id);
                return Stream.of("y" + id);
            }

            @Override
            public void markCaughtUp() {
            }
        }
    }

    private static final class Asker {
        static final Asker OUTSIDE = new Asker("the controller", true);

        final String name;
        volatile boolean returned;

        Asker(String name) {
            this(name, false);
        }

        private Asker(String name, boolean returned) {
            this.name = name;
            this.returned = returned;
        }
    }

    private static final class Command {
        final Callable<Object> action;
        final CompletableFuture<Object> done = new CompletableFuture<>();

        // A null action tells the fold to return
        Command(Callable<Object> action) {
            this.action = action;
        }
    }

    private record HeldRead(int on, Thread thread, CountDownLatch release, String what) {
    }

    private static final class Abort extends RuntimeException {
    }
}
