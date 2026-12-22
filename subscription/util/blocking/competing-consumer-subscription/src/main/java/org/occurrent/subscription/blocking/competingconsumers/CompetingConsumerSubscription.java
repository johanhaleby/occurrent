package org.occurrent.subscription.blocking.competingconsumers;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.Subscription;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;

@NullMarked
public class CompetingConsumerSubscription implements Subscription {
    private final String subscriptionId;
    private final String subscriberId;
    @Nullable
    private final Subscription subscription;
    private final StartRefusal startRefusal;

    CompetingConsumerSubscription(String subscriptionId, String subscriberId, StartRefusal startRefusal, @Nullable Subscription subscription) {
        this.subscriptionId = subscriptionId;
        this.subscriberId = subscriberId;
        this.startRefusal = startRefusal;
        this.subscription = subscription;
    }

    String getSubscriberId() {
        return subscriberId;
    }

    Optional<Subscription> getSubscription() {
        return Optional.ofNullable(subscription);
    }

    @Override
    public boolean equals(@Nullable Object o) {
        if (this == o) return true;
        if (!(o instanceof CompetingConsumerSubscription that)) return false;
        return Objects.equals(subscriptionId, that.subscriptionId) && Objects.equals(subscriberId, that.subscriberId) && Objects.equals(subscription, that.subscription);
    }

    @Override
    public int hashCode() {
        return Objects.hash(subscriptionId, subscriberId, subscription);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", CompetingConsumerSubscription.class.getSimpleName() + "[", "]")
                .add("subscriptionId='" + subscriptionId + "'")
                .add("subscriberId='" + subscriberId + "'")
                .add("subscription=" + subscription)
                .toString();
    }

    @Override
    public String id() {
        return subscriptionId;
    }

    @Override
    public boolean waitUntilStarted(Duration timeout) {
        if (startRefusal.isRefused()) {
            // The id is free, so nothing is waited for. The wrapped handle is only asked what it refused with
            startRefusal.throwIfRefused(refusalOfTheWrappedHandle());
        }
        long started = System.nanoTime();
        try {
            return getSubscription().map(s -> s.waitUntilStarted(timeout)).orElse(true);
        } catch (UnsupportedStartAtException refusedInTheWrappedModel) {
            // The wrapped handle throws as soon as the wrapped model refused, before the model here has given the lease
            // back and freed the id, so a subscribe of the id right after the throw could find it still in use. The wait
            // ends once the model here has acted on the report of this refusal, by freeing the id, by finding that the
            // wrapped model runs or holds the subscription again, or for a hold by holding it paused too
            startRefusal.awaitActedOn(refusedInTheWrappedModel, timeout, started);
            startRefusal.throwIfRefused(refusedInTheWrappedModel);
            throw refusedInTheWrappedModel;
        }
    }

    // What the wrapped handle throws without waiting, or null when it throws no refusal. The caller's interrupt is
    // cleared while the handle is asked, since a handle may answer an interrupted caller before it reads its refusal
    private @Nullable UnsupportedStartAtException refusalOfTheWrappedHandle() {
        boolean interrupted = Thread.interrupted();
        try {
            getSubscription().ifPresent(s -> s.waitUntilStarted(Duration.ZERO));
            return null;
        } catch (UnsupportedStartAtException refusal) {
            return refusal;
        } catch (RuntimeException notARefusal) {
            return null;
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // Shared by every handle made for one competing consumer, from its subscribe until the model forgets it. The wrapped
    // model gives every copy of one refusal or hold the same cause, so a handle waits for the report with the cause of
    // what it caught, and a report of another run, such as one from before a pause and a resume, doesn't end that wait.
    // Forgetting the consumer ends every wait, since the id is free by then
    static final class StartRefusal {
        // The longest a handle waits for the model to act. A report can fail to come, and the caller's timeout can be
        // endless. A subscribe of the id after the handle gave up acts on a report the model has not acted on yet
        private static final long LONGEST_WAIT_NANOS = TimeUnit.SECONDS.toNanos(2);

        // Reported by the wrapped model, until the competing consumer model has acted on it
        final AtomicReference<@Nullable UnsupportedStartAtException> reported = new AtomicReference<>();
        // When the wrapped model reported the refusal, set before reported
        volatile @Nullable Instant reportedAt;
        // Reported by the wrapped model each time it holds the consumer paused, with an UnsupportedStartAtException when
        // it got no position at the present and a CatchupCannotResumeException when the history its subscription would
        // go live from is gone, until the competing consumer model has acted on it. Each report is kept, since a late one
        // for an earlier hold can come after the one for the hold the wrapped model is in now
        final Set<RuntimeException> heldPaused = ConcurrentHashMap.newKeySet();
        private volatile @Nullable UnsupportedStartAtException refused;
        // Only waited for when the wrapped model reports its refusals, since nothing would act on one otherwise
        private final boolean reportedByTheWrappedModel;
        private final Object monitor = new Object();
        // Set once a refusal forgot the consumer, and once the consumer is cancelled or the model shuts down
        private boolean forgotten;
        // The causes of the refusals reported and not acted on yet, oldest first
        private final List<Throwable> refusalsNotActedOn = new ArrayList<>();
        // The causes of the refusals and holds whose report the model acted on without forgetting the consumer, or
        // dropped because the hold had ended. A late report of a subscribe cancelled since adds one no handle of this
        // subscribe waits for
        private final Set<Throwable> settled = new HashSet<>();

        StartRefusal(boolean reportedByTheWrappedModel) {
            this.reportedByTheWrappedModel = reportedByTheWrappedModel;
        }

        // Told by the wrapped model, under the monitor of the competing consumer model
        void reported(UnsupportedStartAtException refusal) {
            synchronized (monitor) {
                refusalsNotActedOn.add(heldBy(refusal));
            }
            reportedAt = Instant.now();
            reported.set(refusal);
        }

        void refused(UnsupportedStartAtException refusal) {
            refused = refusal;
            forgotten();
        }

        // Once a refusal forgot the consumer, and once the consumer is cancelled or the model shuts down
        void forgotten() {
            synchronized (monitor) {
                forgotten = true;
                monitor.notifyAll();
            }
        }

        // Once the report of this refusal was acted on without forgetting the consumer. The reports before it are settled with
        // it, since the model acts on the state of the consumer and not on the report. One that came after it stays
        // until it is acted on
        void refusalSettled(UnsupportedStartAtException refusal) {
            synchronized (monitor) {
                reported.compareAndSet(refusal, null);
                int actedOn = refusalsNotActedOn.indexOf(heldBy(refusal));
                List<Throwable> settledNow = refusalsNotActedOn.subList(0, actedOn + 1);
                settled.addAll(settledNow);
                settledNow.clear();
                settled.add(heldBy(refusal));
                monitor.notifyAll();
            }
        }

        // Once a report of a hold was acted on, or dropped because the hold had ended
        void holdSettled(UnsupportedStartAtException report) {
            synchronized (monitor) {
                settled.add(heldBy(report));
                monitor.notifyAll();
            }
        }

        private void awaitActedOn(UnsupportedStartAtException thrown, Duration timeout, long started) {
            if (!reportedByTheWrappedModel) {
                return;
            }
            long failed = System.nanoTime();
            // A negative timeout counts as zero, so that the subtraction below can't overflow
            long timeoutNanos = timeout.isNegative() ? 0 : timeout.compareTo(Duration.ofNanos(Long.MAX_VALUE)) >= 0 ? Long.MAX_VALUE : timeout.toNanos();
            Throwable hold = heldBy(thrown);
            synchronized (monitor) {
                try {
                    while (!forgotten && !settled.contains(hold)) {
                        long now = System.nanoTime();
                        long left = Math.min(timeoutNanos - (now - started), LONGEST_WAIT_NANOS - (now - failed));
                        if (left <= 0) {
                            return;
                        }
                        TimeUnit.NANOSECONDS.timedWait(monitor, left);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        // The cause every copy of one refusal has, or the refusal itself when it isn't a copy
        private static Throwable heldBy(UnsupportedStartAtException refusal) {
            @Nullable Throwable cause = refusal.getCause();
            return cause == null ? refusal : cause;
        }

        private boolean isRefused() {
            return refused != null;
        }

        // A copy for every handle that throws it, so a caller adding to what it caught changes nothing another caller gets.
        // The model forgets the consumer on whichever report it reads once the wrapped model no longer has it, which can
        // be a late one of a cancelled subscribe of the id or of an earlier run, so a handle that caught a refusal with
        // another cause throws what it caught
        private void throwIfRefused(@Nullable UnsupportedStartAtException caught) {
            UnsupportedStartAtException refusal = refused;
            if (refusal == null) {
                return;
            }
            if (caught != null && heldBy(caught) != heldBy(refusal)) {
                throw caught;
            }
            UnsupportedStartAtException copy = new UnsupportedStartAtException(refusal.startAt(), requireNonNull(refusal.getMessage()));
            copy.initCause(refusal);
            throw copy;
        }
    }
}
