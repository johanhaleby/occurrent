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

package org.occurrent.broker.rabbitmq.blocking.internal;

import org.jspecify.annotations.Nullable;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.occurrent.broker.rabbitmq.blocking.internal.RabbitMqTeardown;

import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Keeps what one {@code build()} of a RabbitMQ source has decided while its retry strategy runs: the source whose
 * {@code liveFeedReady()} was accepted, the failure that ends the build, and whether the build has ended. Every call
 * of {@link #supplier(Supplier)} holds a lock for its whole run, so the calls are serial, and none of them opens
 * anything once the build has ended or once a ready was accepted.
 * <p>
 * Internal, not API.
 *
 * @param <S> The source type.
 */
public final class RabbitMqBuildHolder<S> {

    private final ReentrantLock lock = new ReentrantLock();
    private final String sourceName;
    private final Function<? super S, ? extends @Nullable RuntimeException> stoppedFailure;
    private @Nullable S admitted;
    private @Nullable RuntimeException terminalFailure;
    private boolean ended;

    /**
     * @param sourceName     The source type and its queue, put in front of the messages this holder makes.
     * @param stoppedFailure Answers {@code null} for a source not known to be closed or stopped for good, and
     *                       otherwise the failure that says so. Asked about an admitted source only, with no broker
     *                       call.
     */
    public RabbitMqBuildHolder(String sourceName, Function<? super S, ? extends @Nullable RuntimeException> stoppedFailure) {
        this.sourceName = Objects.requireNonNull(sourceName, "sourceName cannot be null");
        this.stoppedFailure = Objects.requireNonNull(stoppedFailure, "stoppedFailure cannot be null");
    }

    /**
     * The supplier to hand the retry strategy. A call throws once the build has ended, throws the stored terminal
     * failure when there is one, returns the admitted source when there is one and it is not known to be dead, and
     * otherwise runs {@code attempt} once. {@code attempt} returns only a source whose ready was accepted.
     */
    public Supplier<S> supplier(Supplier<S> attempt) {
        Objects.requireNonNull(attempt, "attempt cannot be null");
        return () -> {
            lock.lock();
            try {
                if (ended) {
                    throw new IllegalStateException(sourceName + ": its build() has ended, so the retry strategy's "
                            + "call of the build's supplier opens nothing.");
                }
                RuntimeException stored = terminalFailure;
                if (stored != null) {
                    throw stored;
                }
                S held = admitted;
                if (held != null) {
                    return unlessStopped(held);
                }
                S built = attempt.get();
                admitted = built;
                return built;
            } finally {
                lock.unlock();
            }
        };
    }

    /**
     * The predicate to hand the retry strategy, {@code true} while the throwable is not the stored terminal failure.
     */
    public Predicate<Throwable> retryWhileNotTerminal() {
        return throwable -> {
            lock.lock();
            try {
                return throwable != terminalFailure;
            } finally {
                lock.unlock();
            }
        };
    }

    /**
     * Keeps {@code source} as the build's source. An attempt calls this for a source it admitted and then failed
     * after, so the source is never closed by its build.
     */
    public void holdAdmitted(S source) {
        lock.lock();
        try {
            admitted = Objects.requireNonNull(source, "source cannot be null");
        } finally {
            lock.unlock();
        }
    }

    /**
     * Stores {@code failure} as the one that ends the build and returns it, for the caller to throw.
     */
    public <T extends RuntimeException> T terminal(T failure) {
        lock.lock();
        try {
            terminalFailure = Objects.requireNonNull(failure, "failure cannot be null");
            return failure;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Runs {@code retry}, then ends the build and decides what {@code build()} returns or throws. Never the value
     * {@code retry} returned, which a retry strategy implemented outside Occurrent can make up.
     */
    public S end(Supplier<?> retry) {
        Throwable leftRetry = null;
        try {
            retry.get();
        } catch (Throwable thrown) {
            leftRetry = thrown;
        }
        lock.lock();
        try {
            ended = true;
            RuntimeException stored = terminalFailure;
            if (leftRetry != null) {
                if (stored != null) {
                    RabbitMqTeardown.attachSuppressed(stored, leftRetry);
                    throw stored;
                }
                throw RabbitMqBuildHolder.<RuntimeException>sneakyThrow(leftRetry);
            }
            if (stored != null) {
                throw stored;
            }
            S held = admitted;
            if (held == null) {
                throw new RabbitMqSourceException(sourceName + ": the retry strategy returned without a built source.");
            }
            return unlessStopped(held);
        } finally {
            lock.unlock();
        }
    }

    // Under lock
    private S unlessStopped(S held) {
        RuntimeException stopped = stoppedFailure.apply(held);
        if (stopped != null) {
            terminalFailure = stopped;
            throw stopped;
        }
        return held;
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> T sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }
}
