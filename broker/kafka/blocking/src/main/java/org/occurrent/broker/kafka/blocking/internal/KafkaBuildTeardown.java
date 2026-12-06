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

package org.occurrent.broker.kafka.blocking.internal;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * What a failed {@code build()} of a Kafka source closes, and how it reports what the close did. The failure the
 * build was failing with stays the one it throws, and every close failure is added to it as suppressed.
 * <p>
 * Internal, not API.
 */
public final class KafkaBuildTeardown {

    private KafkaBuildTeardown() {
    }

    /**
     * Runs {@code close}, and adds what it throws to {@code primary} as suppressed. Throws nothing of its own.
     */
    public static void closeSuppressing(Throwable primary, Runnable close) {
        try {
            close.run();
        } catch (Throwable closeFailure) {
            attachSuppressed(primary, closeFailure);
        }
    }

    /**
     * Waits up to {@code closeTimeout} for the loop thread's report of its consumer close, and adds to
     * {@code primary} as suppressed the close's own failure, or a note when no report came within
     * {@code closeTimeout}, or a note when the wait was interrupted. An interrupt sets the interrupt status of the
     * calling thread again. Throws nothing of its own.
     *
     * @param report         Completed by the loop thread, empty for a close that returned.
     * @param loopThreadName The thread that holds the consumer, named in the notes.
     */
    public static void awaitConsumerClose(Throwable primary, CompletableFuture<Optional<Throwable>> report,
                                          Duration closeTimeout, String loopThreadName) {
        try {
            report.get(closeTimeout.toNanos(), NANOSECONDS).ifPresent(closeFailure -> attachSuppressed(primary, closeFailure));
        } catch (TimeoutException e) {
            attachSuppressed(primary, new IllegalStateException("The consumer close was not reported within closeTimeout ("
                    + closeTimeout + "), thread \"" + loopThreadName + "\" holds the consumer."));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            attachSuppressed(primary, new IllegalStateException("The build was interrupted while it waited for thread \""
                    + loopThreadName + "\" to close the consumer, so the close was not waited for.", e));
        } catch (Throwable e) {
            attachSuppressed(primary, e);
        }
    }

    private static void attachSuppressed(Throwable primary, Throwable suppressed) {
        if (primary != suppressed) {
            primary.addSuppressed(suppressed);
        }
    }
}
