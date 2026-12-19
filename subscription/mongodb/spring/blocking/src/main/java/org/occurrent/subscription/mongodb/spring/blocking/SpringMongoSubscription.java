/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.subscription.mongodb.spring.blocking;

import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.DurationToTimeoutConverter;
import org.occurrent.subscription.api.blocking.Subscription;

import java.time.Duration;
import java.util.StringJoiner;
import java.util.concurrent.CountDownLatch;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static java.util.concurrent.TimeUnit.MILLISECONDS;

@NullMarked
public class SpringMongoSubscription implements Subscription {

    private final String subscriptionId;
    private final CountDownLatch started;
    private final Supplier<@Nullable RuntimeException> startFailure;
    private final BooleanSupplier modelIsShutDown;

    SpringMongoSubscription(String subscriptionId, CountDownLatch started, Supplier<@Nullable RuntimeException> startFailure, BooleanSupplier modelIsShutDown) {
        this.subscriptionId = subscriptionId;
        this.started = started;
        this.startFailure = startFailure;
        this.modelIsShutDown = modelIsShutDown;
    }

    @Override
    public String id() {
        return subscriptionId;
    }

    /**
     * Waits until the change stream of the subscription has opened. Through a mongos, a subscription that opens at a
     * stored position, a checkpoint, an operation time or a resume token, or at the position a resumed subscription
     * read to, such as after a pause, {@code stop()} and {@code start(true)}, or a competing consumer's lease takeover,
     * counts as opened only once its change stream's first reply came, which can take up to the model's
     * {@code maxAwaitTime}, or the server's default when none is set. So does a subscription at the present that opens
     * at the position {@code subscribe(..)} read for it, unless its change stream opens right after that read on the
     * first try. One made while the model was stopped and started later, one resumed after a pause before its first
     * reply, and one whose first try to open failed wait, since that position can have left the oplog by then. The wait
     * also ends when the subscription model is shut down, and for a subscription that had not started it then throws
     * an {@link IllegalStateException} saying it was cancelled before it started.
     * <p>
     * An open change stream doesn't mean that MongoDB has confirmed it is healthy. After a failure the model restarts
     * the change stream, apart from a loss of its history with {@code restartSubscriptionsOnChangeStreamHistoryLost}
     * off, which refuses the subscription as below.
     * <p>
     * Throws the {@link org.occurrent.subscription.UnsupportedStartAtException} when the model refused the
     * subscription, at its start position, after a loss of its change stream's history, or when MongoDB refuses its
     * resume token with error 280 and the token holds no time to reopen at. A refusal that comes after
     * this answered {@code true} is thrown from the next call on, since the model no longer runs the subscription. A
     * subscription held paused, because its restart from the present after a loss of history got no position, throws
     * its refusal the same way. A refusal reaches every handle of the subscription, the one {@code subscribe(..)}
     * returned and each one a resume returned. A hold reaches the handles returned up to the held run, so a handle a
     * later resume returned answers for that later run, and each stops throwing a hold once a resume starts the
     * subscription again. A handle a resume returned for a run that was paused before it started answers for the next
     * run that starts, is refused or is held, as the handle {@code subscribe(..)} returned does.
     * <p>
     * It answers {@code true} also for a resumed subscription that waits for an action call from before its pause to
     * return, so a caller isn't held back by a call that doesn't return. A refusal of that subscription is thrown from
     * the next call on, as for any other.
     */
    @Override
    public boolean waitUntilStarted(Duration timeout) {
        boolean released = awaitStarted(timeout);
        RuntimeException failure = startFailure.get();
        if (failure != null) {
            throw failure;
        }
        return released;
    }

    private boolean awaitStarted(Duration timeout) {
        long timeoutMillis = DurationToTimeoutConverter.convertDurationToTimeout(timeout, MILLISECONDS).timeout();
        long startTime = System.currentTimeMillis();
        try {
            while (!modelIsShutDown.getAsBoolean()) {
                long remaining = timeoutMillis - (System.currentTimeMillis() - startTime);
                if (remaining <= 0) {
                    return started.getCount() == 0;
                }
                if (started.await(Math.min(100, remaining), MILLISECONDS)) {
                    return true;
                }
            }
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", SpringMongoSubscription.class.getSimpleName() + "[", "]")
                .add("subscriptionId='" + subscriptionId + "'")
                .add("started=" + (started.getCount() == 0))
                .toString();
    }
}
