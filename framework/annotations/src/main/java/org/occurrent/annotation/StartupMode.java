/*
 *
 *  Copyright 2023 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.annotation;

/**
 * Specifies how a subscription or projection behaves during application startup. Shared by the subscription
 * annotations ({@link Subscription}, {@link StreamSubscription}, {@link DcbSubscription}) and by {@link Projection}.
 */
public enum StartupMode {
    /**
     * Occurrent determines the startup mode from the subscription's other properties (such as its start position and
     * resume behavior). It uses {@link #BACKGROUND} when the subscription needs to replay historic events before
     * subscribing to new ones, otherwise it uses {@link #WAIT_UNTIL_STARTED}. The pause that {@link #BACKGROUND}
     * describes for a position the subscription model no longer has the history back to applies only when
     * {@code BACKGROUND} is set explicitly, not when {@code DEFAULT} picks it, so with {@code DEFAULT} such a
     * subscription can stop the application from starting.
     */
    DEFAULT,
    /**
     * The subscription waits until it has started up fully before Spring continues starting the rest of the
     * application. This is usually recommended, since otherwise a request could reach the application before the
     * subscription has bootstrapped and the subscription could miss that event. This matters only for a brand new
     * subscription. Once it has received an event recorded in a checkpoint storage, it never misses an event during
     * startup.
     * <p>
     * In the blocking Spring Boot starter, a push catch-up whose {@code liveFeedReady()} hasn't been called when the
     * subscription starts catches up in the background instead, and a warning in the log names the subscription. It
     * replays nothing until that call, which can come from a source built after the startup.
     */
    WAIT_UNTIL_STARTED,
    /**
     * The subscription does not wait until it has started up fully. It starts in the background instead. This is mainly
     * useful when the subscription starts from an earlier point (such as the beginning of time) with many events to
     * replay, and you do not want to block application startup while it catches up. It replays historic events in the
     * background and then switches to continuous mode.
     * <p>
     * In the blocking Spring Boot starter, a subscription that sets {@code BACKGROUND} explicitly is paused, with an
     * error in the log that names it, when the subscription model refuses the position stored for it because the
     * history back to that position is gone, so the rest of the application starts. To run it again, stop every
     * instance of the application, delete the checkpoint stored for the subscription or replace it with a checkpoint
     * the application kept that the subscription model still has the history back to, and start them all again with
     * the same start, as
     * <a href="https://github.com/johanhaleby/occurrent/blob/main/doc/migration/upgrading-to-0.35.0.md#changing-a-checkpoint-or-marker-that-several-instances-share">the upgrade guide</a>
     * describes. Deleting the checkpoint of a subscription with {@code startAt = NOW} or {@code startAt = DEFAULT} skips
     * the events since that checkpoint, even with every instance stopped, because the first instance to start finds
     * nothing stored and starts at the present.
     */
    BACKGROUND
}
