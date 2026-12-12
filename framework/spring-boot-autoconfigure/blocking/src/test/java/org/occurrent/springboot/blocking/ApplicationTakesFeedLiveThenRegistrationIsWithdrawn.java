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

package org.occurrent.springboot.blocking;

import org.mockito.MockedStatic;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.subscription.api.blocking.internal.CatchUpWanted;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Answers.CALLS_REAL_METHODS;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

/**
 * Runs the start of a starter-registered domain feed projection so that, at the first time the feed asks whether its
 * registration is still wanted, the application has taken the feed live from another thread and {@code close()} has
 * withdrawn the registration, in that order. Nothing between the registrar's closing check and that ask is application
 * code, and {@code CatchUpWanted} is static, so that check is the only place to put the race. A static mock is bound to the
 * thread that opened it, so the application's own call runs on a thread without one and sees the real answer.
 */
final class ApplicationTakesFeedLiveThenRegistrationIsWithdrawn {

    private static final long BOUND_SECONDS = 20;

    private ApplicationTakesFeedLiveThenRegistrationIsWithdrawn() {
    }

    static void during(DomainEventFeed<?> feed, String id, Runnable start) throws InterruptedException {
        AtomicBoolean raced = new AtomicBoolean();
        AtomicReference<Throwable> applicationFailure = new AtomicReference<>();
        AtomicBoolean liveBeforeWithdrawal = new AtomicBoolean();
        try (MockedStatic<CatchUpWanted> wanted = mockStatic(CatchUpWanted.class, CALLS_REAL_METHODS)) {
            wanted.when(() -> CatchUpWanted.stillWanted(any())).thenAnswer(invocation -> {
                if (raced.compareAndSet(false, true)) {
                    Thread application = new Thread(() -> {
                        try {
                            feed.goLive(id);
                        } catch (Throwable t) {
                            applicationFailure.set(t);
                        }
                    }, "application-go-live");
                    application.setDaemon(true);
                    application.start();
                    application.join(BOUND_SECONDS * 1000);
                    assertThat(application.isAlive()).as("the application's go-live still running after %d seconds", BOUND_SECONDS).isFalse();
                    // Recorded rather than asserted here, so the start's own handling of a throw cannot hide it
                    liveBeforeWithdrawal.set(feed.isReadyForLiveDelivery());
                    CatchUpWanted.withdraw(invocation.getArgument(0));
                }
                return invocation.callRealMethod();
            });
            start.run();
        }
        assertThat(raced).as("the registration being asked about while the start ran").isTrue();
        assertThat(applicationFailure.get()).as("failure of the application's go-live").isNull();
        assertThat(liveBeforeWithdrawal).as("the feed live after the application took it live, before the withdrawal").isTrue();
        assertThat(feed.isReadyForLiveDelivery()).as("the feed no longer live once its registration was withdrawn").isFalse();
    }
}
