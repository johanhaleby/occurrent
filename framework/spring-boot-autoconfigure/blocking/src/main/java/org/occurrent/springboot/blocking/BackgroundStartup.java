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

import org.jspecify.annotations.Nullable;
import org.occurrent.annotation.StartupMode;
import org.occurrent.springboot.common.internal.StartupSubscribes;
import org.occurrent.subscription.DcbSubscriptionFilter;
import org.occurrent.subscription.UnsupportedSubscriptionFilterException;
import org.occurrent.subscription.api.blocking.SubscriptionModelWrapper;
import org.occurrent.subscription.internal.LostStartHold;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Subscribes a subscription that asks for {@code startupMode = BACKGROUND} so that a position MongoDB no longer has the
 * history back to holds that one subscription paused instead of stopping the application from starting. Only the
 * annotation's own value counts, not the mode {@link StartupMode#DEFAULT} resolves to, so a subscription that leaves
 * {@code startupMode} unset still fails the startup.
 */
final class BackgroundStartup {
    private static final Logger log = LoggerFactory.getLogger(BackgroundStartup.class);

    private BackgroundStartup() {
    }

    // Asked when the start runs, whatever the thread. A catch-up replays nothing until liveFeedReady() is called, and
    // the call can come from a source built after this start, so waiting could hold this thread for good.
    // liveFeedReady() can't be undone, so a true answer stays true
    static boolean waitsForCatchUp(String annotation, String id, boolean liveFeedReady) {
        if (!liveFeedReady) {
            log.warn("{} '{}' catches up in the background instead of holding up its start, because nothing had called "
                    + "liveFeedReady() on its PushSubscriptionModel or DomainEventFeed yet, and the catch-up replays nothing "
                    + "until that call. "
                    + "The RabbitMQ and Kafka sources call it when they are built.", annotation, id);
        }
        return liveFeedReady;
    }

    // The same for the catch-up behind subscriptionModel, which is ready unless it's a CatchupThenPushSubscriptionModel,
    // or a wrapper around one, whose liveFeedReady() hasn't been called
    static boolean waitsForCatchUp(String annotation, String id, Object subscriptionModel) {
        return waitsForCatchUp(annotation, id, isLiveFeedReady(subscriptionModel));
    }

    // A CatchupThenPushSubscriptionModel refuses a DCB subscription when it is asked to subscribe one, since it can't
    // replay a DCB filter. Asked directly, it refuses during the startup. A ManualStartSubscriptionModel or a
    // CompetingConsumerSubscriptionModel around it can put that subscribe off until the subscription is started or
    // takes its lease, long after the startup, so the refusal would come only then and the handler would never run.
    // Refused here at registration instead, with the exception the model throws for the filter.
    // Every wrapped model is looked at, also past a CatchupThenPushSubscriptionModel subclass that is a wrapper too, and
    // the walk ends at the first wrapper it has seen before
    static void refuseDcbUnderCatchupThenPush(String annotation, String id, Object subscriptionModel) {
        Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Object model = subscriptionModel;
        while (model instanceof SubscriptionModelWrapper wrapper && seen.add(model)) {
            model = wrapper.getWrappedSubscriptionModel();
            if (model instanceof CatchupThenPushSubscriptionModel) {
                throw new UnsupportedSubscriptionFilterException(DcbSubscriptionFilter.class, ("%s '%s' is a DCB subscription, "
                        + "and its %s wraps a CatchupThenPushSubscriptionModel, which can't replay a DCB subscription. "
                        + "Run it on a subscription model without a CatchupThenPushSubscriptionModel.")
                        .formatted(annotation, id, subscriptionModel.getClass().getSimpleName()));
            }
        }
    }

    private static boolean isLiveFeedReady(Object subscriptionModel) {
        @Nullable CatchupThenPushSubscriptionModel catchUp = catchupThenPushIn(subscriptionModel);
        return catchUp == null || catchUp.isLiveFeedReady();
    }

    // Follows the wrapped models down to a CatchupThenPushSubscriptionModel, or null when there's none. A wrapper can
    // report itself or an earlier wrapper, so the walk ends at the first model it has seen before. A chain that loops
    // has no CatchupThenPushSubscriptionModel in it, since that model wraps nothing
    private static @Nullable CatchupThenPushSubscriptionModel catchupThenPushIn(Object subscriptionModel) {
        Set<Object> seen = Collections.newSetFromMap(new IdentityHashMap<>());
        Object model = subscriptionModel;
        while (seen.add(model)) {
            if (model instanceof CatchupThenPushSubscriptionModel catchUp) {
                return catchUp;
            }
            if (!(model instanceof SubscriptionModelWrapper wrapper)) {
                return null;
            }
            model = wrapper.getWrappedSubscriptionModel();
        }
        return null;
    }

    // Held back until the startup scan is done, see StartupSubscribes
    static void subscribe(StartupSubscribes startupSubscribes, StartupMode startupMode, Runnable subscribe) {
        startupSubscribes.run(() -> subscribe(startupMode, subscribe));
    }

    static void subscribe(StartupMode startupMode, Runnable subscribe) {
        if (startupMode == StartupMode.BACKGROUND) {
            LostStartHold.askedDuring(subscribe);
        } else {
            subscribe.run();
        }
    }
}
