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

package org.occurrent.springboot.reactor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides whether a start that would wait for its catch-up does, the reactor counterpart of the blocking
 * {@code BackgroundStartup.waitsForCatchUp}.
 */
final class BackgroundStartup {
    private static final Logger log = LoggerFactory.getLogger(BackgroundStartup.class);

    private BackgroundStartup() {
    }

    // Asked when the start runs, whatever the thread. A catch-up replays nothing until liveFeedReady() is called, and
    // the call can come from a feeder started after this start, so waiting could hold this thread for good.
    // liveFeedReady() can't be undone, so a true answer stays true
    static boolean waitsForCatchUp(String annotation, String id, boolean liveFeedReady) {
        if (!liveFeedReady) {
            log.warn("{} '{}' catches up in the background instead of holding up its start, because nothing had called "
                    + "liveFeedReady() on its PushSubscriptionModel or DomainEventFeed yet, and the catch-up replays nothing "
                    + "until that call. A feeder calls it once whatever feeds the model or feed is in place.", annotation, id);
        }
        return liveFeedReady;
    }
}
