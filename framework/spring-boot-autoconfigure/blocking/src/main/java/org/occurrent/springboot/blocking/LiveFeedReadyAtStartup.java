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

/**
 * Fails the startup of a {@code source = PUSH} catch-up that would wait for {@code liveFeedReady()} forever.
 */
final class LiveFeedReadyAtStartup {

    private LiveFeedReadyAtStartup() {
    }

    // Asked only on the run StartupSubscribes held back, which starts after the context has created every singleton,
    // on the thread refreshing it. A source a @Bean method builds is in place by then, and one built after the refresh
    // can't be built while this thread waits.
    static void requireReady(String annotation, String id, boolean liveFeedReady) {
        if (!liveFeedReady) {
            throw new IllegalStateException(("%s '%s' can't start, because its catch-up waits for liveFeedReady() while the application context "
                    + "refreshes, and nothing has called it. A RabbitMQ or Kafka source calls it when it's built, and a source built after the "
                    + "refresh, in an ApplicationRunner or an ApplicationReadyEvent listener for example, can't be built until the refresh is done. "
                    + "Build the source in a @Bean method that isn't @Lazy, set startupMode = BACKGROUND, or set occurrent.subscription.mode=manual "
                    + "and call ManualStartPushSources.start(\"%s\") after the source is built.").formatted(annotation, id, id));
        }
    }
}
