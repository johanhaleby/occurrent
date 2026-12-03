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

import java.util.concurrent.CountDownLatch;

/**
 * Internal, not part of the public API. Records that whatever feeds a push model or a domain event feed has its
 * topology in place, such as a broker queue that is declared and bound, so a catch-up in front of it can tell. Once
 * opened it stays open.
 */
public final class LiveFeedFence {

    private final CountDownLatch opened = new CountDownLatch(1);

    /**
     * Opens the fence. Calling it again does nothing.
     */
    public void open() {
        opened.countDown();
    }

    /**
     * @return {@code true} once {@link #open()} has been called.
     */
    public boolean isOpen() {
        return opened.getCount() == 0;
    }
}
