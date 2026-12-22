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

package org.occurrent.broker.rabbitmq.blocking;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import java.util.concurrent.CopyOnWriteArrayList;

/**
 * A {@link ListAppender} that a test can read while another thread is still logging. The list of a plain
 * {@code ListAppender} is an {@code ArrayList}, so such a read can throw {@code ConcurrentModificationException}.
 */
public final class ThreadSafeListAppender extends ListAppender<ILoggingEvent> {

    public ThreadSafeListAppender() {
        list = new CopyOnWriteArrayList<>();
    }
}
