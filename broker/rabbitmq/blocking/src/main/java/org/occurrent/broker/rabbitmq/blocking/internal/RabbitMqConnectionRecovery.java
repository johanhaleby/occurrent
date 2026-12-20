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

import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.recovery.RecoveryAwareAMQConnection;

import java.util.Map;
import java.util.WeakHashMap;

final class RabbitMqConnectionRecovery implements ShutdownListener {
    // The channel or a pending delivery keeps a closed delegate alive for as long as it can report that close.
    private final Map<RecoveryAwareAMQConnection, Boolean> finished = new WeakHashMap<>();

    @Override
    public synchronized void shutdownCompleted(ShutdownSignalException close) {
        if (close != null && close.isHardError() && close.getReference() instanceof RecoveryAwareAMQConnection delegate
                && finished.putIfAbsent(delegate, false) == null) {
            // amqp-client runs shutdown listeners before its recovery listeners. Its own recovery listener
            // is already registered and runs recovery to completion before this callback runs.
            delegate.addRecoveryCanBeginListener(signal -> recoveryFinished(delegate));
        }
    }

    synchronized boolean finished(ShutdownSignalException close) {
        return Boolean.TRUE.equals(finished.get(close.getReference()));
    }

    private synchronized void recoveryFinished(RecoveryAwareAMQConnection delegate) {
        finished.put(delegate, true);
    }
}
