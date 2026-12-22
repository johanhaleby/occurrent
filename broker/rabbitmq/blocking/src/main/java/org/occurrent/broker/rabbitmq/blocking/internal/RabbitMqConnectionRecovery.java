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

import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ShutdownListener;
import com.rabbitmq.client.ShutdownSignalException;
import com.rabbitmq.client.impl.nio.SocketChannelFrameHandler;
import com.rabbitmq.client.impl.recovery.RecoveryAwareAMQConnection;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.WeakHashMap;

final class RabbitMqConnectionRecovery implements ShutdownListener {
    // The channel or a pending delivery keeps a closed delegate alive for as long as it can report that close.
    private final Map<RecoveryAwareAMQConnection, ShutdownProgress> progress = new WeakHashMap<>();
    private volatile @Nullable Thread registeringOn;

    private enum ShutdownProgress {
        AWAITING_NOTIFICATION, NOTIFIED, RECOVERY_FINISHED
    }

    void watch(Connection connection) {
        registeringOn = Thread.currentThread();
        try {
            connection.addShutdownListener(this);
        } finally {
            registeringOn = null;
        }
    }

    @Override
    public synchronized void shutdownCompleted(@Nullable ShutdownSignalException close) {
        observeChannelShutdown(close);
        // Adding a listener to an already closed connection calls it immediately on the registering thread.
        if (close != null && Thread.currentThread() != registeringOn && close.isHardError()
                && close.getReference() instanceof RecoveryAwareAMQConnection delegate) {
            progress.replace(delegate, ShutdownProgress.AWAITING_NOTIFICATION, ShutdownProgress.NOTIFIED);
        }
    }

    synchronized void observeChannelShutdown(@Nullable ShutdownSignalException close) {
        if (close != null && close.isHardError() && close.getReference() instanceof RecoveryAwareAMQConnection delegate
                && progress.putIfAbsent(delegate, ShutdownProgress.AWAITING_NOTIFICATION) == null) {
            // amqp-client runs shutdown listeners before its recovery listeners. Its own recovery listener
            // is already registered and runs recovery to completion before this callback runs.
            delegate.addRecoveryCanBeginListener(signal -> recoveryFinished(delegate));
        }
    }

    synchronized boolean finished(ShutdownSignalException close) {
        return progress.get(close.getReference()) == ShutdownProgress.RECOVERY_FINISHED;
    }

    synchronized boolean awaitingNioShutdown(ShutdownSignalException close) {
        return close.isHardError() && close.getReference() instanceof RecoveryAwareAMQConnection delegate
                && delegate.getFrameHandler() instanceof SocketChannelFrameHandler
                && progress.getOrDefault(delegate, ShutdownProgress.AWAITING_NOTIFICATION) == ShutdownProgress.AWAITING_NOTIFICATION;
    }

    private synchronized void recoveryFinished(RecoveryAwareAMQConnection delegate) {
        progress.put(delegate, ShutdownProgress.RECOVERY_FINISHED);
    }
}
