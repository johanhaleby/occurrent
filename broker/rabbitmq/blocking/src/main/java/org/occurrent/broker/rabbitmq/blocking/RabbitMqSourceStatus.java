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

/**
 * The state of a {@link RabbitMqCloudEventSource} or a {@code RabbitMqDomainEventSource}, based on its lifecycle
 * and the shutdown and recovery information from the RabbitMQ client.
 *
 * @see RabbitMqCloudEventSource#status() Troubleshooting stalled delivery
 */
public enum RabbitMqSourceStatus {

    /**
     * The source is running or waiting for subscription readiness or client recovery.
     */
    OPEN,

    /**
     * The source stopped for good on its own, after a failure it cannot recover from, such as a catch-up that failed
     * for good or a channel no recovery reopens. It consumes nothing until the application builds a new one.
     */
    STOPPED,

    /**
     * The application closed the source.
     */
    CLOSED,

    /**
     * The channel closed on an NIO connection and the client has yet to notify the source of the connection
     * shutdown. The client can still send that notification or reopen the channel. This state persists if the
     * client's shutdown executor rejects the task that would send the notification and run recovery.
     */
    AWAITING_SHUTDOWN
}
