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

package org.occurrent.springboot.broker.rabbitmq.blocking.domain;

import com.rabbitmq.client.Connection;
import org.occurrent.broker.api.blocking.DestinationResolver;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqBuildFailureClassifier;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqDestination;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqInboundMapper;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceListener;
import org.occurrent.broker.rabbitmq.blocking.domain.RabbitMqDomainEventSource;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.springboot.broker.rabbitmq.blocking.RabbitMqBrokerProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;

import static java.util.Objects.requireNonNull;

class DefaultRabbitMqDomainEventSourceFactory implements RabbitMqDomainEventSourceFactory {

    private static final Logger log = LoggerFactory.getLogger(DefaultRabbitMqDomainEventSourceFactory.class);

    private final Connection connection;
    private final RabbitMqBrokerProperties properties;
    private final ObjectProvider<DestinationResolver<RabbitMqDestination>> resolverProvider;
    private final ObjectProvider<RabbitMqInboundMapper> inboundMapperProvider;
    private final ObjectProvider<RabbitMqSourceListener> listenerProvider;

    DefaultRabbitMqDomainEventSourceFactory(Connection connection, RabbitMqBrokerProperties properties,
                                             ObjectProvider<DestinationResolver<RabbitMqDestination>> resolverProvider,
                                             ObjectProvider<RabbitMqInboundMapper> inboundMapperProvider,
                                             ObjectProvider<RabbitMqSourceListener> listenerProvider) {
        this.inboundMapperProvider = requireNonNull(inboundMapperProvider);
        this.listenerProvider = requireNonNull(listenerProvider);
        this.connection = requireNonNull(connection);
        this.properties = requireNonNull(properties);
        this.resolverProvider = requireNonNull(resolverProvider);
    }

    @Override
    public <E> RabbitMqDomainEventSource.Builder<E> forQueue(String queue, DomainEventFeed<E> feed) {
        RabbitMqBrokerProperties.Source sourceProperties = properties.getSource();
        RabbitMqDomainEventSource.Builder<E> builder = RabbitMqDomainEventSource.builder(connection, feed, queue)
                .declareTopology(sourceProperties.isDeclareTopology())
                .onDeliveryFailure(sourceProperties.getOnDeliveryFailure())
                .pollInterval(sourceProperties.getPollInterval())
                .prefetchCount(sourceProperties.getPrefetchCount())
                .closeTimeout(sourceProperties.getCloseTimeout())
                .localRetryWindow(sourceProperties.getLocalRetryWindow())
                .stopAtDeliveryCount(sourceProperties.getStopAtDeliveryCount())
                .retryStrategy(buildRetryStrategy(queue, sourceProperties.getRetry()));
        DestinationResolver<RabbitMqDestination> resolver = resolverProvider.getIfAvailable();
        if (resolver != null) {
            builder.resolver(resolver);
        }
        RabbitMqInboundMapper inboundMapper = inboundMapperProvider.getIfAvailable();
        if (inboundMapper != null) {
            builder.inboundMapper(inboundMapper);
        }
        RabbitMqSourceListener listener = listenerProvider.getIfAvailable();
        if (listener != null) {
            builder.listener(listener);
        }
        sourceProperties.getParkingDestination().toDestination().ifPresent(builder::parkingDestination);
        return builder;
    }

    /**
     * The same classification {@link RabbitMqBuildFailureClassifier} gives {@code RabbitMqDomainEventSource.Builder}'s
     * own default {@code build()} retry strategy, including its {@code onRetryableError} logging. Calling
     * {@code retryStrategy(...)} replaces that default entirely, so applying the property-driven timing without
     * either would retry an {@code IllegalStateException} from a missing resolver or parking destination forever
     * instead of failing on the first attempt, and leave a retrying startup logging nothing to tell it apart from
     * a hung one.
     */
    private static RetryStrategy buildRetryStrategy(String queue, RabbitMqBrokerProperties.SourceRetry retry) {
        return RetryStrategy.exponentialBackoff(retry.getInitial(), retry.getMax(), retry.getMultiplier())
                .maxAttempts(retry.getMaxAttempts())
                .retryIf(RabbitMqBuildFailureClassifier::isTransient)
                .onRetryableError((info, throwable) -> log.warn(
                        "Attempt {} of {} to build the RabbitMQ domain event source for queue \"{}\" failed. Retrying in {}.",
                        info.getAttemptNumber(), info.getMaxAttempts(), queue, info.getBackoffBeforeNextRetryAttempt(), throwable));
    }
}
