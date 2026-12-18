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

package org.occurrent.springboot.broker.rabbitmq.blocking;

import com.rabbitmq.client.Connection;
import org.junit.jupiter.api.Test;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.springboot.broker.rabbitmq.blocking.domain.RabbitMqDomainEventSourceFactory;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * {@code occurrent.broker.rabbitmq.source.local-retry-window} reaches the builder each source factory hands out. The two
 * factories read the property separately, so each gets its own test. The builder has no getter for it, so the tests
 * read the builder's own {@code localRetryWindow} field, and a value other than the fifteen-minute default is what tells
 * a factory that set it apart from one that did not.
 */
class OccurrentRabbitMqAutoConfigurationLocalRetryWindowWiringTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(OccurrentRabbitMqAutoConfiguration.class))
            .withUserConfiguration(OccurrentRabbitMqAutoConfigurationWiringTest.EnabledConfiguration.class)
            .withBean(Connection.class, () -> mock(Connection.class))
            .withPropertyValues("occurrent.broker.rabbitmq.source.local-retry-window=7m");

    @Test
    void local_retry_window_from_properties_reaches_the_cloud_event_source_builder() {
        contextRunner.run(context -> {
            RabbitMqCloudEventSourceFactory factory = context.getBean(RabbitMqCloudEventSourceFactory.class);

            assertThat(factory.forQueue("orders-projection", new PushSubscriptionModel()))
                    .extracting("localRetryWindow")
                    .isEqualTo(Duration.ofMinutes(7));
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void local_retry_window_from_properties_reaches_the_domain_event_source_builder() {
        contextRunner.run(context -> {
            RabbitMqDomainEventSourceFactory factory = context.getBean(RabbitMqDomainEventSourceFactory.class);

            assertThat(factory.forQueue("orders-projection", mock(DomainEventFeed.class)))
                    .extracting("localRetryWindow")
                    .isEqualTo(Duration.ofMinutes(7));
        });
    }
}
