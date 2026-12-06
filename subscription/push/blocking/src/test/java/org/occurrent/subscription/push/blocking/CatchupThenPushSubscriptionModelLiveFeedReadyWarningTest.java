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

package org.occurrent.subscription.push.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.internal.LiveFeedFence;
import org.slf4j.LoggerFactory;

import java.util.List;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * A catch-up that waits for {@code liveFeedReady()} logs a warning that names the subscription and that call once
 * {@link LiveFeedFence#WARNING_INTERVAL} has passed. The interval is a constant of the fence that the model passes in,
 * so this takes that long, which is the one test of the warning text a caller of the fence can have without a setter
 * for the interval.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupThenPushSubscriptionModelLiveFeedReadyWarningTest {

    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel();
    private final CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, null);
    private ListAppender<ILoggingEvent> appender;
    private Logger modelLog;

    @BeforeEach
    void startCapturing() {
        appender = new ListAppender<>();
        appender.start();
        modelLog = (Logger) LoggerFactory.getLogger(CatchupThenPushSubscriptionModel.class);
        modelLog.addAppender(appender);
    }

    @AfterEach
    void stopCapturing() {
        model.shutdown();
        modelLog.detachAppender(appender);
        appender.stop();
    }

    @Test
    void a_catch_up_that_waits_for_the_live_feed_logs_a_warning_that_names_the_subscription_and_live_feed_ready_after_the_warning_interval() {
        // When
        model.subscribe("projection-waiting", null, StartAt.subscriptionModelDefault(), e -> {
        });

        // Then
        await().atMost(LiveFeedFence.WARNING_INTERVAL.plusSeconds(20)).untilAsserted(() -> assertThat(warnings()).as("warnings logged while the catch-up waits").isNotEmpty());
        assertThat(warnings()).first().asString().contains("subscription projection-waiting", "liveFeedReady()", LiveFeedFence.RETRY_CALLBACK_WARNING);
    }

    // The appender appends while holding its own monitor, so the copy is taken under it
    private List<String> warnings() {
        synchronized (appender) {
            return appender.list.stream()
                    .filter(event -> event.getLevel() == Level.WARN)
                    .map(ILoggingEvent::getFormattedMessage)
                    .toList();
        }
    }
}
