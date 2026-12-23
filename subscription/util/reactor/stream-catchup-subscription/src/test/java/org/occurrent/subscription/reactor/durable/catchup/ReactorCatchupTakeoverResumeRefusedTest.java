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

package org.occurrent.subscription.reactor.durable.catchup;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.filter.Filter;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StreamSubscriptionFilter;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.api.reactor.Subscription;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.LosingLiveStartModel;
import org.occurrent.subscription.reactor.durable.catchup.ReactorStreamCatchupSubscriptionModelHistoryLossTest.ScriptedReader;
import reactor.core.publisher.Mono;

import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;

/**
 * A takeover resumes the subscription the wrapped model holds paused at the new live start. The wrapped model can
 * refuse that resume as already running, since a start(true) of it resumed the subscription meanwhile, and the
 * subscription can be paused again before the takeover tries once more. While the wrapped model holds the subscription
 * paused, the takeover resumes it again at the new live start.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(30)
class ReactorCatchupTakeoverResumeRefusedTest {

    private static final String ID = "sub";
    private static final Duration WAIT = Duration.ofSeconds(5);

    private final ScriptedReader reader = new ScriptedReader();
    private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

    @Test
    void a_takeover_whose_resume_the_wrapped_model_refuses_while_it_holds_the_subscription_paused_resumes_it_again_at_the_new_live_start() {
        LosingLiveStartModel wrapped = new LosingLiveStartModel(true);
        ReactorStreamCatchupSubscriptionModel catchup = new ReactorStreamCatchupSubscriptionModel(wrapped, reader);
        try {
            // Given a subscription handed over to the wrapped model, and an event written after the live start it went live from
            Subscription subscribed = catchup.subscribe(ID, StreamSubscriptionFilter.filter(Filter.all()), StartAt.checkpoint(GlobalCheckpoint.of(0)),
                    cloudEvent -> Mono.fromRunnable(() -> received.add(cloudEvent.getId())));
            subscribed.waitUntilStarted().block(WAIT);
            assertThat(received).as("history replayed").containsExactly("e1", "e2", "e3");
            reader.head = 4;
            AtomicInteger refusedResumes = new AtomicInteger();
            wrapped.beforeTheNextResumeAtAPosition = () -> {
                refusedResumes.incrementAndGet();
                throw new SubscriptionAlreadyRunningException(ID);
            };

            // When the wrapped model loses the live start as it opens at it, and refuses the first resume of the takeover while it holds the subscription paused
            Throwable thrownByTheLoss = catchThrowable(wrapped::opensAndLosesTheLiveStart);

            // Then the takeover resumes the subscription again at the new live start
            Throwable thrownWaitingForTheSubscription = catchThrowable(() -> subscribed.waitUntilStarted().block(WAIT));
            assertAll(
                    () -> assertThat(thrownByTheLoss).as("thrown by the loss of the live start").isNull(),
                    () -> assertThat(refusedResumes).as("resumes the wrapped model refused").hasValue(1),
                    () -> assertThat(wrapped.resumedAt).as("positions the wrapped model resumed the subscription at, the new live start").containsExactly(wrapped.issued.get(1)),
                    () -> assertThat(wrapped.isRunning(ID)).as("running on the wrapped model").isTrue(),
                    () -> assertThat(wrapped.isPaused(ID)).as("paused on the wrapped model").isFalse(),
                    () -> assertThat(catchup.isRunning(ID)).as("running").isTrue(),
                    () -> assertThat(received).as("the history again, now with the event written in the gap").containsExactly("e1", "e2", "e3", "e1", "e2", "e3", "e4"),
                    () -> assertThat(thrownWaitingForTheSubscription).as("thrown waiting for the subscription to start").isNull()
            );
            wrapped.deliver(liveEvent("e5", 5));
            assertThat(received).as("the resumed subscription delivers what is written after it").endsWith("e4", "e5");
        } finally {
            catchup.shutdown();
        }
    }

    private static CloudEvent liveEvent(String id, long position) {
        return OccurrentCloudEventExtension.withPosition(CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:test")).withType("type").build(), position);
    }
}
