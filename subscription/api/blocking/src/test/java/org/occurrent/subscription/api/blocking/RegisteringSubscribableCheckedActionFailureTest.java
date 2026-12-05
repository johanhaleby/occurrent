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

package org.occurrent.subscription.api.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A matched registration's action can throw a checked exception it does not declare, which Kotlin does and Java does
 * with a sneaky throw. The action was invoked, so {@code matchObserver} is told {@link RoutingOutcome#DELIVERED} and
 * the very same exception still reaches the caller.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RegisteringSubscribableCheckedActionFailureTest {

    @Test
    void routeReportingMatch_tells_the_matchObserver_delivered_once_when_the_action_throws_an_undeclared_checked_exception() {
        IOException actionFailure = new IOException("action failed");
        RawConsumersOneModel model = modelWhoseActionThrows(actionFailure);

        List<RoutingOutcome> observed = new ArrayList<>();
        catchThrowable(() -> model.acceptRaw(cloudEvent("1"), false, (cloudEvent, outcome) -> observed.add(outcome)));

        assertThat(observed).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void routeReportingMatch_lets_the_undeclared_checked_exception_of_the_action_propagate_unchanged() {
        IOException actionFailure = new IOException("action failed");
        RawConsumersOneModel model = modelWhoseActionThrows(actionFailure);

        Throwable thrown = catchThrowable(() -> model.acceptRaw(cloudEvent("1"), false, (cloudEvent, outcome) -> {
        }));

        assertThat(thrown).isSameAs(actionFailure);
    }

    @Test
    void routeRedeliverable_tells_the_matchObserver_delivered_once_when_the_action_throws_an_undeclared_checked_exception() {
        IOException actionFailure = new IOException("action failed");
        RawConsumersOneModel model = modelWhoseActionThrows(actionFailure);

        List<RoutingOutcome> observed = new ArrayList<>();
        catchThrowable(() -> model.acceptOrDeferRaw(cloudEvent("1"), (cloudEvent, outcome) -> observed.add(outcome)));

        assertThat(observed).containsExactly(RoutingOutcome.DELIVERED);
    }

    @Test
    void routeRedeliverable_lets_the_undeclared_checked_exception_of_the_action_propagate_unchanged() {
        IOException actionFailure = new IOException("action failed");
        RawConsumersOneModel model = modelWhoseActionThrows(actionFailure);

        Throwable thrown = catchThrowable(() -> model.acceptOrDeferRaw(cloudEvent("1"), (cloudEvent, outcome) -> {
        }));

        assertThat(thrown).isSameAs(actionFailure);
    }

    private static RawConsumersOneModel modelWhoseActionThrows(Exception actionFailure) {
        RawConsumersOneModel model = new RawConsumersOneModel(DataFieldReader.refusing());
        model.subscribeRaw("sub", (cloudEvent, bufferIfNotLive) -> sneakyThrow(actionFailure));
        return model;
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> boolean sneakyThrow(Throwable throwable) throws T {
        throw (T) throwable;
    }

    private static CloudEvent cloudEvent(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("NameDefined")
                .build();
    }

    private static final class RawConsumersOneModel extends RegisteringSubscribable {
        RawConsumersOneModel(DataFieldReader dataFieldReader) {
            super(Consumers.ONE, dataFieldReader);
        }

        void subscribeRaw(String subscriptionId, RoutingAction action) {
            subscribeReportingDelivery(subscriptionId, null, StartAt.subscriptionModelDefault(), action);
        }

        void acceptRaw(CloudEvent cloudEvent, boolean bufferIfNotLive, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
            routeReportingMatch(cloudEvent, bufferIfNotLive, matchObserver);
        }

        void acceptOrDeferRaw(CloudEvent cloudEvent, BiConsumer<CloudEvent, RoutingOutcome> matchObserver) {
            routeRedeliverable(cloudEvent, matchObserver);
        }
    }
}
