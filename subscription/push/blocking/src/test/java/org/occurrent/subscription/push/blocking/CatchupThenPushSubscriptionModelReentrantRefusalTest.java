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

import io.cloudevents.CloudEvent;
import io.cloudevents.CloudEventData;
import io.cloudevents.SpecVersion;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.subscription.CatchupListener;
import org.occurrent.subscription.RoutingOutcome;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.api.blocking.internal.BlockingHandover.PreDispatchRefusalException;

import java.net.URI;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * When the handler of an event feeds a second event back into the same catch-up, and the catch-up refuses that second
 * event, the handler ran. The refusal is then that handler's failure and the first event is reported DELIVERED. Only a
 * call the catch-up refuses before its handler runs is reported as a refusal.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class CatchupThenPushSubscriptionModelReentrantRefusalTest {

    private final List<Observed> observed = new CopyOnWriteArrayList<>();
    private final PushSubscriptionModel liveFeed = new PushSubscriptionModel(DataFieldReader.refusing(),
            (CloudEvent ce, RoutingOutcome outcome) -> observed.add(new Observed(ce, outcome)));

    private record Observed(CloudEvent event, RoutingOutcome outcome) {
    }

    @Test
    void a_handler_whose_reentrant_accept_is_refused_reports_delivered_and_rethrows_that_refusal_from_accept() throws Exception {
        CloudEvent e = event("1");
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        subscribeLive(ce -> feedBack(f, escaped));

        Throwable thrown = catchThrowable(() -> liveFeed.accept(e));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(outcomeOf(e)).containsExactly(RoutingOutcome.DELIVERED);
        assertThat(outcomeOf(f)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_handler_whose_reentrant_accept_is_refused_reports_delivered_and_rethrows_that_refusal_from_accept_or_defer() throws Exception {
        CloudEvent e = event("1");
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        subscribeLive(ce -> feedBack(f, escaped));

        Throwable thrown = catchThrowable(() -> liveFeed.acceptOrDefer(e));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(outcomeOf(e)).containsExactly(RoutingOutcome.DELIVERED);
        assertThat(outcomeOf(f)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_itself_reports_a_refusal_from_accept_without_running_the_handler() throws Exception {
        CloudEvent withoutId = eventWithoutId();
        AtomicInteger handlerCalls = new AtomicInteger();
        subscribeLive(ce -> handlerCalls.incrementAndGet());

        Throwable thrown = catchThrowable(() -> liveFeed.accept(withoutId));

        assertThat(thrown).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(handlerCalls).hasValue(0);
        assertThat(outcomeOf(withoutId)).containsExactly(RoutingOutcome.NOT_DELIVERABLE);
    }

    @Test
    void a_call_the_handover_refuses_itself_reports_a_refusal_from_accept_or_defer_without_running_the_handler() throws Exception {
        CloudEvent withoutId = eventWithoutId();
        AtomicInteger handlerCalls = new AtomicInteger();
        subscribeLive(ce -> handlerCalls.incrementAndGet());

        RoutingOutcome outcome = liveFeed.acceptOrDefer(withoutId);

        assertThat(outcome).isEqualTo(RoutingOutcome.NOT_DELIVERABLE);
        assertThat(handlerCalls).hasValue(0);
        assertThat(outcomeOf(withoutId)).containsExactly(outcome);
    }

    @Test
    void a_catch_up_listener_whose_reentrant_accept_is_refused_reports_the_replayed_event_delivered_and_rethrows_that_refusal() throws Exception {
        InMemoryEventStore store = new InMemoryEventStore();
        CloudEvent replayed = event("1");
        store.write("s1", List.of(replayed));
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(store, liveFeed, null);
        CloudEvent f = eventWithoutId();
        AtomicReference<Throwable> escaped = new AtomicReference<>();
        AtomicInteger handlerCalls = new AtomicInteger();
        model.listenForCatchup("sub", new CatchupListener() {
            @Override
            public void catchupStarted(Object episode) {
            }

            @Override
            public void historyRead(Object episode) {
            }

            @Override
            public void alreadyDeliveredByReplay(CloudEvent event) {
                feedBack(f, escaped);
            }
        });
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), ce -> handlerCalls.incrementAndGet())
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
        assertThat(handlerCalls).hasValue(1);
        observed.clear();

        Throwable thrown = catchThrowable(() -> liveFeed.accept(replayed));

        assertThat(escaped.get()).isInstanceOf(PreDispatchRefusalException.class);
        assertThat(thrown).isSameAs(escaped.get());
        assertThat(handlerCalls).hasValue(1);
        assertThat(outcomeOf(replayed)).containsExactly(RoutingOutcome.DELIVERED);
    }

    private void subscribeLive(Consumer<CloudEvent> handler) throws Exception {
        CatchupThenPushSubscriptionModel model = new CatchupThenPushSubscriptionModel(new InMemoryEventStore(), liveFeed, null);
        assertThat(model.subscribe("sub", null, StartAt.subscriptionModelDefault(), handler::accept)
                .waitUntilStarted(Duration.ofSeconds(5))).isTrue();
    }

    private void feedBack(CloudEvent f, AtomicReference<Throwable> escaped) {
        try {
            liveFeed.accept(f);
        } catch (Throwable t) {
            escaped.set(t);
            throw t;
        }
    }

    private List<RoutingOutcome> outcomeOf(CloudEvent event) {
        List<RoutingOutcome> outcomes = new ArrayList<>();
        for (Observed o : observed) {
            if (o.event() == event) {
                outcomes.add(o.outcome());
            }
        }
        return outcomes;
    }

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1().withId(id).withSource(URI.create("urn:occurrent:test")).withType("Created").build();
    }

    // The builder refuses a null id, so the event is a delegating view of a valid one
    private static CloudEvent eventWithoutId() {
        CloudEvent delegate = event("unused");
        return new CloudEvent() {
            @Override
            public CloudEventData getData() {
                return delegate.getData();
            }

            @Override
            public SpecVersion getSpecVersion() {
                return delegate.getSpecVersion();
            }

            @Override
            public String getId() {
                return null;
            }

            @Override
            public String getType() {
                return delegate.getType();
            }

            @Override
            public URI getSource() {
                return delegate.getSource();
            }

            @Override
            public String getDataContentType() {
                return delegate.getDataContentType();
            }

            @Override
            public URI getDataSchema() {
                return delegate.getDataSchema();
            }

            @Override
            public String getSubject() {
                return delegate.getSubject();
            }

            @Override
            public OffsetDateTime getTime() {
                return delegate.getTime();
            }

            @Override
            public Object getAttribute(String attributeName) {
                return "id".equals(attributeName) ? null : delegate.getAttribute(attributeName);
            }

            @Override
            public Object getExtension(String extensionName) {
                return delegate.getExtension(extensionName);
            }

            @Override
            public Set<String> getExtensionNames() {
                return delegate.getExtensionNames();
            }
        };
    }
}
