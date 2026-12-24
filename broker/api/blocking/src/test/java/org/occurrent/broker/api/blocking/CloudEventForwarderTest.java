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

package org.occurrent.broker.api.blocking;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.CheckpointAwareCloudEvent;
import org.occurrent.subscription.GlobalCheckpoint;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.api.blocking.ManualStartSubscriptionModel;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CloudEventForwarderTest {

    private final FakeCheckpointAwareSubscriptionModel wrappedModel = new FakeCheckpointAwareSubscriptionModel();
    private final InMemoryCheckpointStorage checkpointStorage = new InMemoryCheckpointStorage();
    private final DurableSubscriptionModel subscriptionModel = new DurableSubscriptionModel(wrappedModel, checkpointStorage);
    private final FakeCloudEventSink sink = new FakeCloudEventSink();
    private final CloudEventForwarder forwarder = new CloudEventForwarder(subscriptionModel, sink);
    private final List<CompetingConsumerSubscriptionModel> competingConsumerModels = new ArrayList<>();

    @Test
    void forwards_the_event_to_the_sink_and_advances_the_checkpoint_once_it_returns() {
        forwarder.forward("subscription1");
        CloudEvent event = checkpointAwareEvent(1);

        wrappedModel.publish(event);

        assertThat(sink.published()).containsExactly(event);
        assertThat(checkpointStorage.read("subscription1")).isEqualTo(GlobalCheckpoint.of(1));
    }

    @Test
    void forwards_an_event_that_carries_no_extension_the_original_event_does_not_have() {
        CloudEvent original = plainEvent(1);
        forwarder.forward("subscription1");

        wrappedModel.publish(new CheckpointAwareCloudEvent(original, GlobalCheckpoint.of(1)));

        CloudEvent forwarded = sink.published().get(0);
        assertThat(forwarded.getExtensionNames()).isEqualTo(original.getExtensionNames());
        assertThat(forwarded.getExtension("checkpoint")).isNull();
    }

    @Test
    void leaves_the_checkpoint_unmoved_and_propagates_the_failure_when_the_sink_throws() {
        forwarder.forward("subscription1");
        sink.failOnNextPublish();
        CloudEvent event = checkpointAwareEvent(1);

        assertThatThrownBy(() -> wrappedModel.publish(event)).hasMessage("Simulated publish failure");

        // Subscribing already recorded the wrapped model's start position; the failed publish must not move it
        // past that.
        assertThat(checkpointStorage.read("subscription1")).isEqualTo(GlobalCheckpoint.of(0));
    }

    @Test
    void passes_the_subscription_id_filter_and_start_position_through_to_the_wrapped_subscription_model() {
        SubscriptionFilter filter = new SubscriptionFilter() {
        };
        StartAt startAt = StartAt.now();

        forwarder.forward("subscription1", filter, startAt);

        assertThat(wrappedModel.lastSubscriptionId()).isEqualTo("subscription1");
        assertThat(wrappedModel.lastFilter()).isSameAs(filter);
        assertThat(wrappedModel.lastStartAt()).isSameAs(startAt);
    }

    @Test
    void only_the_instance_that_holds_the_lease_forwards_over_a_competing_consumer_model() {
        FakeCheckpointAwareSubscriptionModel otherWrappedModel = new FakeCheckpointAwareSubscriptionModel();
        FakeCloudEventSink otherSink = new FakeCloudEventSink();
        new CloudEventForwarder(competingConsumer(subscriptionModel, true), sink).forward("subscription1");
        new CloudEventForwarder(competingConsumer(new DurableSubscriptionModel(otherWrappedModel, checkpointStorage), false), otherSink)
                .forward("subscription1");
        CloudEvent event = checkpointAwareEvent(1);

        wrappedModel.publishIfSubscribed(event);
        otherWrappedModel.publishIfSubscribed(event);

        assertThat(sink.published()).containsExactly(event);
        assertThat(otherSink.published()).isEmpty();
    }

    @Test
    void advances_the_checkpoint_only_once_the_sink_has_returned_over_a_competing_consumer_model() {
        List<Checkpoint> checkpointsSeenBySink = new ArrayList<>();
        CloudEventSink observingSink = __ -> checkpointsSeenBySink.add(checkpointStorage.read("subscription1"));
        new CloudEventForwarder(competingConsumer(subscriptionModel, true), observingSink).forward("subscription1");

        wrappedModel.publish(checkpointAwareEvent(1));

        assertThat(checkpointsSeenBySink).containsExactly(GlobalCheckpoint.of(0));
        assertThat(checkpointStorage.read("subscription1")).isEqualTo(GlobalCheckpoint.of(1));
    }

    @Test
    void leaves_the_checkpoint_unmoved_when_the_sink_throws_over_a_competing_consumer_model() {
        new CloudEventForwarder(competingConsumer(subscriptionModel, true), sink).forward("subscription1");
        sink.failOnNextPublish();
        CloudEvent event = checkpointAwareEvent(1);

        assertThatThrownBy(() -> wrappedModel.publish(event)).hasMessage("Simulated publish failure");

        assertThat(checkpointStorage.read("subscription1")).isEqualTo(GlobalCheckpoint.of(0));
    }

    @Test
    void accepts_a_wrapper_chain_that_has_a_durable_model_further_down() {
        SubscriptionModel competingOverManualStart = competingConsumer(ManualStartSubscriptionModel.stoppedByDefault(subscriptionModel), true);
        SubscriptionModel manualStartOverCompeting = ManualStartSubscriptionModel.stoppedByDefault(competingConsumer(subscriptionModel, true));

        assertThatCode(() -> new CloudEventForwarder(competingOverManualStart, sink)).doesNotThrowAnyException();
        assertThatCode(() -> new CloudEventForwarder(manualStartOverCompeting, sink)).doesNotThrowAnyException();
    }

    @Test
    void accepts_a_durable_model_referred_to_as_a_subscription_model() {
        SubscriptionModel model = subscriptionModel;

        assertThatCode(() -> new CloudEventForwarder(model, sink)).doesNotThrowAnyException();
    }

    @Test
    void refuses_a_model_that_neither_is_nor_wraps_a_durable_model() {
        SubscriptionModel bare = wrappedModel;
        SubscriptionModel wrapper = ManualStartSubscriptionModel.stoppedByDefault(wrappedModel);

        assertThatThrownBy(() -> new CloudEventForwarder(bare, sink))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a DurableSubscriptionModel");
        assertThatThrownBy(() -> new CloudEventForwarder(wrapper, sink))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires a DurableSubscriptionModel");
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void refuses_a_wrapper_that_wraps_itself() {
        AtomicReference<SubscriptionModel> wrapper = new AtomicReference<>();
        wrapper.set(FakeSubscriptionModelWrapper.wrapping(wrapper::get));

        assertThatThrownBy(() -> new CloudEventForwarder(wrapper.get(), sink))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("loops back on itself")
                .hasMessageContaining(wrapper.get().getClass().getName());
    }

    @Test
    @Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void refuses_two_wrappers_that_wrap_each_other() {
        AtomicReference<SubscriptionModel> first = new AtomicReference<>();
        SubscriptionModel second = FakeSubscriptionModelWrapper.wrapping(first::get);
        first.set(FakeSubscriptionModelWrapper.wrapping(() -> second));

        assertThatThrownBy(() -> new CloudEventForwarder(first.get(), sink))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("loops back on itself")
                .hasMessageContaining(first.get().getClass().getName());
    }

    private CompetingConsumerSubscriptionModel competingConsumer(SubscriptionModel model, boolean holdsLease) {
        CompetingConsumerSubscriptionModel competingConsumerModel =
                new CompetingConsumerSubscriptionModel(model, new FixedLeaseCompetingConsumerStrategy(holdsLease));
        competingConsumerModels.add(competingConsumerModel);
        return competingConsumerModel;
    }

    @AfterEach
    void shutDownCompetingConsumerModels() {
        competingConsumerModels.forEach(CompetingConsumerSubscriptionModel::shutdown);
    }

    private static CloudEvent checkpointAwareEvent(long position) {
        return new CheckpointAwareCloudEvent(plainEvent(position), GlobalCheckpoint.of(position));
    }

    private static CloudEvent plainEvent(long position) {
        return CloudEventBuilder.v1()
                .withId("event-" + position)
                .withSource(URI.create("urn:occurrent:test"))
                .withType("SomethingHappened")
                .withExtension(OccurrentCloudEventExtension.occurrent("stream1", position))
                .build();
    }
}
