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

package org.occurrent.example.broker.rabbitmq;

import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.application.converter.typemapper.CloudEventTypeMapper;
import org.occurrent.broker.api.blocking.CloudEventForwarder;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSource;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqCloudEventSink;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqTopicExchangeDestinationResolver;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.eventstore.mongodb.nativedriver.MongoEventStore;
import org.occurrent.filter.Filter;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.springboot.blocking.OccurrentBlockingAnnotationConfiguration;
import org.occurrent.springboot.common.OccurrentProperties;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoCheckpointStorage;
import org.occurrent.subscription.mongodb.nativedriver.blocking.NativeMongoSubscriptionModel;
import org.occurrent.subscription.push.blocking.CatchupThenPushSubscriptionModel;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The CloudEvent-level half of the broker example. {@code RabbitMqCloudEventSource} feeds a queue into a
 * {@code PushSubscriptionModel}, and a {@code @Projection(source = PUSH)} keeps a read model up to date from it.
 * Proves the two parts of ADR 133's contract that a fake in the middle cannot prove on its own. A handler that
 * throws does not lose the message, published straight to the broker through {@code RabbitMqCloudEventSink} rather
 * than through {@code CloudEventForwarder}, since the forwarder's own at-least-once retries could otherwise supply
 * a legal duplicate that satisfies the redelivery assertion without the source itself ever having redelivered
 * anything. A restarted consumer, the source and the push model, resumes from the broker instead of replaying its
 * whole history again, proven with the forwarder in front of it as a real application would run it. The forwarder
 * keeps running across that restart on purpose. Its own resumption is the {@code DurableSubscriptionModel}
 * checkpoint contract, already tested where the forwarder lives, and restarting it here would only duplicate that
 * coverage without showing anything specific to the consume side.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class RabbitMqCloudEventLevelBrokerExampleTest extends AbstractBrokerExampleTest {

    @Test
    void a_handler_that_throws_does_not_lose_the_message() throws Exception {
        CloudEventConverter<OrderEvent> converter = newConverter();
        CloudEventTypeMapper<OrderEvent> typeMapper = newTypeMapper();
        RabbitMqTopicExchangeDestinationResolver resolver = newResolver(typeMapper);
        MongoEventStore eventStore = newEventStore();

        PushSubscriptionModel pushModel = new PushSubscriptionModel(DataFieldReader.refusing());
        try (RabbitMqCloudEventSource source = RabbitMqCloudEventSource.builder(rabbitConnection, pushModel, queue)
                .resolver(resolver)
                .pollInterval(Duration.ofMillis(50))
                .build();
             // retryStrategy(none()) so an ambiguous publish failure fails this test outright instead of retrying.
             // The sink's own default retry would resend on a RabbitMqPublishException whose outcome it never
             // actually learned, and a resend that turns out to have been unnecessary is a second physical copy
             // on the broker, exactly the kind of duplicate the redelivery assertion below has to rule out.
             RabbitMqCloudEventSink sink = RabbitMqCloudEventSink.builder(rabbitConnection, resolver)
                     .retryStrategy(RetryStrategy.none())
                     .build()) {

            // Published directly through the sink below, deliberately without a CloudEventForwarder in front of it.
            // The forwarder is at-least-once and can legally redeliver a lost confirm as a second physical copy of
            // the same event, which the redelivery assertion below could then satisfy without the source itself
            // ever having redelivered anything. Publishing straight to the broker guarantees exactly one physical
            // copy per event instead, so a matching save can only be the source's own redelivery. Forwarder
            // integration, and its own at-least-once retry behavior, is proven separately by the restart test below.

            // The read model store fails the very first write it is asked to make, whichever event that turns out
            // to be, then succeeds on every write after. If the source lost the message that failing write belonged
            // to instead of redelivering it, the order would never reach SHIPPED.
            AtomicBoolean failedOnce = new AtomicBoolean(false);
            // The exact view the failed save attempt tried to write, saved here so a later save can be checked for
            // content equality against it rather than merely counted, proving a genuine redelivery of the same
            // message rather than merely some other save.
            AtomicReference<OrderStatusProjection.OrderStatusView> failedAttemptView = new AtomicReference<>();
            AtomicInteger redeliveredSaveAttempts = new AtomicInteger();
            Map<String, OrderStatusProjection.OrderStatusView> store = new ConcurrentHashMap<>();
            ViewStateRepository<OrderStatusProjection.OrderStatusView, String> repository = ViewStateRepository.create(store::get, (id, value) -> {
                if (failedOnce.compareAndSet(false, true)) {
                    failedAttemptView.set(value);
                    throw new RuntimeException("Simulated read-model failure while saving " + id);
                }
                if (value.equals(failedAttemptView.get())) {
                    redeliveredSaveAttempts.incrementAndGet();
                }
                store.put(id, value);
            });

            CheckpointStorage pushCatchupMarker = new NativeMongoCheckpointStorage(mongoClient.getDatabase(databaseName), "push-catchup-checkpoints");

            AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
            context.register(PropertiesConfig.class, OccurrentBlockingAnnotationConfiguration.class);
            context.registerBean("pushModel", PushSubscriptionModel.class, () -> pushModel);
            context.registerBean("pushCatchupMarker", CheckpointStorage.class, () -> pushCatchupMarker);
            context.registerBean("positionOrderedReader", PositionOrderedReader.class, () -> eventStore);
            context.registerBean("cloudEventConverter", CloudEventConverter.class, () -> converter);
            context.registerBean("viewStateRepository", ViewStateRepository.class, () -> repository);
            context.registerBean("orderProjectionHolder", NoLossProjectionHolder.class, NoLossProjectionHolder::new);
            try {
                context.refresh();

                String orderId = "order-" + UUID.randomUUID();
                eventStore.write(orderId, converter.toCloudEvent(new OrderPlaced(UUID.randomUUID().toString(), orderId, "Widget")));
                eventStore.write(orderId, converter.toCloudEvent(new OrderShipped(UUID.randomUUID().toString(), orderId)));
                // Published directly and exactly once each, from the store's own stamped copies (streamid,
                // streamversion and position, which OrderStatusProjection reads off EventMetadata), not the bare
                // CloudEvent converter.toCloudEvent(...) built above and never stamped. See the comment above the
                // try block for why this bypasses the forwarder.
                eventStore.read(orderId).events().forEach(sink::publish);

                await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                        assertThat(store.get(orderId)).extracting(OrderStatusProjection.OrderStatusView::status).isEqualTo("SHIPPED"));

                // redeliveredSaveAttempts is what proves the specific failed delivery came back, not just that some
                // save happened again. With exactly one physical copy of each event ever on the broker, a matching
                // save can only be the source's own redelivery of the failed one, never a coincidental duplicate.
                assertThat(failedOnce).isTrue();
                assertThat(redeliveredSaveAttempts.get()).isGreaterThanOrEqualTo(1);
            } finally {
                context.close();
            }
        }
    }

    @Test
    void a_consumer_restart_resumes_from_the_broker_without_replaying_the_whole_history() throws Exception {
        CloudEventConverter<OrderEvent> converter = newConverter();
        CloudEventTypeMapper<OrderEvent> typeMapper = newTypeMapper();
        RabbitMqTopicExchangeDestinationResolver resolver = newResolver(typeMapper);
        MongoEventStore eventStore = newEventStore();

        NativeMongoSubscriptionModel forwarderSubscriptionModel = new NativeMongoSubscriptionModel(
                mongoClient.getDatabase(databaseName), EVENTS_COLLECTION, org.occurrent.mongodb.timerepresentation.TimeRepresentation.RFC_3339_STRING,
                Executors.newVirtualThreadPerTaskExecutor());
        CheckpointStorage forwarderCheckpoints = new NativeMongoCheckpointStorage(mongoClient.getDatabase(databaseName), "forwarder-checkpoints");
        DurableSubscriptionModel forwarderSubscription = new DurableSubscriptionModel(forwarderSubscriptionModel, forwarderCheckpoints);
        // The forwarder and its subscription are built once, below, and run continuously through both boots.
        // Only the consumer side, the source, the push model and the projection's Spring context, is torn
        // down and rebuilt between them. The same catch-up-complete marker backs both boots, which is the
        // one thing a real consumer restart must preserve for resume (rather than replay) to be possible.
        CheckpointStorage pushCatchupMarker = new NativeMongoCheckpointStorage(mongoClient.getDatabase(databaseName), "push-catchup-checkpoints");
        // The read-model store also survives the restart below, by being the same Java object both boots share
        // rather than a fresh one per boot, so the assertions can tell "resumed with state intact" apart from
        // "started fresh and got lucky". That is also why the durable pushCatchupMarker above is safe to pair with
        // a plain map here despite the rule the two bootstrap classes document. This simulated restart keeps both
        // alive across the boundary, so neither ever outlives the other the way a real process restart would let
        // the marker outlive an in-memory map recreated from nothing.
        Map<String, OrderStatusProjection.OrderStatusView> store = new ConcurrentHashMap<>();
        ViewStateRepository<OrderStatusProjection.OrderStatusView, String> repository = ViewStateRepository.create(store::get, store::put);

        // Outer try/finally, not a bare statement after the block, so a failure anywhere inside
        // (either boot, either context, either source) still shuts the forwarder subscription down
        // rather than leaking its background subscription for the rest of the test run.
        try {
            try (RabbitMqCloudEventSink sink = RabbitMqCloudEventSink.builder(rabbitConnection, resolver).build()) {
                CloudEventForwarder forwarder = new CloudEventForwarder(forwarderSubscription, sink);
                forwarder.forward("forward-orders-restart");

                String orderIdBeforeRestart = "order-" + UUID.randomUUID();

                // Boot 1: build the queue, forward and process one order to completion, then tear the consumer down.
                // The source closes where this try-with-resources block ends, right after the context does in its own
                // nested finally, which is also exactly the point the deliberate teardown belongs at. Writing it this
                // way instead of two explicit close() calls after the await means a failure anywhere above, the
                // context registration, refresh(), the writes, or the await itself, still closes both rather than
                // leaking a running context and a live consumer for the rest of the test run.
                PushSubscriptionModel pushModel1 = new PushSubscriptionModel(DataFieldReader.refusing());
                try (RabbitMqCloudEventSource source1 = RabbitMqCloudEventSource.builder(rabbitConnection, pushModel1, queue)
                        .resolver(resolver)
                        .pollInterval(Duration.ofMillis(50))
                        .build()) {
                    AnnotationConfigApplicationContext context1 = new AnnotationConfigApplicationContext();
                    context1.register(PropertiesConfig.class, OccurrentBlockingAnnotationConfiguration.class);
                    context1.registerBean("pushModel", PushSubscriptionModel.class, () -> pushModel1);
                    context1.registerBean("pushCatchupMarker", CheckpointStorage.class, () -> pushCatchupMarker);
                    context1.registerBean("positionOrderedReader", PositionOrderedReader.class, () -> eventStore);
                    context1.registerBean("cloudEventConverter", CloudEventConverter.class, () -> converter);
                    context1.registerBean("viewStateRepository", ViewStateRepository.class, () -> repository);
                    context1.registerBean("orderProjectionHolder", RestartProjectionHolder.class, RestartProjectionHolder::new);
                    try {
                        context1.refresh();

                        eventStore.write(orderIdBeforeRestart, converter.toCloudEvent(new OrderPlaced(UUID.randomUUID().toString(), orderIdBeforeRestart, "Widget")));
                        eventStore.write(orderIdBeforeRestart, converter.toCloudEvent(new OrderShipped(UUID.randomUUID().toString(), orderIdBeforeRestart)));

                        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                                assertThat(store.get(orderIdBeforeRestart)).extracting(OrderStatusProjection.OrderStatusView::status).isEqualTo("SHIPPED"));
                    } finally {
                        context1.close();
                    }
                }

                // Written with the consumer already torn down and boot 2 not yet built, so this queues on the broker
                // exactly like a real restart leaves work behind. The forwarder keeps running (it never stopped), but
                // nothing is consuming queue until boot 2's source exists. Proving this arrives once boot 2 comes up,
                // without a full replay, is the other half of "resumes", not just that catch-up itself is skipped.
                String orderIdQueuedWhileConsumerWasDown = "order-" + UUID.randomUUID();
                OrderPlaced placedWhileConsumerWasDown = new OrderPlaced(UUID.randomUUID().toString(), orderIdQueuedWhileConsumerWasDown, "Widget");
                OrderShipped shippedWhileConsumerWasDown = new OrderShipped(UUID.randomUUID().toString(), orderIdQueuedWhileConsumerWasDown);
                eventStore.write(orderIdQueuedWhileConsumerWasDown, converter.toCloudEvent(placedWhileConsumerWasDown));
                eventStore.write(orderIdQueuedWhileConsumerWasDown, converter.toCloudEvent(shippedWhileConsumerWasDown));

                // Waited out here, before boot 2 exists, not left to a race between the forwarder's own background
                // publish and boot 2 becoming ready. Without this wait, boot 2 could come up before the forwarder had
                // published either event, and then just consume them live as they arrived, proving nothing about
                // backlog already sitting on the broker.
                //
                // Keyed on the two distinct event ids, not a raw count, since the forwarder is at-least-once and a
                // lost confirm can legally redeliver either one, which would satisfy a bare count of 2 without both
                // events actually being there. distinctEventIdsOnQueue dedupes by id, so any number of copies of
                // the same event still reads as one id, and this only turns green once both are genuinely present.
                //
                // Removing this wait was confirmed, not assumed, to open the race it guards against. Across five
                // runs with the wait deleted, the queue held only one of the two ids at the moment boot 2 started
                // rather than both. That does not turn the test's own final-state assertions red, because delivery
                // is at-least-once and eventually consistent either way, live or from backlog, the order still
                // reaches SHIPPED and the replay counter still reads zero. This wait is what exercises the backlog
                // path rather than the final state, which is why it is a direct assertion and not incidental to one.
                Set<String> expectedIdsWhileConsumerWasDown = Set.of(placedWhileConsumerWasDown.eventId(), shippedWhileConsumerWasDown.eventId());
                await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                        assertThat(distinctEventIdsOnQueue(queue)).isEqualTo(expectedIdsWhileConsumerWasDown));

                // Boot 2: a fresh model, a fresh source on the same queue, and a fresh Spring context, but the same
                // catch-up marker and the same read-model store. A reader that counts its own replay calls proves the
                // catch-up is skipped this time, not merely fast.
                CountingPositionOrderedReader countingReader = new CountingPositionOrderedReader(eventStore);
                PushSubscriptionModel pushModel2 = new PushSubscriptionModel(DataFieldReader.refusing());
                try (RabbitMqCloudEventSource source2 = RabbitMqCloudEventSource.builder(rabbitConnection, pushModel2, queue)
                        .resolver(resolver)
                        .pollInterval(Duration.ofMillis(50))
                        .build()) {
                    AnnotationConfigApplicationContext context2 = new AnnotationConfigApplicationContext();
                    context2.register(PropertiesConfig.class, OccurrentBlockingAnnotationConfiguration.class);
                    context2.registerBean("pushModel", PushSubscriptionModel.class, () -> pushModel2);
                    context2.registerBean("pushCatchupMarker", CheckpointStorage.class, () -> pushCatchupMarker);
                    context2.registerBean("positionOrderedReader", PositionOrderedReader.class, () -> countingReader);
                    context2.registerBean("cloudEventConverter", CloudEventConverter.class, () -> converter);
                    context2.registerBean("viewStateRepository", ViewStateRepository.class, () -> repository);
                    context2.registerBean("orderProjectionHolder", RestartProjectionHolder.class, RestartProjectionHolder::new);
                    try {
                        context2.refresh();

                        // The default startup mode waits for the catch-up before refresh() returns, so if it had
                        // replayed, the counter would already be nonzero right here.
                        assertThat(countingReader.replays()).isZero();
                        assertThat(store.get(orderIdBeforeRestart)).extracting(OrderStatusProjection.OrderStatusView::status).isEqualTo("SHIPPED");

                        // The order queued while the consumer was down arrives now that boot 2's source is live,
                        // delivered from the broker's own backlog rather than from a replay, since the catch-up
                        // marker already said this feed was caught up before this order was ever written.
                        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                                assertThat(store.get(orderIdQueuedWhileConsumerWasDown)).extracting(OrderStatusProjection.OrderStatusView::status).isEqualTo("SHIPPED"));
                        assertThat(countingReader.replays()).isZero();

                        String orderIdAfterRestart = "order-" + UUID.randomUUID();
                        eventStore.write(orderIdAfterRestart, converter.toCloudEvent(new OrderPlaced(UUID.randomUUID().toString(), orderIdAfterRestart, "Gadget")));
                        eventStore.write(orderIdAfterRestart, converter.toCloudEvent(new OrderShipped(UUID.randomUUID().toString(), orderIdAfterRestart)));

                        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                                assertThat(store.get(orderIdAfterRestart)).extracting(OrderStatusProjection.OrderStatusView::status).isEqualTo("SHIPPED"));

                        assertThat(countingReader.replays()).isZero();
                    } finally {
                        context2.close();
                    }
                }
            }
        } finally {
            forwarderSubscription.shutdown();
        }
    }

    /**
     * The regression proof for the catch-up acknowledgement hole. What actually closes it is
     * {@code RoutingOutcome.DEFERRED}: {@code acceptOrDefer(...)} refuses a message outright rather than
     * buffering it while the wrapper is still replaying, so the source never acknowledges one it did not actually
     * apply. {@code readinessSource} is configured here too, and this test still proves it keeps the source from
     * pulling the message off the queue at all while not ready, but that is a pacing measure now, not what makes
     * this safe. Exercised through the real {@code @Projection(source = PUSH)} wiring, not a hand-held
     * {@code CatchupThenPushSubscriptionModel} reference, since that annotation-driven path is exactly where the
     * defect lived. The wrapper {@code ProjectionAnnotationRegistrar} builds is otherwise reachable only from
     * inside the registrar itself. {@code CatchupThenPushSubscriptionModelPublisher} is what makes it reachable
     * here, under {@code "catchupThenPushSubscriptionModel-" + id}.
     * <p>
     * The replay is parked (never returns a single event) by a {@link PositionOrderedReader} that blocks before
     * yielding anything, so {@code isReadyForLiveDelivery(id)} reads {@code false} for the whole test until this
     * releases it. {@code startupMode = BACKGROUND} is required for that to work at all, since the default startup
     * mode blocks {@code context.refresh()} until the catch-up finishes, which would deadlock against a replay this
     * test itself controls.
     * <p>
     * The message published while parked carries an order id never written to the local event store at all, the
     * same shape as an event a source exists to receive from another service. Nothing here could recover it
     * from a replay if the source acknowledged it away before it was actually applied to the projection.
     */
    @Test
    void catchup_readiness_keeps_the_source_from_consuming_until_the_replay_drains() throws Exception {
        CloudEventConverter<OrderEvent> converter = newConverter();
        CloudEventTypeMapper<OrderEvent> typeMapper = newTypeMapper();
        RabbitMqTopicExchangeDestinationResolver resolver = newResolver(typeMapper);
        MongoEventStore eventStore = newEventStore();
        String projectionId = "order-status-readiness";

        CountDownLatch replayStarted = new CountDownLatch(1);
        CountDownLatch releaseReplay = new CountDownLatch(1);
        PositionOrderedReader parkedReader = new ParkedUntilReleasedPositionOrderedReader(eventStore, replayStarted, releaseReplay);

        PushSubscriptionModel pushModel = new PushSubscriptionModel(DataFieldReader.refusing());
        CheckpointStorage pushCatchupMarker = new NativeMongoCheckpointStorage(mongoClient.getDatabase(databaseName), "push-catchup-checkpoints");
        Map<String, OrderStatusProjection.OrderStatusView> store = new ConcurrentHashMap<>();
        ViewStateRepository<OrderStatusProjection.OrderStatusView, String> repository = ViewStateRepository.create(store::get, store::put);

        AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        context.register(PropertiesConfig.class, OccurrentBlockingAnnotationConfiguration.class);
        context.registerBean("pushModel", PushSubscriptionModel.class, () -> pushModel);
        context.registerBean("pushCatchupMarker", CheckpointStorage.class, () -> pushCatchupMarker);
        context.registerBean("positionOrderedReader", PositionOrderedReader.class, () -> parkedReader);
        context.registerBean("cloudEventConverter", CloudEventConverter.class, () -> converter);
        context.registerBean("viewStateRepository", ViewStateRepository.class, () -> repository);
        context.registerBean("readinessProjectionHolder", ReadinessProjectionHolder.class, ReadinessProjectionHolder::new);
        RabbitMqCloudEventSource source = null;
        RabbitMqCloudEventSink sink = null;
        try {
            // Built before the catch-up starts, since its build() makes the liveFeedReady() call and a call made after
            // the catch-up read the store is refused. The wrapper only exists once the context has refreshed, so until
            // then the source answers not ready, exactly as it does while the replay is parked.
            AtomicReference<CatchupThenPushSubscriptionModel> catchupThenPushRef = new AtomicReference<>();
            sink = RabbitMqCloudEventSink.builder(rabbitConnection, resolver).build();
            source = RabbitMqCloudEventSource.builder(rabbitConnection, pushModel, queue)
                    .resolver(resolver)
                    .pollInterval(Duration.ofMillis(50))
                    .readinessSource(id -> {
                        CatchupThenPushSubscriptionModel wrapper = catchupThenPushRef.get();
                        return wrapper != null && wrapper.isReadyForLiveDelivery(id);
                    })
                    .build();

            // Returns immediately. startupMode = BACKGROUND on the projection below is what keeps this from
            // blocking on the replay parkedReader is about to hold open.
            context.refresh();

            assertThat(replayStarted.await(10, TimeUnit.SECONDS))
                    .as("the replay must genuinely be in flight before this test asserts anything about readiness")
                    .isTrue();

            CatchupThenPushSubscriptionModel catchupThenPush = context.getBean(
                    "catchupThenPushSubscriptionModel-" + projectionId, CatchupThenPushSubscriptionModel.class);
            catchupThenPushRef.set(catchupThenPush);
            assertThat(catchupThenPush.isReadyForLiveDelivery(projectionId)).isFalse();

            // Never written to eventStore at all, the same shape as an event only another service's store holds.
            // Nothing here could replay it back if the source lost it. streamid and streamversion are stamped by
            // hand, standing in for whatever store actually owns this stream, since OrderStatusProjection applies
            // OrderPlaced through the metadata-aware handler and EventMetadata.from(...) requires both.
            String orderId = "order-" + UUID.randomUUID();
            OrderPlaced placed = new OrderPlaced(UUID.randomUUID().toString(), orderId, "Widget");
            CloudEvent placedCloudEvent = CloudEventBuilder.from(converter.toCloudEvent(placed))
                    .withExtension("streamid", orderId)
                    .withExtension("streamversion", 1L)
                    .build();
            sink.publish(placedCloudEvent);

            // Long enough for several poll intervals, so this is a genuine "never consumed while not ready"
            // assertion, not a race against the source's own poll cadence.
            Thread.sleep(500);
            assertThat(store).doesNotContainKey(orderId);
            assertThat(distinctEventIdsOnQueue(queue)).contains(placed.eventId());

            releaseReplay.countDown();

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> assertThat(store).containsKey(orderId));
            assertThat(catchupThenPush.isReadyForLiveDelivery(projectionId)).isTrue();
            // Closed before the final queue assertion, deliberately: distinctEventIdsOnQueue's basicGet cannot see
            // a delivery the source is still holding unacked on its own channel, so asserting the queue is empty
            // while the source might still be open cannot tell a genuine ack apart from an ack that silently never
            // happened. Closing first requeues anything the source never acknowledged, which turns "empty" back
            // into a real proof, the same correction RabbitMqDomainEventLevelBrokerExampleTest already applies.
            source.close();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(distinctEventIdsOnQueue(queue)).isEmpty());
        } finally {
            // releaseReplay first, unconditionally. A failed assertion above must not leave the replay thread
            // parked forever, which would leak it past this test method.
            releaseReplay.countDown();
            try {
                if (source != null) {
                    source.close();
                }
            } finally {
                try {
                    if (sink != null) {
                        sink.close();
                    }
                } finally {
                    context.close();
                }
            }
        }
    }

    /** Blocks before yielding a single event, so a replay reading through this never drains on its own. */
    private static final class ParkedUntilReleasedPositionOrderedReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        private final CountDownLatch replayStarted;
        private final CountDownLatch releaseReplay;

        ParkedUntilReleasedPositionOrderedReader(PositionOrderedReader delegate, CountDownLatch replayStarted, CountDownLatch releaseReplay) {
            this.delegate = delegate;
            this.replayStarted = replayStarted;
            this.releaseReplay = releaseReplay;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            replayStarted.countDown();
            try {
                if (!releaseReplay.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to be released");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }

    static class ReadinessProjectionHolder {
        @Projection(id = "order-status-readiness", source = Source.PUSH, startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<OrderStatusProjection.OrderStatusView, OrderEvent, String> projection() {
            return OrderStatusProjection.orderStatusProjection();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(OccurrentProperties.class)
    static class PropertiesConfig {
    }

    static class NoLossProjectionHolder {
        @Projection(id = "order-status-no-loss", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<OrderStatusProjection.OrderStatusView, OrderEvent, String> projection() {
            return OrderStatusProjection.orderStatusProjection();
        }
    }

    static class RestartProjectionHolder {
        @Projection(id = "order-status-restart", source = Source.PUSH)
        org.occurrent.dsl.projection.Projection<OrderStatusProjection.OrderStatusView, OrderEvent, String> projection() {
            return OrderStatusProjection.orderStatusProjection();
        }
    }

    /** Counts how many times a catch-up replay actually reads from the store, so a skipped catch-up is provable. */
    private static final class CountingPositionOrderedReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        private final AtomicInteger replayCount = new AtomicInteger();

        CountingPositionOrderedReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        int replays() {
            return replayCount.get();
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(org.occurrent.filter.Filter filter, org.occurrent.eventstore.api.PositionRange range) {
            replayCount.incrementAndGet();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }
    }
}
