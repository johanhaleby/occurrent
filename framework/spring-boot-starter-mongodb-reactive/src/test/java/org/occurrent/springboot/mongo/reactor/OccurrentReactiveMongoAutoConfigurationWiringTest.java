/*
 *
 *  Copyright 2021 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.occurrent.springboot.mongo.reactor;

import com.mongodb.ConnectionString;
import com.mongodb.reactivestreams.client.MongoClients;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.occurrent.annotation.StreamSubscription;
import org.occurrent.annotation.StreamSubscription.StartPosition;
import org.occurrent.application.service.dcb.TagGenerator;
import org.occurrent.application.service.dcb.annotation.AnnotationTagGenerator;
import org.occurrent.application.service.reactor.ApplicationService;
import org.occurrent.application.service.reactor.dcb.DcbApplicationService;
import org.occurrent.dsl.dcb.reactor.DcbDomainEventQueries;
import org.occurrent.dsl.dcb.reactor.DcbSubscriptions;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.query.reactor.DomainEventQueries;
import org.occurrent.dsl.subscription.reactor.StreamSubscriptions;
import org.occurrent.eventstore.api.dcb.Tag;
import org.occurrent.eventstore.api.reactor.EventStore;
import org.occurrent.eventstore.api.reactor.EventStoreQueries;
import org.occurrent.eventstore.api.reactor.PositionOrderedReader;
import org.occurrent.eventstore.api.reactor.internal.CatchupReadScope;
import org.occurrent.eventstore.api.reactor.internal.CatchupReads;
import org.occurrent.eventstore.mongodb.spring.reactor.CommitRetryingReactiveMongoTransactionManager;
import org.occurrent.eventstore.mongodb.spring.reactor.EventStoreConfig;
import org.occurrent.eventstore.mongodb.spring.reactor.ReactorMongoEventStore;
import org.occurrent.filtermatching.DataFieldReader;
import org.occurrent.filtermatching.jackson.JacksonDataFieldReader;
import org.occurrent.retry.Backoff;
import org.occurrent.subscription.api.reactor.Subscribable;
import org.occurrent.subscription.api.reactor.SubscriptionModel;
import org.occurrent.subscription.push.reactor.PushSubscriptionModel;
import org.occurrent.subscription.reactor.durable.ReactorDurableSubscriptionModel;
import org.occurrent.subscription.synchronous.reactor.SynchronousSubscriptionModel;
import org.occurrent.testsupport.mongodb.ReplicaSetReadyMongoDBContainer;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.data.mongodb.ReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;
import reactor.core.publisher.Mono;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

@Testcontainers
class OccurrentReactiveMongoAutoConfigurationWiringTest {

    @Container
    private static final MongoDBContainer mongoDBContainer =
            ReplicaSetReadyMongoDBContainer.withDefaultVersion().withReuse(true);

    private static ReactiveMongoTemplate mongoTemplate;
    private static ReactiveMongoDatabaseFactory databaseFactory;

    @BeforeAll
    static void connect() {
        ConnectionString connectionString = new ConnectionString(mongoDBContainer.getReplicaSetUrl() + ".events");
        var client = MongoClients.create(connectionString);
        String database = requireNonNull(connectionString.getDatabase());
        databaseFactory = new SimpleReactiveMongoDatabaseFactory(client, database);
        mongoTemplate = new ReactiveMongoTemplate(client, database);
    }


    @Test
    void a_data_field_reader_is_contributed_when_the_jackson_reader_is_on_the_classpath() {
        // The Jackson reader is a test dependency of this module, so the conditional bean is active here. An
        // application opts in the same way, by adding occurrent-common-inmemory-filter-matching-jackson.
        contextRunner().run(context ->
                assertThat(context).getBean(DataFieldReader.class).isInstanceOf(JacksonDataFieldReader.class));
    }

    @Test
    void an_application_supplied_data_field_reader_wins() {
        DataFieldReader own = (cloudEvent, path) -> java.util.Optional.empty();

        contextRunner().withBean(DataFieldReader.class, () -> own).run(context ->
                assertThat(context).getBean(DataFieldReader.class).isSameAs(own));
    }


    @Test
    void no_data_field_reader_bean_exists_and_the_auto_configuration_still_loads_without_the_jackson_reader() {
        // The Jackson artifact is optional, so this proves the auto-configuration class loads and the rest of the
        // context still wires when it is absent, rather than failing on a type it references only inside a bean method.
        contextRunner()
                .withClassLoader(new FilteredClassLoader(JacksonDataFieldReader.class))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(DataFieldReader.class);
                    assertThat(context).hasSingleBean(SynchronousSubscriptionModel.class);
                });
    }

    private ApplicationContextRunner contextRunner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OccurrentReactiveMongoAutoConfiguration.class))
                .withBean(ReactiveMongoDatabaseFactory.class, () -> databaseFactory)
                .withBean(ReactiveMongoTemplate.class, () -> mongoTemplate)
                .withPropertyValues("occurrent.cloud-event-converter.cloud-event-source=urn:occurrent:test");
    }

    @Test
    void a_user_event_store_that_reads_in_position_order_but_does_not_implement_catchup_reads_fails_the_context_at_startup() {
        EventStore userEventStore = mock(EventStore.class, withSettings().extraInterfaces(PositionOrderedReader.class, EventStoreQueries.class));
        when(((PositionOrderedReader) userEventStore).writesPosition()).thenReturn(true);

        contextRunner().withBean(EventStore.class, () -> userEventStore).run(context ->
                assertThat(context).getFailure().rootCause()
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining("CatchupReads"));
    }

    @Test
    void a_user_event_store_that_reads_in_position_order_and_implements_catchup_reads_starts() {
        EventStore userEventStore = mock(EventStore.class, withSettings().extraInterfaces(PositionOrderedReader.class, EventStoreQueries.class, CatchupReads.class));
        when(((PositionOrderedReader) userEventStore).writesPosition()).thenReturn(true);
        opensAScopeWithoutLiveStart((CatchupReads) userEventStore);

        contextRunner().withBean(EventStore.class, () -> userEventStore).run(context ->
                assertThat(context).hasNotFailed());
    }

    @Test
    void a_user_event_store_that_opens_no_scope_fails_the_context_at_startup_and_the_message_names_the_store_and_the_method_to_stub() {
        EventStore userEventStore = mock(EventStore.class, withSettings().extraInterfaces(PositionOrderedReader.class, EventStoreQueries.class, CatchupReads.class));
        when(((PositionOrderedReader) userEventStore).writesPosition()).thenReturn(true);

        contextRunner().withBean(EventStore.class, () -> userEventStore).run(context ->
                assertThat(context).getFailure().rootCause()
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining(userEventStore.getClass().getName())
                        .hasMessageContaining("openCatchupReadScope"));
    }

    // The starter reads the live start of the event store when it creates the store bean, so a mock has to open a scope
    private static void opensAScopeWithoutLiveStart(CatchupReads eventStore) {
        CatchupReadScope scope = mock(CatchupReadScope.class);
        when(scope.liveStart()).thenReturn(null);
        when(scope.close()).thenReturn(Mono.empty());
        when(eventStore.openCatchupReadScope(any())).thenReturn(Mono.just(scope));
    }

    @Test
    void wires_the_stream_beans_by_default_and_no_dcb_beans() {
        contextRunner().run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(EventStore.class);
            assertThat(context).hasSingleBean(ApplicationService.class);
            assertThat(context).hasSingleBean(DomainEventQueries.class);
            assertThat(context).hasSingleBean(StreamSubscriptions.class);
            // Two Subscribable beans now: the asynchronous durable model (@Primary) and the register-only
            // SynchronousSubscriptionModel that backs the synchronous subscription DSL.
            assertThat(context.getBeansOfType(Subscribable.class)).hasSize(2);
            assertThat(context).hasSingleBean(ReactorDurableSubscriptionModel.class);
            assertThat(context).hasSingleBean(SynchronousSubscriptionModel.class);
            assertThat(context).doesNotHaveBean(DcbSubscriptions.class);
            assertThat(context).doesNotHaveBean(DcbDomainEventQueries.class);
        });
    }

    @Test
    void applied_append_store_is_auto_configured_with_bound_properties() {
        contextRunner()
                .withPropertyValues(
                        "occurrent.projection.applied-append.collection=appliedAppends-v2",
                        "occurrent.projection.applied-append.retention=P1D",
                        "occurrent.projection.applied-append.wait-backoff.initial=50ms",
                        "occurrent.projection.applied-append.wait-backoff.max=500ms",
                        "occurrent.projection.applied-append.wait-backoff.multiplier=3.0"
                )
                .run(context -> {
                    assertThat(context).hasSingleBean(AppliedAppendStore.class);
                    AppliedAppendStore store = context.getBean(AppliedAppendStore.class);
                    assertThat(store).isInstanceOf(ReactiveMongoAppliedAppendStore.class);

                    assertThat(getField(store, "collection", String.class)).isEqualTo("appliedAppends-v2");
                    assertThat(getField(store, "retention", Duration.class)).isEqualTo(Duration.ofDays(1));
                    Backoff.Exponential pollBackoff = getField(store, "pollBackoff", Backoff.Exponential.class);
                    assertThat(pollBackoff.initial).isEqualTo(Duration.ofMillis(50));
                    assertThat(pollBackoff.max).isEqualTo(Duration.ofMillis(500));
                    assertThat(pollBackoff.multiplier).isEqualTo(3.0);
                });
    }

    @Test
    void custom_applied_append_store_is_not_replaced() {
        AppliedAppendStore customStore = mock(AppliedAppendStore.class);

        contextRunner()
                .withBean(AppliedAppendStore.class, () -> customStore)
                .run(context -> assertThat(context.getBean(AppliedAppendStore.class)).isSameAs(customStore));
    }

    private static <T> T getField(Object target, String fieldName, Class<T> type) {
        try {
            Field field = target.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            return type.cast(field.get(target));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Could not read field " + fieldName + " from " + target.getClass().getName(), e);
        }
    }

    @Test
    void an_application_supplied_synchronous_subscription_model_keeps_the_durable_subscription_model() {
        // The condition on the durable model steps aside only for the application's own asynchronous model. A
        // SynchronousSubscriptionModel is register-only and is no substitute for it, so declaring one must not silently
        // remove every asynchronous subscription in the application. The starter invites you to declare one, for
        // example to pass a DataFieldReader so a synchronous subscription can filter on a payload field.
        SynchronousSubscriptionModel own = new SynchronousSubscriptionModel();

        contextRunner().withBean(SynchronousSubscriptionModel.class, () -> own).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(SynchronousSubscriptionModel.class)).isSameAs(own);
            assertThat(context).hasSingleBean(ReactorDurableSubscriptionModel.class);
            // @Primary is what keeps a by-type Subscribable injection point on the asynchronous model.
            assertThat(context.getBean(Subscribable.class)).isInstanceOf(ReactorDurableSubscriptionModel.class);
        });
    }

    @Test
    void an_application_supplied_push_subscription_model_keeps_the_durable_subscription_model() {
        // The same defect, reached the more likely way. Upgrading to 0.32.0 asks an application sharing one push sink
        // between projections to declare a PushSubscriptionModel bean per consumer, and PushSubscriptionModel is a
        // RegisteringSubscribable too, so it satisfied the same condition.
        PushSubscriptionModel own = new PushSubscriptionModel();

        contextRunner().withBean(PushSubscriptionModel.class, () -> own).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(ReactorDurableSubscriptionModel.class);
            assertThat(context.getBean(Subscribable.class)).isInstanceOf(ReactorDurableSubscriptionModel.class);
        });
    }

    @Test
    void an_application_supplied_asynchronous_subscription_model_still_replaces_the_durable_one() {
        // The other direction, so the exclusion above cannot be mistaken for turning the condition off. A model that is
        // not register-only is a genuine replacement, and the starter must step aside rather than adding a second
        // asynchronous model beside it.
        //
        // The bean is made primary because the starter also contributes a register-only SynchronousSubscriptionModel,
        // so without that the two Subscribable beans are ambiguous at the subscription DSL's injection point. That is a
        // separate defect, present on the blocking stack in the same shape, and not what this test is about.
        contextRunner()
                .withBean(SubscriptionModel.class, () -> mock(SubscriptionModel.class), beanDefinition -> beanDefinition.setPrimary(true))
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(ReactorDurableSubscriptionModel.class);
                });
    }

    @Test
    void does_not_spread_type_marker_writes_when_the_property_is_unset() {
        contextRunner().run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(EventStoreConfig.class).spreadTypeMarkerWrites).isFalse();
        });
    }

    @Test
    void spreads_type_marker_writes_when_the_property_is_true() {
        contextRunner()
                .withPropertyValues("occurrent.event-store.mongodb.spread-type-marker-writes=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(EventStoreConfig.class).spreadTypeMarkerWrites).isTrue();
                });
    }

    @Test
    void passes_the_dcb_collection_base_name_property_to_the_event_store_config() {
        contextRunner()
                .withPropertyValues(
                        "occurrent.event-store.mongodb.collection=orders_v2",
                        "occurrent.event-store.mongodb.dcb-collection-base-name=orders")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    EventStoreConfig eventStoreConfig = context.getBean(EventStoreConfig.class);

                    assertThat(eventStoreConfig.eventStoreCollectionName).isEqualTo("orders_v2");
                    assertThat(eventStoreConfig.dcbCollectionBaseName).isEqualTo("orders");
                });
    }

    @Test
    void uses_the_event_collection_name_as_the_dcb_collection_base_name_when_the_property_is_unset() {
        contextRunner()
                .withPropertyValues("occurrent.event-store.mongodb.collection=orders_v2")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    EventStoreConfig eventStoreConfig = context.getBean(EventStoreConfig.class);

                    assertThat(eventStoreConfig.dcbCollectionBaseName).isEqualTo("orders_v2");
                });
    }

    @Test
    void wires_the_dcb_dsl_beans_when_the_dcb_capability_is_enabled() {
        contextRunner().withPropertyValues("occurrent.event-store.capabilities=stream,dcb").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(DcbSubscriptions.class);
            assertThat(context).hasSingleBean(DcbDomainEventQueries.class);
        });
    }

    @Test
    void dcb_capability_auto_configures_dcb_application_service_when_tag_generator_exists() {
        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .withBean(TagGenerator.class, () -> tagsForTestEvent())
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DcbApplicationService.class);
                });
    }

    @Test
    void dcb_capability_auto_configures_dcb_application_service_with_annotation_tag_generator_default_when_no_user_tag_generator_is_defined() {
        // dcb-annotation-taggenerator is an optional starter dependency and therefore present on this module's own
        // test classpath, so with no user-defined TagGenerator bean the auto-configured AnnotationTagGenerator kicks
        // in and the DcbApplicationService is created, unlike before this default existed.
        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(DcbApplicationService.class);
                    assertThat(context.getBean(TagGenerator.class)).isInstanceOf(AnnotationTagGenerator.class);
                });
    }

    @Test
    void dcb_capability_auto_configures_dcb_application_service_without_tag_generator_even_when_annotation_tag_generator_module_is_absent() {
        // A global TagGenerator is now optional. A DcbDecider carries the tags for the events it emits, so the service
        // is auto-configured even with no TagGenerator bean and no AnnotationTagGenerator fallback. Decider-less
        // execution with no tagger of any kind fails loudly at append time instead.
        contextRunner()
                .withClassLoader(new FilteredClassLoader(AnnotationTagGenerator.class))
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(TagGenerator.class);
                    assertThat(context).hasSingleBean(DcbApplicationService.class);
                });
    }

    @Test
    void user_defined_tag_generator_takes_precedence_over_the_annotation_tag_generator_default() {
        TagGenerator<TestEvent> userTagGenerator = tagsForTestEvent();

        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .withBean(TagGenerator.class, () -> userTagGenerator)
                .run(context -> assertThat(context.getBean(TagGenerator.class)).isSameAs(userTagGenerator));
    }

    @Test
    void custom_dcb_application_service_is_not_replaced() {
        DcbApplicationService customApplicationService = mock(DcbApplicationService.class);

        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .withBean(TagGenerator.class, () -> tagsForTestEvent())
                .withBean(DcbApplicationService.class, () -> customApplicationService)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DcbApplicationService.class)).isSameAs(customApplicationService);
                });
    }

    private static TagGenerator<TestEvent> tagsForTestEvent() {
        return event -> Set.of(Tag.of("eventId", event.eventId()));
    }

    @Test
    void disabling_the_event_store_removes_the_event_store_beans() {
        contextRunner().withPropertyValues("occurrent.event-store.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(EventStore.class);
            assertThat(context).doesNotHaveBean(ApplicationService.class);
            assertThat(context).doesNotHaveBean(DomainEventQueries.class);
        });
    }

    @Test
    void disabling_subscriptions_removes_the_subscription_beans() {
        contextRunner().withPropertyValues("occurrent.subscription.enabled=false").run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).doesNotHaveBean(StreamSubscriptions.class);
            assertThat(context).doesNotHaveBean(Subscribable.class);
            assertThat(context).doesNotHaveBean(ReactorDurableSubscriptionModel.class);
        });
    }

    @Test
    void the_transaction_manager_the_starter_creates_sends_a_commit_again_when_its_result_is_unknown() {
        contextRunner().run(context ->
                assertThat(context.getBean(ReactiveMongoTransactionManager.class)).isInstanceOf(CommitRetryingReactiveMongoTransactionManager.class));
    }

    @Test
    void the_transaction_manager_method_keeps_the_return_type_it_shipped_with() throws NoSuchMethodException {
        // Compiled callers bind to the method descriptor and subclasses override it, so narrowing the return type to the
        // retrying manager would break both. The bean the method returns is still the retrying one.
        assertThat(OccurrentReactiveMongoAutoConfiguration.class.getMethod("reactiveMongoTransactionManager", ReactiveMongoDatabaseFactory.class).getReturnType())
                .isEqualTo(ReactiveMongoTransactionManager.class);
    }

    @Test
    void a_transaction_manager_defined_by_the_application_replaces_the_one_the_starter_creates() {
        ReactiveMongoTransactionManager own = new ReactiveMongoTransactionManager(databaseFactory);

        contextRunner().withBean(ReactiveMongoTransactionManager.class, () -> own).run(context ->
                assertThat(context.getBean(ReactiveMongoTransactionManager.class)).isSameAs(own));
    }

    @Test
    void a_user_provided_event_store_takes_precedence() {
        // A user override implements the event store, query, and DCB interfaces the same way the real store does, so the
        // query DSL still wires. Mockito bypasses the eager-initializing constructor.
        ReactorMongoEventStore userEventStore = mock(ReactorMongoEventStore.class);
        opensAScopeWithoutLiveStart(userEventStore);
        contextRunner().withBean(ReactorMongoEventStore.class, () -> userEventStore).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(EventStore.class);
            assertThat(context.getBean(EventStore.class)).isSameAs(userEventStore);
        });
    }

    @Test
    void a_stream_subscription_that_replays_history_fails_loud_when_stream_position_is_off() {
        // Stream position is on by default, which makes reactive stream history replay supported. With position
        // explicitly opted out there is no reactive stream history replay path, so a BEGINNING_OF_TIME
        // @StreamSubscription must fail loud rather than silently start live.
        contextRunner()
                .withPropertyValues("occurrent.event-store.stream.position=false")
                .withUserConfiguration(BeginningOfTimeStreamSubscriptionConfiguration.class).run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("does not support reactive stream history replay");
                });
    }

    @Test
    void a_stream_subscription_with_a_specific_start_time_fails_loud_even_when_history_replay_is_supported() {
        // Stream position is on by default, so BEGINNING_OF_TIME would be supported here. A specific start time has
        // no position to map to though, so the reactive stack must fail loud rather than silently replaying all
        // history from position 0, which would ignore the requested start time.
        contextRunner()
                .withUserConfiguration(SpecificTimeStreamSubscriptionConfiguration.class).run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("cannot honor a specific historical start time");
                });
    }

    @Test
    void a_stream_subscription_with_an_explicit_epoch_millis_start_fails_loud() {
        // An epoch-millis start is a specific historical time, same as an ISO8601 one, so it fails loud for the same
        // reason: a wall-clock time has no position to map to.
        contextRunner().withUserConfiguration(EpochMillisStreamSubscriptionConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot honor a specific historical start time");
        });
    }

    @Test
    void a_stream_subscription_that_replays_history_fails_loud_on_a_dcb_only_store() {
        // A DCB-only store writes position too (DCB always does), but it has no STREAM capability, so a
        // @StreamSubscription started from the beginning must fail loud instead of being wrongly treated as
        // stream-catchup-capable. This guards the STREAM-capability gate in occurrentReactorCatchupSubscriptionModel
        // and in streamHistoryReplaySupported(): gating on writesPosition() alone would let this case slip through.
        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=dcb")
                .withUserConfiguration(BeginningOfTimeStreamSubscriptionConfiguration.class).run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure()))
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("does not support reactive stream history replay");
                });
    }

    @Test
    void a_combined_stream_and_dcb_store_starts_a_beginning_of_time_stream_subscription_and_replays_history_without_failing() {
        // With both capabilities on, the reactive stack wires the dual-mode ReactorCatchupSubscriptionModel (see
        // OccurrentReactiveMongoAutoConfiguration#occurrentReactorCatchupSubscriptionModel). A @StreamSubscription
        // carries a StreamSubscriptionFilter, which the routing fix always sends to the stream inner model, so
        // BEGINNING_OF_TIME must replay rather than fail loud like the position-off/specific-time scenarios above.
        contextRunner()
                .withPropertyValues("occurrent.event-store.capabilities=stream,dcb")
                .withUserConfiguration(BeginningOfTimeStreamSubscriptionConfiguration.class).run(context -> {
                    assertThat(context).hasNotFailed();

                    ApplicationService<TestEvent> applicationService = context.getBean(ApplicationService.class);
                    TestEvent historic = new TestEvent(UUID.randomUUID().toString());
                    applicationService.execute(UUID.randomUUID().toString(), events -> List.of(historic)).block();

                    ReplayingListener replayingListener = context.getBean(ReplayingListener.class);
                    await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                            assertThat(replayingListener.received()).contains(historic.eventId()));
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class BeginningOfTimeStreamSubscriptionConfiguration {
        @Bean
        ReplayingListener replayingListener() {
            return new ReplayingListener();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SpecificTimeStreamSubscriptionConfiguration {
        @Bean
        SpecificTimeListener specificTimeListener() {
            return new SpecificTimeListener();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class EpochMillisStreamSubscriptionConfiguration {
        @Bean
        EpochMillisListener epochMillisListener() {
            return new EpochMillisListener();
        }
    }

    static class ReplayingListener {
        private final CopyOnWriteArrayList<String> received = new CopyOnWriteArrayList<>();

        @StreamSubscription(id = "replaying", startAt = StartPosition.BEGINNING_OF_TIME)
        Mono<Void> on(TestEvent event) {
            received.add(event.eventId());
            return Mono.empty();
        }

        List<String> received() {
            return received;
        }
    }

    static class SpecificTimeListener {
        @StreamSubscription(id = "specificTime", startAtISO8601 = "2024-01-01T00:00:00Z")
        Mono<Void> on(TestEvent event) {
            return Mono.empty();
        }
    }

    static class EpochMillisListener {
        @StreamSubscription(id = "epochMillis", startAtTimeEpochMillis = 946684800000L)
        Mono<Void> on(TestEvent event) {
            return Mono.empty();
        }
    }

    record TestEvent(String eventId) {
    }
}
