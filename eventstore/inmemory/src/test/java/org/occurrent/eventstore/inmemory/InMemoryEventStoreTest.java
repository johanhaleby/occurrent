/*
 * Copyright 2020 Johan Haleby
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

package org.occurrent.eventstore.inmemory;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.cloudevents.CloudEvent;
import io.cloudevents.core.builder.CloudEventBuilder;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.occurrent.domain.DomainEvent;
import org.occurrent.domain.NameDefined;
import org.occurrent.domain.NameWasChanged;
import org.occurrent.eventstore.api.DuplicateCloudEventException;
import org.occurrent.eventstore.api.SortBy;
import org.occurrent.eventstore.api.WriteCondition;
import org.occurrent.eventstore.api.WriteConditionNotFulfilledException;
import org.occurrent.eventstore.api.WriteResult;
import org.occurrent.eventstore.api.blocking.EventStore;
import org.occurrent.eventstore.api.blocking.internal.CommitNotification;
import org.occurrent.eventstore.api.dcb.DcbAppendCondition;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.filter.Filter;

import java.io.IOException;
import java.net.URI;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.time.ZoneOffset.UTC;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.occurrent.condition.Condition.eq;
import static org.occurrent.eventstore.api.SortBy.SortDirection.DESCENDING;
import static org.occurrent.filter.Filter.data;
import static org.occurrent.functional.CheckedFunction.unchecked;
import static org.occurrent.time.TimeConversion.toLocalDateTime;

@SuppressWarnings("ConstantConditions")
@DisplayNameGeneration(ReplaceUnderscores.class)
public class InMemoryEventStoreTest {

    private static final URI NAME_SOURCE = URI.create("http://name");
    private ObjectMapper objectMapper;

    @BeforeEach
    void create_object_mapper() {
        objectMapper = new ObjectMapper();
    }

    /**
     * The conformance suite asserts that a store declaring it cannot filter on the data payload rejects
     * {@code Filter.data(..)}, but only the type, since no other store can be held to this wording. The message names
     * the issue tracking the missing feature, so it is worth keeping where it belongs.
     */
    @Test
    void rejecting_a_data_filter_says_how_to_enable_one() {
        InMemoryEventStore eventStore = new InMemoryEventStore();
        // An event has to be there for the filter to be evaluated at all, since a query over nothing never reaches it.
        unconditionallyPersist(eventStore, "name1", new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "name"));

        Throwable thrown = catchThrowable(() -> eventStore.query(data("name", eq("name2"))).forEach(__ -> {
        }));

        assertThat(thrown)
                .isExactlyInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("was not given a DataFieldReader")
                .hasMessageContaining("occurrent-common-inmemory-filter-matching-jackson");
    }

    @Nested
    @DisplayName("duplicates")
    class DuplicateTest {

        @Test
        void writing_events_with_same_id_and_source_to_an_empty_event_stream_throws_duplicate_cloud_event_exception() {
            // Given
            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore();
            LocalDateTime now = LocalDateTime.now();
            String eventId = UUID.randomUUID().toString();

            // When
            DomainEvent event1 = new NameDefined(eventId, now, "name", "John Doe");
            DomainEvent event2 = new NameWasChanged(eventId, now, "name", "Jan Doe");
            Throwable throwable = catchThrowable(() -> unconditionallyPersist(inMemoryEventStore, "name", Stream.of(event1, event2)));

            // Then
            assertThat(throwable)
                    .isExactlyInstanceOf(DuplicateCloudEventException.class)
                    .hasMessage("Duplicate CloudEvent detected with id " + eventId + " and source " + NAME_SOURCE + ".");
        }

        @Test
        void writing_events_with_same_id_and_source_to_an_existing_event_stream_throws_duplicate_cloud_event_exception() {
            // Given
            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore();
            LocalDateTime now = LocalDateTime.now();
            String eventId = UUID.randomUUID().toString();

            unconditionallyPersist(inMemoryEventStore, "name", new NameDefined(eventId, now, "name", "John Doe"));

            // When
            Throwable throwable = catchThrowable(() -> unconditionallyPersist(inMemoryEventStore, "name", new NameWasChanged(eventId, now, "name", "Jan Doe")));

            // Then
            assertThat(throwable)
                    .isExactlyInstanceOf(DuplicateCloudEventException.class)
                    .hasMessage("Duplicate CloudEvent detected with id " + eventId + " and source " + NAME_SOURCE + ".");
        }
    }

    @Nested
    @DisplayName("listener")
    class Listener {

        @Test
        void listener_is_does_not_get_called_with_any_events_when_writing_empty_set_of_events() {
            // Given
            CopyOnWriteArrayList<DomainEvent> events = new CopyOnWriteArrayList<>();

            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore(list -> events.addAll(list.stream().map(deserialize(objectMapper)).toList()));

            // When
            unconditionallyPersist(inMemoryEventStore, "name", Stream.empty());

            // Then
            assertThat(events).isEmpty();
        }

        @Test
        void listener_is_invoked_synchronously_when_the_first_events_are_written_to_a_stream() {
            // Given
            CopyOnWriteArrayList<DomainEvent> events = new CopyOnWriteArrayList<>();

            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore(list -> events.addAll(list.stream().map(deserialize(objectMapper)).toList()));
            LocalDateTime now = LocalDateTime.now();

            DomainEvent event1 = new NameDefined(UUID.randomUUID().toString(), now, "name", "John Doe");
            DomainEvent event2 = new NameWasChanged(UUID.randomUUID().toString(), now.plusHours(1), "name", "Jan Doe");

            // When
            unconditionallyPersist(inMemoryEventStore, "name", Stream.of(event1, event2));

            // Then
            assertThat(events).containsExactly(event1, event2);
        }

        @Test
        void listener_is_invoked_synchronously_when_the_additional_events_are_written_to_a_stream() {
            // Given
            CopyOnWriteArrayList<DomainEvent> events = new CopyOnWriteArrayList<>();

            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore(list -> events.addAll(list.stream().map(deserialize(objectMapper)).toList()));
            LocalDateTime now = LocalDateTime.now();

            DomainEvent event1 = new NameDefined(UUID.randomUUID().toString(), now, "name", "John Doe");
            DomainEvent event2 = new NameWasChanged(UUID.randomUUID().toString(), now.plusHours(1), "name", "Jan Doe");

            unconditionallyPersist(inMemoryEventStore, "name", Stream.of(event1, event2));

            DomainEvent event3 = new NameWasChanged(UUID.randomUUID().toString(), now.plusHours(2), "name", "Jan Doe1");
            DomainEvent event4 = new NameWasChanged(UUID.randomUUID().toString(), now.plusHours(3), "name", "Jan Doe2");

            // When
            unconditionallyPersist(inMemoryEventStore, "name", Stream.of(event3, event4));

            // Then
            assertThat(events).containsExactly(event1, event2, event3, event4);
        }
    }

    @Nested
    @Timeout(30)
    @DisplayName("listener delivery when commits contend")
    class ListenerDeliveryWhenCommitsContend {
        private ExecutorService executor;

        @BeforeEach
        void create_executor() {
            executor = Executors.newCachedThreadPool();
        }

        @AfterEach
        void shutdown_executor() {
            executor.shutdownNow();
        }

        @Test
        void a_write_to_the_same_stream_returns_while_the_listener_is_still_busy_with_the_earlier_commit() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(STREAM_WRITE, STREAM_WRITE_ON_ANY_VERSION);

            // Then
            assertThat(run.secondCommitOutcome()).isNull();
        }

        @Test
        void a_write_to_the_same_stream_is_delivered_after_the_earlier_commit_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(STREAM_WRITE, STREAM_WRITE_ON_ANY_VERSION);

            // Then
            assertThat(run.listener().delivered).containsExactly("e1", "e2");
        }

        @Test
        void a_write_to_another_stream_is_delivered_after_the_earlier_stream_write_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(STREAM_WRITE, STREAM_WRITE_TO_ANOTHER_STREAM);

            // Then
            assertReturnedFirstAndWasDeliveredSecond(run);
        }

        @Test
        void an_unconditional_dcb_append_is_delivered_after_the_earlier_unconditional_dcb_append_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(DCB_APPEND, DCB_APPEND);

            // Then
            assertReturnedFirstAndWasDeliveredSecond(run);
        }

        @Test
        void a_conditional_dcb_append_is_delivered_after_the_earlier_conditional_dcb_append_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(DCB_CONDITIONAL_APPEND, DCB_CONDITIONAL_APPEND);

            // Then
            assertReturnedFirstAndWasDeliveredSecond(run);
        }

        @Test
        void a_dcb_append_is_delivered_after_the_earlier_stream_write_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(STREAM_WRITE, DCB_APPEND);

            // Then
            assertReturnedFirstAndWasDeliveredSecond(run);
        }

        @Test
        void a_stream_write_is_delivered_after_the_earlier_dcb_append_even_though_it_returned_first() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(DCB_APPEND, STREAM_WRITE);

            // Then
            assertReturnedFirstAndWasDeliveredSecond(run);
        }

        private static void assertReturnedFirstAndWasDeliveredSecond(GatedRun run) {
            assertAll(
                    () -> assertThat(run.secondCommitOutcome()).isNull(),
                    () -> assertThat(run.listener().delivered).containsExactly("e1", "e2")
            );
        }

        @Test
        void the_listener_is_never_called_by_two_threads_at_once() throws Exception {
            // When
            GatedRun run = commitWhileTheFirstDeliveryIsParked(STREAM_WRITE, STREAM_WRITE_ON_ANY_VERSION);

            // Then
            assertThat(run.listener().mostCallsInsideAtOnce.get()).isEqualTo(1);
        }

        @Test
        void an_announcement_reaches_the_listener_at_once_on_the_announcing_thread_while_a_delivery_is_parked() throws Exception {
            // Given
            GatedListener listener = new GatedListener("e1");
            InMemoryEventStore store = new InMemoryEventStore(listener);
            CloudEvent e1 = event("e1");
            Future<?> firstCommit = executor.submit(() -> STREAM_WRITE.commit(store, e1));
            List<Thread> announcingThreads;
            try {
                assertThat(listener.parked.await(10, SECONDS)).as("the first delivery parks").isTrue();

                // When
                store.announceToListener();
                announcingThreads = List.copyOf(listener.announcementThreads);
            } finally {
                listener.release();
                firstCommit.get(10, SECONDS);
            }

            // Then
            assertThat(announcingThreads).containsExactly(Thread.currentThread());
        }

        private GatedRun commitWhileTheFirstDeliveryIsParked(StoreCommit first, StoreCommit second) throws Exception {
            GatedListener listener = new GatedListener("e1");
            InMemoryEventStore store = new InMemoryEventStore(listener);
            CloudEvent e1 = event("e1");
            CloudEvent e2 = event("e2");
            Future<?> firstCommit = executor.submit(() -> first.commit(store, e1));
            Throwable secondCommitOutcome;
            try {
                assertThat(listener.parked.await(10, SECONDS)).as("the first delivery parks").isTrue();
                Future<?> secondCommit = executor.submit(() -> second.commit(store, e2));
                secondCommitOutcome = catchThrowable(() -> secondCommit.get(10, SECONDS));
            } finally {
                listener.release();
                firstCommit.get(10, SECONDS);
            }
            return new GatedRun(listener, secondCommitOutcome);
        }
    }

    @Nested
    @Timeout(30)
    @DisplayName("listener writing to the store it listens to")
    class ListenerWritingToTheStoreItListensTo {

        @Test
        void a_dcb_append_the_listener_makes_is_delivered_once_after_the_call_that_made_it_has_returned() {
            // Given
            List<String> markers = new CopyOnWriteArrayList<>();
            InMemoryEventStore store = storeWhoseListenerCommitsE2WhenGivenE1(DCB_APPEND, markers);

            // When
            STREAM_WRITE.commit(store, event("e1"));

            // Then
            assertThat(markers).containsExactly("start e1", "end e1", "start e2", "end e2");
        }

        @Test
        void a_stream_write_the_listener_makes_is_delivered_once_after_the_call_that_made_it_has_returned() {
            // Given
            List<String> markers = new CopyOnWriteArrayList<>();
            InMemoryEventStore store = storeWhoseListenerCommitsE2WhenGivenE1(STREAM_WRITE, markers);

            // When
            STREAM_WRITE.commit(store, event("e1"));

            // Then
            assertThat(markers).containsExactly("start e1", "end e1", "start e2", "end e2");
        }

        @Test
        void a_dcb_append_the_listener_makes_is_stored() {
            // Given
            InMemoryEventStore store = storeWhoseListenerCommitsE2WhenGivenE1(DCB_APPEND, new CopyOnWriteArrayList<>());

            // When
            STREAM_WRITE.commit(store, event("e1"));

            // Then
            assertThat(store.query(Filter.all()).map(CloudEvent::getId)).containsExactlyInAnyOrder("e1", "e2");
        }

        @Test
        void a_stream_write_the_listener_makes_is_stored() {
            // Given
            InMemoryEventStore store = storeWhoseListenerCommitsE2WhenGivenE1(STREAM_WRITE, new CopyOnWriteArrayList<>());

            // When
            STREAM_WRITE.commit(store, event("e1"));

            // Then
            assertThat(store.query(Filter.all()).map(CloudEvent::getId)).containsExactlyInAnyOrder("e1", "e2");
        }

        private InMemoryEventStore storeWhoseListenerCommitsE2WhenGivenE1(StoreCommit reentrantCommit, List<String> markers) {
            CloudEvent e2 = event("e2");
            AtomicReference<InMemoryEventStore> store = new AtomicReference<>();
            store.set(new InMemoryEventStore(events -> {
                String ids = events.stream().map(CloudEvent::getId).collect(Collectors.joining(","));
                markers.add("start " + ids);
                if (ids.equals("e1")) {
                    reentrantCommit.commit(store.get(), e2);
                }
                markers.add("end " + ids);
            }));
            return store.get();
        }
    }

    @Nested
    @Timeout(30)
    @DisplayName("listener on an uncontended store")
    class ListenerOnAnUncontendedStore {

        @Test
        void a_stream_write_whose_listener_throws_throws_the_listeners_exception() {
            assertCommitThrowsTheListenersException(STREAM_WRITE);
        }

        @Test
        void a_dcb_append_whose_listener_throws_throws_the_listeners_exception() {
            assertCommitThrowsTheListenersException(DCB_APPEND);
        }

        @Test
        void a_stream_write_whose_condition_fails_calls_the_listener_for_nothing() {
            assertRejectedCommitCallsTheListenerForNothing(store -> store.write("s", WriteCondition.streamVersionEq(0), List.of(event("e3"))));
        }

        @Test
        void a_dcb_append_whose_condition_fails_calls_the_listener_for_nothing() {
            assertRejectedCommitCallsTheListenerForNothing(store -> store.append(List.of(event("e3")), DcbAppendCondition.failIfEventsMatch(DcbCriteria.types(EVENT_TYPE))));
        }

        @Test
        void an_empty_dcb_append_calls_the_listener_for_nothing() {
            assertRejectedCommitCallsTheListenerForNothing(store -> store.append(List.of()));
        }

        @Test
        void a_commit_made_after_the_listener_threw_an_undeclared_checked_exception_is_still_delivered() {
            // Given a listener that throws a checked exception, without declaring it, on the first commit
            List<String> delivered = new CopyOnWriteArrayList<>();
            InMemoryEventStore store = new InMemoryEventStore(events -> events.forEach(e -> {
                if (e.getId().equals("e1")) {
                    throw sneakyThrow(new IOException("listener boom"));
                }
                delivered.add(e.getId());
            }));
            // Whether the first write passes the exception on is not what this test is about
            catchThrowable(() -> STREAM_WRITE.commit(store, event("e1")));

            // When
            Throwable thrownByLaterWrite = catchThrowable(() -> STREAM_WRITE.commit(store, event("e2")));

            // Then
            assertAll(
                    () -> assertThat(thrownByLaterWrite).as("the later write returns normally").isNull(),
                    () -> assertThat(delivered).as("events delivered to the listener after it threw").containsExactly("e2")
            );
        }

        @SuppressWarnings("unchecked")
        private static <T extends Throwable> RuntimeException sneakyThrow(Throwable throwable) throws T {
            throw (T) throwable;
        }

        private static void assertCommitThrowsTheListenersException(StoreCommit commit) {
            // Given
            RuntimeException listenerFailure = new IllegalStateException("listener boom");
            InMemoryEventStore store = new InMemoryEventStore(events -> {
                throw listenerFailure;
            });

            // When
            Throwable thrown = catchThrowable(() -> commit.commit(store, event("e1")));

            // Then
            assertThat(thrown).isSameAs(listenerFailure);
        }

        private static void assertRejectedCommitCallsTheListenerForNothing(Consumer<InMemoryEventStore> rejectedCommit) {
            // Given
            List<String> delivered = new CopyOnWriteArrayList<>();
            InMemoryEventStore store = new InMemoryEventStore(events -> events.forEach(e -> delivered.add(e.getId())));
            STREAM_WRITE.commit(store, event("e1"));
            DCB_APPEND.commit(store, event("e2"));
            delivered.clear();

            // When
            Throwable thrown = catchThrowable(() -> rejectedCommit.accept(store));

            // Then
            assertAll(
                    () -> assertThat(thrown).isNotNull(),
                    () -> assertThat(delivered).isEmpty()
            );
        }
    }

    @Nested
    @DisplayName("write condition")
    class WriteConditionTest {

        @Test
        void a_second_write_to_the_same_stream_on_the_condition_that_it_is_empty_throws_write_condition_not_fulfilled_and_leaves_the_stream_with_the_first_event() {
            // Given
            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore();
            LocalDateTime now = LocalDateTime.now();
            DomainEvent event1 = new NameDefined(UUID.randomUUID().toString(), now, "name", "John Doe");
            DomainEvent event2 = new NameWasChanged(UUID.randomUUID().toString(), now.plusHours(1), "name", "Jan Doe");
            conditionallyPersist(inMemoryEventStore, "name", WriteCondition.streamVersionEq(0), Stream.of(event1));

            // When
            Throwable throwable = catchThrowable(() -> conditionallyPersist(inMemoryEventStore, "name", WriteCondition.streamVersionEq(0), Stream.of(event2)));

            // Then
            assertThat(throwable).isExactlyInstanceOf(WriteConditionNotFulfilledException.class);
            assertThat(inMemoryEventStore.read("name").events().map(CloudEvent::getId)).containsExactly(event1.eventId());
        }

        @Test
        void a_write_whose_listener_throws_has_stored_the_event_so_writing_it_again_on_the_same_condition_throws_write_condition_not_fulfilled() {
            // Given
            RuntimeException listenerFailure = new IllegalStateException("listener boom");
            InMemoryEventStore inMemoryEventStore = new InMemoryEventStore(events -> {
                throw listenerFailure;
            });
            DomainEvent event = new NameDefined(UUID.randomUUID().toString(), LocalDateTime.now(), "name", "John Doe");

            // When
            Throwable firstWrite = catchThrowable(() -> conditionallyPersist(inMemoryEventStore, "name", WriteCondition.streamVersionEq(0), Stream.of(event)));
            Throwable secondWrite = catchThrowable(() -> conditionallyPersist(inMemoryEventStore, "name", WriteCondition.streamVersionEq(0), Stream.of(event)));

            // Then
            assertThat(firstWrite).isSameAs(listenerFailure);
            assertThat(secondWrite).isExactlyInstanceOf(WriteConditionNotFulfilledException.class);
            assertThat(inMemoryEventStore.read("name").events().map(CloudEvent::getId)).containsExactly(event.eventId());
        }
    }

    // The suites below are not covered by the TCK's query and operations conformance suites (which assert
    // in-memory-specific behavior, or exercise attributes/edge cases the suites don't touch), so they stay.

    @Nested
    @DisplayName("concurrent queries")
    class ConcurrentQueriesTest {
        private InMemoryEventStore inMemoryEventStore;

        @BeforeEach
        void create_event_store() {
            inMemoryEventStore = new InMemoryEventStore();
        }

        @Test
        void query_consumed_concurrently_with_writes_to_new_streams_does_not_throw_and_returns_consistent_result() throws Exception {
            // Given
            LocalDateTime now = LocalDateTime.now();
            int numberOfWrites = 500;
            CountDownLatch writerStarted = new CountDownLatch(1);
            AtomicReference<Throwable> readerFailure = new AtomicReference<>();
            ExecutorService executor = Executors.newSingleThreadExecutor();

            // When
            Future<?> writer = executor.submit(() -> {
                writerStarted.countDown();
                for (int i = 0; i < numberOfWrites; i++) {
                    NameDefined nameDefined = new NameDefined(UUID.randomUUID().toString(), now.plusSeconds(i), "name" + i, "name" + i);
                    unconditionallyPersist(inMemoryEventStore, "stream" + i, nameDefined);
                }
            });

            // Consume the lazily evaluated query stream (sort/skip/limit happen on the terminal operation)
            // while the writer keeps structurally modifying the backing map.
            assertThat(writerStarted.await(10, TimeUnit.SECONDS)).as("Writer thread should start within 10 seconds").isTrue();
            while (!writer.isDone()) {
                try {
                    List<CloudEvent> result = inMemoryEventStore.query(Filter.all(), 0, Integer.MAX_VALUE, SortBy.natural(DESCENDING)).collect(Collectors.toList());
                    // The snapshot must be internally consistent: no duplicate events from an in-flight write.
                    assertThat(result).doesNotHaveDuplicates();
                } catch (Throwable t) {
                    readerFailure.set(t);
                    break;
                }
            }

            writer.get(60, TimeUnit.SECONDS);
            executor.shutdownNow();

            // Then
            assertThat(readerFailure.get()).as("Concurrent query must not fail while writes happen").isNull();
            List<CloudEvent> finalResult = inMemoryEventStore.query(Filter.all(), 0, Integer.MAX_VALUE, SortBy.natural(DESCENDING)).collect(Collectors.toList());
            assertThat(finalResult).hasSize(numberOfWrites);
        }
    }

    @FunctionalInterface
    interface StoreCommit {
        void commit(InMemoryEventStore store, CloudEvent event);
    }

    private static final String EVENT_TYPE = "name-defined";

    private static final StoreCommit STREAM_WRITE = (store, event) -> store.write("s", List.of(event));
    private static final StoreCommit STREAM_WRITE_ON_ANY_VERSION = (store, event) -> store.write("s", WriteCondition.anyStreamVersion(), List.of(event));
    private static final StoreCommit STREAM_WRITE_TO_ANOTHER_STREAM = (store, event) -> store.write("t", WriteCondition.anyStreamVersion(), List.of(event));
    private static final StoreCommit DCB_APPEND = (store, event) -> store.append(List.of(event));
    private static final StoreCommit DCB_CONDITIONAL_APPEND = (store, event) -> store.append(List.of(event), DcbAppendCondition.failIfEventsMatch(DcbCriteria.types("never-written")));

    private static CloudEvent event(String id) {
        return CloudEventBuilder.v1()
                .withId(id)
                .withSource(NAME_SOURCE)
                .withType(EVENT_TYPE)
                .withTime(OffsetDateTime.of(2026, 1, 1, 0, 0, 0, 0, UTC))
                .withData("{}".getBytes(UTF_8))
                .build();
    }

    // Parks the call that delivers the gated event until released, and records each event once its call goes on
    private static final class GatedListener implements Consumer<List<CloudEvent>> {
        private final String gatedEventId;
        private final CountDownLatch parked = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private final List<String> delivered = new CopyOnWriteArrayList<>();
        private final List<Thread> announcementThreads = new CopyOnWriteArrayList<>();
        private final AtomicInteger callsInside = new AtomicInteger();
        private final AtomicInteger mostCallsInsideAtOnce = new AtomicInteger();

        private GatedListener(String gatedEventId) {
            this.gatedEventId = gatedEventId;
        }

        @Override
        public void accept(List<CloudEvent> events) {
            mostCallsInsideAtOnce.accumulateAndGet(callsInside.incrementAndGet(), Math::max);
            try {
                if (events instanceof CommitNotification notification && notification.isAnnouncement()) {
                    announcementThreads.add(Thread.currentThread());
                    return;
                }
                if (events.stream().anyMatch(e -> e.getId().equals(gatedEventId))) {
                    parked.countDown();
                    awaitRelease();
                }
                events.forEach(e -> delivered.add(e.getId()));
            } finally {
                callsInside.decrementAndGet();
            }
        }

        private void awaitRelease() {
            try {
                released.await(10, SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        private void release() {
            released.countDown();
        }
    }

    private record GatedRun(GatedListener listener, Throwable secondCommitOutcome) {
    }

    private void unconditionallyPersist(EventStore inMemoryEventStore, String eventStreamId, DomainEvent event) {
        unconditionallyPersist(inMemoryEventStore, eventStreamId, Stream.of(event));
    }

    private void unconditionallyPersist(EventStore inMemoryEventStore, String eventStreamId, List<DomainEvent> events) {
        unconditionallyPersist(inMemoryEventStore, eventStreamId, events.stream());
    }

    private WriteResult unconditionallyPersist(EventStore inMemoryEventStore, String eventStreamId, Stream<DomainEvent> events) {
        return inMemoryEventStore.write(eventStreamId, events.map(convertDomainEventToCloudEvent(objectMapper)).collect(Collectors.toList()));
    }

    private WriteResult conditionallyPersist(EventStore inMemoryEventStore, String eventStreamId, WriteCondition writeCondition, Stream<DomainEvent> events) {
        return inMemoryEventStore.write(eventStreamId, writeCondition, events.map(convertDomainEventToCloudEvent(objectMapper)).collect(Collectors.toList()));
    }

    private static Function<DomainEvent, CloudEvent> convertDomainEventToCloudEvent(ObjectMapper objectMapper) {
        return e -> CloudEventBuilder.v1()
                .withId(e.eventId())
                .withSource(NAME_SOURCE)
                .withType(e.getClass().getName())
                .withTime(toLocalDateTime(e.timestamp()).atOffset(UTC))
                .withSubject(e.name())
                .withData(unchecked(objectMapper::writeValueAsBytes).apply(e))
                .build();
    }

    private Function<CloudEvent, DomainEvent> deserialize(ObjectMapper objectMapper) {
        return cloudEvent -> {
            try {
                return (DomainEvent) objectMapper.readValue(cloudEvent.getData().toBytes(), Class.forName(cloudEvent.getType()));
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        };
    }
}
