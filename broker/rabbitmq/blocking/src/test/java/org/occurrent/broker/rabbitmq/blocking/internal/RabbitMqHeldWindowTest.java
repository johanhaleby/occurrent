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

package org.occurrent.broker.rabbitmq.blocking.internal;

import com.rabbitmq.client.AMQP.BasicProperties;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.Delivery;
import com.rabbitmq.client.Envelope;
import com.rabbitmq.client.ShutdownSignalException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.occurrent.broker.rabbitmq.blocking.RabbitMqSourceException;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

/**
 * {@link RabbitMqHeldWindow#returnHeld(Runnable, java.util.function.LongConsumer, java.util.function.LongConsumer)} in
 * isolation, with no real {@code Channel} or broker behind it. A return whose nack was not sent, which a
 * {@code ShutdownSignalException} from a closed channel shows, must never drop the tag it was for, and must not let a
 * later tag in the same pass jump ahead of the one that just failed.
 * Any other failure may have come after the nack was sent and must not put the tag back, since a second nack closes
 * the channel. The poll stops the source for it instead, and closing the channel puts the delivery back on the queue.
 */
class RabbitMqHeldWindowTest {

    private final RabbitMqDeliveryWorker worker = new RabbitMqDeliveryWorker("held-window-test", "queue", LoggerFactory.getLogger(RabbitMqHeldWindowTest.class));
    private RabbitMqHeldWindow window;

    @BeforeEach
    void createWindow() {
        window = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), () -> 0, Duration.ofSeconds(10),
                RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, () -> 0, delivery -> RabbitMqHeldWindow.Outcome.TERMINAL, (delivery, deliveryCount) -> {
        });
    }

    @AfterEach
    void stopWorker() {
        worker.stop(Duration.ofSeconds(5));
    }

    @Test
    void returns_the_tags_in_the_order_they_were_queued_and_a_failed_one_through_the_failure_redelivery() {
        List<String> returned = new CopyOnWriteArrayList<>();
        window.returnLater(1L, false);
        window.returnLater(2L, true);
        window.returnLater(3L, false);

        window.returnHeld(() -> { }, tag -> returned.add("redeliver " + tag), tag -> returned.add("redeliverFailure " + tag));

        assertThat(returned).containsExactly("redeliver 1", "redeliverFailure 2", "redeliver 3");
    }

    /**
     * A nack that was never sent leaves the broker waiting on the tag, and at the default {@code prefetchCount} of
     * one it sends the consumer nothing further until the tag is answered. {@code ShutdownSignalException} is what
     * the channel throws when it is already closing, before anything went out.
     */
    @Test
    void a_return_on_a_closed_channel_puts_the_tag_back_at_the_front_and_stops_the_rest_of_the_pass() {
        AtomicInteger attempts = new AtomicInteger();
        List<Long> returned = new CopyOnWriteArrayList<>();
        ShutdownSignalException shutdown = new ShutdownSignalException(false, false, null, null);
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        Throwable thrown = catchThrowable(() -> window.returnHeld(() -> { }, tag -> {
            attempts.incrementAndGet();
            if (tag == 1L) {
                throw shutdown;
            }
            returned.add(tag);
        }, returned::add));

        assertThat(thrown).isSameAs(shutdown);
        // The pass stops at the attempt that failed rather than moving on to tag 2, which would
        // reorder a later tag ahead of one still waiting to be returned.
        assertThat(attempts.get()).isEqualTo(1);
        assertThat(returned).isEmpty();
        // Tag 1 is back at the front, ahead of tag 2, which this pass never got to.
        assertThat(returnedByTheNextPass()).containsExactly(1L, 2L);
    }

    /**
     * {@code basicNack} declares {@code IOException}, and a {@code MetricsCollector} written in Kotlin can throw one
     * after the frame was written, which the return wraps in {@link RabbitMqSourceException} like any other.
     */
    @Test
    void a_return_that_fails_with_an_io_exception_that_may_have_followed_the_nack_does_not_put_the_tag_back() {
        RabbitMqSourceException failure = new RabbitMqSourceException("Failed to negatively acknowledge delivery tag 1",
                new IOException("thrown by a metrics collector after the nack was written"));
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        Throwable thrown = catchThrowable(() -> window.returnHeld(() -> { }, tag -> {
            if (tag == 1L) {
                throw failure;
            }
        }, tag -> { }));

        assertThat(thrown).isSameAs(failure);
        assertThat(returnedByTheNextPass()).containsExactly(2L);
    }

    /**
     * Anything else may come from an application's {@code TrafficListener} before the nack is written or from its
     * {@code MetricsCollector} after. Nacking the same tag a second time makes the broker close the channel, so the
     * failure is rethrown and the tag is not put back, which leaves only the tag this pass never got to.
     */
    @Test
    void a_return_that_fails_with_an_error_that_may_have_followed_the_nack_does_not_put_the_tag_back() {
        List<Long> returned = new CopyOnWriteArrayList<>();
        StackOverflowError error = new StackOverflowError("a metrics collector that recursed");
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        Throwable thrown = catchThrowable(() -> window.returnHeld(() -> { }, tag -> {
            if (tag == 1L) {
                throw error;
            }
            returned.add(tag);
        }, returned::add));

        assertThat(thrown).isSameAs(error);
        assertThat(returned).isEmpty();
        assertThat(returnedByTheNextPass()).containsExactly(2L);
    }

    @Test
    void a_return_that_fails_with_a_runtime_exception_that_may_have_followed_the_nack_does_not_put_the_tag_back() {
        IllegalStateException failure = new IllegalStateException("a traffic listener or a metrics collector that threw");
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        Throwable thrown = catchThrowable(() -> window.returnHeld(() -> { }, tag -> {
            if (tag == 1L) {
                throw failure;
            }
        }, tag -> { }));

        assertThat(thrown).isSameAs(failure);
        assertThat(returnedByTheNextPass()).containsExactly(2L);
    }

    @Test
    void a_tag_that_failed_once_is_returned_on_the_next_pass() {
        AtomicInteger attempts = new AtomicInteger();
        List<Long> returned = new CopyOnWriteArrayList<>();
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        Throwable thrown = catchThrowable(() -> window.returnHeld(() -> { }, tag -> {
            if (attempts.getAndIncrement() == 0) {
                throw new ShutdownSignalException(false, false, null, null);
            }
            returned.add(tag);
        }, returned::add));
        assertThat(thrown).isInstanceOf(ShutdownSignalException.class);

        // The next poll's own call to this same method, once a recovery has opened the channel again.
        window.returnHeld(() -> { }, returned::add, returned::add);

        assertThat(returned).containsExactly(1L, 2L);
        assertThat(returnedByTheNextPass()).isEmpty();
    }

    @Test
    void a_tag_added_while_the_pass_is_running_is_not_returned_until_the_next_pass() {
        List<Long> returned = new CopyOnWriteArrayList<>();
        window.returnLater(1L, false);

        window.returnHeld(() -> { }, tag -> {
            returned.add(tag);
            // A redelivery this return itself triggers, landing back on the same consumer and being held again
            // before this pass has finished: the exact race the snapshot count exists for.
            window.returnLater(2L, false);
        }, returned::add);

        assertThat(returned).containsExactly(1L);
        // The snapshot at entry was 1 tag, so the loop already ran its one iteration and stopped, leaving the
        // tag added mid-pass for the next poll to pick up instead of nacking it in the same pass.
        assertThat(returnedByTheNextPass()).containsExactly(2L);
    }

    /**
     * The source reads its connection-drop count in that step, so every tag a pass returns was held before the read.
     */
    @Test
    void a_tag_added_by_the_step_after_the_snapshot_is_not_returned_in_that_pass() {
        List<Long> returned = new CopyOnWriteArrayList<>();
        window.returnLater(1L, false);

        window.returnHeld(() -> window.returnLater(2L, false), returned::add, returned::add);

        assertThat(returned).containsExactly(1L);
        assertThat(returnedByTheNextPass()).containsExactly(2L);
    }

    @Test
    void the_step_after_the_snapshot_runs_once_before_the_first_return() {
        List<String> order = new CopyOnWriteArrayList<>();
        window.returnLater(1L, false);
        window.returnLater(2L, false);

        window.returnHeld(() -> order.add("after snapshot"), tag -> order.add("returned " + tag), tag -> order.add("returned " + tag));

        assertThat(order).containsExactly("after snapshot", "returned 1", "returned 2");
    }

    @Test
    void a_delivery_that_arrives_while_the_window_drains_waits_behind_the_one_the_drain_held() throws Exception {
        List<Long> handled = new CopyOnWriteArrayList<>();
        AtomicInteger e1Attempts = new AtomicInteger();
        AtomicInteger e2Attempts = new AtomicInteger();
        CountDownLatch e1RetryEntered = new CountDownLatch(1);
        CountDownLatch releaseE1Retry = new CountDownLatch(1);
        RabbitMqHeldWindow drained = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), () -> 0,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, System::nanoTime, delivery -> {
            long tag = delivery.tag();
            handled.add(tag);
            if (tag == 1) {
                if (e1Attempts.incrementAndGet() == 1) {
                    return RabbitMqHeldWindow.Outcome.FAILED;
                }
                e1RetryEntered.countDown();
                awaitLatch(releaseE1Retry);
            }
            if (tag == 2 && e2Attempts.incrementAndGet() == 1) {
                return RabbitMqHeldWindow.Outcome.HELD;
            }
            return RabbitMqHeldWindow.Outcome.TERMINAL;
        }, (delivery, deliveryCount) -> {
        });
        Consumer consumer = drained.consumer(tag -> {
        });
        deliver(consumer, 1);
        deliver(consumer, 2);
        deliver(consumer, 3);
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        assertThat(handled).as("handled with e1 held").containsExactly(1L);

        drained.reconcile();
        assertThat(e1RetryEntered.await(5, TimeUnit.SECONDS)).as("e1 offered again").isTrue();
        deliver(consumer, 4);
        releaseE1Retry.countDown();
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        assertThat(handled).as("handled with e2 held by the drain").containsExactly(1L, 1L, 2L);

        drained.reconcile();
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        assertThat(handled).as("handled once e2 succeeded").containsExactly(1L, 1L, 2L, 2L, 3L, 4L);
    }

    @Test
    void a_retry_named_by_the_handler_runs_on_every_later_poll_instead_of_the_handler_and_only_for_that_delivery() throws Exception {
        List<String> calls = new CopyOnWriteArrayList<>();
        AtomicInteger retries = new AtomicInteger();
        AtomicReference<RabbitMqHeldWindow> named = new AtomicReference<>();
        named.set(new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), () -> 0,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, System::nanoTime, delivery -> {
            calls.add("handle " + delivery.tag());
            if (delivery.tag() != 1) {
                return RabbitMqHeldWindow.Outcome.TERMINAL;
            }
            named.get().retryWith(delivery, retried -> {
                calls.add("retry " + retried.tag());
                return retries.incrementAndGet() == 1 ? RabbitMqHeldWindow.Outcome.FAILED : RabbitMqHeldWindow.Outcome.TERMINAL;
            });
            return RabbitMqHeldWindow.Outcome.FAILED;
        }, (delivery, deliveryCount) -> {
        }));
        Consumer consumer = named.get().consumer(tag -> {
        });
        deliver(consumer, 1);
        deliver(consumer, 2);
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        named.get().reconcile();
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        named.get().reconcile();
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        assertThat(calls).containsExactly("handle 1", "retry 1", "retry 1", "handle 2");
    }

    @Test
    void ten_thousand_deliveries_behind_a_held_head_are_each_handled_once_and_compared_at_most_once_each_when_the_head_succeeds() {
        int behindTheHead = 10_000;
        Map<Long, AtomicInteger> handledPerTag = new ConcurrentHashMap<>();
        AtomicLong comparisons = new AtomicLong();
        AtomicInteger headAttempts = new AtomicInteger();
        // A constant clock, since a comparison of two deliveries received at different times stops before their Delivery
        RabbitMqHeldWindow drained = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), () -> 0,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, () -> 0, delivery -> {
            handledPerTag.computeIfAbsent(delivery.tag(), tag -> new AtomicInteger()).incrementAndGet();
            return delivery.tag() == 1 && headAttempts.incrementAndGet() == 1 ? RabbitMqHeldWindow.Outcome.FAILED : RabbitMqHeldWindow.Outcome.TERMINAL;
        }, (delivery, deliveryCount) -> {
        });
        long started = System.nanoTime();
        for (long tag = 1; tag <= behindTheHead + 1; tag++) {
            drained.submit("consumer-1", new ComparisonCountingDelivery(tag, comparisons));
        }
        await().atMost(Duration.ofSeconds(30)).until(worker::isIdle);
        assertThat(handledPerTag).as("handled with the head held").containsOnlyKeys(1L);

        drained.reconcile();
        await().atMost(Duration.ofSeconds(30)).until(worker::isIdle);

        assertThat(handledPerTag).as("tags handled").hasSize(behindTheHead + 1);
        assertThat(handledPerTag.get(1L)).as("attempts at the head").hasValue(2);
        assertThat(handledPerTag.entrySet()).as("attempts at each delivery behind the head")
                .filteredOn(entry -> entry.getKey() != 1L).allSatisfy(entry -> assertThat(entry.getValue()).hasValue(1));
        assertThat(comparisons.get()).as("deliveries compared with each other").isLessThanOrEqualTo(behindTheHead);
        assertThat(Duration.ofNanos(System.nanoTime() - started)).as("time to hold and drain them").isLessThan(Duration.ofSeconds(20));
    }

    @Test
    void a_window_held_with_two_live_consumers_goes_back_only_once_both_have_ended_and_then_in_tag_order() throws Exception {
        List<String> returned = new CopyOnWriteArrayList<>();
        RabbitMqHeldWindow twoConsumers = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), () -> 0,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, System::nanoTime,
                delivery -> delivery.tag() == 1 ? RabbitMqHeldWindow.Outcome.FAILED : RabbitMqHeldWindow.Outcome.TERMINAL, (delivery, deliveryCount) -> {
        });
        Consumer consumer = twoConsumers.consumer(tag -> {
        });
        twoConsumers.registered("consumer-a");
        // How the client reports a consumer a recovery registered under a new tag
        consumer.handleConsumeOk("consumer-b");
        deliver(consumer, "consumer-a", 1);
        deliver(consumer, "consumer-a", 2);
        deliver(consumer, "consumer-b", 3);
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        consumer.handleCancelOk("consumer-a");
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        assertThat(twoConsumers.mayRegister()).as("may register with consumer-b live").isFalse();
        twoConsumers.returnHeld(() -> { }, tag -> returned.add("redeliver " + tag), tag -> returned.add("redeliverFailure " + tag));
        assertThat(returned).as("returned with consumer-b live").isEmpty();

        consumer.handleCancelOk("consumer-b");
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        twoConsumers.returnHeld(() -> { }, tag -> returned.add("redeliver " + tag), tag -> returned.add("redeliverFailure " + tag));
        assertThat(returned).as("returned once both consumers ended").containsExactly("redeliverFailure 1", "redeliver 2", "redeliver 3");
        assertThat(twoConsumers.mayRegister()).as("may register once the window went back").isTrue();
    }

    @Test
    void a_shutdown_callback_of_the_old_channel_dispatched_after_recovery_does_not_release_the_recovered_consumers_window() throws Exception {
        AtomicLong channelShutdowns = new AtomicLong(1);
        List<Long> handled = new CopyOnWriteArrayList<>();
        RabbitMqHeldWindow recovering = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), channelShutdowns::get,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, System::nanoTime, delivery -> {
            handled.add(delivery.tag());
            return RabbitMqHeldWindow.Outcome.HELD;
        }, (delivery, deliveryCount) -> {
        });
        Consumer consumer = recovering.consumer(tag -> {
        });
        consumer.handleConsumeOk("T");
        channelShutdowns.incrementAndGet();
        consumer.handleConsumeOk("T");
        deliver(consumer, "T", 1);
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        assertThat(handled).as("handled with d1 held").containsExactly(1L);

        consumer.handleShutdownSignal("T", new ShutdownSignalException(false, false, null, "old channel"));
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);
        deliver(consumer, "T", 2);
        await().atMost(Duration.ofSeconds(5)).until(worker::isIdle);

        assertThat(handled).as("handled after the old channel's shutdown callback ran").containsExactly(1L);
    }

    @Test
    void a_consumer_whose_shutdown_callback_was_lost_does_not_block_registration_once_the_channel_generation_moved_on() {
        AtomicLong channelShutdowns = new AtomicLong(1);
        RabbitMqHeldWindow lost = new RabbitMqHeldWindow(worker, RabbitMqDeliveryFence.withoutShutdownCount(), channelShutdowns::get,
                Duration.ofMinutes(1), RabbitMqHeldWindow.DEFAULT_STOP_AT_DELIVERY_COUNT, System::nanoTime,
                delivery -> RabbitMqHeldWindow.Outcome.TERMINAL, (delivery, deliveryCount) -> {
        });
        lost.consumer(tag -> {
        }).handleConsumeOk("T");
        assertThat(lost.mayRegister()).as("may register while T is live on the current channel").isFalse();

        channelShutdowns.incrementAndGet();

        assertThat(lost.mayRegister()).as("may register after the channel generation moved on without a callback for T").isTrue();
    }

    private static void deliver(Consumer consumer, long tag) throws IOException {
        deliver(consumer, "consumer-1", tag);
    }

    private static void deliver(Consumer consumer, String consumerTag, long tag) throws IOException {
        consumer.handleDelivery(consumerTag, new Envelope(tag, false, "", "queue"), new BasicProperties(), new byte[0]);
    }

    /**
     * Counts every {@code equals} call on it, which comparing two deliveries makes, for instance a scan of the window
     * for one of them.
     */
    private static final class ComparisonCountingDelivery extends Delivery {
        private final AtomicLong comparisons;

        private ComparisonCountingDelivery(long tag, AtomicLong comparisons) {
            super(new Envelope(tag, false, "", "queue"), new BasicProperties(), new byte[0]);
            this.comparisons = comparisons;
        }

        @Override
        public boolean equals(Object other) {
            comparisons.incrementAndGet();
            return this == other;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(this);
        }
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(5, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private List<Long> returnedByTheNextPass() {
        List<Long> returned = new CopyOnWriteArrayList<>();
        window.returnHeld(() -> { }, returned::add, returned::add);
        return returned;
    }
}
