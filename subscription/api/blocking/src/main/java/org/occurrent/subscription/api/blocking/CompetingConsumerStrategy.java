/*
 * Copyright 2021 Johan Haleby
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

import org.jspecify.annotations.NullMarked;

import java.util.OptionalLong;

/**
 * The contract for competing consumer strategies. A competing consumer strategy is used with a "competing consumer subscription model" to allow for
 * <a href="https://www.enterpriseintegrationpatterns.com/patterns/messaging/CompetingConsumers.html">competing consumers</a> (i.e. concurrent message processing).
 * The purpose of a {@code CompetingConsumerStrategy} is to implement an algorithm or use some underlying infrastructure that makes sure that only one subscriber
 * reads events from a particular subscription. I.e. multiple subscribers can subscribe to the same subscription, but only one of them will receive a particular event.
 * If one subscriber crashes, the {@code CompetingConsumerStrategy} implementation, will notify the {@code CompetingConsumerSubscriptionModel} (which implements the
 * {@link CompetingConsumerListener} interface) that another subscriber may take over. This is typically done by (distributed) leader election.
 */
@NullMarked
public interface CompetingConsumerStrategy {

    /**
     * Register a new competing consumer that will be able to receive events (given that the conditions maintained by the {@code CompetingConsumerStrategy} allow for it).
     *
     * @param subscriptionId The subscription if to consume from
     * @param subscriberId   The unique of of the subscriber
     * @return <code>true</code> if the registered competing consumer holds the lock once registered, <code>false</code>
     * otherwise. Whether it may consume an event is answered by {@link #hasLock(String, String)}, which answers
     * {@code false} while the listeners are still owed an {@code onConsumeProhibited} for a lost lock, also when this
     * returned {@code true}.
     */
    boolean registerCompetingConsumer(String subscriptionId, String subscriberId);

    /**
     * Unregister a competing consumer, it'll no longer receive events. If this competing consumer currently has the lock to
     * receive events, the lock is handed to another subscriber for the same subscription, if there is one.
     * <p>
     * The strategy forgets the consumer, so it takes another {@link #registerCompetingConsumer(String, String)} to bring
     * it back. It will not acquire the lock again on its own, however long it waits and whether or not anybody else takes
     * the lock in the meantime. Use this when something has to happen before the consumer may consume again, the way a
     * subscription paused by a user needs an explicit resume. Where the consumer should come back by itself, use
     * {@link #releaseCompetingConsumer(String, String)} instead.
     *
     * @param subscriptionId The id of of the subscription
     * @param subscriberId   The unique of of the subscriber
     */
    void unregisterCompetingConsumer(String subscriptionId, String subscriberId);


    /**
     * Release a competing consumer, it'll no longer receive events. If this competing consumer currently has the lock to
     * receive events, the lock becomes available to the subscribers competing for the same subscription.
     * <p>
     * The consumer stays registered, so it remains one of those subscribers and the strategy may grant it the lock again
     * on its own, with nobody calling {@link #registerCompetingConsumer(String, String)} a second time. This is the
     * weaker of the two ways to give a lock up, and the one to use when the consumer should come back by itself, the way
     * a subscription paused because a rival took the lock does. Where the consumer must not consume again until
     * something explicitly says so, use {@link #unregisterCompetingConsumer(String, String)} instead, which hands the
     * lock to a waiting subscriber rather than leaving this one competing for it.
     * <p>
     * Two things follow, and they are the difference between the two methods rather than wording. The subscriber that
     * released does not hold the lock from here on, so {@link #hasLock(String, String)} answers {@code false} for it
     * until it is granted the lock again. And the lock does not stay unheld: a subscriber competing for this
     * subscription ends up with it, which may be the one that released it if it wins the competition again.
     *
     * @param subscriptionId The id of of the subscription
     * @param subscriberId   The unique of of the subscriber
     */
    void releaseCompetingConsumer(String subscriptionId, String subscriberId);

    /**
     * Check whether a particular subscriber has the lock (access) to read events for the given subscription.
     * <p>
     * {@code CompetingConsumerSubscriptionModel} calls this before it hands each event of a competing subscription to
     * the action, and holds the event while this returns {@code false} or throws, until it returns {@code true} or the
     * model calls the wrapped subscription model for the subscription, for instance to pause it, which lets the event
     * through or withdraws it. Answer from what this strategy keeps in memory rather than by asking a database, and
     * answer {@code false} once the lock could have expired. A strategy answers {@code false} while it still owes its
     * listeners an {@code onConsumeProhibited} for a lock the subscriber lost, also when the subscriber holds the lock
     * again by then. Return without waiting for another call to this strategy to finish, such as
     * {@link #unregisterCompetingConsumer(String, String)}, since a status read can call this while the model gives up
     * a consumer's registration.
     * <p>
     * The MongoDB lease strategies answer {@code false} three quarters of the lease time after the request that last
     * set the lease was sent, timed by this node's monotonic clock, while MongoDB expires the lease by its own clock.
     * Their answer is right only while MongoDB's clock gains less than a quarter of the lease time on this node's over
     * one lease. After a failover to a primary whose clock is further ahead than that, or a server clock set forward by
     * more than that, they can answer {@code true} after another node has taken the lease.
     *
     * @param subscriptionId The id of of the subscription
     * @param subscriberId   The unique of of the subscriber
     * @return <code>true</code> if the subscriber has the lock, <code>false</code> otherwise.
     */
    boolean hasLock(String subscriptionId, String subscriberId);

    /**
     * The current fencing token for the given subscription, a number a {@code CheckpointStorage} can compare
     * against a stored one to refuse a write from a lease that has moved on (see ADR 116). The value increases on
     * every genuine change of owner and is unchanged when the same holder refreshes. While this node holds the lock,
     * it is the token of that lock. Once the node has lost, released or given up the lock, it is the token of the last
     * lock it held, since a handler that started under that lock and is still running writes with it, and a write
     * from the next holder has already moved past it. Empty means this node never held the lock for the
     * subscription, or this strategy has no token to give. The call must not block and must not
     * reach a database, since it runs on the per-event write path. An implementation that does not override this
     * method is not broken, it simply has no fence.
     *
     * @param subscriptionId The id of the subscription to get the fencing token for
     * @return The fencing token, or {@link OptionalLong#empty()} if this strategy has none to give
     */
    default OptionalLong fencingToken(String subscriptionId) {
        return OptionalLong.empty();
    }

    /**
     * Add a {@link CompetingConsumerListener} to this {@code CompetingConsumerStrategy} instance.
     *
     * @param listenerConsumer The listener to add.
     */
    void addListener(CompetingConsumerListener listenerConsumer);

    /**
     * Remove a {@link CompetingConsumerListener} from this {@code CompetingConsumerStrategy} instance.
     *
     * @param listenerConsumer The listener to remove.
     */
    void removeListener(CompetingConsumerListener listenerConsumer);

    /**
     * Perform some cleanup when shutting down the {@link CompetingConsumerStrategy}.
     */
    default void shutdown() {
    }

    /**
     * A {@code CompetingConsumerListener} will be called when certain life-cycle events occurs.
     * <p>
     * A listener is told when the answer for a subscriber moves, and not once per round of whatever coordination the
     * strategy runs. It can still be told the same thing twice in a row. That can happen, for example, after a failure
     * such as an {@link OutOfMemoryError} cut a call short, or after a listener threw an {@link Error}, since the
     * strategy may then tell it the current answer again in its next round. So a listener acts on a call as "this is
     * now true" rather than as "this just changed".
     * <p>
     * A grant that was undone before the strategy got to tell it may never be told, but the prohibition after it is,
     * so a listener can be told that a subscriber may not consume without having been told that it may.
     * <p>
     * A listener can be called on another thread after the
     * {@link CompetingConsumerStrategy#registerCompetingConsumer(String, String) register},
     * {@link CompetingConsumerStrategy#releaseCompetingConsumer(String, String) release} or
     * {@link CompetingConsumerStrategy#unregisterCompetingConsumer(String, String) unregister} that caused the call has
     * returned, and then that call does not throw what the listener throws.
     * <p>
     * Registering a listener is optional. A consumer that would rather ask than be told uses
     * {@link CompetingConsumerStrategy#hasLock(String, String)}, which answers the same thing, and
     * also answers {@code false} while the listeners are still owed an {@code onConsumeProhibited} for a lost lock.
     */
    interface CompetingConsumerListener {

        /**
         * Called when the lock has been granted to the given subscriber for the given subscription. This
         * means that the subscriber has access to consume events.
         *
         * @param subscriptionId The subscription id
         * @param subscriberId   The subscriber id
         */
        default void onConsumeGranted(String subscriptionId, String subscriberId) {
        }

        /**
         * Called when the lock is no longer available for the given subscriber for the given subscription. This
         * means that the subscriber no longer has access to consume events.
         *
         * @param subscriptionId The subscription id
         * @param subscriberId   The subscriber id
         */
        default void onConsumeProhibited(String subscriptionId, String subscriberId) {
        }
    }
}