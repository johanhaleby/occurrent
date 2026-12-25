package org.occurrent.subscription.mongodb.spring.blocking;

import com.mongodb.client.MongoCollection;
import jakarta.annotation.PreDestroy;
import org.bson.BsonDocument;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.NullUnmarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.RetryStrategy;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy;
import org.occurrent.subscription.api.blocking.internal.StoppableLeaseAcquisition;
import org.occurrent.subscription.api.blocking.internal.StoppableSubscriptionLeaseAcquisition;
import org.occurrent.subscription.mongodb.blocking.ccs.LeaseRefreshFailure;
import org.occurrent.subscription.mongodb.blocking.ccs.internal.MongoLeaseCompetingConsumerStrategySupport;
import org.springframework.data.mongodb.core.MongoOperations;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.StringJoiner;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.occurrent.subscription.mongodb.blocking.ccs.internal.MongoLeaseCompetingConsumerStrategySupport.DEFAULT_COMPETING_CONSUMER_LOCKS_COLLECTION;
import static org.occurrent.subscription.mongodb.blocking.ccs.internal.MongoLeaseCompetingConsumerStrategySupport.DEFAULT_LEASE_TIME;

/**
 * A (Spring) MongoDB {@link CompetingConsumerStrategy} that uses a lease stored in MongoDB to make sure that only one subscriber can
 * receive events for a particular subscription. A background thread is created to update the lease periodically. Use the {@link Builder} or the {@link #withDefaults(MongoOperations)} method
 * to get started. Note that this strategy is typically used together with a {@code CompetingConsumerSubscriptionModel}.
 */
@NullMarked
public class SpringMongoLeaseCompetingConsumerStrategy implements CompetingConsumerStrategy, StoppableLeaseAcquisition, StoppableSubscriptionLeaseAcquisition {

    private final MongoOperations mongoOperations;
    private final MongoLeaseCompetingConsumerStrategySupport support;
    private final String collectionName;

    /**
     * Create a new instance using the default configurations:
     * <table>
     *     <tr><td colspan="2">Lease time</td><td>20 seconds</td></tr>
     *     <tr><td colspan="2">Collection name</td><td>competing-consumer-locks</td></tr>
     *     <tr><td colspan="2">Retry Strategy</td><td>Exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between each retry when read/updating the lease</td></tr>
     * </table>
     *
     * @param mongoOperations The Spring {@link MongoOperations} instance that should be used to store the lease information for the subscribers.
     * @return A new instance of {@code SpringMongoLeaseCompetingConsumerStrategy}
     * @see Builder to change the default settings
     */
    public static SpringMongoLeaseCompetingConsumerStrategy withDefaults(MongoOperations mongoOperations) {
        return new SpringMongoLeaseCompetingConsumerStrategy.Builder(mongoOperations).build();
    }

    private SpringMongoLeaseCompetingConsumerStrategy(MongoOperations mongoOperations, String collectionName, MongoLeaseCompetingConsumerStrategySupport support) {
        Objects.requireNonNull(mongoOperations, MongoOperations.class.getSimpleName() + " cannot be null");
        Objects.requireNonNull(collectionName, "Collection name cannot be null");
        Objects.requireNonNull(support, MongoLeaseCompetingConsumerStrategySupport.class.getSimpleName() + " cannot be null");
        this.mongoOperations = mongoOperations;
        this.collectionName = collectionName;
        this.support = support;
    }

    /**
     * Register a new competing consumer that will be able to receive events (given that the conditions maintained by the {@code CompetingConsumerStrategy} allow for it).
     *
     * @param subscriptionId The subscription if to consume from
     * @param subscriberId   The unique of of the subscriber
     * @return <code>true</code> if the registered competing consumer has access (lock) to consume events, <code>false</code> otherwise.
     */
    @Override
    public boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
        return withCompetingConsumerLocksCollectionReturn(collection -> support.registerCompetingConsumer(collection, subscriptionId, subscriberId));
    }

    /**
     * Unregister a competing consumer, it'll no longer receive events. If this competing consumer currently has lock to receive events,
     * the lock will be handed to another subscriber for the same subscription.
     *
     * @param subscriptionId The id of of the subscription
     * @param subscriberId   The unique of of the subscriber
     */
    @Override
    public void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
        withCompetingConsumerLocksCollectionDo(collection -> support.unregisterCompetingConsumer(collection, subscriptionId, subscriberId));
    }

    @Override
    public void releaseCompetingConsumer(String subscriptionId, String subscriberId) {
        withCompetingConsumerLocksCollectionDo(collection -> support.releaseCompetingConsumer(collection, subscriptionId, subscriberId));
    }

    /**
     * Check whether a particular subscriber has the lock (access) to read events for the given subscription.
     *
     * @param subscriptionId The id of of the subscription
     * @param subscriberId   The unique of of the subscriber
     * @return <code>true</code> if the subscriber has the lock, <code>false</code> otherwise.
     */
    @Override
    public boolean hasLock(String subscriptionId, String subscriberId) {
        return support.hasLock(subscriptionId, subscriberId);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public OptionalLong fencingToken(String subscriptionId) {
        return support.fencingToken(subscriptionId);
    }

    /**
     * Why the scheduled lease refresh fails, and since when, or empty while it works. A refresh attempt fails when it
     * cannot write a lease this node holds or competes for, which also covers a database that answers reads while it
     * refuses writes, and the failure stays until an attempt refreshes every lease. A node that cannot write its
     * leases cannot take a subscription over, so when no node can, every node waits and no subscription runs.
     * <p>
     * Reads a field, so this neither blocks nor reaches MongoDB.
     *
     * @return The failure of the latest refresh attempt and when the failures began, or empty when the latest attempt
     * refreshed every lease or none has failed.
     */
    public Optional<LeaseRefreshFailure> leaseRefreshFailure() {
        return support.leaseRefreshFailure();
    }

    /**
     * Add a {@link CompetingConsumerListener} to this {@code CompetingConsumerStrategy} instance.
     *
     * @param listenerConsumer The listener to add.
     */
    @Override
    public void addListener(CompetingConsumerListener listenerConsumer) {
        support.addListener(listenerConsumer);
    }

    /**
     * Remove a {@link CompetingConsumerListener} from this {@code CompetingConsumerStrategy} instance.
     *
     * @param listenerConsumer The listener to remove.
     */
    @Override
    public void removeListener(CompetingConsumerListener listenerConsumer) {
        support.removeListener(listenerConsumer);
    }

    private void withCompetingConsumerLocksCollectionDo(Consumer<MongoCollection<BsonDocument>> fn) {
        withCompetingConsumerLocksCollectionReturn(collection -> {
            fn.accept(collection);
            return null;
        });
    }

    @Nullable
    private <T> T withCompetingConsumerLocksCollectionReturn(Function<MongoCollection<BsonDocument>, @Nullable T> fn) {
        return staticallyWithCompetingConsumerLocksCollectionReturn(mongoOperations, collectionName, fn);
    }

    @Nullable
    private static <T> T staticallyWithCompetingConsumerLocksCollectionReturn(MongoOperations mongoOperations, String collectionName, Function<MongoCollection<BsonDocument>, @Nullable T> fn) {
        return mongoOperations.execute(db -> {
            MongoCollection<BsonDocument> collection = db.getCollection(collectionName, BsonDocument.class);
            return fn.apply(collection);
        });
    }

    /**
     * Shutdown the competing consumer strategy, it'll close the background thread that updates the lease.
     */
    @PreDestroy
    @Override
    public void shutdown() {
        support.shutdown();
    }

    @Override
    public void stopAcquiringLeases() {
        support.stopAcquiringLeases();
    }

    @Override
    public void stopAcquiringLease(String subscriptionId, String subscriberId) {
        support.stopAcquiringLease(subscriptionId, subscriberId);
    }

    @Override
    public void resumeAcquiringLease(String subscriptionId, String subscriberId) {
        support.resumeAcquiringLease(subscriptionId, subscriberId);
    }

    /**
     * A builder for creating a {@code SpringMongoLeaseCompetingConsumerStrategy} with custom settings.
     */
    @NullUnmarked
    public static final class Builder {
        private final MongoOperations mongoOperations;
        private Duration leaseTime;
        private String collectionName;
        private RetryStrategy retryStrategy;

        /**
         * Create a new builder with the given {@link MongoOperations} instance.
         *
         * @param mongoOperations The Spring {@link MongoOperations} instance that should be used to store the lease information for the subscribers.
         */
        @NullMarked
        public Builder(MongoOperations mongoOperations) {
            Objects.requireNonNull(mongoOperations, MongoOperations.class.getSimpleName() + " cannot be null");
            this.mongoOperations = mongoOperations;
        }

        /**
         * Does nothing. A lease's expiry is judged against the database's own clock, not this one, so that
         * acquiring, refreshing and judging a lease agree regardless of clock skew between nodes. Kept for source
         * compatibility.
         *
         * @param clock Ignored.
         * @return The same builder instance.
         */
        @NullMarked
        public Builder clock(Clock clock) {
            Objects.requireNonNull(clock, Clock.class.getSimpleName() + " cannot be null");
            return this;
        }

        /**
         * The maximum during a lease for a subscriber is valid. Default is 20 seconds. A lease will be prolonged automatically after {@code leaseTime / 2}.
         *
         * @param leaseTime The lease time.
         * @return The same builder instance.
         */
        @NullMarked
        public Builder leaseTime(Duration leaseTime) {
            Objects.requireNonNull(leaseTime, "Lease time cannot be null");
            this.leaseTime = leaseTime;
            return this;
        }

        /**
         * @param collectionName The mongodb collection to use.
         */
        @NullMarked
        public Builder collectionName(String collectionName) {
            Objects.requireNonNull(collectionName, "Collection name cannot be null");
            String collectionNameToUse = collectionName.trim();
            if (collectionNameToUse.isEmpty()) {
                throw new IllegalArgumentException("Collection name cannot be empty");
            }
            this.collectionName = collectionNameToUse;

            return this;
        }

        /**
         * The retry strategy to use when updating the lease for a subscriber in MongoDB. Default is exponential backoff starting with 100 ms and progressively go up to max 2 seconds wait time between each retry when read/updating the lease.
         *
         * @param retryStrategy The retry strategy to use.
         * @return The same builder instance.
         */
        @NullMarked
        public Builder retryStrategy(RetryStrategy retryStrategy) {
            Objects.requireNonNull(retryStrategy, RetryStrategy.class.getSimpleName() + " cannot be null");
            this.retryStrategy = retryStrategy;
            return this;
        }

        /**
         * Build the {@code SpringMongoLeaseCompetingConsumerStrategy} with the given settings.
         *
         * @return A new instance of {@code SpringMongoLeaseCompetingConsumerStrategy}.
         */
        @NullMarked
        public SpringMongoLeaseCompetingConsumerStrategy build() {
            Duration leaseTimeToUse = leaseTime == null ? DEFAULT_LEASE_TIME : leaseTime;
            String collectionNameToUse = collectionName == null ? DEFAULT_COMPETING_CONSUMER_LOCKS_COLLECTION : collectionName;
            RetryStrategy retryStrategyToUse = retryStrategy == null ? RetryStrategy.exponentialBackoff(Duration.ofMillis(100), Duration.ofSeconds(2), 2.0f) : retryStrategy;
            MongoLeaseCompetingConsumerStrategySupport support = new MongoLeaseCompetingConsumerStrategySupport(leaseTimeToUse, retryStrategyToUse)
                    .scheduleRefresh(consumer ->
                            () -> staticallyWithCompetingConsumerLocksCollectionReturn(mongoOperations, collectionNameToUse, collection -> {
                                consumer.accept(collection);
                                return null;
                            }));
            return new SpringMongoLeaseCompetingConsumerStrategy(mongoOperations, collectionNameToUse, support);
        }
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", SpringMongoLeaseCompetingConsumerStrategy.class.getSimpleName() + "[", "]")
                .add("mongoOperations=" + mongoOperations)
                .add("support=" + support)
                .add("collectionName='" + collectionName + "'")
                .toString();
    }
}