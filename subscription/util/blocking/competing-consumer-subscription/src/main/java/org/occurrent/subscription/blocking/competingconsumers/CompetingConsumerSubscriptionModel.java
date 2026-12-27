package org.occurrent.subscription.blocking.competingconsumers;

import io.cloudevents.CloudEvent;
import jakarta.annotation.PreDestroy;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;
import org.occurrent.retry.AttemptNotMade;
import org.occurrent.subscription.CatchupCannotResumeException;
import org.occurrent.subscription.CheckpointWriteCondition;
import org.occurrent.subscription.CheckpointWriteConditionNotFulfilledException;
import org.occurrent.subscription.DuplicateSubscriptionIdException;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.SubscriptionAlreadyRunningException;
import org.occurrent.subscription.SubscriptionFilter;
import org.occurrent.subscription.SubscriptionNotRunningException;
import org.occurrent.subscription.SubscriptionRefusedException;
import org.occurrent.subscription.UnknownSubscriptionException;
import org.occurrent.subscription.UnsupportedStartAtException;
import org.occurrent.subscription.api.blocking.*;
import org.occurrent.subscription.api.blocking.StartRefusalReportingSubscriptions.StartRefusalListener;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscription.StartRefusal;
import org.occurrent.subscription.api.blocking.CompetingConsumerStrategy.CompetingConsumerListener;
import org.occurrent.subscription.api.blocking.internal.DrainingSubscriptions;
import org.occurrent.subscription.api.blocking.internal.ProcessLocalSubscriptions;
import org.occurrent.subscription.api.blocking.internal.StartRefusalListeners;
import org.occurrent.subscription.api.blocking.internal.StoppableLeaseAcquisition;
import org.occurrent.subscription.api.blocking.internal.StoppableSubscriptionLeaseAcquisition;
import org.occurrent.subscription.internal.HistoryLossMessages;
import org.occurrent.subscription.internal.SharedStorageMessages;
import org.occurrent.subscription.internal.LostStartHold;
import org.occurrent.subscription.internal.UnwantedDelivery;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Objects.requireNonNull;

/**
 * A competing consumer subscription model wraps another subscription model to allow several subscribers to subscribe to the same subscription. One of the subscribes will get a lock of the subscription
 * and receive events from it. If a subscriber looses its lock, another subscriber will take over automatically. To achieve distributed locking, the subscription model uses a {@link CompetingConsumerStrategy} to
 * support different algorithms. You can write custom algorithms by implementing this interface yourself. Here's an example of how to create and use the {@link CompetingConsumerSubscriptionModel}. This example
 * uses the {@code NativeMongoLeaseCompetingConsumerStrategy} from module {@code org.occurrent:subscription-mongodb-native-blocking-competing-consumer-strategy}.
 * It also wraps the <a href="https://occurrent.org/docs/layer-0/durable-subscriptions/">DurableSubscriptionModel</a> which in turn wraps the
 * <a href="https://occurrent.org/docs/layer-0/blocking-subscription-models/#blocking-subscription-using-the-native-java-mongodb-driver">Native MongoDB</a> subscription model.
 * <br>
 * <br>
 * <pre>
 * MongoDatabase mongoDatabase = mongoClient.getDatabase("some-database");
 * CheckpointStorage positionStorage = NativeMongoCheckpointStorage(mongoDatabase, "position-storage");
 * SubscriptionModel wrappedSubscriptionModel = new DurableSubscriptionModel(new NativeMongoSubscriptionModel(mongoDatabase, "events", TimeRepresentation.DATE), positionStorage);
 *
 * // Create the CompetingConsumerSubscriptionModel
 * NativeMongoLeaseCompetingConsumerStrategy competingConsumerStrategy = NativeMongoLeaseCompetingConsumerStrategy.withDefaults(mongoDatabase);
 * CompetingConsumerSubscriptionModel competingConsumerSubscriptionModel = new CompetingConsumerSubscriptionModel(wrappedSubscriptionModel, competingConsumerStrategy);
 *
 * // Now subscribe!
 * competingConsumerSubscriptionModel.subscribe("subscriptionId", type("SomeEvent"));
 * </pre>
 * <p>
 * If the above code is executed on multiple nodes/processes, then only <i>one</i> subscriber at a time receives events,
 * apart from an event this model lets through without the lease, see below, which can reach two nodes.
 * <br>
 * <br>
 * That is also the scope of the usual "a subscription id identifies one subscription" rule here: it holds within one
 * {@link CompetingConsumerSubscriptionModel} instance, which refuses a subscription id it already has, and says nothing
 * about the other instances, which are meant to use the very same id.
 * <br>
 * <br>
 * A {@link StartAt#dynamic(java.util.function.Function)} start is read when the subscription is made, where a
 * {@code null} answer for this model makes it a subscription that does not compete. The wrapped model reads it again when
 * this node first gets the lease, and starts from what the function returns at that moment. So a start that reads a
 * checkpoint the application stores with its own state starts from the latest one the application holds when this node
 * takes over. When this node gets the lease back after losing it, the wrapped model resumes from its own position, not
 * from the start. That can deliver events again. It skips none, unless the change stream history, such as the MongoDB
 * oplog, no longer reaches back to that position and the wrapped model is set to restart after lost history, which
 * restarts the subscription from the present. Under a catch-up subscription model the function is read once more then,
 * only to decide whether the catch-up replays.
 * <br>
 * <br>
 * A wrapped model can refuse a subscription when it starts it, as a catch-up model holding both a stream and a DCB
 * catch-up refuses one with no filter that starts at a position checkpoint. When this node gets the lease while the
 * subscription is made, or this model is stopped, {@code subscribe} throws the refusal and the subscription id is free
 * again. When this node gets the lease later, the refusal is logged as a warning and the lease is given back. The
 * subscription stays registered, so it fails the same way every time this node gets the lease, and the id stays taken.
 * A {@link CheckpointWriteConditionNotFulfilledException} that a durable model throws because its checkpoint storage
 * holds a newer write version than this node's lease is handled differently when the subscription is made. Another
 * node holds the lease then, so {@code subscribe} returns, unless the wrapped model still holds it, running or paused,
 * because cancelling it there failed. The subscription is kept and waits for the lease, which this node competes for
 * again, after {@code start()} when this model is stopped. When the wrapped model still holds it, {@code subscribe}
 * throws the refusal with the failed cancel added to it, as for any other refusal.
 * A {@link CatchupCannotResumeException} that a catch-up throws because it no longer has the history back to the
 * position stored for the subscription is handled differently, since it is thrown again on every later try. Any other
 * {@code CatchupCannotResumeException} is handled as any other refusal. When this node gets the
 * lease later and the wrapped model throws it, the subscription is paused as if the user had paused it, the refusal is
 * logged at {@code ERROR}, and the lease is given back. This node doesn't compete for the lease again until the
 * subscription is resumed.
 * The MongoDB subscription models refuse a dynamic start that answers a catch-up's checkpoint when this node starts the
 * subscription there, after {@code subscribe} has returned, and report the refusal through
 * {@link StartRefusalReportingSubscriptions}, as any wrapped model that implements it can. This model then gives the
 * lease back, forgets the subscription so its id is free, and logs the refusal at {@code ERROR}, also when this node
 * paused the subscription or lost its lease in between. From then on the handle {@code subscribe} returned throws the
 * refusal from {@code waitUntilStarted}. Every node whose start is refused gives up the lease this way once, and
 * doesn't compete for the subscription again, so when every node subscribed with a refused start, the subscription runs
 * on no node and its lease stays free. It runs again once {@code subscribe} is called with the same id, on any node,
 * with a start position the wrapped model accepts. On the node that was refused, a {@code subscribe} right after the
 * handle threw the refusal can still throw {@code DuplicateSubscriptionIdException} while another call, such as a
 * resume, is still working on that subscription, or while the lease strategy is still giving the lease back. Calling
 * {@code subscribe} again once that call has returned and the lease strategy has answered works.
 * They refuse a start at the present the same way when MongoDB gives
 * neither an operation time nor a change stream position to start from, and this model handles that refusal as above.
 * They also refuse a subscription whose change stream history is lost while
 * {@code restartSubscriptionsOnChangeStreamHistoryLost} is off, as it opens or on a later read after it ran for a while,
 * and this model handles that refusal as above too. Subscribing it again at the checkpoint whose history is lost is
 * refused again, so subscribe it through a catch-up subscription model, at a position the history still has, or with
 * restarts after a loss of history on.
 * When a resume, or a restart from the present after a loss of history, gets no such position, they hold the
 * subscription paused instead and report it through
 * {@link StartRefusalReportingSubscriptions.StartRefusalListener#handleHeldPaused(String, UnsupportedStartAtException)}.
 * This node then holds the subscription as if the user had paused it. It gives the lease back, so another node can get
 * it, and doesn't compete for the lease again until the subscription is resumed on this node. A handle that waits for
 * that start throws the refusal once this node has given the lease back, or has found that a resume or a cancel ended
 * the hold first.
 * <br>
 * <br>
 * {@link #pauseSubscription(String)} works on a node that has not won the lock, not only on the one delivering events.
 * Pausing such a node records the pause and stops it from competing until it is explicitly resumed, so cluster-wide
 * pause is calling {@link #pauseSubscription(String)} on every node
 * (<a href="https://github.com/johanhaleby/occurrent/blob/main/doc/architecture/decisions/0112-a-competing-consumer-can-be-paused-while-still-waiting-for-the-lock.md">ADR 112</a>).
 * <br>
 * <br>
 * After {@link #stop()}, and until the next {@link #start(boolean)}, this node holds no lease and delivers nothing for a
 * competing subscription, also one made while it is stopped, with four exceptions. {@code stop()} pauses a
 * subscription in the wrapped model when that model still runs it, which it can after throwing from its own
 * {@code stop()}. The first exception is a subscription the wrapped model still runs, and doesn't report as paused,
 * once {@code stop()} has paused it there. It keeps its lease and stays running, since it still delivers, and
 * {@code stop()} throws. One the wrapped model reports as both running and paused, as a catch-up model does while a
 * replay runs for it, keeps its lease until the pause has taken effect there, as described below, and {@code stop()}
 * doesn't throw for it. The second is a subscription the user resumes with
 * {@link #resumeSubscription(String)}. It competes for its lease and runs once this node wins it, whether that happens
 * straight away or on a later grant. The third is an event that waits for its lease, which this model lets through in
 * the cases listed below. Over a wrapped model that doesn't redeliver, one of them is a resume by the user of another
 * competing subscription, since this model asks the wrapped model whether it runs before it runs that subscription
 * there. The fourth is described below. A {@code subscribe(..)} on another thread whose registration is under way when
 * {@code stop()} runs, or whose subscription the wrapped model is making or already runs, can still hold a lease after
 * {@code stop()} has returned. It tries to give the lease up at its next step, as {@code stop()} would. A subscription
 * whose lock another call holds when {@code stop()} gets to it, such as a try waiting for the lease strategy, can too.
 * That call, or at the latest the try of the subscription once it gets the lock, tries to unregister it. Since
 * {@code stop()} stops the wrapped model, the subscription delivers nothing meanwhile, apart from the third exception.
 * When the try of a subscription fails to unregister it, the try releases the lease instead, if the lease strategy
 * still reports it held. When the MongoDB lease strategies fail to remove a lease, they report it as not held, stop
 * refreshing it and remove it again on their next refresh. Another node can take the subscription over once that
 * removal succeeds, or at the latest once the lease has expired.
 * <br>
 * <br>
 * A {@code stop()} that finds a subscription running and paused in the wrapped model once it has paused it there keeps
 * that subscription's lease on this node until the wrapped model has applied the pause, so no other node delivers the
 * subscription while this node still can. A catch-up model reads that way while a replay runs for the subscription,
 * whether {@code stop()} is made from the replay's action or from another thread. Made from the action, it keeps the
 * lease until the catch-up has applied the pause {@code stop()} asked for there, so no other node delivers the
 * subscription while this node is still in the action. That has no time limit of its own, and lasts at least while
 * the action runs. Each
 * try that finds the pause not yet applied tries again after a backoff that starts at 100 milliseconds and doubles up
 * to 2 seconds, and a {@code WARN} is logged every fifth failed try. The first try that finds the pause applied gives
 * the lease up.
 * <br>
 * <br>
 * {@link #pauseSubscription(String)} and {@link #stop()} give up the lease of a subscription only once the wrapped model
 * has finished delivering the events it was delivering for it, the checkpoint save of a durable model included, so
 * while the lease strategy keeps refreshing the lease no other node delivers the same event at the same time. Both
 * return without waiting for that, and the lease is given up on a thread of its own once the delivery has ended. A
 * resume before then keeps the lease. An action that never returns keeps the lease, and a {@code WARN} is logged every
 * 10 seconds while it runs. {@link #shutdown()} waits at most 5 seconds for those deliveries, with a MongoDB lease
 * strategy still refreshing the leases, and the lease of a subscription still delivering after that is not given up, so it expires after the lease
 * time. This needs a wrapped model that can tell when its deliveries have ended. The MongoDB subscription models can,
 * also wrapped in a durable model or in a catch-up model that has handed over to them. With any other wrapped model, and
 * while a catch-up model replays, hands over, repositions or holds a parked replay for the subscription, a pause or stop
 * gives the lease up once the pause or stop of the wrapped model has returned, and a {@code shutdown()} once the
 * wrapped model's {@code shutdown()} has returned, as before, so a slow action there can still run on two nodes at once.
 * <br>
 * <br>
 * While this model is started, a competing subscription that is neither cancelled nor paused by the user is registered
 * with the lease strategy, and runs in the wrapped model only while this node holds its lease. A call to the lease
 * strategy or the wrapped model that throws delays that, and never needs a call from the user to recover. The
 * subscription it failed for is tried again on a thread of its own, with a backoff, until it is where it belongs, and
 * every fifth try that fails again is logged as a warning. {@link #start(boolean)} and
 * {@link #resumeSubscription(String)} log such a failure as a warning and return, and so does {@code subscribe(..)} of a
 * competing subscription once the wrapped model has made it. {@link #stop()}, {@link #pauseSubscription(String)} and
 * {@link #cancelSubscription(String)} throw it, and a cancel after which the wrapped model no longer holds the
 * subscription forgets it instead of trying it again. A call to the wrapped model can take effect before it throws, so a
 * subscription recorded as running that the wrapped model no longer runs, or cannot say whether it runs, is recorded as
 * paused before it is tried again, and each try decides from what the wrapped model does. While this model is stopped,
 * the same tries give up the registration and pause the subscription in the wrapped model, apart from the exceptions
 * above. A wrapped model that returns from {@code pauseSubscription} normally but keeps running the subscription
 * holds each event of it while this node does not hold the lease, until this model lets the event through or withdraws
 * it, see below.
 * <br>
 * <br>
 * This model asks {@link CompetingConsumerStrategy#hasLock} before it runs the action of a competing subscription for
 * an event. The action runs once that reports the lease held and no {@code stop()} has begun since a resume or
 * subscribe of the subscription that it does not wait for, see below. Until then the event waits on the thread the
 * wrapped model delivers it on. A lease strategy whose {@code hasLock} throws, also an {@link Error}, counts as
 * reporting the lease not held. A warning with the failure, naming the subscriber and the subscription, is logged for
 * the first {@code hasLock} that throws while the event waits and for every fifth one after it, which is at most about
 * once a second once the event has waited for a second. A {@code hasLock} that throws on a look where one of the
 * causes below lets the event through logs no warning, though a {@code shutdown()} that begins just as the warning is
 * logged can still end the wait after it. An {@link Error} thrown while logging anything for a waiting event is
 * ignored, so the event is neither skipped nor lost.
 * <br>
 * <br>
 * A waiting event can also end its wait without {@code hasLock} reporting the lease held. What happens to it then
 * depends on whether the wrapped model declares {@link RedeliveringSubscriptions} with {@code true}, which this model
 * finds once, as it is built. The blocking MongoDB subscription models declare it, and so do the durable, catch-up and
 * manual start models over one of them.
 * <br>
 * <br>
 * Over a wrapped model that declares it, the event is withdrawn rather than run. The action then throws
 * {@link org.occurrent.retry.AttemptNotMade}, so the wrapped model moves no position past the event and delivers it
 * again on a later resume or start. That happens in these cases:
 * <ul>
 * <li>This model pauses or cancels the subscription in the wrapped model, or stops the wrapped model, and that call
 * has returned. The event waits until it has, and a call that throws withdraws nothing, so the event then waits for
 * the lease again.</li>
 * <li>{@code shutdown()} calls {@code shutdown()} on the wrapped model. Once {@code shutdown()} has begun, the event
 * waits until that call begins, also in the stretches where {@code shutdown()} lets the event through over any other
 * wrapped model, and is withdrawn as it begins, without waiting for it to return. A wrapped model can log the run that
 * delivered such an event as failed once, when the event is withdrawn before the wrapped model has marked itself shut
 * down. When the wrapped model throws from its own {@code shutdown()}, each event after that waits for the lease
 * again.</li>
 * <li>An interrupt of its thread ends a wait between two looks at the lease once {@code shutdown()} has begun, or the
 * interrupt flag is already set as such a wait begins then. The interrupt flag is set as the action throws.</li>
 * </ul>
 * A call that only asks about a subscription or the wrapped model, or starts the wrapped model, does nothing to the
 * event, which goes on waiting. Three rare causes still run the event without the lease, as described for the other
 * wrapped models below, and each logs a warning: a subscription this model has forgotten with no pause, cancel or stop
 * returned since the event began to wait, an interrupt before {@code shutdown()} has begun, and an event delivered on a
 * thread that is inside a call this model makes into the wrapped model. When this node loses the lease and the pause for that is left to a try, because
 * another call holds the lock of the subscription or an event of it waits for the lease, an event of the subscription
 * waits as without the lease until that pause has returned, also when this node holds the lease again by then. The try
 * pauses the subscription in the wrapped model then too, and resumes it once paused, since another node may have
 * delivered the waiting event meanwhile.
 * <br>
 * <br>
 * Over any other wrapped model the event runs as it would without the lease strategy. It is never dropped, but it can
 * run on this node while another node holds the lease and runs it as well, so it can be delivered twice. The first
 * time that happens this model logs a warning that names {@link RedeliveringSubscriptions}. That happens in these cases:
 * <ul>
 * <li>This model calls the wrapped model for a step of its own on the subscription, such as a pause on the loss of
 * the lease, a cancel, or asking whether the wrapped model runs it or holds it paused.</li>
 * <li>This model calls the wrapped model as a whole, to start, stop or shut it down or to ask whether it runs, which
 * lets the waiting events of every competing subscription through. {@code start(..)} and {@code shutdown()} do that,
 * and so does every {@code stop()} that a {@code start(..)} waiting behind it doesn't take back, whether or not the
 * wrapped model runs. A grant, resume or subscribe that runs another competing
 * subscription in the wrapped model does it too, since this model asks whether the wrapped model runs before it runs a
 * competing subscription there. So does a subscribe of a subscription that doesn't compete when it resumes the
 * subscription for a {@code start(true)} that came while the wrapped model made it. Two calls don't. A subscribe while
 * this model is stopped, over a wrapped model that can't hold the subscription paused, runs the subscription there
 * without asking once it holds the lease. A resume of a subscription that doesn't compete asks whether the wrapped
 * model runs without letting any waiting event through.</li>
 * <li>The wrapped model delivers the event on a thread that is inside a call this model makes into it, or hands it
 * over once a cancel of the subscription has returned or a subscribe of it has thrown. That includes a subscription the
 * wrapped model still holds, which it can after a cancel that throws in the wrapped model while the subscription is
 * being made. A call this model passes on to the wrapped model as it is doesn't count. Those are the calls inside
 * {@link #isRunning(String)}, {@link #isPaused(String)} and {@link #subscriptionIds()}, and for a subscription that
 * doesn't compete, the call that subscribes it, pauses it or resumes it as the user asks, and the look at whether it
 * is paused and the resume that a subscribe of it makes for a {@code start(true)} that came meanwhile. Every other call
 * counts. So a cancel of a subscription that doesn't compete counts, and so do the resume of it that
 * {@code start(..)} makes, and the looks a resume of it makes first, at whether the wrapped model runs the
 * subscription and at whether it runs at all.</li>
 * <li>An interrupt of its thread ends a wait between two looks at the lease, or the interrupt flag is already set as
 * such a wait begins.</li>
 * <li>{@code shutdown()} while it waits for the calls already let into the wrapped model, from the start of that wait
 * until it gets past it. A {@code shutdown()} that finds another one under way makes no such wait and lets nothing
 * through. {@code shutdown()} also lets the waiting events through from when it shuts the wrapped model down. When the
 * wrapped model throws from its own {@code shutdown()}, each event after that waits for the lease again, see
 * below.</li>
 * </ul>
 * So a wrapped model that waits in such a call for the thread that delivers the event, as one does that waits for a
 * running action in {@code pauseSubscription} or that delivers while holding a lock the call takes, never holds the
 * call up, on a platform thread or a virtual one. A wrapped model that declares {@link RedeliveringSubscriptions} waits
 * for that thread only for a limited time in a pause, cancel, stop or shutdown, and never in any other call.
 * <br>
 * <br>
 * When an interrupt ended the wait and the interrupt flag was clear as the event came, the action runs with the flag
 * clear, and the flag is set again once the action returns or throws. When one ends the wait of an event withdrawn
 * once {@code shutdown()} has begun, the flag is set as the action throws. In every other case this model does not
 * change the flag, so it can be set while the action runs, for instance when the interrupt comes while this model asks the
 * lease strategy and the strategy then reports the lease held. A lease strategy whose {@code hasLock} clears the flag
 * takes the interrupt instead, also one already set when the event came, and the event then waits for the lease and
 * runs with the flag clear. The MongoDB lease strategies do not change the flag.
 * <br>
 * <br>
 * So a node stops delivering for a subscription once its lease strategy stops reporting the lease held, also while a
 * call for another subscription waits, apart from the events this model lets through in the cases above. The MongoDB
 * lease strategies stop reporting a lease held three quarters of the lease time after the request that last set it
 * was sent, also when every refresh since has failed. An action already running for an event runs to its end.
 * <br>
 * <br>
 * A wrapped model of your own should not hold a lock while it hands an event to the action. If it does, an event that
 * waits for the lease keeps the lock, and everything that needs the lock waits with it until this node holds the lease
 * again or this model lets the event through in one of the cases above, as it does when it pauses the subscription
 * once the lease is lost. Such a model doesn't declare {@link RedeliveringSubscriptions}, since the pause would wait
 * for the lock that the event keeps. With the MongoDB lease strategies that is the next refresh that gets through, which they try
 * every 10 seconds with the default lease time of 20 seconds, so the wait goes on for as long as MongoDB can't be
 * reached. Among the calls that wait are {@link #isRunning(String)}, {@link #isPaused(String)} for a subscription
 * this model has not paused and {@link #subscriptionIds()}, which this model passes on to the wrapped model as they
 * are. A pause, resume or cancel of another subscription that calls the wrapped model waits too, and so does the loss
 * of the lease of another subscription, which pauses it there, and so does a thread of your own that waits for the
 * lock. The subscription
 * models that Occurrent ships hand events over without holding such a lock, so nothing waits with them.
 * <br>
 * <br>
 * This model's monitor is held only to read and write what several subscriptions share, and never while a call waits
 * for the lease strategy or the wrapped model. A pause, resume or cancel, a grant or loss of the lease, and a try hold
 * a lock kept for their subscription instead, and a subscribe registers and subscribes holding neither. So a call that
 * waits for the database through an outage holds up calls for its own subscription and none for any other, unless a
 * {@code stop()} or {@code shutdown()} waits for that call to return. While a {@code stop()} waits, a call for another
 * subscription that may run while this model is stopped, such as a resume the user asks for, waits for it too. While
 * {@code shutdown()} waits, a loss of the lease of another subscription is not acted on, so the wrapped model goes on
 * running that subscription until it is shut down, and the events of it that {@code shutdown()} doesn't let through
 * wait for the lease. A grant or loss of the lease that finds the lock
 * taken, also by a subscribe that is making the subscription, is left to a try. The try takes the lock once the call
 * holding it has returned, and decides from what holds then, so no grant or loss goes unanswered.
 * <br>
 * <br>
 * {@link #start(boolean)} and {@link #stop()} take every subscription at the same time, each on a thread of its own, so
 * a call for one subscription that waits for the lease strategy or the wrapped model holds up no other. They return
 * once each subscription whose lock was free has been taken care of. One whose lock another call holds is handed to a
 * thread of its own. Once it has the lock, that thread applies each {@code start(..)} and {@code stop()} not yet
 * applied to the subscription, oldest first, without letting go of the lock in between. The subscription then ends
 * where it would have with its lock free, also in whether {@code start(false)} keeps it paused afterwards and whether
 * the wrapped model runs. A {@code start(..)} or {@code stop()} is recorded as not applied yet for each subscription it
 * takes in the step that begins it. Any call that takes the lock of one of them after that, a pause, resume, cancel,
 * lease callback or try as much as a later {@code start(..)} or {@code stop()}, applies it before its own, also when
 * the thread of that {@code start(..)} or {@code stop()} has not got to the subscription yet. So a call that begins
 * once a {@code start(..)} or {@code stop()} has begun comes after it. The exception is a {@code stop()} that a
 * {@code start(..)} waiting behind it may still take back, described below. Only a pause, resume or cancel that began
 * after that {@code stop()} applies it first. A lease callback or a try that takes the lock meanwhile does not apply
 * it, and the thread of the {@code stop()} applies it once it is not taken back, so that callback or try comes before
 * it. A pause, resume or cancel also comes before each {@code start(..)} and {@code stop()} that began after it, also
 * when that one began while the pause, resume or cancel waited for the lock. The pause, resume and cancel calls waiting
 * for one lock go on in the order they began, and a lease callback lets each of them that began before the callback
 * came go first. The one exception is a call made on a thread that already holds the subscription's lock, from inside a
 * call this model makes to the lease strategy or the wrapped model. It waits for nothing and applies nothing recorded
 * as not applied yet, so it comes before each {@code start(..)} or {@code stop()} not yet applied to that subscription,
 * also one that began before it. When one of them fails, a competing subscription is tried again like after any other
 * failed call. Any other subscription is tried again by the thread it was handed to, together with each call after it,
 * until that succeeds or this model is shut down. A pause, resume or cancel that finds one of them still failing gives
 * it up when it began before the pause, resume or cancel, so the thread it was handed to does not try it again, applies
 * the ones after it in turn, and is then made all the same. The failure is logged as a warning, and the
 * {@code start(..)} or {@code stop()} does not throw it, also when the pause, resume or cancel applied it before the
 * thread of the {@code start(..)} or {@code stop()} got to the subscription. So a pause, resume or cancel throws what
 * fails in its own call, unless the one it gave up threw an {@link Error}, which it throws once its own call is made.
 * Giving up a {@code start(..)} does not give up starting the wrapped model. A thread of its own tries that until it
 * succeeds, or until a later {@code stop()} or {@code shutdown()}. A {@code start(..)} or {@code stop()} takes every
 * subscription this model knows in the same step that makes it visible to the other calls, so a subscription that a
 * {@code subscribe(..)} records meanwhile is either taken or reads it at its next step. A {@code start(..)} or
 * {@code stop()} that begins while another one runs waits for it to return, in the order they began, with one exception
 * described below.
 * <br>
 * <br>
 * Once {@link #shutdown()} has begun, no call starts the wrapped model or runs a subscription there, and a lease
 * callback that comes after that does nothing. {@code shutdown()} waits for each such call under way to return, for as
 * long as the call takes, apart from a {@code subscribe(..)} and a resume or subscribe of a competing subscription in
 * the wrapped model, see below. It then shuts the lease strategy down, removes this model as its listener, and shuts
 * the wrapped model down. Once the wrapped model's {@code shutdown()} has returned, it makes one attempt to give up each
 * lease, all at once, and waits at most five seconds for them. It does not wait for a registration with the lease
 * strategy under way, and one that returns once {@code shutdown()} has begun makes one attempt to give up the lease it
 * took. The MongoDB lease strategies stop refreshing their leases once they are shut down, so a lease they hold that
 * isn't given up expires after the lease time, and another node can take the subscription over then. A MongoDB lease
 * strategy is only stopped from taking new leases at first, and is shut down once the wrapped model's
 * {@code shutdown()} has returned and the wait for its deliveries described at {@link #shutdown()} is over, just before
 * the leases are given up. Until then it goes on refreshing the leases this node holds. When the wrapped model's
 * {@code shutdown()} is still blocked as that five-second wait ends, the strategy is shut down then, on a thread of its
 * own, and no lease is given up while that {@code shutdown()} blocks. Once it returns, the leases of the subscriptions
 * whose deliveries have ended are given up, and the others expire after the lease time.
 * <br>
 * <br>
 * When the wrapped model throws from its own {@code shutdown()}, that model may still deliver, so {@code shutdown()}
 * makes no attempt to give up the leases this model holds. A later pause, cancel or {@code stop()} can still give a
 * lease up, a registration that returns once {@code shutdown()} has begun still makes its one attempt to give up the
 * lease it took, and a later {@code shutdown()} gives the leases up as described below. Until its lease expires, no
 * other node takes over a subscription whose lease none of these gives up. Each event the wrapped model hands over
 * after the failed {@code shutdown()} waits for the lease again. The MongoDB lease strategies report a lease held for
 * at most three quarters of the lease time after the request that last set it was sent, so such an event goes to the
 * action until then at the latest. After that it waits, and is never skipped, until
 * one of the causes listed above lets it through, such as a later {@code shutdown()}. A later {@code shutdown()} shuts
 * the wrapped model down again, and once that returns, makes one attempt to give up each lease this model held.
 * <br>
 * <br>
 * When the lease strategy throws from its own {@code shutdown()} or from {@code removeListener(..)},
 * {@code shutdown()} still shuts the wrapped model down and, when that returns, makes its attempt to give up each
 * lease. A lease strategy whose own {@code shutdown()} threw may go on refreshing a lease that isn't given up.
 * {@code shutdown()} throws the first failure, the wrapped model's ahead of the lease strategy's, with every later one
 * added to it as suppressed. The failure is thrown as it is, a checked one too, without being wrapped.
 * <br>
 * <br>
 * A {@code shutdown()} called while another one is under way returns at once, on any thread, and runs none of the steps
 * above. So it can return before this model is shut down, and it doesn't throw what the one under way throws. A caller
 * that needs the outcome calls {@code shutdown()} again once the one under way has returned. A {@code shutdown()} called
 * while none is under way runs every step, also after one that threw.
 * <br>
 * <br>
 * A competing subscription made while this model is stopped goes to the wrapped model straight away, through
 * {@link SubscriptionModel#subscribePaused}, which holds it paused whether or not the wrapped model runs. It starts from
 * the position the wrapped model gives a subscription made while that model is stopped. For a
 * {@code DurableSubscriptionModel} with no stored position, that is the position when {@code subscribe(..)} was called,
 * so an event written before {@link #start(boolean)} is delivered. The subscription competes for its lease once this
 * model is started, with or without resuming subscriptions automatically, and winning the lease resumes it, or
 * subscribes it in the wrapped model when that model does not have it.
 * <br>
 * <br>
 * A competing subscription made while this model runs goes to the wrapped model through {@code subscribePaused} too,
 * once this node has won its lease, and is resumed there only when this node still holds the lease after that. So one
 * whose lease goes to another node while the wrapped model makes it delivers nothing, and waits for a grant.
 * <br>
 * <br>
 * A wrapped model that refuses {@code subscribePaused} with {@link UnsupportedOperationException}, as its default
 * implementation does, makes the fourth exception. A subscription made while this model is stopped competes for its
 * lease straight away and, when this node wins it, is subscribed in that wrapped model without starting it. When the
 * wrapped model runs it, it delivers events before {@link #start(boolean)}. Waiting for {@code start()} instead would
 * subscribe it where that model starts a subscription at that moment, past every event written in between, and losing
 * no event ranks above what {@code stop()} promises. Its events still wait for the lease as described above, and
 * {@code start()} finds it started. Once it has won the lease it competes as one the user resumed does, so losing the
 * lease pauses it and a later grant resumes it. One that loses the lease when it registers, or that the wrapped model
 * holds paused, waits for {@code start()} and competes from there, so a stopped node competes for nothing it does not
 * deliver.
 * <br>
 * <br>
 * The wrapped model is started, without resuming what it holds paused, before a subscription whose lease this node
 * holds is subscribed or resumed there, since a stopped model holds a new subscription paused. Every {@code start(..)}
 * starts it the same way when it is not running, so the wrapped model runs while this model is started, unless {@code
 * stop()} was called on the wrapped model itself. When a call of this model that can start the wrapped model finds it
 * not running, such as after {@code stop()} on the wrapped model itself, each competing subscription this model records
 * as running and whose lease this node holds runs there again once the wrapped model is started, also when starting it
 * took effect and then threw. Among the calls that do this are {@code start(..)}, a lease granted for another
 * subscription, a {@code subscribe(..)} that wins its lease and a resume of any subscription. A {@code start(..)}
 * returns without waiting for such a subscription to run, see {@link #start(boolean)}. The other calls leave it to a
 * try.
 * <br>
 * <br>
 * Pause a competing subscription through {@link #pauseSubscription(String)} on this model, not on the wrapped model.
 * This model decides whether a competing subscription runs. One it records as running and whose lease this node holds
 * runs again on the next {@code start(..)}, with or without resuming subscriptions automatically, on a grant of its
 * lease while this model is started and on a resume of it, also when the wrapped model holds it paused while it runs.
 * A {@code start(..)} returns without waiting for it to run. So a pause called directly on the wrapped model lasts only until one of those calls, and so does a {@code stop()} and
 * {@code start(..)} called on the wrapped model itself. A subscription the user paused on the wrapped model before
 * calling {@code stop()} there runs again on any of the calls above that start the wrapped model. One whose pause
 * through this model took effect in the wrapped model and then threw counts as paused through this model, and stays
 * paused through {@code start(false)}.
 * <br>
 * <br>
 * A competing subscription can't be resumed at a position through this model, so
 * {@code RepositionableSubscriptions.findIn(..)} on it answers empty. A resume at a position through the wrapped model
 * would run the subscription while this model still records it as paused and no lease is competed for, and on a node
 * that doesn't hold the lease, a durable model beneath would store the position over the one the lease holder stored.
 * <br>
 * <br>
 * A model built over a wrapped model that is not running is stopped until its first {@code start(..)}, as
 * if {@code stop()} had been called on it. Until a {@code start(..)} has returned without throwing, each one resumes
 * every subscription that is paused, with either flag, also one {@code stop()} paused, except one the user paused and
 * has not resumed since, which {@code start(false)} keeps paused. Once a {@code start(true)} has resumed such a
 * subscription, {@code start(false)} resumes it too, also when that {@code start(true)} threw for another subscription.
 * Calling {@code start()} on the wrapped model instead runs the
 * subscriptions that do not compete but never registers a competing one for its lease, so every event of a competing
 * one waits. A warning is logged the first time that happens for each such subscription. Calling it on both models, in
 * either order, runs a competing subscription once this node holds its lease. Cancelling a competing subscription
 * directly on the wrapped model is not supported. This model may then take a later subscription with that id in the
 * wrapped model for its own, and pause, resume or cancel it there. Calling {@code stop()} directly on the wrapped model
 * while a call through this model is under way is not supported either. It can leave a competing subscription whose
 * lease this node holds paused in the wrapped model. A call checks that this model is not stopped under the lock {@code stop()} takes to record that it is,
 * and {@code stop()} stops the wrapped model only once every call let through before that has returned. So a {@code
 * stop()} that has returned is never followed by a start of the wrapped model for a subscription it overtook, or by a
 * resume there of one that does not compete. {@code stop()} waits for such a call for as long as the call takes. For a
 * {@code DurableSubscriptionModel} that includes reading the stored position, which the MongoDB checkpoint storages
 * retry by default for as long as the database cannot be reached. A resume or subscribe of a competing subscription in
 * the wrapped model is waited for only while it starts the wrapped model. A {@code stop()} or {@code shutdown()} that
 * begins after that returns without waiting for the call. Once a {@code stop()} has begun, an event the call lets the
 * wrapped model deliver waits, as described above. Once the call returns, the subscription is paused in the wrapped
 * model, which lets such an event run, and a wrapped model that the call started is stopped again, unless a {@code
 * start(..)} has come since. A {@code subscribe(..)} is an exception too. Neither {@code stop()} nor {@code shutdown()}
 * waits for the wrapped model to make the subscription, and the subscribe decides from what holds once it has. A
 * competing subscription is then paused in the wrapped model when this model is stopped, as at any other step, and
 * competes for its lease once this model is started. A wrapped model that started itself to make it is stopped again,
 * unless a {@code start(..)} or a call allowed while stopped has come since. One that does not compete stays in the
 * wrapped model as one made once {@code stop()} has returned does. When this model is shut down by then, the subscribe
 * throws, and pauses what it made when the wrapped model still runs it.
 * <br>
 * <br>
 * A call {@code stop()} refuses is refused at once, and only a call allowed while stopped, such as a resume that began
 * after {@code stop()} did, waits until the wrapped model is stopped and then runs. A resume
 * of a subscription that does not compete is allowed while stopped too. {@code stop()} waits for one under way before
 * it stops the wrapped model, and one that comes once {@code stop()} has stopped it does what the wrapped model does
 * with a resume while it is stopped. Some wrapped models, {@code InMemorySubscriptionModel} among them, start again
 * then and deliver. A resume of a competing subscription that began before {@code stop()} did is refused
 * instead, and {@code stop()} pauses the subscription after it, as it would have had the resume run first. That resume
 * starts nothing, so when the wrapped model does not run, {@code stop()} finds nothing to stop there, and a subscription
 * that does not compete and was resumed in the meantime stays resumed in the stopped wrapped model, where the resume
 * running first would have had {@code stop()} stop it. {@code stop()} waits for a call in the wrapped model only while
 * no {@code start(..)} is waiting behind it. Once one is, also one that was waiting before {@code stop()} got to the call,
 * {@code stop()} returns without stopping the wrapped model or a subscription, and the {@code start(..)} decides for
 * every subscription. Until then a pause, resume or cancel that began after {@code stop()} stops its subscription
 * before making its own call, as it would have had {@code stop()} got there first, and that subscription stays stopped
 * unless its own call or the {@code start(..)} changes that. {@code stop()} pauses a subscription in the wrapped model
 * only once it is done stopping that model, and only one that this model records as running and the wrapped model runs
 * when {@code stop()} gets to it, unless a resume that began after {@code stop()} has let it run. A failure to pause a
 * competing consumer in the wrapped model that such a pause, resume or cancel meets before that leaves the consumer
 * registered. {@code stop()} throws it when, once {@code stop()} gets to that subscription, the wrapped model runs it or
 * cannot say whether it does, and no such resume has let it run. Otherwise {@code stop()} logs it as a warning. Unless
 * such a resume has let the subscription run, {@code stop()} then stops it as it stops any other and throws what fails
 * there, such as the lease strategy failing to unregister it for {@code stop()}. If another call holds the lock of the
 * subscription by then, that call, or at the latest the try of the subscription once it gets the lock, tries to
 * unregister it instead, again unless such a resume has let it run. When the unregister of the try fails, the try
 * releases the lease only if the lease strategy still reports it held. Any other failure such a pause, resume or
 * cancel meets stopping a competing consumer, such as the lease strategy failing to unregister it for that call,
 * {@code stop()} throws, as it throws what it meets itself when it gets to that subscription first. A second
 * {@code stop()} waiting behind it waits for it to return instead.
 */
@NullMarked
public class CompetingConsumerSubscriptionModel implements SubscriptionModelWrapper, SubscriptionModel, SubscriptionModelLifeCycle, IntrospectableSubscriptions, CompetingConsumerListener {
    private static final Logger log = LoggerFactory.getLogger(CompetingConsumerSubscriptionModel.class);

    private final SubscriptionModel delegate;
    private final CompetingConsumerStrategy competingConsumerStrategy;

    private final AtomicBoolean stoppedByUser = new AtomicBoolean(false);
    // Consumers the user resumed since stop(), and ones made since that a wrapped model refusing subscribePaused runs,
    // which compete and run although this model is stopped
    private final Set<SubscriptionIdAndSubscriberId> mayRunWhileStopped = ConcurrentHashMap.newKeySet();

    private final ConcurrentMap<SubscriptionIdAndSubscriberId, CompetingConsumer> competingConsumers = new ConcurrentHashMap<>();
    // Subscriptions whose StartAt position indicated they should not use the competing consumer model
    private final Set<String> nonCompetingConsumersSubscriptions = Collections.newSetFromMap(new ConcurrentHashMap<>());
    // Ids a subscribe is making right now, read and written under the monitor only. A second subscribe for one of them
    // is refused before the first records it.
    private final Map<String, BeingMade> subscriptionsBeingMade = new HashMap<>();
    // Set once shutdown() has begun, and never cleared
    private volatile boolean shutDown;
    // Set as the shutdown() under way begins to wait for the calls let into the wrapped model, until it gets past that
    // wait. Set again from when it shuts the wrapped model down until that throws, if it does. Every event waiting in
    // awaitTheLease then goes without the lease, apart from one over a wrapped model that redelivers, which goes on
    // waiting until wrappedModelShutDownBegun is set.
    private volatile boolean everyEventGoes;
    // Set as the shutdown() under way calls shutdown() on the wrapped model, until that throws, if it does. Every event
    // waiting in awaitTheLease over a wrapped model that redelivers is then withdrawn at once.
    private volatile boolean wrappedModelShutDownBegun;
    // Set while a shutdown() runs its steps, from before its wait for the calls let into the wrapped model until it
    // ends. Only that call writes everyEventGoes.
    private final AtomicBoolean shutdownUnderWay = new AtomicBoolean();
    // What the strategy knows of each consumer, as far as this model can tell. TRUE once a register has returned, FALSE
    // while a register or an unregister is under way or after one threw, and no entry once an unregister has returned.
    private final ConcurrentMap<SubscriptionIdAndSubscriberId, Boolean> registrations = new ConcurrentHashMap<>();
    // The try under way for each consumer a call failed for, or a lease callback handed over, which a thread of its own
    // brings to where it belongs. Added and removed under the monitor only, and removed on every path that ends the
    // thread, so the next failure for the consumer starts a new try.
    private final Map<SubscriptionIdAndSubscriberId, Try> tries = new HashMap<>();
    // Consumers recorded as running while they register, which the caller resumes once the register returns, read and
    // written under the consumer's lock. A grant during the register finds them recorded as running before the wrapped
    // model runs them.
    private final Set<SubscriptionIdAndSubscriberId> resumedOnceRegistered = ConcurrentHashMap.newKeySet();
    // Per competing consumer, from its subscribe until it is forgotten, what its handles throw once the wrapped model
    // refused its start
    private final ConcurrentMap<SubscriptionIdAndSubscriberId, StartRefusal> startRefusals = new ConcurrentHashMap<>();
    // Per competing consumer, the failure of a call that no later try has made succeed. Written, and cleared by a try,
    // under the monitor the try decides under, so a failure handed over after a try decided it was done starts a new
    // try rather than being cleared by the old one. A cancel removes it without the monitor as it forgets the consumer,
    // and the forget of a refused start and a subscribe of the id again remove it under the monitor.
    private final ConcurrentMap<SubscriptionIdAndSubscriberId, CompetingConsumerStatus.Failure> failing = new ConcurrentHashMap<>();
    // Per competing consumer held paused after the wrapped model refused it, the refusal, until a resume by the user or
    // a start(true) moves the consumer out of that pause
    private final ConcurrentMap<SubscriptionIdAndSubscriberId, CompetingConsumerStatus.Failure> heldAfterARefusal = new ConcurrentHashMap<>();
    // Per subscription id forgotten after the wrapped model refused its start, until the id is subscribed again or
    // cancelled, or this model is shut down
    private final ConcurrentMap<String, CompetingConsumerStatus> givenUp = new ConcurrentHashMap<>();
    // Per subscription id forgotten after the wrapped model refused its start, the status a read answers until giving its
    // lease back has returned or thrown. Read and written under the monitor only. The id stays in use until then, so a
    // subscribe of it can't register a lease that the unregister under way would remove. The status is stored whole, so
    // a read of it doesn't ask the lease strategy, which may answer only once the unregister has.
    private final Map<String, CompetingConsumerStatus> leasesGivenBackAfterARefusal = new HashMap<>();
    // Told before the listeners the application added to the wrapped model, so one of those that never returns can't
    // keep this model from giving back the lease of a refused subscription
    private final StartRefusalListener startRefusalListener = new StartRefusalListeners.ToldFirst() {
        @Override
        public void handleStartRefusal(String subscriptionId, UnsupportedStartAtException refusal) {
            startRefused(subscriptionId, refusal);
        }

        @Override
        public void handleHeldPaused(String subscriptionId, UnsupportedStartAtException refusal) {
            heldPausedInTheWrappedModel(subscriptionId, refusal);
        }

        @Override
        public void handleHeldPaused(String subscriptionId, CatchupCannotResumeException refusal) {
            heldPausedInTheWrappedModel(subscriptionId, refusal);
        }

        @Override
        public void handleStoredPositionMovedEarlier(String subscriptionId, CheckpointWriteConditionNotFulfilledException refusal) {
            replayFromTheStoredPosition(subscriptionId);
        }
    };
    // Per competing consumer whose checkpoint save the wrapped model reported as refused because another node's start
    // position moved the stored position earlier, until a try pauses the consumer in the wrapped model. The
    // decision after that pause resumes it while this node holds the lease, and the resume replays from the stored
    // position
    private final Set<SubscriptionIdAndSubscriberId> replaysOwed = ConcurrentHashMap.newKeySet();
    // A handle waits for a refusal to be acted on only when the wrapped model reports it
    private final boolean wrappedModelReportsStartRefusals;
    // Waited for after a call failed, and doubled after each failure that follows, up to the most. A lease callback
    // handed to a try is acted on without waiting, since nothing failed.
    private static final Duration RECONCILE_FIRST_BACKOFF = Duration.ofMillis(100);
    // How often a thread waiting for a subscription's lock checks whether this model is shut down
    private static final Duration SHUTDOWN_CHECK_INTERVAL = Duration.ofMillis(100);
    // How long a thread that took a subscription's lock ahead of a call that comes first waits before it looks again.
    // That is a thread the subscription was handed to ahead of a pause, resume or cancel, or a pause, resume or cancel
    // ahead of a try for a lease callback that came before it.
    private static final Duration LEFT_TO_A_CALL_WAITING = Duration.ofMillis(10);
    // What a try lets go first when no lease callback is handed to it, which is every pause, resume or cancel waiting
    private static final long NO_LEASE_CALLBACK = Long.MAX_VALUE;
    private static final Duration RECONCILE_MAX_BACKOFF = Duration.ofSeconds(2);
    private static final String WRAPPED_MODEL_START_THREAD = "occurrent-competing-consumer-wrapped-model-start";
    // A consumer that keeps failing warns on every fifth try, which is every ten seconds once the backoff has reached two
    private static final int RECONCILE_TRIES_BETWEEN_WARNINGS = 5;
    // A try makes at most two calls when nothing changes while it runs, and four when a stop() comes in between. More
    // means the lease, stop() and start() keep changing what it has to do, and the try then fails, so the next one
    // waits for the backoff.
    private static final int CALLS_PER_RECONCILE_TRY = 8;
    // How long shutdown() waits for the one attempt it makes to give up each lease. A lease it does not give up expires
    // on its own after the lease time.
    private static final Duration LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN = Duration.ofSeconds(5);
    // How long a give-up waits for the deliveries running in the wrapped model before it is warned about, and again each
    // time this passes. It keeps waiting, since giving the lease up then lets another node deliver what this node still
    // delivers.
    private static final Duration GIVE_UP_OVERDUE_AFTER = Duration.ofSeconds(10);
    // One per subscription id while a thread holds or waits for it, always taken before the monitor. Every call for a
    // subscription holds it while it calls the lease strategy or the wrapped model, and none of them holds the monitor
    // then. A pause, resume or cancel of that subscription waits for it. A lease callback, start() and stop() take it
    // only when it is free, and hand the subscription over otherwise, so none of them waits for a call that waits for
    // the database. Whatever takes it first applies each start() and stop() handed over and not applied yet before its
    // own call. The entry goes once no thread holds or waits for it, so ids cancelled long ago keep no lock.
    private final ConcurrentMap<String, SubscriptionLock> subscriptionLocks = new ConcurrentHashMap<>();
    // Held for the whole of start(..) and stop(), so a second one waits for the first to return instead of taking over
    // from it part way, in the order they came. Taken before any other lock. The one exception is a start(..) waiting
    // behind a stop() that has calls under way in the wrapped model to wait for, which that stop() returns for, see
    // startsWaiting.
    private final ReentrantLock lifecycleLock = new ReentrantLock(true);
    // The start(..) calls waiting for lifecycleLock, read and written under wrappedModelStart only. A stop() with calls
    // under way in the wrapped model to wait for returns without stopping anything while one waits, since the start(..)
    // it lets in decides for every subscription this model knows. A pause, resume or cancel that began after that stop()
    // still stops its subscription first, see stopThatMayBeTakenBack. Anything else waiting for the lock waits for the
    // stop().
    private int startsWaiting;
    // Held while stop() records that this model is stopped, and while a call checks that it is not before it starts
    // the wrapped model or runs a subscription there, which it counts in runsInTheWrappedModel
    private final Object wrappedModelStart = new Object();
    // Calls under way that start the wrapped model or run a subscription there, admitted while this model was not
    // stopped, read and written under wrappedModelStart only. stop() waits for them before it stops the wrapped model,
    // so nothing they start is left running after it.
    private int runsInTheWrappedModel;
    private final ThreadLocal<int[]> runsInTheWrappedModelOnThisThread = ThreadLocal.withInitial(() -> new int[1]);
    // Per competing subscription id, what its action asks before it runs an event, see awaitTheLease
    private final ConcurrentMap<String, Delivery> deliveries = new ConcurrentHashMap<>();
    // Whether the wrapped model declares that it delivers an event again whose action threw AttemptNotMade, found once
    // as this model is built. An event that waits for the lease is then withdrawn rather than let through, see
    // awaitTheLease.
    private final boolean wrappedModelRedelivers;
    // Whether the wrapped model keeps no history, so a consumer that takes a lease over could not get what the previous
    // owner had not handled. A subscription that would compete is then refused.
    private final boolean wrappedModelIsProcessLocal;
    // Set once an event went to the action without the lease over a wrapped model that doesn't redeliver
    private final AtomicBoolean warnedOfALetThrough = new AtomicBoolean();
    // Consumers that lost the lease over a wrapped model that redelivers, with the pause that loss calls for left to a
    // try. Another node may deliver an event meanwhile that waits here, so the event waits as without the lease, also
    // once this node holds the lease again, until a pause, cancel or stop in the wrapped model has returned and
    // withdrawn it. Cleared by that, by a try that finds the wrapped model not running the consumer or finds it
    // forgotten, and by shutdown().
    private final Set<SubscriptionIdAndSubscriberId> prohibitionsLeftToATry = ConcurrentHashMap.newKeySet();
    private final ThreadLocal<int[]> callsIntoTheWrappedModelOnThisThread = ThreadLocal.withInitial(() -> new int[1]);
    // How long an event waits before its action asks again whether it may run it, doubled up to the most
    private static final long DELIVERY_FIRST_WAIT_MILLIS = 10;
    private static final long DELIVERY_MAX_WAIT_MILLIS = 200;
    // An event whose lease strategy keeps throwing warns on the first look that throws and on every fifth after it, as a
    // consumer tried again does, which is at most about once a second once the wait between looks has reached 200 ms
    private static final int LEASE_LOOKS_BETWEEN_WARNINGS = RECONCILE_TRIES_BETWEEN_WARNINGS;
    // The stop() that is waiting for those calls and stopping the wrapped model, or 0, read and written under
    // wrappedModelStart only. A call that would start the wrapped model or run a subscription there waits for it.
    private long stoppingTheWrappedModel;
    // The stop() in effect, or 0 while this model is started, read and written under wrappedModelStart only. A consumer
    // is let run while stopped only under the stop() it was decided under, so a later stop() that cleared
    // mayRunWhileStopped is not undone by a decision made before it.
    private long stopInEffect;
    // The last stop() that began, or 0, read and written under wrappedModelStart only. A start(..) applied after a later
    // stop() began runs nothing in the wrapped model, also once a start(..) after that stop() has begun.
    private long lastStopBegun;
    // The last stop() that let a call allowed while stopped into the wrapped model, read and written under
    // wrappedModelStart only. That call may have started the wrapped model, which only a later stop() stops again.
    private long stopThatLetACallRun;
    // Set when the wrapped model was not running as this model was built, until the first start(..) begins, and written
    // under the monitor only. A held event of a competing subscription warns that no start(..) made it compete.
    private volatile boolean notStartedSinceBuilt;
    // Set when the wrapped model was not running as this model was built, until a start(..) returns without throwing,
    // read and written under the monitor only. Until then a subscription is held paused because this model never ran,
    // or because a stop() paused what a start(..) that threw had begun, so a start(..) resumes it with either flag,
    // unless the user paused it.
    private boolean noStartReturnedSinceBuilt;
    // The subscriptions the user paused while noStartReturnedSinceBuilt was set and has not resumed since, added under
    // the monitor while it is set and removed under the subscription's lock. A start(false) keeps them paused, and a
    // start(true) that resumes one removes it. Read only by a start(..) that began while noStartReturnedSinceBuilt was
    // set, which a thread it was handed to can apply after it returned.
    private final Set<String> pausedByTheUserBeforeAStartReturned = ConcurrentHashMap.newKeySet();
    // The competing consumers recorded as running here when this model found the wrapped model not running, which
    // paused them there. Each is resumed there once this node holds its lease and the wrapped model runs, and is removed
    // from the set once it is resumed or found running there. One paused there while the wrapped model kept running stays
    // out of it, and runs again on a start(..), a grant of its lease or a resume of it.
    private final Set<SubscriptionIdAndSubscriberId> pausedByAStopOfTheWrappedModel = ConcurrentHashMap.newKeySet();
    // Set once a start(..) has thrown, until a later one returns without throwing, so isRunning() returns false and a
    // caller that starts this model only when it is not running tries again
    private volatile boolean lastStartThrew;
    // The start(..) applied on this thread, set while it is applied to one subscription
    private final ThreadLocal<@Nullable Lifecycle> lifecycleAppliedOnThisThread = new ThreadLocal<>();
    // True on a thread that a start(..) or stop() waits for, while that thread holds the lock of one subscription and
    // applies to it the calls handed over for it and then that start(..) or stop(). Such a thread hands to the try of
    // the subscription the resume of one the wrapped model holds paused, and of one stop() paused that a start(false)
    // resumes.
    private final ThreadLocal<Boolean> aLifecycleCallWaitsForThisThread = ThreadLocal.withInitial(() -> false);
    // The consumer a try is working on, set on the thread of that try. A lease callback out of the try's own call to
    // the strategy is left to the try, which decides again once that call returns.
    private final ThreadLocal<@Nullable SubscriptionIdAndSubscriberId> triedOnThisThread = new ThreadLocal<>();
    // True on a thread this model started, see interruptAgainIfInterrupted
    private final ThreadLocal<Boolean> onAThreadOfItsOwn = ThreadLocal.withInitial(() -> false);
    // The consumers whose action runs on this thread, also one an action delivers to on it, so a shutdown() from such
    // an action doesn't wait on the drain of its own delivery, see shutDownOnce
    private final ThreadLocal<Set<SubscriptionIdAndSubscriberId>> deliveringOnThisThread = ThreadLocal.withInitial(HashSet::new);
    // Counts every start(..) and stop(), read and written under the monitor only
    private long lifecycleCalls;
    // Numbers each pause, resume or cancel that waits for the lock of its subscription, in the order they began, read
    // and written under the monitor only
    private long callsWaited;
    // The start(..) and stop() calls not applied yet to each subscription id, read and written under the monitor only.
    // A start(..) or stop() is handed over to each subscription it applies to in the block that begins it, so any call
    // that takes the lock of one of them after that applies it first. One whose own thread finds the lock taken gets a
    // thread of its own, which takes the lock and applies each one handed over, oldest first. An entry stays while a
    // start(..) or stop() is being applied, so its own thread finds itself applied already instead of applying itself
    // again or starting another thread.
    private final Map<String, HandedOver> handedOver = new HashMap<>();
    // Runs on such a thread once it has failed and let go of the lock, before it waits out its backoff. Exists so a
    // test can stand there, which nothing outside this model can.
    private volatile Runnable beforeAHandedOverThreadBacksOff = () -> {
    };
    // Runs on the thread of a try before it waits for its backoff, which a try that is to act at once does not. Exists
    // so a test can tell one from the other without measuring time.
    private volatile Runnable beforeATryWaitsForItsBackoff = () -> {
    };
    // Runs on the thread of a try once the try has failed and let go of the lock of its subscription, before anything
    // else. Exists so a test can stand there, which nothing outside this model can.
    private volatile Runnable onceAFailedTryHasLetGoOfTheLock = () -> {
    };
    // Runs on the thread of a pause, resume or cancel once it counts as waiting for the lock of its subscription, before
    // it waits. Exists so a test can stand there, which nothing outside this model can.
    private volatile Runnable beforeACallWaitsForTheLock = () -> {
    };
    // Runs on the thread of a start(..) or stop() once it has begun, before it gets to any subscription. Exists so a
    // test can stand there, which nothing outside this model can.
    private volatile Runnable onceAStartOrStopHasBegun = () -> {
    };
    // Runs on the thread of a cancel once its subscription id is free for a new subscribe, before the cancel has
    // returned. Exists so a test can stand there, which nothing outside this model can.
    private volatile Runnable onceACancelHasFreedTheId = () -> {
    };
    // Runs on the thread that forgets a consumer after the wrapped model refused its start, once its subscription id is
    // free for a new subscribe and before the lease is given back. Exists so a test can stand there, which nothing
    // outside this model can.
    private volatile Runnable onceARefusedStartHasFreedTheId = () -> {
    };
    // Runs on the thread that forgets a consumer after the wrapped model refused its start, under the monitor, once its
    // given-up status is recorded and before its subscription id is free. Exists so a test can stand there, which
    // nothing outside this model can.
    private volatile Runnable onceAGivenUpStatusIsRecorded = () -> {
    };
    // The start(..) or stop() being applied to every subscription, or 0, read and written under the monitor only
    private long lifecycleBeingApplied;
    // The stop() that a start(..) waiting behind it may still take back, or 0, read and written under the monitor only.
    // Only a pause, resume or cancel that began after it applies it to a subscription before its own thread does, since
    // that call decides where the subscription ends either way. Any other call leaves it to the thread of the stop(),
    // which applies it only once it is not taken back.
    private long stopThatMayBeTakenBack;
    // The latest start(..) whose start of the wrapped model a pause, resume or cancel gave up along with the rest of
    // what it handed over for one subscription, or null, read and written under the monitor only. While it is set a
    // thread of its own starts the wrapped model for it.
    private @Nullable Lifecycle wrappedModelStartGivenUp;

    public CompetingConsumerSubscriptionModel(SubscriptionModel subscriptionModel, CompetingConsumerStrategy strategy) {
        requireNonNull(subscriptionModel, "Subscription model cannot be null");
        requireNonNull(strategy, CompetingConsumerStrategy.class.getSimpleName() + " cannot be null");
        this.delegate = subscriptionModel;
        this.competingConsumerStrategy = strategy;
        // Built stopped, the same as a model with no subscription after stop(), so nothing runs until start(..). A
        // failing isRunning() is thrown from here. Built as started, the model would leave every subscription that does not
        // compete paused with nothing to resume it. Built as stopped, it would wait for a start(..) that a caller
        // reading isRunning() as the wrapped model's answer may never make.
        if (!subscriptionModel.isRunning()) {
            Lifecycle stop = beginLifecycle(false, false);
            stoppedByUser.set(true);
            stopInEffect = stop.id();
            lastStopBegun = stop.id();
            notStartedSinceBuilt = true;
            noStartReturnedSinceBuilt = true;
        }
        this.wrappedModelRedelivers = RedeliveringSubscriptions.findIn(subscriptionModel).map(RedeliveringSubscriptions::redeliversAnAttemptNotMade).orElse(false);
        this.wrappedModelIsProcessLocal = subscriptionModel.hasCapability(ProcessLocalSubscriptions.class);
        this.competingConsumerStrategy.addListener(this);
        // A catch-up is found here also over a model that reports no refusals, and then answers false, so a handle doesn't
        // wait for a report nothing sends
        this.wrappedModelReportsStartRefusals = StartRefusalReportingSubscriptions.findIn(subscriptionModel).map(model -> {
            model.addStartRefusalListener(startRefusalListener);
            return model.reportsStartRefusals();
        }).orElse(false);
    }

    /**
     * Start listening to cloud events persisted to the event store using the supplied start position and <code>filter</code>.
     *
     * @param subscriberId   The unique if of the subscriber
     * @param subscriptionId The id of the subscription, must be unique in this subscription model instance! Other
     *                       instances are expected to use the same subscription id, since that is what makes them
     *                       compete for it.
     * @param filter         The filter to use to limit which events that are of interest from the EventStore.
     * @param startAt        The position to start the subscription from
     * @param action         This action will be invoked for each cloud event that is stored in the EventStore.
     * @throws DuplicateSubscriptionIdException If this subscription model instance already has a subscription with this id.
     * @throws IllegalStateException            If this model is shut down, or is shut down or has the subscription
     *                                          cancelled while it is being made. Also thrown, before anything is
     *                                          registered, for a subscription that would compete over a model that
     *                                          keeps no history, such as an {@code InMemorySubscriptionModel}. A
     *                                          {@code startAt} that returns {@code null} for this model makes the
     *                                          subscription not compete.
     *                                          <p>
     *                                          A failure of the wrapped model or the lease strategy before the wrapped
     *                                          model has made the subscription is thrown too. Nothing is then recorded,
     *                                          and the registration is given up. A
     *                                          {@link CheckpointWriteConditionNotFulfilledException} for a newer write
     *                                          version stored is not thrown, unless the wrapped model still holds the
     *                                          subscription, running or paused, or throws when asked whether it does. An
     *                                          {@link Error} it throws then is thrown in place of the refusal.
     *                                          Otherwise the subscription is kept and
     *                                          waits for the lease, as the class documentation describes. For a competing subscription, a failure
     *                                          once the wrapped model has made it is logged as a warning instead, the
     *                                          subscription is recorded, and {@code subscribe} returns. What failed is
     *                                          then tried again on a thread of its own, until the subscription is
     *                                          registered with the lease strategy while this model is started, and runs
     *                                          in the wrapped model only while this node holds its lease. A subscription
     *                                          that does not compete is not tried again. When resuming it for a
     *                                          {@code start(true)} that came while the wrapped model made it fails,
     *                                          {@code subscribe} throws that failure. The subscription is recorded by
     *                                          then, and unless that resume took effect before it threw, it stays paused
     *                                          in the wrapped model, where
     *                                          {@link #resumeSubscription(String)} or a later {@code start(true)}
     *                                          resumes it and {@link #cancelSubscription(String)} cancels it.
     */
    // Registers with the lease strategy and subscribes in the wrapped model holding neither the monitor nor the
    // subscription's lock, since a registration retries through a whole database outage and a wrapped subscribe can
    // take as long as opening a change stream. Every other step runs under the subscription's lock and decides from
    // what holds at that moment.
    public Subscription subscribe(String subscriberId, String subscriptionId, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        Objects.requireNonNull(subscriberId, "SubscriberId cannot be null");
        Objects.requireNonNull(subscriptionId, "SubscriptionId cannot be null");
        actOnARefusedStartNotActedOnYet(subscriptionId);
        BeingMade beingMade = reserveSubscriptionId(SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId));
        try {
            boolean competes = startAt.get(new SubscriptionModelContext(CompetingConsumerSubscriptionModel.class)) != null;
            if (competes && wrappedModelIsProcessLocal) {
                throw new IllegalStateException("Subscription " + subscriptionId + " can't compete for its lease, since " + getWrappedSubscriptionModel().getClass().getSimpleName()
                        + " keeps no history, so a consumer that takes the lease over gets none of the events the previous owner had not handled. Use a durable subscription model,"
                        + " or a StartAt that returns null for " + CompetingConsumerSubscriptionModel.class.getSimpleName() + " so the subscription doesn't compete and runs on every node.");
            }
            // A cancel or shutdown while the StartAt was asked for is seen before the wrapped model is called
            synchronized (this) {
                if (shutDown || beingMade.cancelled) {
                    throw notMade(beingMade);
                }
            }
            if (!competes) {
                // Not allowed to start the competing consumer subscription, delegate to parent instead. One case: a
                // non-durable in-memory subscription started on multiple nodes, where every node should receive every
                // event, so competing consumption is not wanted.
                // Neither stop() nor shutdown() waits for this, since over a durable model it reads the stored position,
                // which retries for as long as the database cannot be reached. What a shutdown() that began meanwhile
                // makes of it is decided once it returns.
                beingMade.subscription = getWrappedSubscriptionModel().subscribe(subscriptionId, filter, startAt, action);
                recordNonCompetingSubscription(beingMade);
                return beingMade.subscription;
            }
            return makeCompetingConsumerSubscription(beingMade, filter, startAt, action);
        } finally {
            releaseSubscriptionId(beingMade);
        }
    }

    // A handle stops waiting for a refusal to be acted on after 2 seconds and throws it, so a caller that subscribes the id
    // again at once can come before the report is acted on. With the subscription's lock free the subscribe acts on it
    // first, so the id is free unless the wrapped model holds the subscription again. The lock is only tried, since the
    // call holding it can be stalled, and the subscribe then finds the id in use and throws at once.
    private void actOnARefusedStartNotActedOnYet(String subscriptionId) {
        if (startRefusals.entrySet().stream().noneMatch(e -> e.getKey().subscriptionId().equals(subscriptionId) && e.getValue().reported.get() != null)) {
            return;
        }
        @Nullable SubscriptionLock lock = tryLockSubscription(subscriptionId);
        if (lock == null) {
            return;
        }
        applyWhatWasHandedOverOrUnlock(subscriptionId, lock);
        try {
            startRefusals.keySet().stream().filter(key -> key.subscriptionId().equals(subscriptionId)).toList().forEach(this::forgetIfItsStartWasRefused);
        } finally {
            lock.unlock();
        }
    }

    private synchronized BeingMade reserveSubscriptionId(SubscriptionIdAndSubscriberId key) {
        if (shutDown) {
            throw new IllegalStateException("Subscription " + key.subscriptionId() + " was not made, since " + CompetingConsumerSubscriptionModel.class.getSimpleName() + " is shut down");
        }
        if (isSubscriptionIdInUse(key.subscriptionId()) || subscriptionsBeingMade.containsKey(key.subscriptionId()) || leasesGivenBackAfterARefusal.containsKey(key.subscriptionId())) {
            throw new DuplicateSubscriptionIdException(key.subscriptionId());
        }
        BeingMade beingMade = new BeingMade(key);
        subscriptionsBeingMade.put(key.subscriptionId(), beingMade);
        givenUp.remove(key.subscriptionId());
        failing.remove(key);
        heldAfterARefusal.remove(key);
        return beingMade;
    }

    // A call that failed for the subscription while it was being made left the rest to be tried again from here
    private synchronized void releaseSubscriptionId(BeingMade beingMade) {
        subscriptionsBeingMade.remove(beingMade.key.subscriptionId());
        if (beingMade.triedAgainOnceMade) {
            reconcileLater(beingMade.key, beingMade.triedAgainAtOnce, beingMade.callsWaitedBeforeALeaseCallback);
        }
    }

    // Recorded only once the delegate has accepted it. Recording first would leave the id occupied by a subscription
    // that was refused, and the check in subscribe would then refuse it for good. A start(true) since the delegate got
    // it resumed only what it knew, so the subscription is resumed here.
    private void recordNonCompetingSubscription(BeingMade beingMade) {
        String subscriptionId = beingMade.key.subscriptionId();
        SubscriptionLock lock = lockSubscription(subscriptionId);
        try {
            boolean made;
            synchronized (this) {
                made = !shutDown && !beingMade.cancelled;
                if (made) {
                    nonCompetingConsumersSubscriptions.add(subscriptionId);
                }
            }
            if (!made) {
                throw notMade(beingMade);
            }
            // Recorded by now, so a failure is thrown with the subscription paused in the wrapped model, where a resume
            // or a cancel finds it
            try {
                if (beingMade.resumedMeanwhile && !stoppedByUser.get() && delegate.isPaused(subscriptionId)) {
                    runInTheWrappedModel(null, true, () -> delegate.resumeSubscription(subscriptionId));
                }
            } catch (StoppedMeanwhile e) {
                logDebug("Not resuming subscription, since this model was stopped meanwhile (subscriptionId={})", subscriptionId);
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * @see SubscriptionModel#subscribe(String, SubscriptionFilter, StartAt, Consumer)
     */
    @Override
    public Subscription subscribe(String subscriptionId, @Nullable SubscriptionFilter filter, @Nullable StartAt startAt, Consumer<CloudEvent> action) {
        return subscribe(UUID.randomUUID().toString(), subscriptionId, filter, startAt, action);
    }

    /**
     * @see SubscriptionModelLifeCycle#cancelSubscription(String)
     */
    @Override
    public void cancelSubscription(String subscriptionId) {
        actOn(subscriptionId, () -> {
            cancel(subscriptionId);
            return null;
        });
    }

    private void cancel(String subscriptionId) {
        logDebug("Cancelling CompetingConsumer subscription (subscriptionId={})", subscriptionId);
        // A subscribe making this id right now takes back what it made and throws once it finds this
        @Nullable BeingMade beingMade;
        synchronized (this) {
            beingMade = subscriptionsBeingMade.get(subscriptionId);
            if (beingMade != null) {
                beingMade.cancelled = true;
            }
        }
        try {
            cancelInTheWrappedModel(subscriptionId);
        } catch (Throwable e) {
            // The cancel can take effect before it throws. What the delegate still holds stays recorded as what it does
            // there, so the cancel can be asked for again, and anything it no longer holds is forgotten here too.
            if (heldByTheWrappedModel(subscriptionId, e)) {
                findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId)).ifPresent(cc -> {
                    recordAsPausedUnlessItRuns(cc.subscriptionIdAndSubscriberId, true, e);
                    reconcileLater(cc.subscriptionIdAndSubscriberId, e);
                });
            } else {
                try {
                    forgetCancelled(subscriptionId, beingMade);
                } catch (Exception forgetFailure) {
                    // Exception, since a lease strategy written in Kotlin can throw a checked exception
                    interruptAgainIfInterrupted(forgetFailure);
                    addSuppressed(e, forgetFailure);
                }
            }
            throw e;
        }
        forgetCancelled(subscriptionId, beingMade);
    }

    private boolean heldByTheWrappedModel(String subscriptionId, Throwable failure) {
        try {
            return isRunningInTheWrappedModel(subscriptionId) || isPausedInTheWrappedModel(subscriptionId);
        } catch (Throwable e) {
            // An Error too, since the cancel's own failure must still be thrown and the lease reconciled
            addSuppressed(failure, e);
            return true;
        }
    }

    private void forgetCancelled(String subscriptionId, @Nullable BeingMade beingMade) {
        @Nullable Delivery beingMadeDelivery = beingMade == null ? null : beingMade.delivery;
        if (beingMadeDelivery != null) {
            // That subscribe forgets it too, but only once it next takes the lock, which can be after a long wrapped
            // call. Its own rather than whatever is under the id, since a subscribe that does not compete, or whose
            // startAt throws, has none and frees the id without the lock, so another subscribe of the id can put one
            // meanwhile.
            deliveries.remove(subscriptionId, beingMadeDelivery);
            beingMadeDelivery.forget();
        }
        // Forgotten here too, not only in the competing consumer map, so the id is free for a new subscription
        // afterwards. Remembering a cancelled one also made start() resume a subscription the delegate no longer has.
        nonCompetingConsumersSubscriptions.remove(subscriptionId);
        givenUp.remove(subscriptionId);
        heldAfterARefusal.keySet().removeIf(key -> key.subscriptionId().equals(subscriptionId));
        pausedByTheUserBeforeAStartReturned.remove(subscriptionId);
        pausedByAStopOfTheWrappedModel.removeIf(key -> key.subscriptionId().equals(subscriptionId));
        // A cancel gives up the lease at once, also while a give-up waits for what the wrapped model delivers
        pendingGiveUps.keySet().removeIf(key -> key.subscriptionId().equals(subscriptionId));
        findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId))
                .ifPresent(cc -> unregisterCompetingConsumer(cc, __ -> {
                    // First, while the id is in use, since a subscribe of the same id puts its own delivery once it
                    // is free and that one must not be forgotten
                    forgetTheDeliveriesOf(subscriptionId);
                    @Nullable StartRefusal startRefusal = startRefusals.remove(cc.subscriptionIdAndSubscriberId);
                    competingConsumers.remove(cc.subscriptionIdAndSubscriberId);
                    failing.remove(cc.subscriptionIdAndSubscriberId);
                    try {
                        onceACancelHasFreedTheId.run();
                        mayRunWhileStopped.remove(cc.subscriptionIdAndSubscriberId);
                    } finally {
                        // Nothing acts on a refusal of a cancelled consumer, and shutdown no longer finds it, so a handle
                        // waiting for that throws what the wrapped model refused with, once the id is free
                        if (startRefusal != null) {
                            startRefusal.forgotten();
                        }
                    }
                }));
    }

    /**
     * Waits for a {@code start(..)} under way to return first, also while it waits for the wrapped model to start. It
     * does not wait for a resume of a competing subscription that a {@code start(..)} handed to a try, also when that
     * resume blocks in the wrapped model.
     * <p>
     * It returns without waiting for the events the wrapped model is still delivering, and the lease of each such
     * subscription is given up once that delivery has ended.
     *
     * @see SubscriptionModelLifeCycle#stop()
     */
    @Override
    public void stop() {
        lifecycleLock.lock();
        try {
            stopHoldingTheLifecycleLock();
        } finally {
            lifecycleLock.unlock();
        }
    }

    private void stopHoldingTheLifecycleLock() {
        Lifecycle stop;
        Set<String> subscriptionIds;
        synchronized (this) {
            logDebug("Stopping CompetingConsumer subscription model");
            stop = beginLifecycle(false, false);
            subscriptionsBeingMade.values().forEach(beingMade -> beingMade.resumedMeanwhile = false);
            // Whether the wrapped model runs says nothing about whether this model has anything left to stop. After a
            // start() that failed part way, or a stop() called on the wrapped model itself, the wrapped model can be
            // stopped while consumers are registered, and a grant would resume one after a stop() that had returned
            // without doing anything.
            synchronized (wrappedModelStart) {
                stoppedByUser.set(true);
                mayRunWhileStopped.clear();
                stopInEffect = stop.id();
                lastStopBegun = stop.id();
                stoppingTheWrappedModel = stop.id();
                wrappedModelStart.notifyAll();
            }
            subscriptionIds = subscriptionIdsTakenBy(stop);
            handOverToEach(stop, subscriptionIds);
            stopThatMayBeTakenBack = stop.id();
        }
        boolean takenBack = false;
        try {
            onceAStartOrStopHasBegun.run();
            takenBack = !stopEverySubscription(stop, subscriptionIds);
        } finally {
            doneWith(stop, takenBack);
        }
    }

    // False when a start(..) waiting behind this stop() decides for every subscription instead, and this thread applied
    // the stop() to none of them
    private boolean stopEverySubscription(Lifecycle stop, Set<String> subscriptionIds) {
        try {
            if (!stopTheWrappedModelOnceNothingRunsThere()) {
                logDebug("A start(..) came while stop() waited for calls under way in the wrapped model, and decides instead");
                return false;
            }
        } catch (RuntimeException e) {
            notTakenBack();
            // The consumers are stopped also when stopping the wrapped model throws, or this node would keep leases
            // for subscriptions it no longer means to serve
            List<String> paused = new ArrayList<>();
            Exception consumerFailure = applyToEverySubscription(stop, subscriptionIds, paused, null);
            String outcome = paused.isEmpty()
                    ? "it had no running subscription to pause."
                    : "subscriptions " + paused + " are paused in the wrapped model and gave up their lease. start(true) resumes them, while start(false) keeps them paused until each one is resumed.";
            IllegalStateException failure = new IllegalStateException("Stopping the wrapped subscription model failed. This model is stopped anyway, and " + outcome, e);
            if (consumerFailure != null) {
                addSuppressed(failure, consumerFailure);
            }
            throw failure;
        } catch (Throwable e) {
            notTakenBack();
            Exception consumerFailure = applyToEverySubscription(stop, subscriptionIds, new ArrayList<>(), null);
            if (consumerFailure != null) {
                addSuppressed(e, consumerFailure);
            }
            throw e;
        }
        notTakenBack();
        Exception consumerFailure = applyToEverySubscription(stop, subscriptionIds, new ArrayList<>(), null);
        if (consumerFailure != null) {
            throw sneakyThrow(consumerFailure);
        }
        return true;
    }

    // From here on any call that takes the lock of a subscription applies the stop() first
    private synchronized void notTakenBack() {
        stopThatMayBeTakenBack = 0;
    }

    // Called under the monitor
    private Lifecycle beginLifecycle(boolean started, boolean resumeSubscriptionsAutomatically) {
        boolean resumesWhatIsPaused = started && (resumeSubscriptionsAutomatically || noStartReturnedSinceBuilt);
        if (started) {
            notStartedSinceBuilt = false;
        }
        return new Lifecycle(++lifecycleCalls, started, resumeSubscriptionsAutomatically, resumesWhatIsPaused);
    }

    // Called under the subscription's lock. Whether the start(..) resumes the subscription when it is paused.
    private boolean resumes(Lifecycle start, String subscriptionId) {
        return start.resumeSubscriptionsAutomatically()
                || start.resumesWhatIsPaused() && !pausedByTheUserBeforeAStartReturned.contains(subscriptionId);
    }

    /**
     * Hands a {@code start(..)} or {@code stop()} over to each subscription it applies to, and to each one handed
     * something over earlier, in the block under the monitor that begins it. A call that takes the lock of one of them
     * from then on applies it first, unless a pause, resume or cancel that began before it is waiting for the lock. So
     * a pause, resume or cancel, a grant or a try that takes the lock before the {@code start(..)} or {@code stop()} has
     * got to that subscription still comes after it. The exception is a {@code stop()} that a {@code start(..)} waiting
     * behind it may still take back, which only a pause, resume or cancel that began after it applies first. A grant, a
     * try or the thread a subscription was handed to leaves it to the thread of that {@code stop()}, which applies it
     * once it is not taken back, see {@link #stopThatMayBeTakenBack}.
     */
    private void handOverToEach(Lifecycle applied, Set<String> subscriptionIds) {
        lifecycleBeingApplied = applied.id();
        handedOver.values().forEach(handed -> handed.notApplied.addLast(applied));
        for (String subscriptionId : subscriptionIds) {
            if (!handedOver.containsKey(subscriptionId)) {
                HandedOver handed = new HandedOver();
                handed.notApplied.addLast(applied);
                handedOver.put(subscriptionId, handed);
            }
        }
    }

    /**
     * Ends handing over a {@code start(..)} or {@code stop()} once its own threads are done, and forgets each
     * subscription no thread of its own applies anything for. With {@code takenBack}, a {@code start(..)} waiting behind
     * a {@code stop()} decides for every subscription instead, and that {@code stop()} is taken back from each
     * subscription it has not been applied to yet.
     */
    private synchronized void doneWith(Lifecycle applied, boolean takenBack) {
        lifecycleBeingApplied = 0;
        stopThatMayBeTakenBack = 0;
        if (takenBack) {
            handedOver.values().forEach(handed -> handed.notApplied.remove(applied));
        }
        handedOver.values().removeIf(handed -> !handed.threadApplies);
    }

    // A start(..) or a stop(), numbered in the order they began
    private record Lifecycle(long id, boolean started, boolean resumeSubscriptionsAutomatically, boolean resumesWhatIsPaused) {
    }

    /**
     * The subscriptions a {@code start(..)} or {@code stop()} applies to, taken under the monitor in the same block
     * that makes it visible. A subscribe records its consumer before it releases its id, which it does under the
     * monitor, so each id this model knows is here, recorded or still being made. A subscribe that reserves its id
     * after this block reads the new {@code start(..)} or {@code stop()} at its next step, which it takes under the
     * subscription's lock, and decides from it.
     */
    private Set<String> subscriptionIdsTakenBy(Lifecycle applied) {
        Set<String> subscriptionIds = new LinkedHashSet<>();
        if (applied.started()) {
            subscriptionIds.addAll(nonCompetingConsumersSubscriptions);
        }
        competingConsumers.keySet().forEach(key -> subscriptionIds.add(key.subscriptionId()));
        subscriptionIds.addAll(subscriptionsBeingMade.keySet());
        return subscriptionIds;
    }

    /**
     * Stops the wrapped model once every call that started it, or ran a subscription there, before this {@code stop()}
     * began has returned, so none of them starts it or runs a subscription there after this {@code stop()} has
     * returned. A call that would do so since waits for the wrapped model to be stopped, and is then refused, unless it
     * resumes a consumer the user resumed after this {@code stop()} began. A {@code stop()} that begins meanwhile waits
     * for this {@code stop()} to return. While a {@code start(..)} is waiting behind this {@code stop()}, also one that
     * was waiting before this got to those calls, this does not wait for them and returns false without stopping
     * anything, since the {@code start(..)} decides for every subscription this model knows once this {@code stop()}
     * has returned.
     * <p>
     * A call for any subscription that waits inside the wrapped model holds this up for as long as it waits. Stopping
     * the wrapped model before it returns would let a late resume start that model again after this {@code stop()}
     * has returned.
     */
    private boolean stopTheWrappedModelOnceNothingRunsThere() {
        int runsOnThisThread = runsInTheWrappedModelOnThisThread.get()[0];
        boolean interrupted = false;
        try {
            synchronized (wrappedModelStart) {
                while (runsInTheWrappedModel > runsOnThisThread && startsWaiting == 0) {
                    try {
                        wrappedModelStart.wait();
                    } catch (InterruptedException e) {
                        // Keeps waiting, since stopping the wrapped model now would let a call still under way run a
                        // subscription after this stop() returned. The interrupt is restored before returning.
                        interrupted = true;
                    }
                }
                if (runsInTheWrappedModel > runsOnThisThread) {
                    return false;
                }
            }
            if (wrappedModelIsRunning()) {
                stopTheWrappedModel();
            }
            return true;
        } finally {
            synchronized (wrappedModelStart) {
                stoppingTheWrappedModel = 0;
                wrappedModelStart.notifyAll();
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Applies a {@code start(..)} or {@code stop()} to each of the given subscriptions, each on a thread of its own and
     * under its own lock, all at once, so a call that waits for the lease strategy or the wrapped model for one
     * subscription holds up no other. Returns once each subscription whose lock was free has been taken care of, with
     * the first failure and any later one attached as suppressed. A subscription whose lock another call holds, which
     * can be a try or a call waiting for the database through an outage, is handed over instead, see
     * {@link #handOver(String, Lifecycle)}, and neither waited for nor reported here.
     * <p>
     * For a {@code stop()}, each running consumer is paused and each consumer unregistered, so none of them competes for
     * the lock. A consumer left registered keeps competing through the strategy's refresh thread, so a stopped model can
     * take a lock it then refuses to act on, and start() sees no status change and never starts it. A waiting one stays
     * waiting, so start() registers it again. A running consumer that the wrapped model still runs is paused there
     * first, since a wrapped model that threw from stop(), or one that keeps its subscriptions running across a stop,
     * still delivers them. One that cannot be paused there keeps its lease and stays recorded as running, since it still
     * delivers, and the failure is returned. The id of each consumer this pauses is added to {@code paused}. Any other
     * call for a consumer that throws, asking the wrapped model whether it runs the subscription included, is returned
     * the same way, and the consumer is tried again on a thread of its own. A consumer recorded as running is recorded
     * as paused then, unless the wrapped model says it still runs it. A consumer whose resume by the user began
     * after this {@code stop()} did is left to run, as one resumed after {@code stop()} has returned is. A subscribe on another
     * thread whose registration has returned gives it up too, unless the wrapped model already runs its subscription or
     * cannot say whether it does. That one, and one whose registration is under way, try to give it up at their next
     * step, and an unregister that throws there has the consumer tried again on a thread of its own.
     * <p>
     * The threads are not pooled, since a pool would queue the subscriptions behind one whose call waits for the
     * database, which is what taking them one at a time did. They are joined before this returns. The wrapped MongoDB
     * models already ask for a thread for each subscription they run, so this adds as many threads again, for as long
     * as the {@code start(..)} or {@code stop()} runs.
     */
    private @Nullable Exception applyToEverySubscription(Lifecycle applied, Set<String> subscriptionIds, List<String> paused, @Nullable Exception firstFailure) {
        List<String> pausedMeanwhile = Collections.synchronizedList(new ArrayList<>());
        List<CompletableFuture<@Nullable Exception>> applications = new ArrayList<>();
        for (String subscriptionId : subscriptionIds) {
            CompletableFuture<@Nullable Exception> application = new CompletableFuture<>();
            startAThreadOfItsOwn("occurrent-competing-consumer-lifecycle-" + subscriptionId,
                    () -> applyIfTheLockIsFree(subscriptionId, applied, pausedMeanwhile, application));
            applications.add(application);
        }
        @Nullable Error error = null;
        for (CompletableFuture<@Nullable Exception> application : applications) {
            try {
                Exception failure = application.join();
                if (failure != null) {
                    firstFailure = withSuppressed(firstFailure, failure);
                }
            } catch (CompletionException e) {
                // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
                if (e.getCause() instanceof Exception failure) {
                    firstFailure = withSuppressed(firstFailure, failure);
                } else if (e.getCause() instanceof Error failure && error == null) {
                    error = failure;
                }
            }
        }
        paused.addAll(pausedMeanwhile);
        if (error != null) {
            throw error;
        }
        return firstFailure;
    }

    private void applyIfTheLockIsFree(String subscriptionId, Lifecycle applied, List<String> paused, CompletableFuture<@Nullable Exception> application) {
        try {
            @Nullable SubscriptionLock lock = tryLockSubscription(subscriptionId);
            if (lock != null && comesAfterACallWaiting(lock, applied)) {
                lock.unlock();
                lock = null;
            }
            if (lock == null) {
                // Handed over before completing, so the next start(..) or stop() finds this call still to be applied,
                // and is applied after it
                handOver(subscriptionId, applied);
                application.complete(failedWhenAppliedFirst(subscriptionId, applied));
                return;
            }
            @Nullable Exception failure;
            aLifecycleCallWaitsForThisThread.set(true);
            try {
                failure = applyInTurn(subscriptionId, applied, paused);
            } finally {
                aLifecycleCallWaitsForThisThread.remove();
                lock.unlock();
            }
            // Completed only once the lock is free, so a call made right after start(..) or stop() returns finds it free
            application.complete(failure);
        } catch (Throwable e) {
            application.completeExceptionally(e);
        }
    }

    // Whether a pause, resume or cancel waiting for the lock began before the call, which then waits for it
    private synchronized boolean comesAfterACallWaiting(SubscriptionLock lock, Lifecycle applied) {
        return applied.id() > firstCallWaiting(lock);
    }

    // Called under the subscription's lock. First applies each start(..) and stop() before the given one that is not
    // applied to the subscription yet, oldest first, and does nothing when a call that took the lock first has applied
    // the given one already. One of those that fails for a subscription no try covers is left to the thread it was
    // handed to, together with the given call, and neither is reported here, since that thread tries it again until it
    // is applied.
    private @Nullable Exception applyInTurn(String subscriptionId, Lifecycle applied, List<String> paused) {
        @Nullable FailedWhenAppliedFirst failedFirst;
        while (true) {
            @Nullable HandedOver handed;
            @Nullable Lifecycle next;
            synchronized (this) {
                handed = handedOver.get(subscriptionId);
                if (handed == null) {
                    next = applied;
                } else if (handed.appliedThrough >= applied.id()) {
                    failedFirst = handed.failures.remove(applied.id());
                    break;
                } else {
                    next = handed.notApplied.peekFirst();
                }
            }
            if (next == null) {
                return null;
            }
            if (next.id() == applied.id()) {
                @Nullable Exception failure = applyLifecycle(subscriptionId, applied, paused, new ArrayList<>(), null);
                if (handed != null) {
                    synchronized (this) {
                        handed.applied(applied);
                    }
                }
                return failure;
            }
            try {
                applyHandedOver(subscriptionId, handed, next);
            } catch (Exception e) {
                // Exception, since applyHandedOver throws a checked failure of the wrapped model as it was thrown
                logDebug("A start(..) or stop() handed over for subscription {} failed, so the thread it was handed to tries it again, and applies this call after it", subscriptionId);
                return null;
            }
        }
        // Outside the monitor, since it can ask the wrapped model
        @Nullable Exception failure = asMetByItsOwnThread(failedFirst);
        if (failure == null && failedFirst != null && failedFirst.beforeTheWrappedModelWasStopped() != null) {
            // The call that applied this stop() first failed to pause the consumer in the wrapped model, and so left it
            // registered. This thread holds the lock, so it stops the consumer as it stops any other.
            return applyLifecycle(subscriptionId, applied, paused, new ArrayList<>(), null);
        }
        return failure;
    }

    /**
     * Applies each {@code start(..)} and {@code stop()} handed over for a subscription, oldest first, once the call
     * holding its lock has returned, on a thread of its own, one per subscription id at a time. Any other call that
     * takes the lock before this thread does applies them before its own, so this thread may find none left. A
     * competing consumer that this fails for is tried again by its try, as with any other call. For any other
     * subscription this thread tries the same call again itself, with the backoff a try uses, until it has been applied
     * or this model is shut down. It is the only thread that tries it again, also when a later call found it still to
     * be applied and failed to apply it.
     */
    private void handOver(String subscriptionId, Lifecycle applied) {
        @Nullable HandedOver handed;
        synchronized (this) {
            handed = handedOver.get(subscriptionId);
            // A thread already there applies this start(..) or stop(), or a call that took the lock has applied it
            if (shutDown || (handed != null && (handed.threadApplies || handed.appliedThrough >= applied.id()))) {
                return;
            }
            if (handed == null) {
                // Gone already, as once the thread that was there is interrupted
                handed = new HandedOver();
                handed.notApplied.addLast(applied);
                handedOver.put(subscriptionId, handed);
            }
            handed.threadApplies = true;
        }
        try {
            startApplyingWhatWasHandedOver(subscriptionId, handed);
        } catch (Throwable e) {
            // No thread applies it then, so the next start(..) or stop() that finds the lock taken starts one anew
            synchronized (this) {
                handed.threadApplies = false;
            }
            throw e;
        }
    }

    private void startApplyingWhatWasHandedOver(String subscriptionId, HandedOver handed) {
        startAThreadOfItsOwn("occurrent-competing-consumer-lifecycle-" + subscriptionId, () -> {
            Duration backoff = RECONCILE_FIRST_BACKOFF;
            int failures = 0;
            while (true) {
                @Nullable SubscriptionLock lock;
                try {
                    lock = lockSubscriptionUnlessShutDown(subscriptionId);
                } catch (InterruptedException e) {
                    lock = null;
                }
                if (lock == null) {
                    synchronized (this) {
                        handedOver.remove(subscriptionId, handed);
                    }
                    return;
                }
                // Nothing failed, so this thread waits only for that call to take the lock
                Duration wait = LEFT_TO_A_CALL_WAITING;
                try {
                    if (applyEverythingHandedOver(subscriptionId, handed, lock)) {
                        return;
                    }
                } catch (Throwable e) {
                    // Also an InterruptedException that the wrapped model threw without declaring it, which is tried again
                    // as any other failure. An interrupt of this thread ends it once it waits.
                    if (failures++ % RECONCILE_TRIES_BETWEEN_WARNINGS == 0) {
                        log.warn("Could not start or stop subscription {} once the call that held it had returned, so it is tried again", subscriptionId, e);
                    }
                    beforeAHandedOverThreadBacksOff.run();
                    wait = backoff;
                    Duration doubled = backoff.multipliedBy(2);
                    backoff = doubled.compareTo(RECONCILE_MAX_BACKOFF) > 0 ? RECONCILE_MAX_BACKOFF : doubled;
                }
                try {
                    Thread.sleep(wait);
                } catch (InterruptedException e) {
                    synchronized (this) {
                        handedOver.remove(subscriptionId, handed);
                    }
                    return;
                }
            }
        });
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runBeforeAHandedOverThreadBacksOff(Runnable hook) {
        this.beforeAHandedOverThreadBacksOff = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runBeforeATryWaitsForItsBackoff(Runnable hook) {
        this.beforeATryWaitsForItsBackoff = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runOnceAFailedTryHasLetGoOfTheLock(Runnable hook) {
        this.onceAFailedTryHasLetGoOfTheLock = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runBeforeACallWaitsForTheLock(Runnable hook) {
        this.beforeACallWaitsForTheLock = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runOnceAStartOrStopHasBegun(Runnable hook) {
        this.onceAStartOrStopHasBegun = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runOnceACancelHasFreedTheId(Runnable hook) {
        this.onceACancelHasFreedTheId = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runOnceARefusedStartHasFreedTheId(Runnable hook) {
        this.onceARefusedStartHasFreedTheId = requireNonNull(hook, "hook cannot be null");
    }

    // Package-private for the test that stands where the field describes. Not public, and not part of this model's
    // contract.
    void runOnceAGivenUpStatusIsRecorded(Runnable hook) {
        this.onceAGivenUpStatusIsRecorded = requireNonNull(hook, "hook cannot be null");
    }

    // Applies every start(..) and stop() handed over for the subscription, oldest first, under the hold of its lock that
    // this takes over and releases, so no other call for it comes in between. That includes one handed over while this
    // runs. Returns true once none is left, or this model is shut down, and false when the next one began after a pause,
    // resume or cancel waiting for the lock, which comes first. Throws what failed for a subscription no try covers, and
    // keeps that call and every one after it to be applied again.
    private boolean applyEverythingHandedOver(String subscriptionId, HandedOver handed, SubscriptionLock lock) {
        try {
            while (true) {
                @Nullable Lifecycle next;
                synchronized (this) {
                    if (shutDown) {
                        handedOver.remove(subscriptionId, handed);
                        return true;
                    }
                    next = handed.notApplied.peekFirst();
                    if (next != null && mayBeTakenBack(next)) {
                        // Left to the thread of that stop(), or taken back
                        next = null;
                    }
                    if (next == null) {
                        if (lifecycleBeingApplied == 0) {
                            handedOver.remove(subscriptionId, handed);
                        } else {
                            handed.threadApplies = false;
                        }
                        return true;
                    }
                    if (next.id() > firstCallWaiting(lock)) {
                        return false;
                    }
                }
                applyHandedOver(subscriptionId, handed, next);
            }
        } finally {
            lock.unlock();
        }
    }

    // Applies one start(..) or stop() handed over for the subscription, under its lock, and records it as applied.
    // What fails for a competing consumer is left to its try, as with any other call, and recorded, so the thread of
    // that start(..) or stop() throws it when it would have met it applying the call itself, see asMetByItsOwnThread.
    // What fails for any other subscription is thrown instead, and the call is not recorded as applied, so the thread it
    // was handed to tries it again.
    private void applyHandedOver(String subscriptionId, HandedOver handed, Lifecycle next) {
        @Nullable CompetingConsumer cc = findFirstCompetingConsumerMatching(c -> c.hasSubscriptionId(subscriptionId)).orElse(null);
        List<Exception> failedToPause = new ArrayList<>();
        Exception failure = applyLifecycle(subscriptionId, next, new ArrayList<>(), failedToPause, null);
        if (failure != null && cc == null && nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
            throw sneakyThrow(failure);
        }
        if (failure != null && cc != null) {
            // Mostly handed to the try already, which this only asks to decide once more
            reconcileLater(cc.subscriptionIdAndSubscriberId, false);
        }
        // Read once pausing the consumer in the wrapped model has failed, so the stop() had not stopped the wrapped model
        // before that call returned. The thread of the stop() unregisters the consumer whatever the wrapped model runs,
        // so a failure to unregister it is thrown as it is.
        @Nullable SubscriptionIdAndSubscriberId beforeTheWrappedModelWasStopped =
                failure != null && cc != null && !failedToPause.isEmpty() && stillStoppingTheWrappedModel(next) ? cc.subscriptionIdAndSubscriberId : null;
        synchronized (this) {
            handed.applied(next);
            if (failure != null) {
                handed.failures.put(next.id(), new FailedWhenAppliedFirst(failure, beforeTheWrappedModelWasStopped));
            }
        }
    }

    // Whether the given stop() is still waiting for calls under way in the wrapped model, or stopping that model
    private boolean stillStoppingTheWrappedModel(Lifecycle stop) {
        synchronized (wrappedModelStart) {
            return stoppingTheWrappedModel == stop.id();
        }
    }

    // What failed when another call applied the start(..) or stop() to the subscription before its own thread got there,
    // or null, see asMetByItsOwnThread. Read once, by that thread.
    private @Nullable Exception failedWhenAppliedFirst(String subscriptionId, Lifecycle applied) {
        @Nullable FailedWhenAppliedFirst failedFirst;
        synchronized (this) {
            @Nullable HandedOver handed = handedOver.get(subscriptionId);
            failedFirst = handed == null ? null : handed.failures.remove(applied.id());
        }
        return asMetByItsOwnThread(failedFirst);
    }

    /**
     * The failure another call met applying a {@code start(..)} or {@code stop()}, for the thread of that call to throw,
     * unless that thread would not have met it. A pause, resume or cancel that began after a {@code stop()} can apply
     * it before that {@code stop()} is done stopping the wrapped model. The thread of the {@code stop()} stops each
     * consumer only after that, and when it gets to one, it pauses it in the wrapped model only when this model records
     * it as running, the wrapped model runs it, and no resume that began after the {@code stop()} has let it run while
     * this model is stopped. A failure to pause a consumer in the wrapped model, met before then, leaves the consumer
     * registered. It is thrown when, once the thread of the {@code stop()} gets here, the wrapped model runs the consumer
     * or cannot say whether it does, and no such resume has let it run. Otherwise it is logged, and the try of the
     * consumer has it already, as with any other failed call. Unless such a resume has let the consumer run, a thread
     * of the {@code stop()} that holds the consumer's lock then stops the consumer as it stops any other, see
     * applyInTurn. One that finds the lock held by another call does not. That call, or at the latest the try of the
     * consumer once it gets the lock, then tries to unregister the consumer, again unless such a resume has let it run.
     * When the unregister of the try fails, the try releases the lease only if the lease strategy still reports it
     * held, see unregisterOrAtLeastGiveUpTheLease.
     * Any other failure is thrown as it is. Called outside the monitor.
     */
    private @Nullable Exception asMetByItsOwnThread(@Nullable FailedWhenAppliedFirst failedFirst) {
        if (failedFirst == null) {
            return null;
        }
        @Nullable SubscriptionIdAndSubscriberId stoppedEarly = failedFirst.beforeTheWrappedModelWasStopped();
        // Asked in this order, since a resume lets a consumer run while stopped before it runs it in the wrapped model
        if (stoppedEarly == null || runsInTheWrappedModel(stoppedEarly, failedFirst.failure()) && !mayRunWhileStopped.contains(stoppedEarly)) {
            return failedFirst.failure();
        }
        log.warn("A pause, resume or cancel failed to pause subscription {} in the wrapped model for a stop() that had not stopped the wrapped model yet. The wrapped model no longer runs it, or a resume that began after the stop() has let it run, so stop() does not throw the failure",
                stoppedEarly.subscriptionId(), failedFirst.failure());
        return null;
    }

    // What failed for a competing consumer when another call than its own thread applied a start(..) or stop(). The
    // consumer is set when a stop() failed to pause it in the wrapped model before it had stopped the wrapped model.
    private record FailedWhenAppliedFirst(Exception failure, @Nullable SubscriptionIdAndSubscriberId beforeTheWrappedModelWasStopped) {
    }

    // The start(..) and stop() calls handed over for one subscription id, read and written under the monitor only
    private static final class HandedOver {
        // Oldest first
        private final ArrayDeque<Lifecycle> notApplied = new ArrayDeque<>();
        // The id of the last one applied, or 0
        private long appliedThrough;
        // A thread of its own applies them
        private boolean threadApplies;
        // What failed for each one applied by another call than its own thread, until that thread has read it
        private final Map<Long, FailedWhenAppliedFirst> failures = new HashMap<>();

        private void applied(Lifecycle lifecycle) {
            notApplied.remove(lifecycle);
            appliedThrough = lifecycle.id();
        }
    }

    // Applies a start(..) or stop() to one subscription, under that subscription's lock. A stop() that fails to pause the
    // consumer in the wrapped model adds that failure to failedToPause too.
    private @Nullable Exception applyLifecycle(String subscriptionId, Lifecycle applied, List<String> paused, List<Exception> failedToPause, @Nullable Exception firstFailure) {
        @Nullable CompetingConsumer cc = findFirstCompetingConsumerMatching(c -> c.hasSubscriptionId(subscriptionId)).orElse(null);
        if (applied.started()) {
            lifecycleAppliedOnThisThread.set(applied);
            try {
                if (nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
                    // Started for each such subscription too, under its lock. The subscription still gets its turn when the
                    // start fails.
                    try {
                        runInTheWrappedModel(null, true, () -> null);
                    } catch (StoppedMeanwhile e) {
                        logDebug("Not starting the wrapped model, since this model was stopped meanwhile (subscriptionId={})", subscriptionId);
                        return firstFailure;
                    } catch (Exception e) {
                        // Exception, since a wrapped model written in Kotlin can throw a checked exception
                        firstFailure = withSuppressed(firstFailure, e);
                    }
                    if (!resumes(applied, subscriptionId)) {
                        // Kept paused, whether the user or stop() paused it, as a competing one is
                        return firstFailure;
                    }
                    try {
                        // Only the paused ones are resumed. Starting a model that is already started arrives here too,
                        // and the delegate refuses to resume a subscription that is already running.
                        runInTheWrappedModel(null, false, () -> {
                            if (isPausedInTheWrappedModel(subscriptionId)) {
                                callingTheWrappedModel(() -> delegate.resumeSubscription(subscriptionId));
                            }
                            return null;
                        });
                        if (applied.resumeSubscriptionsAutomatically()) {
                            pausedByTheUserBeforeAStartReturned.remove(subscriptionId);
                        }
                    } catch (StoppedMeanwhile e) {
                        logDebug("Not resuming subscription, since this model was stopped meanwhile (subscriptionId={})", subscriptionId);
                    } catch (Exception e) {
                        // Exception, since a wrapped model written in Kotlin can throw a checked exception
                        return withSuppressed(firstFailure, e);
                    }
                } else if (cc != null) {
                    startConsumer(cc, applied);
                }
            } finally {
                lifecycleAppliedOnThisThread.remove();
            }
            return firstFailure;
        }
        if (cc != null && !mayRunWhileStopped.contains(cc.subscriptionIdAndSubscriberId)) {
            try {
                stopConsumer(cc, paused, failedToPause, applied);
            } catch (Exception e) {
                // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
                recordAsPausedUnlessItRuns(cc.subscriptionIdAndSubscriberId, true, e);
                reconcileLater(cc.subscriptionIdAndSubscriberId, e);
                firstFailure = withSuppressed(firstFailure, e);
            } catch (Error e) {
                recordAsPausedUnlessItRuns(cc.subscriptionIdAndSubscriberId, true, e);
                reconcileLater(cc.subscriptionIdAndSubscriberId, e);
                throw e;
            }
        }
        @Nullable BeingMade beingMade;
        synchronized (this) {
            beingMade = subscriptionsBeingMade.get(subscriptionId);
        }
        // A subscribe on another thread gives up its registration at its next step too, but that step can take as long
        // as the wrapped model takes to make the subscription. One the wrapped model already runs, or cannot say
        // whether it does, is left to that step, which pauses it first and keeps the lease when it cannot. So is one
        // whose deliveries have not ended, and that step gives up once they have.
        if (beingMade != null) {
            try {
                if (beingMade.registrationReturned && !isRunningInTheWrappedModel(subscriptionId) && unfinishedDeliveries(subscriptionId) == null) {
                    // Forgotten too, so its next step registers again once this model has been started
                    giveUpTheRegistration(beingMade);
                }
            } catch (Exception e) {
                // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
                firstFailure = withSuppressed(firstFailure, e);
            }
        }
        return firstFailure;
    }

    // A consumer that a call coming before this stop() meant to run, and did not, because this stop() refused it or the
    // call failed, is paused as by the user too, as it would have been had that call run it and this stop() paused it
    // after
    private void stopConsumer(CompetingConsumer cc, List<String> paused, List<Exception> failedToPause, Lifecycle stop) {
        String subscriptionId = cc.getSubscriptionId();
        try {
            if (cc.isRunning() && isRunningInTheWrappedModel(subscriptionId)) {
                pauseInTheWrappedModel(subscriptionId);
                // A wrapped model that took the pause and hasn't applied it yet reads as running and paused, as a
                // catch-up model does while a replay runs for the subscription, since it holds the subscription paused
                // once the replay hands over or parks. One whose action handed a call over before reads as running and
                // not paused until the pause handed over after that call has run
                if (isRunningInTheWrappedModel(subscriptionId) && !isPausedInTheWrappedModel(subscriptionId)) {
                    throw new IllegalStateException("Subscription " + subscriptionId + " still runs in the wrapped subscription model after it was paused there, so this node keeps its lease");
                }
            }
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception
            failedToPause.add(e);
            throw e;
        }
        Consumer<CompetingConsumer> pausedByThisStop = c -> {
            logDebug("Stopped CompetingConsumer subscription (subscriberId={}, subscriptionId={})", c.getSubscriberId(), c.getSubscriptionId());
            if (c.isRunning()) {
                competingConsumers.put(c.subscriptionIdAndSubscriberId, c.registerPaused(true));
                paused.add(c.getSubscriptionId());
            } else if (c.isMeantToRunBefore(stop) && c.isWaiting()) {
                competingConsumers.put(c.subscriptionIdAndSubscriberId, c.registerPausedWhileWaiting());
            } else if (c.isMeantToRunBefore(stop)) {
                competingConsumers.put(c.subscriptionIdAndSubscriberId, c.registerPaused(true));
            }
        };
        // A catch-up replay whose action called this stop() parks only once that action has returned, so the try gives
        // the lease up then, and no other node delivers the subscription while this node is still in the action
        if (isRunningInTheWrappedModel(subscriptionId) && isPausedInTheWrappedModel(subscriptionId)) {
            logDebug("CompetingConsumer is unregistered once its pause takes effect in the wrapped model (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), subscriptionId);
            pausedByThisStop.accept(cc);
            reconcileLater(cc.subscriptionIdAndSubscriberId, false);
        } else {
            // Once what the wrapped model delivers has ended, for the same reason
            logDebug("Unregistering CompetingConsumer (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), subscriptionId);
            pausedByThisStop.accept(cc);
            giveUpOnceDrained(cc.subscriptionIdAndSubscriberId, () -> unregisterCompetingConsumer(subscriptionId, cc.getSubscriberId()));
        }
    }

    /**
     * Starts this model, and starts the wrapped model with {@code start(false)} when it is not running. A competing
     * subscription that waits for its lease competes for it again and runs once this node holds it. One whose lease this
     * node holds runs in the wrapped model once this starts it, also when that start took effect and then threw. With
     * either flag, this also runs one the wrapped model holds paused while it runs, such as one the user paused directly
     * on the wrapped model.
     * <p>
     * This returns without waiting for such a subscription to run. It hands the resume to the subscription's try, a
     * thread of its own that tries again until the subscription runs, loses its lease, or is paused or cancelled
     * through this model. A resume that fails is logged as a warning. When another call holds the lock of the
     * subscription as this gets to it, whichever call takes that lock next applies this {@code start(..)} to it. So a
     * resume of such a subscription that blocks in the wrapped model holds up neither this, {@code stop()} nor any
     * other subscription.
     * <p>
     * With {@code resumeSubscriptionsAutomatically} set, a subscription the user or {@code stop()} paused through
     * this model is resumed too. Without it, such a subscription stays paused until it is resumed. Until a
     * {@code start(..)} has returned without throwing, a model built over a wrapped model that was not running resumes
     * every paused subscription either way, also one {@code stop()} paused, except one the user paused and has not
     * resumed since, which {@code start(false)} keeps paused. Once a {@code start(true)} has resumed such a subscription,
     * {@code start(false)} resumes it too, also when that {@code start(true)} threw. A {@code start(false)} hands the
     * resume of a competing subscription that {@code stop()} paused to its try too, and returns without waiting for it.
     * <p>
     * This still waits while it makes a competing subscription that waits for its lease compete, and while it resumes
     * one that lost its lease or, as {@code start(true)}, one the user or {@code stop()} paused through this model. A
     * {@code start(true)} in 0.33.0 waited for both too. A start or resume that blocks in the wrapped model there holds
     * up this {@code start(..)}, and a {@code stop()} that waits for it.
     * <p>
     * {@code stop()} waits for this to return, and {@code shutdown()} waits while this starts the wrapped model, for as
     * long as the wrapped model takes to start.
     * <p>
     * When starting the wrapped model or a subscription that does not compete fails, the failure is thrown once every
     * subscription has had its turn, and {@link #isRunning()} returns {@code false} until a later {@code start(..)}
     * returns without throwing.
     *
     * @see SubscriptionModelLifeCycle#start(boolean)
     */
    @Override
    public void start(boolean resumeSubscriptionsAutomatically) {
        synchronized (wrappedModelStart) {
            startsWaiting++;
            wrappedModelStart.notifyAll();
        }
        try {
            lifecycleLock.lock();
        } finally {
            synchronized (wrappedModelStart) {
                startsWaiting--;
            }
        }
        try {
            startHoldingTheLifecycleLock(resumeSubscriptionsAutomatically);
            returnedWithoutThrowing();
        } catch (Throwable e) {
            lastStartThrew = true;
            throw e;
        } finally {
            lifecycleLock.unlock();
        }
    }

    // Before the lifecycle lock is let go, so the next start(..) or stop() begins from it
    private synchronized void returnedWithoutThrowing() {
        lastStartThrew = false;
        noStartReturnedSinceBuilt = false;
    }

    private void startHoldingTheLifecycleLock(boolean resumeSubscriptionsAutomatically) {
        Lifecycle start;
        Set<String> subscriptionIds;
        synchronized (this) {
            logDebug("Starting CompetingConsumer subscription model");
            start = beginLifecycle(true, resumeSubscriptionsAutomatically);
            if (start.resumesWhatIsPaused()) {
                subscriptionsBeingMade.values().forEach(beingMade -> beingMade.resumedMeanwhile = true);
            }
            synchronized (wrappedModelStart) {
                stoppedByUser.set(false);
                mayRunWhileStopped.clear();
                stopInEffect = 0;
                wrappedModelStart.notifyAll();
            }
            subscriptionIds = subscriptionIdsTakenBy(start);
            handOverToEach(start, subscriptionIds);
        }
        letEveryWaitingEventThrough();
        // A subscription that fails to start must not keep the subscriptions after it from starting. A failure of one
        // that does not compete is thrown once every subscription has had its turn. A competing consumer that fails is
        // tried again on a thread of its own instead. It has tried to give its lease back by then, unless the wrapped
        // model runs it anyway or shutdown() has begun, and a lease it could not give back is tried again on that same
        // thread.
        @Nullable Exception firstFailure;
        @Nullable Throwable wrappedModelFailure = null;
        Set<SubscriptionIdAndSubscriberId> pausedByAStop = new HashSet<>();
        try {
            onceAStartOrStopHasBegun.run();
            wrappedModelFailure = startTheWrappedModelFor(start, pausedByAStop);
            firstFailure = applyToEverySubscription(start, subscriptionIds, new ArrayList<>(), wrappedModelFailure instanceof Exception failure ? failure : null);
        } catch (Error e) {
            throw wrappedModelFailure instanceof Error first ? first : e;
        } finally {
            doneWith(start, false);
            // Each one this start(..) did not hand to its try, such as one whose lease this node did not hold as the
            // start got to it. One handed over is left to the call that applies the start(..) to it.
            synchronized (this) {
                pausedByAStop.removeIf(key -> !pausedByAStopOfTheWrappedModel.contains(key) || handedOver.containsKey(key.subscriptionId()));
            }
            resumeOnceThisNodeHoldsTheirLease(pausedByAStop);
        }
        if (wrappedModelFailure instanceof Error error) {
            throw error;
        }
        if (firstFailure != null) {
            throw sneakyThrow(firstFailure);
        }
    }

    // Also with no subscription, or a subscription that does not compete made after this start(..) would be held paused
    // by a wrapped model nothing starts. What the wrapped model holds paused stays paused. A failure is returned, an
    // Error too, so the subscriptions still get their turn before start(..) throws it. The competing consumers that
    // starting it finds paused there by a stop of the wrapped model are added to pausedByAStop instead of being tried
    // on threads of their own here, since the start(..) hands each one it gets to under that consumer's lock to its try.
    // A try started here could take a lock before the start(..) gets to it, and the start(..) would then hand that
    // consumer over to a thread of its own too.
    private @Nullable Throwable startTheWrappedModelFor(Lifecycle start, Set<SubscriptionIdAndSubscriberId> pausedByAStop) {
        lifecycleAppliedOnThisThread.set(start);
        try {
            runInTheWrappedModel(null, true, false, null, pausedByAStop, () -> null);
            return null;
        } catch (StoppedMeanwhile | ShutDownMeanwhile e) {
            logDebug("Not starting the wrapped subscription model, since this model was stopped or shut down meanwhile");
            return null;
        } catch (Throwable e) {
            // Throwable, since a wrapped model written in Kotlin can throw a checked exception
            return e;
        } finally {
            lifecycleAppliedOnThisThread.remove();
        }
    }

    // start(..) has tried to start the wrapped model before this. A consumer is subscribed or resumed there only once
    // this node holds its lease.
    private void startConsumer(CompetingConsumer cc, Lifecycle start) {
        try {
            if (cc.isRunning()) {
                if (aLifecycleCallWaitsForThisThread.get()) {
                    leaveItsResumeToItsTry(cc);
                } else {
                    resumeIfTheWrappedModelHoldsItPaused(cc);
                }
                return;
            }
            // A waiting consumer competes again whatever the flag says, since nothing paused it. That includes one made
            // while this model was stopped. So does one that lost its lease before the stop, since no user paused it
            // either. One the user or stop() paused is resumed only when asked to, or when no start(..) has returned
            // since this model was built stopped and the user did not pause it.
            if (cc.isWaiting()) {
                logDebug("Starting CompetingConsumer subscription (subscriberId={}, subscriptionId={}, state={})", cc.getSubscriberId(), cc.getSubscriptionId(), cc.state.getClass().getSimpleName());
                // Competing again, so as in a resume a give-up that a stopped subscribe left pending no longer applies,
                // and the strategy may take the lease again. Before the register, which can grant the lock on this thread
                pendingGiveUps.remove(cc.subscriptionIdAndSubscriberId);
                resumeAcquiringTheLease(cc.subscriptionIdAndSubscriberId);
                registerAndStartIfGranted(cc);
            } else if (cc.isPaused() && (resumes(start, cc.getSubscriptionId()) || cc.isPausedByTheLossOfItsLease())) {
                logDebug("Starting CompetingConsumer subscription (subscriberId={}, subscriptionId={}, state={})", cc.getSubscriberId(), cc.getSubscriptionId(), cc.state.getClass().getSimpleName());
                if (start.resumeSubscriptionsAutomatically()) {
                    // Undoes the user's pause, also when the resume below fails, since what fails is tried again
                    pausedByTheUserBeforeAStartReturned.remove(cc.getSubscriptionId());
                }
                // A start(true) and a consumer that lost its lease are resumed here, as they always were. A start(false)
                // resumes one that stop() paused only while no start(..) has returned since this model was built
                // stopped, and a thread that call waits for hands that resume to the consumer's try.
                if (aLifecycleCallWaitsForThisThread.get() && !start.resumeSubscriptionsAutomatically() && !cc.isPausedByTheLossOfItsLease()) {
                    leaveItsResumeFromAPauseToItsTry(cc);
                } else {
                    resume(cc.getSubscriptionId(), false);
                }
            }
        } catch (Throwable e) {
            // An Error too is tried again, and then thrown
            triedAgainAfter(cc.subscriptionIdAndSubscriberId, e);
            if (e instanceof Error error) {
                throw error;
            }
        }
    }

    // On a thread no start(..) or stop() waits for, such as one a start(..) was handed over to. A consumer recorded as
    // running here that the wrapped model holds paused would keep its lease with nothing delivered, whether a stop() of
    // the wrapped model or a pause called on it directly paused it there. Either flag resumes it, since only a pause
    // through this model keeps a consumer this node holds the lease for from running.
    // The lease is asked about first, since asking the wrapped model lets the held events through. One a resume is
    // registering is left to that resume, as on a grant. A wrapped model that is not running is started by the resume.
    private void resumeIfTheWrappedModelHoldsItPaused(CompetingConsumer cc) {
        SubscriptionIdAndSubscriberId key = cc.subscriptionIdAndSubscriberId;
        if (resumedOnceRegistered.contains(key) || !hasLock(key.subscriptionId(), key.subscriberId())) {
            return;
        }
        if (isRunningInTheWrappedModel(key.subscriptionId()) || !isPausedInTheWrappedModel(key.subscriptionId())) {
            pausedByAStopOfTheWrappedModel.remove(key);
            return;
        }
        logDebug("Resuming CompetingConsumer that holds its lease and that the wrapped model holds paused (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
        giveTheLeaseBackIfItThrows(key, cc.state, () -> resumeInTheWrappedModel(key));
    }

    // On a thread that a start(..) or stop() waits for, which no call into the wrapped model for one consumer may hold
    // up. The wrapped model can block in a resume for as long as it likes, so a consumer this node holds the lease for is
    // handed to its try, which asks the wrapped model whether it runs the consumer, resumes it there when it does not, and
    // tries again until the consumer runs, loses its lease, or is paused or cancelled through this model.
    private void leaveItsResumeToItsTry(CompetingConsumer cc) {
        SubscriptionIdAndSubscriberId key = cc.subscriptionIdAndSubscriberId;
        if (resumedOnceRegistered.contains(key) || !hasLock(key.subscriptionId(), key.subscriberId())) {
            return;
        }
        reconcileLater(key, true);
    }

    // On a thread that a start(false) waits for, for a consumer that stop() paused. Recorded as paused by nothing but
    // the loss of its lease, or as waiting again when it never ran, the consumer competes again. Its try registers it,
    // runs it in the wrapped model once this node holds its lease, and tries again as for any consumer that lost its
    // lease, so a resume that blocks in the wrapped model holds up only that try.
    // A stop() that comes after the start(false), until the register of the try returns without the lease, pauses it as
    // by the user, as it would have had the start(false) run it before returning. Recorded as lost to the lease alone,
    // the next start(false) would resume it.
    private void leaveItsResumeFromAPauseToItsTry(CompetingConsumer cc) {
        SubscriptionIdAndSubscriberId key = cc.subscriptionIdAndSubscriberId;
        LaterStops laterStops = stopsAfterThisCall(key);
        competingConsumers.put(key, new CompetingConsumer(key, cc.state instanceof CompetingConsumerState.PausedWhileWaiting paused
                ? paused.waiting.meantToRunBefore(laterStops)
                : new CompetingConsumerState.Paused(false, laterStops)));
        // Competing again, so as in a resume a give-up its pause left pending no longer applies, and the strategy may
        // take the lease again. After the write, so a lease granted in between starts the consumer rather than going back
        pendingGiveUps.remove(key);
        resumeAcquiringTheLease(key);
        reconcileLater(key, true);
    }

    // Called on finding the wrapped model not running, which holds paused every competing consumer recorded as running
    // here, except the one the call is for, which that call runs
    private Set<SubscriptionIdAndSubscriberId> pausedByTheStoppedWrappedModel(@Nullable SubscriptionIdAndSubscriberId callFor) {
        Set<SubscriptionIdAndSubscriberId> paused = new HashSet<>();
        competingConsumers.forEach((key, cc) -> {
            if (cc.isRunning() && !key.equals(callFor)) {
                paused.add(key);
            }
        });
        pausedByAStopOfTheWrappedModel.addAll(paused);
        return paused;
    }

    // Once the wrapped model may run again. Each is tried on a thread of its own, since its lock can be held by the
    // thread that started the wrapped model, and the try resumes it there while this node holds its lease.
    private void resumeOnceThisNodeHoldsTheirLease(Set<SubscriptionIdAndSubscriberId> paused) {
        paused.forEach(key -> reconcileLater(key, true));
    }

    // The first failure, with every later one attached to it as suppressed
    private static <T extends Throwable> T withSuppressed(@Nullable T firstFailure, T failure) {
        if (firstFailure == null) {
            return failure;
        }
        addSuppressed(firstFailure, failure);
        return firstFailure;
    }

    // Adds nothing for the same instance, which a model or lease strategy that throws one instance for every failure
    // gives, since Throwable throws an IllegalArgumentException instead of suppressing itself
    private static void addSuppressed(Throwable failure, Throwable later) {
        if (later != failure) {
            failure.addSuppressed(later);
        }
    }

    /**
     * Whether this model is started, which is what {@link #start(boolean)} and {@link #stop()} change. A new model is
     * started when the wrapped model runs as it is built, and stopped otherwise, such as over one built with
     * {@code autoStartup(false)}. This returns {@code false} once a {@code stop()} is past any {@code start(..)} or
     * {@code stop()} it waits for, until a later {@code start(..)} gets that far, also while a subscription runs on this
     * node meanwhile, such as one resumed after that {@code stop()}. It also returns {@code false} after a {@code
     * start(..)} that threw, until a later one returns without throwing. Once {@link #shutdown()} has begun it returns
     * {@code false} for good.
     * <p>
     * It asks the wrapped model only as this model is built, and says nothing about whether this node delivers
     * anything. A started node that holds no lease returns {@code true}. So does a started model whose wrapped model
     * was stopped by a call to {@code stop()} on the wrapped model itself. Call {@link #isRunning(String)} to find out whether a subscription runs on this node.
     *
     * @see SubscriptionModelLifeCycle#isRunning()
     */
    @Override
    public boolean isRunning() {
        return !shutDown && !stoppedByUser.get() && !lastStartThrew;
    }

    /**
     * @see SubscriptionModelLifeCycle#isRunning(String)
     */
    @Override
    public boolean isRunning(String subscriptionId) {
        return getWrappedSubscriptionModel().isRunning(subscriptionId);
    }

    // Reports its own consumers as well as the delegate's, because the delegate knows a consumer that has not won the
    // lock yet only when it has made the subscription
    @Override
    public Set<String> subscriptionIds() {
        Set<String> ids = competingConsumers.keySet().stream()
                .map(SubscriptionIdAndSubscriberId::subscriptionId)
                .collect(Collectors.toCollection(HashSet::new));
        IntrospectableSubscriptions.findIn(getWrappedSubscriptionModel())
                .map(IntrospectableSubscriptions::subscriptionIds)
                .ifPresent(ids::addAll);
        return Set.copyOf(ids);
    }

    /**
     * @see SubscriptionModelLifeCycle#isPaused(String)
     */
    @Override
    public boolean isPaused(String subscriptionId) {
        // A consumer paused before the wrapped model made its subscription is known only here. The wrapped model reports
        // one it holds paused, which is one made while this model was stopped and one whose lease went to another node
        // while the wrapped model made it. subscriptionIds() merges both sources for the same reason.
        return isPausedHere(subscriptionId) || delegate.isPaused(subscriptionId);
    }

    /**
     * Where a competing subscription is on this node, and what is wrong with it, if anything is.
     * <ul>
     * <li>{@link CompetingConsumerStatus.State#LEASE_HELD} when the wrapped model runs the subscription and
     * {@link CompetingConsumerStrategy#hasLock(String, String)} answers {@code true}.</li>
     * <li>{@link CompetingConsumerStatus.State#STANDBY} when the subscription competes for the lease and is not
     * {@code LEASE_HELD}, also when this node lost the lease, which {@link #isPaused(String)} reports as paused, and when
     * {@code hasLock} throws.</li>
     * <li>{@link CompetingConsumerStatus.State#PAUSED} when the user paused the subscription, or this model holds it
     * paused because the wrapped model refused to start or resume it from its position. The refusal is then the
     * failure, until the subscription is resumed, by {@link #resumeSubscription(String)} or by {@code start(true)}. A
     * resume that throws before it takes the subscription out of that pause, such as one refused because the wrapped
     * model already runs it, keeps the refusal as the failure.</li>
     * <li>{@link CompetingConsumerStatus.State#STOPPED} while this model is stopped, unless the user resumed the
     * subscription since {@link #stop()}.</li>
     * <li>{@link CompetingConsumerStatus.State#GIVEN_UP} once the wrapped model has refused to start the subscription
     * after {@code subscribe} returned. This node then forgets the subscription, gives its lease back and frees its id,
     * so {@link #subscriptionIds()} no longer lists it, but this method reports it until the id is subscribed again or
     * cancelled. The status is {@code GIVEN_UP} exactly while the id is free for a new subscribe. Before this node
     * frees it, the refusal is the failure of the state the subscription is in, also while the lease strategy is still
     * giving the lease back. During that give-back this method doesn't ask the lease strategy, so a subscription that
     * ran is {@code STANDBY}.</li>
     * </ul>
     * A call to the lease strategy or the wrapped model that throws, and that this model tries again, makes the
     * subscription failing, with that failure, until a try succeeds. A subscription that is
     * failing keeps the {@link CompetingConsumerStatus.Failure#since()} of its first failure.
     * <p>
     * The status is what this model saw while the call ran. A change made during the call, such as a give-up that frees
     * the id, can make it out of date by the time the call returns.
     * <p>
     * A call that asks {@code hasLock} does so outside this model's monitor, and returns as fast as {@code hasLock}
     * does. A lease strategy that keeps the contract of {@link CompetingConsumerStrategy#hasLock(String, String)} never
     * holds the call behind an unregister.
     *
     * @param subscriptionId The id of the subscription.
     * @return The status, or empty for an id this model doesn't know, a subscription that doesn't compete, and once this
     * model is shut down.
     */
    public Optional<CompetingConsumerStatus> competingConsumerStatus(String subscriptionId) {
        requireNonNull(subscriptionId, "subscriptionId cannot be null");
        final StatusRead read;
        // Read under the monitor that the forget of a refused start records the given-up status and frees the id under,
        // so the status is GIVEN_UP exactly when the id is free for a new subscribe
        synchronized (this) {
            @Nullable CompetingConsumerStatus given = shutDown ? null : givenUp.get(subscriptionId);
            if (given != null) {
                return Optional.of(given);
            }
            // Read without asking the lease strategy, so an unregister that the strategy hasn't answered yet can't hold
            // up the read
            @Nullable CompetingConsumerStatus givingTheLeaseBack = shutDown ? null : leasesGivenBackAfterARefusal.get(subscriptionId);
            if (givingTheLeaseBack != null) {
                return Optional.of(givingTheLeaseBack);
            }
            @Nullable SubscriptionIdAndSubscriberId key = competingConsumerWithId(subscriptionId);
            if (key == null) {
                return Optional.empty();
            }
            read = readStatusOf(key);
        }
        return Optional.of(read.status());
    }

    /**
     * The {@link #competingConsumerStatus(String) status} of every subscription that method answers for both when this
     * call gathers the ids and when it reads that subscription's status, ordered by subscription id. That is every
     * competing subscription this model knows, one that a subscribe is still making included, and every one it has
     * {@link CompetingConsumerStatus.State#GIVEN_UP given up}. A subscription given up during the call is always in the
     * list. One that is cancelled, shut down, or replaced by a subscription that doesn't compete during the call can be
     * missing from it. Empty once this model is shut down.
     * <p>
     * Each status is what this model saw while the call ran. A change made during the call, such as a give-up that frees
     * an id, can make one out of date by the time the call returns.
     *
     * @return The statuses.
     */
    public List<CompetingConsumerStatus> competingConsumerStatuses() {
        Set<String> ids = new TreeSet<>();
        // Gathered under the monitor competingConsumerStatus reads under, from each map it answers from, so the gather
        // takes every id it answers for at that moment, one a subscribe is still making too. A give-up moves an id
        // between the maps in one step under the monitor. An id that a cancel, a shutdown or a subscription that doesn't
        // compete removes before its status is read is not listed.
        synchronized (this) {
            if (shutDown) {
                return List.of();
            }
            ids.addAll(givenUp.keySet());
            ids.addAll(leasesGivenBackAfterARefusal.keySet());
            ids.addAll(subscriptionsBeingMade.keySet());
            competingConsumers.keySet().forEach(key -> ids.add(key.subscriptionId()));
        }
        return ids.stream()
                .map(this::competingConsumerStatus)
                .flatMap(Optional::stream)
                .toList();
    }

    // Called under the monitor. A refusal the wrapped model reported and this model hasn't acted on yet is the failure,
    // and the status turns GIVEN_UP only once the forget frees the id. Whether this node holds the lease is left to
    // status(), since hasLock must not be called under the monitor.
    private StatusRead readStatusOf(SubscriptionIdAndSubscriberId key) {
        @Nullable StartRefusal startRefusal = startRefusals.get(key);
        @Nullable UnsupportedStartAtException reported = startRefusal == null ? null : startRefusal.reported.get();
        @Nullable CompetingConsumer cc = competingConsumers.get(key);
        boolean paused = cc != null && (cc.isPausedWhileWaiting() || cc.state instanceof CompetingConsumerState.Paused p && p.pausedByUser);
        CompetingConsumerStatus.@Nullable Failure held = paused ? heldAfterARefusal.get(key) : null;
        final CompetingConsumerStatus.@Nullable Failure failure;
        if (held != null) {
            failure = held;
        } else if (startRefusal != null && reported != null) {
            @Nullable Instant reportedAt = startRefusal.reportedAt;
            failure = new CompetingConsumerStatus.Failure(reported, reportedAt == null ? Instant.now() : reportedAt);
        } else {
            failure = failing.get(key);
        }
        final CompetingConsumerStatus.@Nullable State state;
        if (stoppedByUser.get() && !mayRunWhileStopped.contains(key)) {
            state = CompetingConsumerStatus.State.STOPPED;
        } else if (paused) {
            state = CompetingConsumerStatus.State.PAUSED;
        } else if (cc != null && cc.isRunning()) {
            // LEASE_HELD or STANDBY, as hasLock answers
            state = null;
        } else {
            state = CompetingConsumerStatus.State.STANDBY;
        }
        return new StatusRead(key, state, failure);
    }

    private final class StatusRead {
        private final SubscriptionIdAndSubscriberId key;
        private final CompetingConsumerStatus.@Nullable State state;
        private final CompetingConsumerStatus.@Nullable Failure failure;

        private StatusRead(SubscriptionIdAndSubscriberId key, CompetingConsumerStatus.@Nullable State state, CompetingConsumerStatus.@Nullable Failure failure) {
            this.key = key;
            this.state = state;
            this.failure = failure;
        }

        private CompetingConsumerStatus status() {
            CompetingConsumerStatus.State answered = state != null ? state
                    : holdsTheLease(key) ? CompetingConsumerStatus.State.LEASE_HELD : CompetingConsumerStatus.State.STANDBY;
            return new CompetingConsumerStatus(key.subscriptionId(), key.subscriberId(), answered, failure);
        }

        // STANDBY for one that ran, without asking the lease strategy, since this node is giving the lease back
        private CompetingConsumerStatus statusWhileGivingTheLeaseBack() {
            return new CompetingConsumerStatus(key.subscriptionId(), key.subscriberId(), state != null ? state : CompetingConsumerStatus.State.STANDBY, failure);
        }
    }

    private boolean holdsTheLease(SubscriptionIdAndSubscriberId key) {
        try {
            return hasLock(key.subscriptionId(), key.subscriberId());
        } catch (Throwable e) {
            // Throwable, so a hasLock that throws an Error answers STANDBY instead of failing the status read, and one
            // written in Kotlin can throw a checked exception. Counts as not held, as it does for an event waiting for
            // the lease.
            if (e instanceof Exception exception) {
                interruptAgainIfInterrupted(exception);
            }
            return false;
        }
    }

    private boolean isPausedHere(String subscriptionId) {
        return findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId) && cc.isPaused()).isPresent();
    }

    /**
     * @see SubscriptionModelLifeCycle#resumeSubscription(String)
     */
    @Override
    public Subscription resumeSubscription(String subscriptionId) {
        return actOn(subscriptionId, () -> resume(subscriptionId, true));
    }

    // Only a resume the user asks for lets a subscription run while this model is stopped, and only one that comes after
    // that stop(), which is one that began after it, see actOn. One that comes before it is the call that runs first,
    // as it would have under the stop() that came after it, which then pauses the subscription. A start(..) applied to
    // a subscription handed over can come after a later stop() began, which must still pause it after that resume.
    private Subscription resume(String subscriptionId, boolean askedForByTheUser) {
        logDebug("Trying to resume CompetingConsumer subscription (subscriptionId={})", subscriptionId);
        long stopSeen;
        @Nullable SubscriptionLock held = subscriptionLocks.get(subscriptionId);
        synchronized (wrappedModelStart) {
            boolean stopCameFirst = held == null || !held.lock.isHeldByCurrentThread() || stopInEffect <= held.lastStopBegunWhenTaken;
            stopSeen = stoppedByUser.get() && stopCameFirst ? stopInEffect : 0;
        }
        requireKnown(subscriptionId);
        boolean running;
        @Nullable Throwable askingFailed = null;
        try {
            running = isRunningInTheWrappedModel(subscriptionId);
        } catch (Throwable e) {
            if (nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
                throw e;
            }
            // A competing consumer is resumed as asked, and the try that follows decides from what the wrapped model
            // does once it can say
            running = false;
            askingFailed = e;
        }
        if (running && isPausedHere(subscriptionId)) {
            // A start() called on the wrapped model itself runs again what this model holds paused, with or without
            // its lease, so it is paused there first and then resumed as any other paused consumer is. One the wrapped
            // model reports paused as well has a pause there that has not taken effect yet, as a catch-up's does until
            // its replay has ended, and is refused as running. A failure is tried again, as one asking above is.
            try {
                if (isPausedInTheWrappedModel(subscriptionId)) {
                    throw new SubscriptionAlreadyRunningException(subscriptionId);
                }
                logDebug("Pausing a paused CompetingConsumer that the wrapped model runs before resuming it (subscriptionId={})", subscriptionId);
                pauseInTheWrappedModel(subscriptionId);
            } catch (SubscriptionAlreadyRunningException e) {
                throw e;
            } catch (Throwable e) {
                askingFailed = e;
            }
        } else if (running) {
            logDebug("Subscription already is running, cannot resume (subscriptionId={}, delegate={})", subscriptionId, delegate.toString());
            throw new SubscriptionAlreadyRunningException(subscriptionId);
        }
        @Nullable Throwable failureToTryAgain = askingFailed;

        if (nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
            logDebug("Subscription was a non-competing consumer subscription, will delegate to {} (subscriptionId={})", delegate.getClass().getName(), subscriptionId);
            // A stop() that begins while this runs in the wrapped model waits for it before it stops the wrapped model.
            // A wrapped model can start itself to resume it, so what it held paused while it was not running is resumed
            // as after any other start of the wrapped model.
            Subscription resumedSubscription = runInTheWrappedModelAlsoWhileStopped(() -> {
                Set<SubscriptionIdAndSubscriberId> paused = wrappedModelSaysItRuns() ? Set.of() : pausedByTheStoppedWrappedModel(null);
                try {
                    return delegate.resumeSubscription(subscriptionId);
                } finally {
                    resumeOnceThisNodeHoldsTheirLease(paused);
                }
            });
            pausedByTheUserBeforeAStartReturned.remove(subscriptionId);
            return resumedSubscription;
        }

        logDebug("Finding first competing consumer that matches the subscription (subscriptionId={})", subscriptionId);
        return findFirstCompetingConsumerMatching(competingConsumer -> competingConsumer.hasSubscriptionId(subscriptionId))
                .map(competingConsumer -> {
                    if (askedForByTheUser) {
                        pausedByTheUserBeforeAStartReturned.remove(subscriptionId);
                    }
                    if (askedForByTheUser && stopSeen != 0) {
                        mayRunUnderTheSameStop(competingConsumer.subscriptionIdAndSubscriberId, stopSeen);
                    }
                    // The consumer competes again, so a give-up its pause left pending no longer applies, and the
                    // strategy may take the lease again. The stop is lifted also with no give-up pending, since after a
                    // drain has just ended only the unregister of the next try would lift it, and that try finds the
                    // consumer competing and keeps it registered. A later pause waits for the deliveries running then
                    pendingGiveUps.remove(competingConsumer.subscriptionIdAndSubscriberId);
                    resumeAcquiringTheLease(competingConsumer.subscriptionIdAndSubscriberId);
                    if (competingConsumer.isPausedWhileWaiting()) {
                        // Restore the Waiting this consumer was paused from before anything else runs, so every
                        // branch below treats it exactly like a plain resume of a waiting consumer. The write has
                        // to land before any strategy call, because registering can grant the lock and call
                        // onConsumeGranted synchronously on this thread, and that callback only starts a consumer
                        // it finds Waiting in the map.
                        competingConsumer = competingConsumer.restoreWaiting();
                        putOutOfTheHold(competingConsumer);
                    }
                    String subscriberId = competingConsumer.getSubscriberId();
                    SubscriptionIdAndSubscriberId resumed = competingConsumer.subscriptionIdAndSubscriberId;
                    try {
                        if (failureToTryAgain != null) {
                            throw thrownAsItIs(failureToTryAgain);
                        }
                        boolean hasLock = hasLock(subscriptionId, subscriberId);
                        logDebug("Resuming CompetingConsumer (subscriberId={}, subscriptionId={}, state={}, hasLock={})", subscriberId, subscriptionId, competingConsumer.state.getClass().getSimpleName(), hasLock);
                        CompetingConsumer paused = competingConsumer;
                        // A wrapped model can refuse the start a resume asks for again, so each handle waits for this
                        // model to act on the refusal as a subscribe's does
                        if (hasLock) {
                            if (competingConsumer.isWaiting()) {
                                return handleOf(resumed, startWaitingConsumer(competingConsumer));
                            }
                            putOutOfTheHold(competingConsumer.registerRunning());
                            // Paused here, or recorded as running here although the wrapped model does not run it,
                            // since the isRunning check above asks the wrapped model
                            return handleOf(resumed, giveTheLeaseBackIfItThrows(resumed, paused.state, () -> resumeInTheWrappedModel(resumed)));
                        } else if (competingConsumer.isWaiting()) {
                            return handleOf(resumed, registerWaitingAndStartIfGranted(competingConsumer));
                        } else if (registerAsRunning(competingConsumer)) {
                            // Paused here, or recorded as running here although the wrapped model does not run it
                            return handleOf(resumed, giveTheLeaseBackIfItThrows(resumed, paused.state, () -> resumeInTheWrappedModel(resumed)));
                        }
                        // Not allowed to resume without the lock
                        return handleOf(resumed, null);
                    } catch (ShutDownMeanwhile e) {
                        // Nothing to try again once this model is shut down
                        throw e;
                    } catch (Throwable e) {
                        if (HistoryLossMessages.isHistoryLost(e)) {
                            // Held paused by giveTheLeaseBackIfItThrows, so nothing tries it again until the user resumes it
                            throw (CatchupCannotResumeException) e;
                        }
                        // Recorded as competing, so what failed is tried again rather than asked for again, an Error
                        // too, which is then thrown
                        // A stop() that comes after this call pauses it as by the user, as it would have had this call run it
                        CompetingConsumer current = competingConsumers.get(resumed);
                        if (current != null && current.state instanceof CompetingConsumerState.Paused p && (p.pausedByUser || p.laterStops == null)) {
                            putOutOfTheHold(new CompetingConsumer(resumed, new CompetingConsumerState.Paused(false, stopsAfter(resumed, e))));
                        } else if (current != null && current.state instanceof CompetingConsumerState.Waiting waiting && waiting.laterStops == null) {
                            competingConsumers.put(resumed, new CompetingConsumer(resumed, waiting.meantToRunBefore(stopsAfter(resumed, e))));
                        }
                        triedAgainAfter(resumed, e);
                        if (e instanceof Error error) {
                            throw error;
                        }
                        return handleOf(resumed, null);
                    }
                })
                .orElseThrow(() -> new IllegalStateException("Cannot resume subscription " + subscriptionId + " since another consumer currently subscribes to it."));
    }

    /**
     * Returns without waiting for the events the wrapped model is still delivering for the subscription, and the lease is
     * given up once that delivery has ended, unless the subscription is resumed first. That includes a pause called from
     * the subscription's own action, whose lease is given up once the action has returned. The class documentation says
     * which wrapped models can tell when a delivery has ended.
     *
     * @see SubscriptionModelLifeCycle#pauseSubscription(String)
     */
    @Override
    public void pauseSubscription(String subscriptionId) {
        actOn(subscriptionId, () -> {
            try {
                pauseSubscription(subscriptionId, true);
            } catch (Throwable e) {
                // A pause can take effect before it throws, and is then the user's as much as one that returned
                if (pausedByTheUserAfterAFailure(subscriptionId, e)) {
                    pausedBeforeAStartReturned(subscriptionId);
                }
                throw e;
            }
            pausedBeforeAStartReturned(subscriptionId);
            return null;
        });
    }

    private synchronized void pausedBeforeAStartReturned(String subscriptionId) {
        if (noStartReturnedSinceBuilt) {
            pausedByTheUserBeforeAStartReturned.add(subscriptionId);
        }
    }

    // False also when the wrapped model cannot say, with its failure added to the one being handled
    private boolean pausedByTheUserAfterAFailure(String subscriptionId, Throwable failure) {
        if (nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
            try {
                return isPausedInTheWrappedModel(subscriptionId);
            } catch (Throwable e) {
                addSuppressed(failure, e);
                return false;
            }
        }
        return findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId)
                && (cc.isPausedWhileWaiting() || cc.state instanceof CompetingConsumerState.Paused paused && paused.pausedByUser)).isPresent();
    }

    /**
     * Runs a pause, resume or cancel for one subscription under that subscription's lock, so it waits for a try or
     * another call for the same subscription, and holds up nothing else while it waits. The monitor is taken only to
     * read and write what several subscriptions share, never while calling the lease strategy or the wrapped model.
     * <p>
     * The call comes after each {@code start(..)} and {@code stop()} that began before it, and before each one that
     * began after it, also when that one began while this call waited for the lock and was handed over meanwhile. So
     * it decides from where those calls stood when it began, see {@link #begins(String)}. While it waits for the lock,
     * any other thread that holds the lock applies none of the ones that began after it, see
     * {@link #firstCallWaiting(SubscriptionLock)}. Once it has the lock, each {@code start(..)} and {@code stop()} that
     * began before it and is not applied to the subscription yet is applied first, also one whose own thread has not
     * got to the subscription, see {@link #applyWhatWasHandedOverFirst(String, SubscriptionLock, long, boolean)}. The
     * ones that began after it are left to their own threads, or to the thread they were handed to, which apply them
     * once this call has returned. The pause, resume and cancel calls of the same subscription that wait for the lock
     * go on in the order they began, see {@link #waitForItsTurn(SubscriptionLock, CallWaiting)}. One made on a thread that
     * already holds the lock, from inside a call this model makes to the lease strategy or the wrapped model, waits for
     * nothing and applies nothing first. It comes before each {@code start(..)} and {@code stop()} not yet applied to
     * the subscription, also one that began before it.
     * <p>
     * One of those applied first that fails is given up instead of tried again, and the ones after it are still applied
     * in turn. The {@code start(..)} or {@code stop()} given up does not throw that failure, also when its own thread
     * had not got to the subscription. This call is then made all the same, so what it throws is what fails in this
     * call, or the first {@link Error} that one given up threw, which is thrown once this call has been made. Giving up
     * a {@code start(..)} gives up only what it does for this subscription. Its start of the wrapped model is left to a
     * thread of its own, see {@link #keepStartingTheWrappedModel(Lifecycle)}.
     */
    private <T> T actOn(String subscriptionId, Supplier<T> call) {
        SubscriptionLock lock = useSubscriptionLock(subscriptionId);
        boolean waits = !lock.lock.isHeldByCurrentThread();
        // Taken once this call uses the lock, so a start(..) or stop() applied to the subscription before this call
        // has the lock is applied while holding the same lock, which records it
        Began began;
        @Nullable CallWaiting waiting = null;
        synchronized (this) {
            began = begins(subscriptionId);
            if (waits) {
                waiting = new CallWaiting(++callsWaited, began.lifecycleCalls());
                lock.callsWaiting.addLast(waiting);
            }
        }
        if (waiting != null) {
            beforeACallWaitsForTheLock.run();
        }
        lock.lock.lock();
        taken(lock);
        if (waiting != null) {
            waitForItsTurn(lock, waiting);
            synchronized (wrappedModelStart) {
                lock.lastStopBegunWhenTaken = began.lastStopBegun();
                lock.mayRunWhenTaken = began.mayRun();
            }
        }
        long begunBefore = began.lifecycleCalls();
        @Nullable Error givenUpError = null;
        try {
            while (true) {
                try {
                    applyWhatWasHandedOverFirst(subscriptionId, lock, begunBefore, false);
                    break;
                } catch (Throwable e) {
                    if (!giveUpTheFirstHandedOver(subscriptionId, begunBefore, e)) {
                        break;
                    }
                    if (e instanceof Error error && givenUpError == null) {
                        givenUpError = error;
                    }
                }
            }
            T made;
            try {
                made = call.get();
            } catch (Throwable e) {
                if (givenUpError != null) {
                    // A model that throws one Error instance for every failure throws the one given up here too
                    addSuppressed(givenUpError, e);
                    throw givenUpError;
                }
                throw e;
            }
            if (givenUpError != null) {
                throw givenUpError;
            }
            return made;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Where the {@code start(..)} and {@code stop()} calls stand at one point in the order they began, taken under the
     * monitor and {@code wrappedModelStart} together, since each of them updates both in one step. It records how many
     * have begun, the last {@code stop()} among them, and whether the subscription may run.
     */
    private Began begins(String subscriptionId) {
        synchronized (this) {
            synchronized (wrappedModelStart) {
                return new Began(lifecycleCalls, lastStopBegun, mayRun(subscriptionId));
            }
        }
    }

    private record Began(long lifecycleCalls, long lastStopBegun, boolean mayRun) {
    }

    // Called under wrappedModelStart
    private boolean mayRun(String subscriptionId) {
        return !stoppedByUser.get() || mayRunWhileStopped.stream().anyMatch(key -> key.subscriptionId().equals(subscriptionId));
    }

    // Called under the subscription's lock once the oldest start(..) or stop() handed over for it has failed. Gives it
    // up when it began before begunBefore, so the ones after it are still applied in turn. One that began later is left
    // to the thread it was handed to. Answers whether it was given up. A start(..) given up for a subscription that does
    // not compete still has the wrapped model started, since that start is one for the whole model.
    private boolean giveUpTheFirstHandedOver(String subscriptionId, long begunBefore, Throwable failure) {
        @Nullable Lifecycle givenUp;
        boolean startsTheWrappedModel;
        synchronized (this) {
            @Nullable HandedOver handed = handedOver.get(subscriptionId);
            if (handed == null) {
                return false;
            }
            givenUp = handed.notApplied.peekFirst();
            if (givenUp == null || givenUp.id() > begunBefore) {
                return false;
            }
            handed.applied(givenUp);
            startsTheWrappedModel = givenUp.started() && nonCompetingConsumersSubscriptions.contains(subscriptionId);
        }
        log.warn("A start(..) or stop() handed over for subscription {} failed, and a pause, resume or cancel of that subscription came after it, so it is not tried again for that subscription ({})",
                subscriptionId, givenUp, failure);
        if (startsTheWrappedModel) {
            keepStartingTheWrappedModel(givenUp);
        }
        return true;
    }

    /**
     * Starts the wrapped model for a {@code start(..)} that a pause, resume or cancel gave up for one subscription, on a
     * thread of its own, with the backoff a try uses, until the wrapped model runs, or a {@code stop()} that began after
     * that {@code start(..)} or {@code shutdown()} refuses it. One thread does it for every such {@code start(..)}, the
     * latest one given up.
     */
    private void keepStartingTheWrappedModel(Lifecycle start) {
        synchronized (this) {
            @Nullable Lifecycle alreadyStarting = wrappedModelStartGivenUp;
            if (shutDown || (alreadyStarting != null && alreadyStarting.id() >= start.id())) {
                return;
            }
            wrappedModelStartGivenUp = start;
            if (alreadyStarting != null) {
                return;
            }
        }
        Lifecycle tried = start;
        @Nullable Throwable failed = null;
        while (true) {
            try {
                startStartingTheWrappedModel();
                return;
            } catch (Throwable e) {
                if (failed != null) {
                    addSuppressed(e, failed);
                }
                failed = e;
            }
            synchronized (this) {
                @Nullable Lifecycle latest = wrappedModelStartGivenUp;
                if (shutDown || latest == null || latest == tried) {
                    // No thread starts it then, so the next start(..) given up starts one anew
                    wrappedModelStartGivenUp = null;
                    throw thrownAsItIs(failed);
                }
                // A later one was given up meanwhile and returned, counting on this thread
                tried = latest;
            }
        }
    }

    private void startStartingTheWrappedModel() {
        startAThreadOfItsOwn(WRAPPED_MODEL_START_THREAD, () -> {
            Duration backoff = RECONCILE_FIRST_BACKOFF;
            int failures = 0;
            while (true) {
                Lifecycle starting;
                synchronized (this) {
                    starting = requireNonNull(wrappedModelStartGivenUp);
                }
                boolean done = true;
                lifecycleAppliedOnThisThread.set(starting);
                try {
                    runInTheWrappedModel(null, true, () -> null);
                } catch (StoppedMeanwhile | ShutDownMeanwhile e) {
                    logDebug("Not starting the wrapped model for a start(..) given up for a subscription, since this model was stopped or shut down meanwhile");
                } catch (Throwable e) {
                    done = false;
                    if (failures++ % RECONCILE_TRIES_BETWEEN_WARNINGS == 0) {
                        log.warn("Could not start the wrapped subscription model for a start(..) given up for a subscription, so it is tried again", e);
                    }
                } finally {
                    lifecycleAppliedOnThisThread.remove();
                }
                synchronized (this) {
                    if (shutDown || (done && wrappedModelStartGivenUp == starting)) {
                        wrappedModelStartGivenUp = null;
                        return;
                    }
                }
                if (done) {
                    // A later start(..) was given up meanwhile, and is applied at once
                    continue;
                }
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException e) {
                    synchronized (this) {
                        wrappedModelStartGivenUp = null;
                    }
                    return;
                }
                Duration doubled = backoff.multipliedBy(2);
                backoff = doubled.compareTo(RECONCILE_MAX_BACKOFF) > 0 ? RECONCILE_MAX_BACKOFF : doubled;
            }
        });
    }

    private SubscriptionLock lockSubscription(String subscriptionId) {
        SubscriptionLock lock = useSubscriptionLock(subscriptionId);
        lock.lock.lock();
        taken(lock);
        applyWhatWasHandedOverOrUnlock(subscriptionId, lock);
        return lock;
    }

    // For a call that has just taken the lock and must not go on if what came before it could not be applied
    private void applyWhatWasHandedOverOrUnlock(String subscriptionId, SubscriptionLock lock) {
        try {
            applyWhatWasHandedOverFirst(subscriptionId, lock);
        } catch (RuntimeException e) {
            lock.unlock();
            throw new IllegalStateException("A start(..) or stop() that came before this call could not be applied to subscription " + subscriptionId
                    + " yet, so this call was not made. The thread of that start(..) or stop(), or the thread it was handed to, tries it again.", e);
        } catch (Throwable e) {
            lock.unlock();
            throw e;
        }
    }

    /**
     * Applies each {@code start(..)} and {@code stop()} not applied to the subscription yet, oldest first, for a call
     * that has just taken the subscription's lock, also one whose own thread has not got to the subscription. That call
     * then comes after each of them, as it would have with the lock free, instead of after only the ones whose thread
     * got the lock first. Does nothing on a lock this thread held already, since the call holding it is still under
     * way. Throws what failed for a subscription no try covers, and the thread of that {@code start(..)} or
     * {@code stop()}, or the thread it was handed to, applies that one and every one after it.
     */
    private void applyWhatWasHandedOverFirst(String subscriptionId, SubscriptionLock lock) {
        applyWhatWasHandedOverFirst(subscriptionId, lock, Long.MAX_VALUE, true);
    }

    // As applyWhatWasHandedOverFirst(String, SubscriptionLock), but only for the start(..) and stop() calls numbered up
    // to begunBefore, and with leftToCallsWaiting only for those that no pause, resume or cancel waiting for the lock
    // comes before. The ones after them are left to the thread they were handed to.
    private void applyWhatWasHandedOverFirst(String subscriptionId, SubscriptionLock lock, long begunBefore, boolean leftToCallsWaiting) {
        if (lock.lock.getHoldCount() > 1) {
            return;
        }
        while (true) {
            @Nullable HandedOver handed;
            @Nullable Lifecycle next;
            long upTo;
            synchronized (this) {
                handed = handedOver.get(subscriptionId);
                next = handed == null ? null : handed.notApplied.peekFirst();
                upTo = leftToCallsWaiting ? Math.min(begunBefore, firstCallWaiting(lock)) : begunBefore;
                if (leftToCallsWaiting && next != null && mayBeTakenBack(next)) {
                    return;
                }
            }
            if (handed == null || next == null || next.id() > upTo) {
                return;
            }
            applyHandedOver(subscriptionId, handed, next);
        }
    }

    // Called under the monitor
    private boolean mayBeTakenBack(Lifecycle lifecycle) {
        return lifecycle.id() == stopThatMayBeTakenBack;
    }

    /**
     * The number of {@code start(..)} and {@code stop()} calls begun before the first pause, resume or cancel that waits
     * for the lock, or {@link Long#MAX_VALUE} when none does. A thread holding the lock applies none numbered above it
     * to the subscription, so that call comes before them, also when that thread took the lock first. Called under the
     * monitor.
     */
    private long firstCallWaiting(SubscriptionLock lock) {
        @Nullable CallWaiting first = lock.callsWaiting.peekFirst();
        return first == null ? Long.MAX_VALUE : first.lifecycleCallsBegun();
    }

    // Whether a pause, resume or cancel numbered callsWaitedBefore or lower waits for the lock
    private synchronized boolean aCallWaitsFor(SubscriptionLock lock, long callsWaitedBefore) {
        @Nullable CallWaiting first = lock.callsWaiting.peekFirst();
        return first != null && first.number <= callsWaitedBefore;
    }

    private synchronized long callsWaitedSoFar() {
        return callsWaited;
    }

    /**
     * Whether the pause, resume or cancel holding the lock, which waited for it, goes on now. It goes on once every
     * other one that began before it and waits for the lock has gone on, since a lock does not promise to let the
     * threads waiting for it go in the order they began, and once a try has gone ahead with each lease callback that
     * came before it began and was handed to that try. Called under the lock.
     */
    private void waitForItsTurn(SubscriptionLock lock, CallWaiting waiting) {
        boolean interrupted = false;
        Turn turn;
        while ((turn = turnOf(lock, waiting)) != Turn.GOES_ON) {
            if (turn == Turn.AFTER_A_CALL) {
                lock.callBeforeGone.awaitUninterruptibly();
                continue;
            }
            // Timed, since a try that ends without going ahead, on shutdown or an interrupt, signals nothing
            try {
                lock.callBeforeGone.await(LEFT_TO_A_CALL_WAITING.toNanos(), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private enum Turn {GOES_ON, AFTER_A_CALL, AFTER_A_LEASE_CALLBACK}

    private synchronized Turn turnOf(SubscriptionLock lock, CallWaiting waiting) {
        if (lock.callsWaiting.peekFirst() != waiting) {
            return Turn.AFTER_A_CALL;
        } else if (aLeaseCallbackComesBefore(lock.subscriptionId, waiting.number)) {
            return Turn.AFTER_A_LEASE_CALLBACK;
        }
        lock.callsWaiting.removeFirst();
        lock.callBeforeGone.signalAll();
        return Turn.GOES_ON;
    }

    // A pause, resume or cancel waiting for the lock of its subscription, numbered among every one that has waited,
    // with the number of start(..) and stop() calls begun before it
    private static final class CallWaiting {
        private final long number;
        private final long lifecycleCallsBegun;

        private CallWaiting(long number, long lifecycleCallsBegun) {
            this.number = number;
            this.lifecycleCallsBegun = lifecycleCallsBegun;
        }

        private long lifecycleCallsBegun() {
            return lifecycleCallsBegun;
        }
    }

    // Null when another thread holds the lock
    private @Nullable SubscriptionLock tryLockSubscription(String subscriptionId) {
        SubscriptionLock lock = useSubscriptionLock(subscriptionId);
        if (lock.lock.tryLock()) {
            return taken(lock);
        }
        lock.stopUsing();
        return null;
    }

    // Null once this model is shut down, so a thread of this model's own waiting for a call stuck in the database ends
    // within a check interval of shutdown() instead of outliving it
    private @Nullable SubscriptionLock lockSubscriptionUnlessShutDown(String subscriptionId) throws InterruptedException {
        SubscriptionLock lock = useSubscriptionLock(subscriptionId);
        try {
            while (!shutDown) {
                if (lock.lock.tryLock(SHUTDOWN_CHECK_INTERVAL.toMillis(), TimeUnit.MILLISECONDS)) {
                    return taken(lock);
                }
            }
        } catch (InterruptedException e) {
            lock.stopUsing();
            throw e;
        }
        lock.stopUsing();
        return null;
    }

    // A call that takes the lock comes before every stop() that begins while it holds it
    private SubscriptionLock taken(SubscriptionLock lock) {
        if (lock.lock.getHoldCount() == 1) {
            synchronized (wrappedModelStart) {
                decidesFromNow(lock);
            }
        }
        return lock;
    }

    // What the call holding the lock decides from, the stop() calls that had begun and whether the consumer may run.
    // Called under wrappedModelStart.
    private void decidesFromNow(SubscriptionLock lock) {
        lock.lastStopBegunWhenTaken = lastStopBegun;
        lock.mayRunWhenTaken = mayRun(lock.subscriptionId);
    }

    // The lock of the subscription, made when no thread holds or waits for one, and counted as used until the caller
    // unlocks it or gives up waiting for it
    private SubscriptionLock useSubscriptionLock(String subscriptionId) {
        return subscriptionLocks.compute(subscriptionId, (__, current) -> {
            SubscriptionLock lock = current == null ? new SubscriptionLock(subscriptionId) : current;
            lock.users++;
            return lock;
        });
    }

    // A subscription's lock, with the number of threads that hold or wait for it, which changes only inside
    // subscriptionLocks.compute. The entry is removed when that number reaches zero, and a thread that comes after
    // makes a new one, which no other thread can hold then.
    private final class SubscriptionLock {
        private final String subscriptionId;
        private final ReentrantLock lock = new ReentrantLock();
        private int users;
        // The last stop() that had begun when the thread holding the lock took it, or when the pause, resume or cancel
        // holding it began, read and written by that thread only
        private long lastStopBegunWhenTaken;
        // Whether this model was started then, or let the consumer run while stopped, read and written by that thread
        // only. A grant decides from it when a stop() began since.
        private boolean mayRunWhenTaken;
        // Each pause, resume or cancel waiting for this lock, in the order they began, read and written under the
        // monitor only
        private final ArrayDeque<CallWaiting> callsWaiting = new ArrayDeque<>();
        // Signalled when a pause, resume or cancel stops waiting for this lock, so one that let it go first takes it again
        private final Condition callBeforeGone = lock.newCondition();
        // The failure the call holding the lock last logged a warning with, and how many failures were suppressed in
        // it then, read and written by that thread only. Forgotten once that call lets go of the lock.
        private @Nullable Throwable warnedAbout;
        private int suppressedWhenWarned;

        private SubscriptionLock(String subscriptionId) {
            this.subscriptionId = subscriptionId;
        }

        private void unlock() {
            if (lock.getHoldCount() == 1) {
                warnedAbout = null;
            }
            lock.unlock();
            stopUsing();
        }

        private void stopUsing() {
            subscriptionLocks.compute(subscriptionId, (__, current) -> --users == 0 ? null : current);
        }
    }

    /**
     * Starts the wrapped model, without resuming what it holds paused, before a consumer whose lease this node holds is
     * subscribed or resumed there. A stopped model holds a new subscription paused, so a consumer subscribed there
     * without it would be recorded as running here and delivered nothing. Most subscriptions paused there are ones this
     * node holds no lease for, or ones that resume on a grant of their own, so none of them is resumed.
     */
    private void startTheWrappedModelIfStopped(SubscriptionIdAndSubscriberId key) {
        runInTheWrappedModel(key, true, () -> null);
    }

    private Subscription resumeInTheWrappedModel(SubscriptionIdAndSubscriberId key) {
        Subscription resumed = runWithoutHoldingUpAStop(key, () -> callingTheWrappedModel(() -> delegate.resumeSubscription(key.subscriptionId())));
        pausedByAStopOfTheWrappedModel.remove(key);
        return resumed;
    }

    /**
     * Resumes or subscribes a competing consumer in the wrapped model once {@link #runInTheWrappedModel} lets the call
     * in, which starts the wrapped model first when it is not running. Only that start is counted, so neither
     * {@code stop()} nor {@code shutdown()} waits for a call that waits inside the wrapped model, which over a durable
     * model reads the stored position for as long as the database cannot be reached. Once a {@code stop()} has
     * overtaken the call, {@link #awaitTheLease} holds every event of the subscription until this model next calls the
     * wrapped model for it, as the pause below does.
     * <p>
     * A {@code stop()} or {@code shutdown()} that began once the call was let in comes after it in the order the calls
     * began, and can stop the wrapped model, or shut it down, before the call returns. What the call ran there is then
     * stopped here, as that {@code stop()} or {@code shutdown()} would have stopped it had the call returned first. A
     * wrapped model that started itself on the call is stopped again, see
     * {@link #stopTheWrappedModelAgainIfItStartedItself(long)}, and the subscription is paused there unless the wrapped
     * model holds it paused already or runs again. The consumer gives up its lease once that {@code stop()} is applied
     * to it, which happens once its lock is free. Once {@code shutdown()} has begun this throws as for a call that was
     * refused.
     */
    private <T> T runWithoutHoldingUpAStop(SubscriptionIdAndSubscriberId key, Supplier<T> call) {
        long[] stopsWhenLetIn = new long[1];
        runInTheWrappedModel(key, true, false, stopsWhenLetIn, null, () -> null);
        @Nullable Delivery delivery = deliveries.get(key.subscriptionId());
        if (delivery != null) {
            delivery.callLetInAfterStop = stopsWhenLetIn[0];
        }
        T result;
        try {
            result = call.get();
        } finally {
            try {
                stopWhatALateCallRan(key, stopsWhenLetIn[0]);
            } finally {
                if (delivery != null) {
                    delivery.callLetInAfterStop = NO_CALL_LET_IN;
                }
            }
        }
        synchronized (wrappedModelStart) {
            if (shutDown) {
                throw new ShutDownMeanwhile();
            }
        }
        return result;
    }

    private void stopWhatALateCallRan(SubscriptionIdAndSubscriberId key, long stopsWhenLetIn) {
        boolean shutDownMeanwhile;
        boolean stoppedMeanwhile;
        synchronized (wrappedModelStart) {
            shutDownMeanwhile = shutDown;
            stoppedMeanwhile = stoppedSince(key, stopsWhenLetIn);
        }
        if (!shutDownMeanwhile && !stoppedMeanwhile) {
            return;
        }
        String subscriptionId = key.subscriptionId();
        stopTheWrappedModelAgainIfItStartedItself(stopsWhenLetIn);
        try {
            // A wrapped model that runs again was started after the stop(), by a start(..) or a call allowed while stopped
            if (shutDownMeanwhile || !wrappedModelIsRunning()) {
                if (!isPausedInTheWrappedModel(subscriptionId)) {
                    pauseInTheWrappedModel(subscriptionId);
                }
            }
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            log.warn("Could not pause a subscription resumed in the wrapped subscription model after a stop() or shutdown() that did not wait for the resume. Unless this model is shut down, its events wait for the lease or for the next call this model makes to the wrapped model for the subscription (subscriptionId={})", subscriptionId, e);
        }
    }

    // Read under wrappedModelStart only. A consumer the user resumed after that stop() began runs while stopped.
    private boolean stoppedSince(SubscriptionIdAndSubscriberId key, long stopsWhenLetIn) {
        return stoppedByUser.get() && lastStopBegun > stopsWhenLetIn && !mayRunWhileStopped.contains(key);
    }

    private void pauseInTheWrappedModel(String subscriptionId) {
        inTheWrappedModelFor(subscriptionId, CallKind.CLOSING, () -> {
            delegate.pauseSubscription(subscriptionId);
            return null;
        });
        // The run that was open as the lease was lost is closed, and its held event withdrawn
        forgetTheProhibitionsLeftToATryFor(subscriptionId);
    }

    private void cancelInTheWrappedModel(String subscriptionId) {
        inTheWrappedModelFor(subscriptionId, CallKind.CLOSING, () -> {
            delegate.cancelSubscription(subscriptionId);
            return null;
        });
        forgetTheProhibitionsLeftToATryFor(subscriptionId);
    }

    private void stopTheWrappedModel() {
        inTheWrappedModelForEvery(CallKind.CLOSING, () -> {
            delegate.stop();
            return null;
        });
        prohibitionsLeftToATry.clear();
        replaysOwed.clear();
    }

    private void startTheWrappedModel() {
        inTheWrappedModelForEvery(CallKind.ASKING_OR_STARTING, () -> {
            delegate.start(false);
            return null;
        });
    }

    private void shutDownTheWrappedModel() {
        inTheWrappedModelForEvery(CallKind.CLOSING, () -> {
            delegate.shutdown();
            return null;
        });
        prohibitionsLeftToATry.clear();
        replaysOwed.clear();
    }

    private boolean wrappedModelIsRunning() {
        return inTheWrappedModelForEvery(CallKind.ASKING_OR_STARTING, delegate::isRunning);
    }

    // Lets no event waiting on another thread through, unlike wrappedModelIsRunning(), for a call that is for no
    // competing subscription. An event the wrapped model delivers on this thread inside the call still goes at once. A
    // wrapped model that cannot say counts as not running, so a competing consumer it may hold paused is tried.
    private boolean wrappedModelSaysItRuns() {
        try {
            return callingTheWrappedModel(delegate::isRunning);
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            return false;
        }
    }

    private boolean isRunningInTheWrappedModel(String subscriptionId) {
        return inTheWrappedModelFor(subscriptionId, CallKind.ASKING_OR_STARTING, () -> delegate.isRunning(subscriptionId));
    }

    private boolean isPausedInTheWrappedModel(String subscriptionId) {
        return inTheWrappedModelFor(subscriptionId, CallKind.ASKING_OR_STARTING, () -> delegate.isPaused(subscriptionId));
    }

    private boolean isHeldPausedInTheWrappedModelFor(String subscriptionId, CatchupCannotResumeException refused) {
        return inTheWrappedModelFor(subscriptionId, CallKind.ASKING_OR_STARTING, () -> StartRefusalReportingSubscriptions.findIn(delegate).map(model -> model.isHeldPausedFor(subscriptionId, refused)).orElse(false));
    }

    private boolean isHeldPausedInTheWrappedModelFor(String subscriptionId, UnsupportedStartAtException refused) {
        return inTheWrappedModelFor(subscriptionId, CallKind.ASKING_OR_STARTING, () -> StartRefusalReportingSubscriptions.findIn(delegate).map(model -> model.isHeldPausedFor(subscriptionId, refused)).orElse(false));
    }

    /**
     * Runs a call this model makes into the wrapped model for a step of its own on the subscription, such as a pause on
     * a loss of the lease, or a look at whether the wrapped model runs the subscription before it acts. What it does to
     * an event of the subscription that waits in {@link #awaitTheLease} when the call begins, or that comes while the
     * call runs, depends on the wrapped model and on {@code kind}, see {@link #lettingThrough}. A wrapped model can wait
     * in the call for the thread that delivers such an event, as one does that waits for a running action in
     * {@code pauseSubscription}, or that delivers while holding a lock the call takes.
     */
    private <T> T inTheWrappedModelFor(String subscriptionId, CallKind kind, Supplier<T> call) {
        @Nullable Delivery delivery = deliveries.get(subscriptionId);
        return lettingThrough(delivery == null ? List.of() : List.of(delivery), kind, call);
    }

    /**
     * As {@link #inTheWrappedModelFor}, for a call that stops, starts or shuts down the wrapped model, or asks whether
     * it runs. It acts on the waiting events of every competing subscription, not only those of the subscription the
     * caller acts for. A grant, resume or subscribe that runs a competing subscription in the wrapped model asks whether
     * it runs first, so over a wrapped model that doesn't redeliver it lets the events of all the others through, apart
     * from a subscribe while this model is stopped over a wrapped model that refuses {@code subscribePaused}, which
     * doesn't ask.
     */
    private <T> T inTheWrappedModelForEvery(CallKind kind, Supplier<T> call) {
        return lettingThrough(List.copyOf(deliveries.values()), kind, call);
    }

    // For a start(..) that may make no call into the wrapped model for a subscription the wrapped model runs anyway.
    // Over a wrapped model that doesn't redeliver it delivers every event that waits in awaitTheLease without the
    // lease, as a call for every subscription does. Over one that redelivers it does nothing to them, since it closes
    // no run.
    private void letEveryWaitingEventThrough() {
        lettingThrough(List.copyOf(deliveries.values()), CallKind.ASKING_OR_STARTING, () -> null);
    }

    // A wrapped model can still hand over an event it read before a cancel, and no later call of this model would act
    // on it. So it is delivered as it would be without the lease strategy, unless a pause or cancel of the subscription
    // in the wrapped model returned since it began to wait, which withdraws it over a wrapped model that redelivers.
    private void forgetTheDeliveriesOf(String subscriptionId) {
        forgetTheProhibitionsLeftToATryFor(subscriptionId);
        @Nullable Delivery delivery = deliveries.remove(subscriptionId);
        if (delivery != null) {
            delivery.forget();
        }
    }

    private void forgetTheProhibitionsLeftToATryFor(String subscriptionId) {
        prohibitionsLeftToATry.removeIf(key -> key.subscriptionId().equals(subscriptionId));
        replaysOwed.removeIf(key -> key.subscriptionId().equals(subscriptionId));
    }

    /**
     * Runs a call into the wrapped model. Over a wrapped model that doesn't redeliver, each event of the subscriptions
     * in {@code waiting} that waits in {@link #awaitTheLease} when the call begins, or that comes while it runs, goes to
     * the action without the lease. The node that holds the lease can deliver such an event too, so it can arrive
     * twice, but it is never dropped.
     * <p>
     * Over a wrapped model that redelivers, a {@link CallKind#CLOSING} call withdraws such an event once the call has
     * returned, and a call that throws withdraws nothing. The shutdown of the wrapped model withdraws it as the call
     * begins instead, see {@link #awaitTheLease}. A {@link CallKind#ASKING_OR_STARTING} call does nothing to it,
     * and the event goes on waiting for the lease.
     */
    private <T> T lettingThrough(List<Delivery> waiting, CallKind kind, Supplier<T> call) {
        waiting.forEach(delivery -> delivery.callBegins(kind));
        boolean returned = false;
        try {
            T result = callingTheWrappedModel(call);
            returned = true;
            return result;
        } finally {
            for (Delivery delivery : waiting) {
                delivery.callReturned(kind, returned);
            }
        }
    }

    // What a call into the wrapped model does to the run of a subscription, which decides what it does to an event that
    // waits for the lease over a wrapped model that redelivers, see lettingThrough
    private enum CallKind {
        // A pause or cancel of the subscription, or a stop or shutdown of the wrapped model, which closes the run that
        // delivers the event
        CLOSING,
        // A look at the subscription or the wrapped model, or a start of the wrapped model, which closes no run
        ASKING_OR_STARTING
    }

    // Counted for each call this model makes into the wrapped model through here, so an event the wrapped model
    // delivers on the thread that makes the call is not held by the call it waits inside, see awaitTheLease. A hold
    // of a lost start asked for on this thread is this model's to make, see holdTheRefusedStartPaused, so the wrapped
    // model refuses as it would without it.
    private <T> T callingTheWrappedModel(Supplier<T> call) {
        int[] calls = callsIntoTheWrappedModelOnThisThread.get();
        calls[0]++;
        try {
            return LostStartHold.suspendedDuring(call);
        } finally {
            calls[0]--;
        }
    }

    /**
     * Runs {@code action} for an event once this node may deliver it for the subscription, see
     * {@link #awaitTheLease}. When an interrupt ended the wait and the interrupt flag was clear as the event came, the
     * action runs with the flag clear, and the flag is set again once the action returns or throws. One that withdraws
     * the event sets the flag in {@link #awaitTheLease}. Otherwise the flag is not changed here, so an interrupt that comes after the wait, or while the lease strategy is asked and it then reports
     * the lease held, can be set while the action runs. The action runs with no {@link UnwantedDelivery} stage on the
     * thread, so an event it delivers on this thread to another subscription isn't withdrawn because the wrapped model no
     * longer wants the event of this subscription.
     */
    private Consumer<CloudEvent> deliveredUnderTheLease(SubscriptionIdAndSubscriberId key, Delivery delivery, Consumer<CloudEvent> action) {
        return event -> {
            boolean interruptedWhileWaiting = awaitTheLease(key, delivery);
            Set<SubscriptionIdAndSubscriberId> delivering = deliveringOnThisThread.get();
            boolean outermostForTheKey = delivering.add(key);
            try {
                // With no stage on the thread, so an event the action delivers to another subscription on this thread
                // doesn't read the one the wrapped model set for this event
                UnwantedDelivery.without(() -> action.accept(event));
            } finally {
                if (outermostForTheKey) {
                    delivering.remove(key);
                }
                if (interruptedWhileWaiting) {
                    Thread.currentThread().interrupt();
                }
            }
        };
    }

    /**
     * Returns once this node may deliver an event for the subscription. It may while the lease strategy reports the
     * lease held and no {@code stop()} has begun since a resume or subscribe of the subscription that it does not wait
     * for. Until then the event waits here, on the thread the wrapped model delivers it on, and is neither run nor
     * skipped. A lease strategy that throws, also an {@link Error}, counts as reporting the lease not held, and a
     * warning with the failure is logged for the first look that throws and for every fifth one after it, once the event
     * has waited after that look without being let through.
     * <p>
     * Over a wrapped model that declares {@link RedeliveringSubscriptions} with {@code true}, it throws
     * {@link AttemptNotMade} instead of returning once a pause or cancel of the subscription, or a stop of the wrapped
     * model, that this model made through {@link #lettingThrough} has returned since the event began to wait. The event
     * waits until every such call under way has returned, and one that throws withdraws nothing. Once
     * {@code shutdown()} has begun, the event waits until {@code shutdown()} calls {@code shutdown()} on the wrapped
     * model, and throws as that call begins, without waiting for it to return. When that call throws, each later event
     * waits for the lease again. An interrupt that ends the wait once {@code shutdown()} has begun throws too, with the
     * interrupt flag set. The wrapped model then moves no position past the event and delivers it again. A call that
     * only asks, or starts the wrapped model, does nothing to the event. A consumer in {@code prohibitionsLeftToATry}
     * counts as not holding the lease. Three causes below still return without the lease, each with a warning: a
     * forgotten subscription, the delivering thread itself and an interrupt before {@code shutdown()} has begun.
     * <p>
     * Over any wrapped model, it also throws {@link AttemptNotMade} once the wrapped model tells it through
     * {@link UnwantedDelivery} that it no longer wants the event, as a catch-up model does when a cancel or a stop ends
     * the replay that delivered the event. It throws then even when the wrapped model tells it while the lease strategy is
     * asked and the lease strategy answers that this node holds the lease. That catch-up model reads the event again when
     * it runs the replay again. Over a wrapped model that doesn't declare {@link RedeliveringSubscriptions} with
     * {@code true}, this holds only until one of the causes below lets the event through. A cancel or a stop this model
     * makes is such a cause, and it begins before the wrapped model can tell it, so the event is then delivered without
     * the lease.
     * <p>
     * Over any other wrapped model it also returns without the lease strategy reporting the lease held, and the event is
     * then delivered as it would be without the lease strategy. It is never dropped, but the node that holds the lease
     * can deliver it too, so it can arrive twice. The first time that happens a warning names
     * {@link RedeliveringSubscriptions}. These are the causes:
     * <ul>
     * <li>A call this model makes into the wrapped model, see {@link #lettingThrough}. One for this subscription, to
     * pause or cancel it or to ask whether the wrapped model runs it or holds it paused, lets its events through. One
     * for the wrapped model as a whole, to start, stop or shut it down or to ask whether it runs, lets the events of
     * every subscription through, see {@link #inTheWrappedModelForEvery}. This model asks whether the wrapped model
     * runs before it runs a competing subscription there, so a grant, resume or subscribe that runs another competing
     * subscription in the wrapped model lets this event through, and {@code stop()} asks the same before it stops the
     * wrapped model. So does a subscribe of a subscription that doesn't compete when it resumes the subscription for a
     * {@code start(true)} that came while the wrapped model made it. A subscribe while this model is stopped, over a
     * wrapped model that refuses {@code subscribePaused}, runs the subscription without asking once it holds the
     * lease, and a resume of a subscription that doesn't compete asks through {@link #wrappedModelSaysItRuns}, which
     * lets no event waiting on another thread through. A {@code start(..)} lets every waiting event through also when
     * it makes no such call. The event goes once such a call has begun since it started waiting, or while one is under
     * way.</li>
     * <li>A forgotten subscription. Once a cancel has forgotten the subscription, or a subscribe of it has thrown, no
     * later call of this model is for it, so an event the wrapped model still hands over goes at once.</li>
     * <li>The delivering thread itself. An event the wrapped model delivers on a thread that is inside a call this
     * model makes through {@link #callingTheWrappedModel}, such as a subscribe or a resume of a competing subscription,
     * goes at once, since that call can't return while the event waits. Every call through {@link #lettingThrough}
     * counts, and so does the look of {@link #wrappedModelSaysItRuns}. The calls that don't count are the ones this
     * model passes on to the wrapped model as they are. Those are the calls inside {@link #isRunning(String)},
     * {@link #isPaused(String)} and {@link #subscriptionIds()}, and for a subscription that doesn't compete, the call
     * that subscribes it, pauses it or resumes it as the user asks, and the look at whether it is paused and the
     * resume that a subscribe of it makes for a {@code start(true)} that came meanwhile. So a cancel of such a
     * subscription counts, and so do the resume of it that {@code start(..)} makes and the looks a resume of it makes
     * first.</li>
     * <li>An interrupt. The thread is interrupted during a wait between two looks at the lease, or has its interrupt
     * flag set as such a wait begins. A lease strategy whose {@code hasLock} clears the interrupt flag can take an
     * interrupt, one that comes while it is asked or one already set when the event came, and the event then goes on
     * waiting.</li>
     * <li>{@code shutdown()} while it waits for the calls let into the wrapped model before it began, from the start of
     * that wait until it gets past it. A {@code shutdown()} that finds another one under way makes no such wait and lets
     * nothing through. {@code shutdown()} also lets the event through from when it has shut the lease strategy down, or
     * stopped a MongoDB lease strategy from taking new leases, and goes on to shut the wrapped model down. When the wrapped model throws from its own {@code shutdown()}, the event
     * waits for the lease again.</li>
     * </ul>
     * Nothing else ends the wait, so an event a wrapped model delivers while this model is stopped waits for the lease
     * or for one of these causes.
     * <p>
     * Returns {@code true} when an interrupt ended the wait and the interrupt flag was clear as the event came, and the
     * flag is then clear. When an interrupt ended the wait and the flag was set as the event came, the flag is set again
     * and this returns {@code false}. When an interrupt ends the wait over a wrapped model that redelivers once
     * {@code shutdown()} has begun, the flag is set as this throws. This changes the flag in no other case, though a
     * lease strategy whose {@code hasLock} clears it can.
     */
    private boolean awaitTheLease(SubscriptionIdAndSubscriberId key, Delivery delivery) {
        boolean interruptedBefore = Thread.currentThread().isInterrupted();
        long callsSeen = delivery.callsBegun();
        ClosingCallsSeen closingCallsSeen = delivery.closingCallsSeen();
        long waitMillis = DELIVERY_FIRST_WAIT_MILLIS;
        boolean waited = false;
        FailedLooks failedLooks = new FailedLooks();
        BooleanSupplier unwanted = unwantedByTheWrappedModel(key.subscriptionId(), delivery);
        // Counted before the first look, so a prohibition told while the lease strategy is asked finds the event
        delivery.waiting.incrementAndGet();
        try {
            while (true) {
                if (wrappedModelRedelivers) {
                    if (wrappedModelShutDownBegun) {
                        throw withdrawn(key, "this model shuts the wrapped model down");
                    }
                } else if (everyEventGoes) {
                    if (waited) {
                        warnOnceOfALetThrough(key);
                    }
                    return false;
                }
                boolean leaseHeld = mayDeliver(key, delivery, failedLooks);
                // Read after the lease strategy answers, so a cancel or a stop that withdraws the event while the
                // lease strategy is asked withdraws it even when the answer is that this node holds the lease
                if (unwanted.getAsBoolean()) {
                    throw withdrawn(key, UNWANTED_BY_THE_WRAPPED_MODEL);
                }
                if (leaseHeld) {
                    return false;
                }
                if (!waited) {
                    logWhileWaiting(() -> logDebug("Holding an event until this node may deliver it (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId()));
                    // A wrapped model started directly delivers here, and nothing registers the subscription for its lease
                    if (notStartedSinceBuilt && delivery.warnedOfNoStart.compareAndSet(false, true)) {
                        logWhileWaiting(() -> log.warn("Holding the events of subscription {} until this node holds its lease, which it doesn't compete for until start() is called on the {}. Call start() on the {}, not on the subscription model it wraps (subscriberId={}, subscriptionId={})",
                                key.subscriptionId(), CompetingConsumerSubscriptionModel.class.getSimpleName(), CompetingConsumerSubscriptionModel.class.getSimpleName(), key.subscriberId(), key.subscriptionId()));
                    }
                    waited = true;
                }
                boolean onThisThread = callsIntoTheWrappedModelOnThisThread.get()[0] > 0;
                try {
                    if (!wrappedModelRedelivers) {
                        if (onThisThread || delivery.calledSince(callsSeen, waitMillis, unwanted)) {
                            logWhileWaiting(() -> logDebug("Delivering an event without the lease, since this model calls the wrapped model for the subscription or has forgotten it (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId()));
                            warnOnceOfALetThrough(key);
                            return false;
                        }
                    } else if (onThisThread) {
                        warnOfALetThrough(key, "the thread that delivers it is inside a call this model makes into the wrapped model, which can't return while the event waits");
                        return false;
                    } else {
                        AfterAClosingCall after = delivery.closedSince(closingCallsSeen, waitMillis, () -> wrappedModelShutDownBegun, unwanted);
                        if (after == AfterAClosingCall.SHUT_DOWN) {
                            throw withdrawn(key, "this model shuts the wrapped model down");
                        } else if (after == AfterAClosingCall.UNWANTED) {
                            throw withdrawn(key, UNWANTED_BY_THE_WRAPPED_MODEL);
                        } else if (after == AfterAClosingCall.WITHDRAWN) {
                            throw withdrawn(key, "this model paused, cancelled or stopped it in the wrapped model while the event waited");
                        } else if (after == AfterAClosingCall.FORGOTTEN) {
                            warnOfALetThrough(key, "this model has forgotten the subscription, so no later call of it acts on the event");
                            return false;
                        } else if (after == AfterAClosingCall.EVERY_ONE_THREW) {
                            continue;
                        }
                    }
                } catch (InterruptedException e) {
                    // Logged with the flag clear, before it is set again, so an appender neither clears it nor fails on it
                    if (wrappedModelRedelivers && shutDown) {
                        // Most likely the wrapped model ending its executor, so the event waits for no later call. The
                        // flag is set again before the throw, as it is once the action has run for an event let through.
                        AttemptNotMade withdrawn = withdrawn(key, "the thread was interrupted once this model began to shut down");
                        Thread.currentThread().interrupt();
                        throw withdrawn;
                    } else if (wrappedModelRedelivers) {
                        warnOfALetThrough(key, "the thread was interrupted");
                    } else {
                        logWhileWaiting(() -> logDebug("Delivering an event without the lease, since the thread was interrupted (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId()));
                        warnOnceOfALetThrough(key);
                    }
                    if (interruptedBefore) {
                        Thread.currentThread().interrupt();
                    }
                    return !interruptedBefore;
                }
                logTheFailedLook(key, failedLooks);
                waitMillis = Math.min(waitMillis * 2, DELIVERY_MAX_WAIT_MILLIS);
            }
        } finally {
            delivery.waiting.decrementAndGet();
        }
    }

    private static final String UNWANTED_BY_THE_WRAPPED_MODEL = "the wrapped model no longer wants it, as when a cancel or a stop ends the catch-up replay that delivered it";

    // Whether the wrapped model no longer wants the event delivered on this thread, which wakes the waits of delivery
    // once it no longer does. Never, when no model that this model wraps set a stage for the call to this subscription.
    private BooleanSupplier unwantedByTheWrappedModel(String subscriptionId, Delivery delivery) {
        CompletionStage<Void> stage = UnwantedDelivery.ofTheCallOnThisThread(subscriptionId, this::wraps);
        if (stage == null) {
            return () -> false;
        }
        CompletableFuture<Void> unwanted = stage.toCompletableFuture();
        unwanted.whenComplete((ignored, alsoIgnored) -> delivery.wakeTheWaitingEvents());
        return unwanted::isDone;
    }

    // Whether model is the delegate or a model the delegate wraps, directly or through other wrappers. The walk ends at a
    // wrapper it has already passed, so wrappers that wrap each other in a cycle don't wrap model unless one of them is it
    private boolean wraps(Object model) {
        Set<SubscriptionModel> passed = Collections.newSetFromMap(new IdentityHashMap<>());
        SubscriptionModel wrapped = delegate;
        while (wrapped != model && wrapped instanceof SubscriptionModelWrapper wrapper && passed.add(wrapped)) {
            wrapped = wrapper.getWrappedSubscriptionModel();
        }
        return wrapped == model;
    }

    // Thrown from awaitTheLease, so the wrapped model doesn't move the position past the event and delivers it again
    private AttemptNotMade withdrawn(SubscriptionIdAndSubscriberId key, String because) {
        logWhileWaiting(() -> logDebug("Withdrawing an event that waited for the lease, since {} (subscriberId={}, subscriptionId={})", because, key.subscriberId(), key.subscriptionId()));
        return new AttemptNotMade("An event of subscription " + key.subscriptionId() + " was withdrawn while it waited for the lease, since " + because + " (subscriberId=" + key.subscriberId() + ")");
    }

    // Over a wrapped model that redelivers, every time, since such an event is one this model can't withdraw
    private void warnOfALetThrough(SubscriptionIdAndSubscriberId key, String because) {
        logWhileWaiting(() -> log.warn("Delivering an event without the lease, since {}. The node that holds the lease may deliver it too (subscriberId={}, subscriptionId={})", because, key.subscriberId(), key.subscriptionId()));
    }

    // Over a wrapped model that doesn't redeliver, once per model, since it lets every such event through
    private void warnOnceOfALetThrough(SubscriptionIdAndSubscriberId key) {
        if (warnedOfALetThrough.compareAndSet(false, true)) {
            logWhileWaiting(() -> log.warn("Delivering an event without the lease, since {} doesn't declare {}, so this model can't withdraw an event that waits for the lease. The node that holds the lease may deliver it too. Logged once per {} (subscriberId={}, subscriptionId={})",
                    delegate.getClass().getName(), RedeliveringSubscriptions.class.getSimpleName(), CompetingConsumerSubscriptionModel.class.getSimpleName(), key.subscriberId(), key.subscriptionId()));
        }
    }

    private boolean mayDeliver(SubscriptionIdAndSubscriberId key, Delivery delivery, FailedLooks failedLooks) {
        // Another node may have delivered the event since the lease was lost, though this node holds it again
        if (prohibitionsLeftToATry.contains(key)) {
            return false;
        }
        long letIn = delivery.callLetInAfterStop;
        if (letIn != NO_CALL_LET_IN) {
            synchronized (wrappedModelStart) {
                if (stoppedSince(key, letIn)) {
                    return false;
                }
            }
        }
        try {
            return hasLock(key.subscriptionId(), key.subscriberId());
        } catch (Throwable e) {
            // An Error too, as the threads that try a consumer again keep trying after one. Thrown from here it would
            // skip the action, and a wrapped model that doesn't deliver the event again would lose it.
            failedLooks.lastFailure = e;
            return false;
        }
    }

    // Called once the event has waited after the look with no call letting it through, so no warning is logged for a
    // look whose event a call or shutdown() lets through at once. A shutdown() that begins after this check still lets
    // it through.
    private void logTheFailedLook(SubscriptionIdAndSubscriberId key, FailedLooks failedLooks) {
        Throwable failure = failedLooks.lastFailure;
        failedLooks.lastFailure = null;
        if (failure == null || everyEventGoes) {
            return;
        }
        if (failedLooks.count++ % LEASE_LOOKS_BETWEEN_WARNINGS == 0) {
            int failedLooksSoFar = failedLooks.count;
            logWhileWaiting(() -> log.warn("Could not find out whether this node holds the lease, so the event goes on waiting (subscriberId={}, subscriptionId={}, failedLooks={})",
                    key.subscriberId(), key.subscriptionId(), failedLooksSoFar, failure));
        } else {
            logWhileWaiting(() -> logDebug("Could not find out whether this node holds the lease, so the event goes on waiting (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), failure));
        }
    }

    // Every log call made while an event waits in awaitTheLease goes through here. Logging can throw an Error, such as
    // an OutOfMemoryError, past the appender, and thrown from the wait it would skip the action and lose the event. An
    // appender can also clear the interrupt flag, so a flag that was set as the call began is set again here.
    private static void logWhileWaiting(Runnable logCall) {
        boolean interrupted = Thread.currentThread().isInterrupted();
        try {
            logCall.run();
        } catch (Throwable ignored) {
            // The event goes on as if nothing was logged
        } finally {
            if (interrupted && !Thread.currentThread().isInterrupted()) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // The looks of one wait that the lease strategy threw for, and what it threw on the last look not yet logged
    private static final class FailedLooks {
        private int count;
        private @Nullable Throwable lastFailure;
    }

    private static final long NO_CALL_LET_IN = -1;

    // What an event of a competing subscription that waits for the lease looks at, see awaitTheLease. A ReentrantLock
    // rather than the monitor, so a virtual thread that waits here gives up its carrier thread on JDK 21 to 23 too.
    private static final class Delivery {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition callBegun = lock.newCondition();
        private final Condition closingCallReturned = lock.newCondition();
        // Calls this model made into the wrapped model for its own steps on the subscription, begun and under way
        private long callsBegun;
        private int callsUnderWay;
        // The closing ones among them, begun, under way, and returned without throwing
        private long closingCallsBegun;
        private int closingCallsUnderWay;
        private long closingCallsReturned;
        // The last stop() begun when a resume or subscribe that stop() does not wait for was let in, while it runs
        private volatile long callLetInAfterStop = NO_CALL_LET_IN;
        // Set once this model has forgotten the subscription, after which no call of this model acts on a waiting event
        private boolean forgotten;
        // Set once a held event has logged that this model was never started
        private final AtomicBoolean warnedOfNoStart = new AtomicBoolean();
        // Events of the subscription in awaitTheLease, counted from before the first look at the lease
        private final AtomicInteger waiting = new AtomicInteger();

        private long callsBegun() {
            lock.lock();
            try {
                return callsBegun;
            } finally {
                lock.unlock();
            }
        }

        private ClosingCallsSeen closingCallsSeen() {
            lock.lock();
            try {
                return new ClosingCallsSeen(closingCallsBegun, closingCallsReturned);
            } finally {
                lock.unlock();
            }
        }

        private void callBegins(CallKind kind) {
            lock.lock();
            try {
                callsBegun++;
                callsUnderWay++;
                if (kind == CallKind.CLOSING) {
                    closingCallsBegun++;
                    closingCallsUnderWay++;
                    // An event waiting for another closing call to return is withdrawn once a shutdown of the wrapped
                    // model begins
                    closingCallReturned.signalAll();
                }
                callBegun.signalAll();
            } finally {
                lock.unlock();
            }
        }

        private void callReturned(CallKind kind, boolean withoutThrowing) {
            lock.lock();
            try {
                callsUnderWay--;
                if (kind == CallKind.CLOSING) {
                    closingCallsUnderWay--;
                    if (withoutThrowing) {
                        closingCallsReturned++;
                    }
                    closingCallReturned.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        // Wakes every event of the subscription in calledSince or closedSince, so each looks again at what ends its wait
        private void wakeTheWaitingEvents() {
            lock.lock();
            try {
                callBegun.signalAll();
                closingCallReturned.signalAll();
            } finally {
                lock.unlock();
            }
        }

        private void forget() {
            lock.lock();
            try {
                forgotten = true;
                callBegun.signalAll();
            } finally {
                lock.unlock();
            }
        }

        // Whether a call has begun since callsSeen or is under way, or the subscription is forgotten, waiting at most
        // waitMillis for one of them, and no longer once unwanted answers true
        private boolean calledSince(long callsSeen, long waitMillis, BooleanSupplier unwanted) throws InterruptedException {
            lock.lock();
            try {
                if (!forgotten && callsUnderWay == 0 && callsBegun == callsSeen && !unwanted.getAsBoolean()) {
                    callBegun.await(waitMillis, TimeUnit.MILLISECONDS);
                }
                return forgotten || callsUnderWay > 0 || callsBegun != callsSeen;
            } finally {
                lock.unlock();
            }
        }

        // Waits at most waitMillis for a closing call to begin since seen, or for the subscription to be forgotten.
        // Once a closing call has begun since seen, or while one is under way, waits until none is under way. Then the
        // event is withdrawn if one of them returned without throwing, and otherwise goes on waiting, with seen moved
        // past the ones that threw. A closing call that returned comes before a forgotten subscription, since a cancel
        // forgets the subscription once its call into the wrapped model has returned. Once shutDownBegun reports a
        // shutdown of the wrapped model begun, the event is withdrawn without waiting for any call to return, and so it is
        // once unwanted answers true.
        private AfterAClosingCall closedSince(ClosingCallsSeen seen, long waitMillis, BooleanSupplier shutDownBegun, BooleanSupplier unwanted) throws InterruptedException {
            lock.lock();
            try {
                if (!forgotten && closingCallsUnderWay == 0 && closingCallsBegun == seen.begun && !unwanted.getAsBoolean()) {
                    callBegun.await(waitMillis, TimeUnit.MILLISECONDS);
                }
                if (shutDownBegun.getAsBoolean()) {
                    return AfterAClosingCall.SHUT_DOWN;
                }
                if (unwanted.getAsBoolean()) {
                    return AfterAClosingCall.UNWANTED;
                }
                if (closingCallsUnderWay == 0 && closingCallsBegun == seen.begun) {
                    return forgotten ? AfterAClosingCall.FORGOTTEN : AfterAClosingCall.NONE_BEGUN;
                }
                while (closingCallsUnderWay > 0) {
                    if (shutDownBegun.getAsBoolean()) {
                        return AfterAClosingCall.SHUT_DOWN;
                    }
                    if (unwanted.getAsBoolean()) {
                        return AfterAClosingCall.UNWANTED;
                    }
                    closingCallReturned.await();
                }
                if (closingCallsReturned != seen.returned) {
                    return AfterAClosingCall.WITHDRAWN;
                }
                seen.begun = closingCallsBegun;
                return AfterAClosingCall.EVERY_ONE_THREW;
            } finally {
                lock.unlock();
            }
        }
    }

    // The closing calls one waiting event has seen begin and return without throwing
    private static final class ClosingCallsSeen {
        private long begun;
        private final long returned;

        private ClosingCallsSeen(long begun, long returned) {
            this.begun = begun;
            this.returned = returned;
        }
    }

    private enum AfterAClosingCall {
        NONE_BEGUN, WITHDRAWN, EVERY_ONE_THREW, FORGOTTEN, SHUT_DOWN, UNWANTED
    }

    /**
     * Runs a call that starts the wrapped model or runs a subscription there, first starting the wrapped model when
     * {@code startIt} is set and it is not running. Throws {@link StoppedMeanwhile} instead while this model is
     * stopped, unless {@code key} names a consumer that may run then. {@code key} is null for a subscription that does
     * not compete. A {@code start(..)} applied after a later {@code stop()} began is refused the same way, also once a
     * {@code start(..)} after that {@code stop()} has begun.
     * <p>
     * A caller decides to run a subscription from what holds before it gets here, without the monitor, and a
     * {@code stop()} can overtake it in between. So the check happens here, under the lock {@code stop()} holds while it
     * records that this model is stopped, and {@code stop()} waits for every call let through before that to return
     * before it stops the wrapped model. A {@code stop()} that has returned is then never followed by a start of the
     * wrapped model, or a subscription run there, that it overtook. A call that {@code stop()} refuses is refused at
     * once, also while {@code stop()} waits for those. One for a consumer that may run while this model is stopped
     * waits for the wrapped model to be stopped first, unless its own thread runs one of them.
     * <p>
     * Once {@code shutdown()} has begun every call is refused with {@link ShutDownMeanwhile}, and {@code shutdown()}
     * waits for each one let through before that to return before it shuts the wrapped model down.
     */
    private <T> T runInTheWrappedModel(@Nullable SubscriptionIdAndSubscriberId key, boolean startIt, Supplier<T> call) {
        return runInTheWrappedModel(key, startIt, false, null, null, call);
    }

    /**
     * Runs a call the user makes for a subscription that does not compete, which runs while this model is stopped too.
     * {@code stop()} still waits for it when it is under way, and it waits for a {@code stop()} that is stopping the
     * wrapped model, so it comes either before that {@code stop()} or after it.
     */
    private <T> T runInTheWrappedModelAlsoWhileStopped(Supplier<T> call) {
        return runInTheWrappedModel(null, false, true, null, null, call);
    }

    // stopsWhenLetIn receives the last stop() that had begun when the call was let in. The competing consumers that
    // starting the wrapped model finds paused there by a stop of it are added to pausedByAStop when it is given, and
    // tried on threads of their own otherwise.
    private <T> T runInTheWrappedModel(@Nullable SubscriptionIdAndSubscriberId key, boolean startIt, boolean alsoWhileStopped, long @Nullable [] stopsWhenLetIn, @Nullable Set<SubscriptionIdAndSubscriberId> pausedByAStop, Supplier<T> call) {
        int[] runsOnThisThread = runsInTheWrappedModelOnThisThread.get();
        @Nullable Lifecycle start = lifecycleAppliedOnThisThread.get();
        @Nullable SubscriptionLock held = key == null ? null : subscriptionLocks.get(key.subscriptionId());
        @Nullable SubscriptionLock heldHere = held != null && held.lock.isHeldByCurrentThread() ? held : null;
        synchronized (wrappedModelStart) {
            while (true) {
                // shutdown() waits for every call let through before it began, and lets none through after
                if (shutDown) {
                    throw new ShutDownMeanwhile();
                }
                // A start(..) applied after a later stop() began, or a call that took the lock or began waiting for it
                // before that stop(), comes before
                // that stop() in the order the calls began. In that order it would have run here before the stop()
                // stopped it again, which a start(..) after the stop() cannot undo.
                if (!alsoWhileStopped && start != null && lastStopBegun > start.id()) {
                    throw new StoppedMeanwhile(start.id(), lastStopBegun);
                }
                if (!alsoWhileStopped && start == null && heldHere != null && lastStopBegun > heldHere.lastStopBegunWhenTaken) {
                    long after = heldHere.lastStopBegunWhenTaken;
                    // What the call decides next on the same hold of the lock comes after the stop()
                    decidesFromNow(heldHere);
                    throw new StoppedMeanwhile(after, lastStopBegun);
                }
                if (!alsoWhileStopped && stoppedByUser.get() && (key == null || !mayRunWhileStopped.contains(key))) {
                    // Any other call comes after that stop(), so the stop() pauses nothing it refused
                    throw new StoppedMeanwhile(stopInEffect, stopInEffect);
                }
                if (stoppingTheWrappedModel == 0 || runsOnThisThread[0] > 0) {
                    break;
                }
                try {
                    wrappedModelStart.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Interrupted while waiting for the wrapped subscription model to be stopped", e);
                }
            }
            runsInTheWrappedModel++;
            if (stopsWhenLetIn != null) {
                stopsWhenLetIn[0] = lastStopBegun;
            }
            if (stoppedByUser.get()) {
                stopThatLetACallRun = stopInEffect;
            }
        }
        runsOnThisThread[0]++;
        try {
            if (startIt && !wrappedModelIsRunning()) {
                Set<SubscriptionIdAndSubscriberId> paused = pausedByTheStoppedWrappedModel(key);
                try {
                    startTheWrappedModel();
                } finally {
                    // Also when the start took effect and then threw
                    if (pausedByAStop == null) {
                        resumeOnceThisNodeHoldsTheirLease(paused);
                    } else {
                        pausedByAStop.addAll(paused);
                    }
                }
            }
            return call.get();
        } finally {
            runsOnThisThread[0]--;
            synchronized (wrappedModelStart) {
                runsInTheWrappedModel--;
                wrappedModelStart.notifyAll();
            }
        }
    }

    // Lets the consumer run while this model is stopped, and false instead when stopSeen is no longer the stop() in effect
    private boolean mayRunUnderTheSameStop(SubscriptionIdAndSubscriberId key, long stopSeen) {
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        synchronized (wrappedModelStart) {
            if (!stoppedByUser.get() || stopInEffect != stopSeen) {
                return false;
            }
            mayRunWhileStopped.add(key);
            if (held != null && held.lock.isHeldByCurrentThread() && held.lastStopBegunWhenTaken == lastStopBegun) {
                held.mayRunWhenTaken = true;
            }
            return true;
        }
    }

    /**
     * Whether a grant may run the consumer. A grant holding the consumer's lock comes before every {@code stop()} that
     * began since its thread took the lock, so it decides from what held then. Running the consumer in the wrapped
     * model is then refused for those {@code stop()} calls, which pause it as by the user once they are applied to it.
     */
    private boolean mayRunOnAGrant(SubscriptionIdAndSubscriberId key) {
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        synchronized (wrappedModelStart) {
            if (held != null && held.lock.isHeldByCurrentThread() && lastStopBegun > held.lastStopBegunWhenTaken) {
                return held.mayRunWhenTaken;
            }
            return !stoppedByUser.get() || mayRunWhileStopped.contains(key);
        }
    }

    // Thrown instead of starting the wrapped model, or running a subscription there, while this model is stopped, or
    // for a start(..) applied after a later stop() began. Refused by the stop() calls numbered above after and up to upTo.
    private static final class StoppedMeanwhile extends IllegalStateException {
        private final long after;
        private final long upTo;

        private StoppedMeanwhile(long after, long upTo) {
            super(CompetingConsumerSubscriptionModel.class.getSimpleName() + " was stopped, so the wrapped subscription model is not started");
            this.after = after;
            this.upTo = upTo;
        }

        private LaterStops laterStops() {
            return new LaterStops(after, upTo);
        }
    }

    /**
     * The {@code stop()} calls numbered above {@code after} and up to {@code upTo}, for a consumer a call meant to run
     * before them and did not, since one of them refused it or the call failed. Each of them pauses the consumer as by
     * the user when it finds it paused or waiting, as it would have had the call run it first. Kept in the state that
     * call recorded, so whatever records the consumer anew afterwards drops it.
     */
    private record LaterStops(long after, long upTo) {
        private boolean include(Lifecycle stop) {
            return stop.id() > after && stop.id() <= upTo;
        }

        private boolean includeAny() {
            return upTo > after;
        }

        // The ones numbered at most stop
        private LaterStops upToStop(long stop) {
            return new LaterStops(after, Math.min(upTo, stop));
        }
    }

    // Every stop() that comes after the call under way on this thread for the consumer, which is every one that began
    // after the start(..) applied on this thread, or else after this thread took the consumer's lock
    private LaterStops stopsAfterThisCall(SubscriptionIdAndSubscriberId key) {
        @Nullable Lifecycle start = lifecycleAppliedOnThisThread.get();
        if (start != null) {
            return new LaterStops(start.id(), Long.MAX_VALUE);
        }
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        if (held != null && held.lock.isHeldByCurrentThread()) {
            return new LaterStops(held.lastStopBegunWhenTaken, Long.MAX_VALUE);
        }
        synchronized (wrappedModelStart) {
            return new LaterStops(lastStopBegun, Long.MAX_VALUE);
        }
    }

    private LaterStops stopsAfter(SubscriptionIdAndSubscriberId key, Throwable failure) {
        return failure instanceof StoppedMeanwhile refused ? refused.laterStops() : stopsAfterThisCall(key);
    }

    // The stop() calls that have begun since the call under way on this thread, or null when none has. Unlike
    // stopsAfterThisCall, for a call that returns, so a stop() that begins once it has does not count.
    private @Nullable LaterStops stopsSoFarAfterThisCall(SubscriptionIdAndSubscriberId key) {
        LaterStops after = stopsAfterThisCall(key);
        synchronized (wrappedModelStart) {
            return lastStopBegun > after.after() ? new LaterStops(after.after(), lastStopBegun) : null;
        }
    }

    // The stop() calls that began while a register made by the call under way on this thread was under way, or null
    // when none did
    private @Nullable LaterStops stopsWhileRegistering(SubscriptionIdAndSubscriberId key, long stopsBeforeTheRegister) {
        @Nullable LaterStops sinceThisCall = stopsSoFarAfterThisCall(key);
        if (sinceThisCall == null || sinceThisCall.upTo() <= stopsBeforeTheRegister) {
            return null;
        }
        return new LaterStops(Math.max(sinceThisCall.after(), stopsBeforeTheRegister), sinceThisCall.upTo());
    }

    // Thrown instead of starting the wrapped model, or running a subscription there, once shutdown() has begun
    private static final class ShutDownMeanwhile extends IllegalStateException {
        private ShutDownMeanwhile() {
            super(CompetingConsumerSubscriptionModel.class.getSimpleName() + " is shut down, so the wrapped subscription model is not started");
        }
    }

    private CompetingConsumerSubscription makeCompetingConsumerSubscription(BeingMade beingMade, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> action) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        String subscriptionId = key.subscriptionId();
        logDebug("Starting CompetingConsumer subscription (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId);
        Delivery delivery = new Delivery();
        Consumer<CloudEvent> delivered = deliveredUnderTheLease(key, delivery, action);
        beingMade.delivery = delivery;
        deliveries.put(subscriptionId, delivery);
        StartRefusal startRefusal = new StartRefusal(wrappedModelReportsStartRefusals);
        startRefusals.put(key, startRefusal);
        AtomicBoolean madeInTheWrappedModel = beingMade.madeInTheWrappedModel;
        beingMade.waiting = new CompetingConsumerState.Waiting(() -> {
            logDebug("Starting delegated CompetingConsumer subscription after waiting (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId);
            if (isPausedInTheWrappedModel(subscriptionId)) {
                return resumeInTheWrappedModel(key);
            }
            // A start() called on the wrapped model itself resumes what it holds paused, this subscription too. One
            // running there under this id that this model never made is someone else's, and subscribing refuses it.
            return runWithoutHoldingUpAStop(key, () -> {
                if (madeInTheWrappedModel.get() && isRunningInTheWrappedModel(subscriptionId)) {
                    return handleOf(key, null);
                }
                Subscription made = callingTheWrappedModel(() -> delegate.subscribe(subscriptionId, filter, startAt, delivered));
                madeInTheWrappedModel.set(true);
                return made;
            });
        }, () -> {
            Subscription made = callingTheWrappedModel(() -> delegate.subscribePaused(subscriptionId, filter, startAt, delivered));
            madeInTheWrappedModel.set(true);
            return made;
        }, madeInTheWrappedModel);
        try {
            return takeTheStepsOfASubscribe(beingMade, filter, startAt, delivered);
        } catch (Throwable e) {
            if (deliveries.remove(subscriptionId, delivery)) {
                delivery.forget();
            }
            startRefusals.remove(key, startRefusal);
            throw e;
        }
    }

    private CompetingConsumerSubscription takeTheStepsOfASubscribe(BeingMade beingMade, SubscriptionFilter filter, StartAt startAt, Consumer<CloudEvent> delivered) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        String subscriptionId = key.subscriptionId();
        boolean holdALostStart = LostStartHold.isAsked();
        while (true) {
            Step step;
            SubscriptionLock stepLock = lockSubscription(subscriptionId);
            try {
                step = nextStep(beingMade);
            } finally {
                stepLock.unlock();
            }
            try {
                switch (step) {
                    case DONE -> {
                        return handleOf(key, beingMade.subscription);
                    }
                    case REGISTER -> {
                        beingMade.registered = true;
                        registerCompetingConsumer(subscriptionId, key.subscriberId());
                        beingMade.registrationReturned = true;
                    }
                    case SUBSCRIBE_PAUSED -> {
                        try {
                            beingMade.subscription = callingTheWrappedModel(() -> delegate.subscribePaused(subscriptionId, filter, startAt, delivered));
                            beingMade.madeInTheWrappedModel.set(true);
                        } catch (UnsupportedOperationException e) {
                            logDebug("Wrapped model cannot hold the subscription paused, competing for the lease straight away (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId);
                            beingMade.refusesSubscribePaused = true;
                        }
                    }
                    case SUBSCRIBE -> {
                        // Neither stop() nor shutdown() waits for this, since over a durable model it reads the stored
                        // position, which retries for as long as the database cannot be reached. The next step decides
                        // from what holds once it returns, as after any other step.
                        beingMade.subscription = callingTheWrappedModel(() -> delegate.subscribe(subscriptionId, filter, startAt, delivered));
                        beingMade.madeInTheWrappedModel.set(true);
                    }
                }
            } catch (Throwable e) {
                @Nullable Error heldStateCheckFailure = null;
                SubscriptionLock lock = lockSubscription(subscriptionId);
                try {
                    if (holdALostStart && HistoryLossMessages.isHistoryLost(e) && holdsTheRefusedSubscribePaused(beingMade, (CatchupCannotResumeException) e)) {
                        return handleOf(key, null);
                    }
                    if (e instanceof CheckpointWriteConditionNotFulfilledException refused) {
                        try {
                            if (waitsForTheLeaseAfterARefusedWrite(beingMade, refused)) {
                                return handleOf(key, null);
                            }
                        } catch (Error error) {
                            // Thrown in place of the refusal once takeBack has run
                            addSuppressed(error, refused);
                            heldStateCheckFailure = error;
                        }
                    }
                    if (recordOrTakeBackAfterAFailedStep(beingMade, heldStateCheckFailure == null ? e : heldStateCheckFailure)) {
                        return handleOf(key, beingMade.subscription);
                    }
                } finally {
                    lock.unlock();
                }
                if (heldStateCheckFailure != null) {
                    throw heldStateCheckFailure;
                }
                throw e;
            }
        }
    }

    // What one subscribe has made so far. Only the subscribing thread writes it, except for cancelled,
    // resumedMeanwhile and what is tried again once it is made, which other calls set under the monitor. stop() reads
    // registrationReturned, set once the registration has returned, to give up a lease it won, and then clears it and
    // registered under the subscription's lock, while the subscribing thread is in a step that touches neither.
    private static final class BeingMade {
        private final SubscriptionIdAndSubscriberId key;
        private CompetingConsumerState.@Nullable Waiting waiting;
        private boolean registered;
        private volatile boolean registrationReturned;
        private boolean refusesSubscribePaused;
        // The last stop() that had begun when the step making the subscription in the wrapped model was decided
        private long stopsBeforeTheWrappedModelMadeIt;
        private @Nullable Subscription subscription;
        // Set once the wrapped model has made the subscription for this model, and kept for as long as it is recorded
        private final AtomicBoolean madeInTheWrappedModel = new AtomicBoolean();
        private volatile boolean cancelled;
        // Set for a competing subscription before the wrapped model gets its action, so a cancel can forget it
        private volatile @Nullable Delivery delivery;
        // A start(true) since the delegate got it and no stop() after, which resumed only what the delegate knew
        private volatile boolean resumedMeanwhile;
        // A call failed for the subscription while it was being made, or a lease callback found its lock taken, and
        // what failed is tried again once it is. At once when a lease callback was among them, since nothing failed.
        private volatile boolean triedAgainOnceMade;
        private volatile boolean triedAgainAtOnce;
        // As for the try, see reconcileLater(SubscriptionIdAndSubscriberId, boolean, long), read and written under the
        // monitor only
        private long callsWaitedBeforeALeaseCallback = NO_LEASE_CALLBACK;

        private BeingMade(SubscriptionIdAndSubscriberId key) {
            this.key = key;
        }
    }

    // A step subscribe takes without the subscription's lock, or DONE once the subscription is recorded
    private enum Step {
        REGISTER, SUBSCRIBE_PAUSED, SUBSCRIBE, DONE
    }

    /**
     * Decides the next step of a subscribe from what holds now, and records the subscription once nothing is left to
     * do. A lease callback for it before then finds nothing recorded and does nothing, so the lease is asked for here.
     * <p>
     * The wrapped model gets the subscription through {@code subscribePaused}, and it is resumed there only here, once
     * this node holds its lease. While this model is stopped that happens without competing, since a lease won while
     * stopped would lock every other node out of a subscription this node does not serve. A wrapped model that refuses
     * {@code subscribePaused} gets it through {@code subscribe} once this node wins the lease, and one it runs while
     * stopped may keep running.
     * <p>
     * Nothing here cancels a subscription in the wrapped model unless the user cancelled it, since cancelling can delete
     * the position a durable subscription has stored. Anything made for a state that no longer holds, or that a step
     * here fails to resume, is paused in the wrapped model and waits for a grant. A failure before the wrapped model has
     * made anything makes the subscribe throw, apart from a refusal for a newer write version stored, after which the
     * subscription waits for a grant unless the wrapped model still holds it. Once the wrapped model has made something, the subscription is recorded, and what
     * failed is tried again once the subscribe returns.
     */
    private Step nextStep(BeingMade beingMade) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        String subscriptionId = key.subscriptionId();
        if (shutDown || beingMade.cancelled) {
            throw notMade(beingMade);
        }
        boolean stopped;
        long stopSeen;
        long stopsSeen;
        synchronized (wrappedModelStart) {
            stopped = stoppedByUser.get();
            stopSeen = stopInEffect;
            stopsSeen = lastStopBegun;
        }
        if (beingMade.subscription == null) {
            beingMade.stopsBeforeTheWrappedModelMadeIt = stopsSeen;
            try {
                if (stopped && !beingMade.refusesSubscribePaused) {
                    // A registration that a stop() overtook may have won a lease this node must not hold while stopped
                    giveUpTheRegistration(beingMade);
                    return Step.SUBSCRIBE_PAUSED;
                } else if (!beingMade.registered) {
                    return Step.REGISTER;
                } else if (!hasLock(subscriptionId, key.subscriberId())) {
                    if (stopped) {
                        giveUpTheRegistration(beingMade);
                    }
                    return recordWaiting(beingMade);
                } else if (stopped) {
                    if (!mayRunUnderTheSameStop(key, stopSeen)) {
                        // A start(..) or another stop() came in between, so the step is decided again from there
                        return nextStep(beingMade);
                    }
                    return Step.SUBSCRIBE;
                }
                startTheWrappedModelIfStopped(key);
                return beingMade.refusesSubscribePaused ? Step.SUBSCRIBE : Step.SUBSCRIBE_PAUSED;
            } catch (StoppedMeanwhile e) {
                // A stop() overtook this step, so the step is decided again from there
                return nextStep(beingMade);
            } catch (Exception e) {
                // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
                // Nothing is made yet, so giving up the registration frees the id
                takeBack(beingMade, e);
                throw e;
            }
        }
        boolean waits;
        try {
            if (stopped) {
                // Only a subscription the wrapped model runs may run while stopped, so one it holds paused gives up that
                if (!mayRunWhileStopped.contains(key) || !isRunningInTheWrappedModel(subscriptionId)) {
                    mayRunWhileStopped.remove(key);
                    waits = true;
                } else {
                    waits = !hasLock(subscriptionId, key.subscriberId());
                }
            } else if (!beingMade.registered) {
                return Step.REGISTER;
            } else if (!hasLock(subscriptionId, key.subscriberId())) {
                waits = true;
            } else {
                if (isPausedInTheWrappedModel(subscriptionId)) {
                    resumeInTheWrappedModel(key);
                } else {
                    // A stop() and a start(..) can both come while the wrapped model makes the subscription, and the
                    // wrapped model is then stopped
                    startTheWrappedModelIfStopped(key);
                }
                waits = false;
            }
        } catch (StoppedMeanwhile e) {
            // A stop() overtook this step, and the subscription waits for start(), as one made while stopped does
            waits = true;
        } catch (Exception e) {
            // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            log.warn("Could not run CompetingConsumer in the wrapped subscription model, so it waits for a grant of its lease, which tries it again (subscriberId={}, subscriptionId={})",
                    key.subscriberId(), subscriptionId, e);
            waits = true;
        }
        Step next = waits ? waitForAGrant(beingMade) : recordRunning(key);
        if (stopped) {
            stopTheWrappedModelAgainIfItStartedItself(beingMade.stopsBeforeTheWrappedModelMadeIt);
        }
        return next;
    }

    /**
     * A {@code stop()} that began while the wrapped model made a subscription does not wait for it, and can stop the
     * wrapped model before it is made. A wrapped model that starts itself on a subscribe then runs again, where the
     * {@code stop()} would have left it stopped had the subscribe come first. It is stopped again here, the way
     * {@code stop()} stops it, so a call that would start it meanwhile waits for this. Nothing is stopped once a
     * {@code start(..)} has begun or is waiting, or once a call allowed while stopped has run in the wrapped model since
     * the last {@code stop()}, since that call may have started it.
     */
    private void stopTheWrappedModelAgainIfItStartedItself(long stopsBefore) {
        synchronized (wrappedModelStart) {
            while (stoppingTheWrappedModel != 0) {
                try {
                    wrappedModelStart.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
            if (shutDown || !stoppedByUser.get() || lastStopBegun <= stopsBefore || startsWaiting > 0 || runsInTheWrappedModel > 0
                    || !mayRunWhileStopped.isEmpty() || stopThatLetACallRun == stopInEffect) {
                return;
            }
            stoppingTheWrappedModel = stopInEffect;
        }
        try {
            if (wrappedModelIsRunning()) {
                stopTheWrappedModel();
            }
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            log.warn("Could not stop the wrapped subscription model again after it started itself to make a subscription while this model was stopped", e);
        } finally {
            synchronized (wrappedModelStart) {
                stoppingTheWrappedModel = 0;
                wrappedModelStart.notifyAll();
            }
        }
    }

    private Step recordRunning(SubscriptionIdAndSubscriberId key) {
        competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Running()));
        return Step.DONE;
    }

    /**
     * Pauses what the subscribe made in the wrapped model, and records it as waiting for a grant of its lease, which
     * resumes it. It keeps its registration while it may compete, and gives up a lease it holds, so another node or a
     * later grant here runs it. While this model is stopped it gives up the registration instead, and {@code start()}
     * registers it again.
     * <p>
     * One the wrapped model still runs after the pause is recorded as running and keeps its registration, since it still
     * delivers. It keeps a lease it holds, as one that {@code stop()} cannot pause does, and competes for one it lost,
     * as one whose lease-loss callback could not pause it does. One whose registration a {@code stop()} gave up before
     * the wrapped model ran it registers again first.
     * <p>
     * A pause here that throws, and giving up the lease or the registration when that throws, are tried again once the
     * subscribe returns. Any other failure records the subscription as what the wrapped model holds, and is tried
     * again the same way.
     */
    private Step waitForAGrant(BeingMade beingMade) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        String subscriptionId = key.subscriptionId();
        try {
            if (isRunningInTheWrappedModel(subscriptionId)) {
                @Nullable Exception pauseFailed = null;
                try {
                    pauseInTheWrappedModel(subscriptionId);
                } catch (Exception e) {
                    // Exception, since a wrapped model written in Kotlin can throw a checked exception
                    interruptAgainIfInterrupted(e);
                    log.warn("Could not pause CompetingConsumer in the wrapped subscription model, so the pause is tried again (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId, e);
                    pauseFailed = e;
                }
                if (isRunningInTheWrappedModel(subscriptionId)) {
                    logDebug("Wrapped model still runs the CompetingConsumer after it was paused there, so it stays registered (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId);
                    if (!beingMade.registered) {
                        return Step.REGISTER;
                    }
                    if (pauseFailed != null) {
                        triedAgainOnceMade(beingMade, pauseFailed);
                    }
                    return recordRunning(key);
                }
            }
            recordWaiting(beingMade);
            try {
                if (stoppedByUser.get() && !mayRunWhileStopped.contains(key)) {
                    giveUpOnceDrained(key, () -> giveUpTheRegistration(beingMade), () -> competeAgainOnceDrained(key));
                } else if (beingMade.registered && hasLock(subscriptionId, key.subscriberId())) {
                    giveUpOnceDrained(key, () -> competingConsumerStrategy.releaseCompetingConsumer(subscriptionId, key.subscriberId()), () -> competeAgainOnceDrained(key));
                }
            } catch (Exception e) {
                // Exception, since a lease strategy written in Kotlin can throw a checked exception
                interruptAgainIfInterrupted(e);
                log.warn("Could not give up the lease or the registration of CompetingConsumer, so it is tried again (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId, e);
                triedAgainOnceMade(beingMade, e);
            }
            return Step.DONE;
        } catch (Exception e) {
            // Exception, since a wrapped model or lease strategy written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            return recordAfterAFailure(beingMade, e);
        }
    }

    // Once the wrapped model has made the subscription, a failure records it as what the wrapped model holds, and what
    // failed is tried again once the subscribe returns
    private Step recordAfterAFailure(BeingMade beingMade, Throwable failure) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        log.warn("Could not make CompetingConsumer compete for its lease, so it is recorded and what failed is tried again (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), failure);
        boolean runs = false;
        try {
            runs = isRunningInTheWrappedModel(key.subscriptionId());
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception
            interruptAgainIfInterrupted(e);
            addSuppressed(failure, e);
        }
        triedAgainOnceMade(beingMade, failure);
        return runs ? recordRunning(key) : recordWaiting(beingMade);
    }

    // What failed for a consumer being made is tried again once its subscribe returns, and it counts as failing until then
    private synchronized void triedAgainOnceMade(BeingMade beingMade, Throwable failure) {
        beingMade.triedAgainOnceMade = true;
        if (!shutDown) {
            recordFailing(beingMade.key, failure);
        }
    }

    // Registered while this model runs, so the grant starts it. Unregistered while stopped, so start() registers it.
    private Step recordWaiting(BeingMade beingMade) {
        competingConsumers.put(beingMade.key, new CompetingConsumer(beingMade.key, requireNonNull(beingMade.waiting)));
        return Step.DONE;
    }

    // Forgotten here also when the unregister throws, which is tried again, so the next step registers again
    private void giveUpTheRegistration(BeingMade beingMade) {
        if (beingMade.registered) {
            beingMade.registered = false;
            beingMade.registrationReturned = false;
            unregisterCompetingConsumer(beingMade.key.subscriptionId(), beingMade.key.subscriberId());
        }
    }

    // Takes back what the subscribe made and gives up its registration first
    private IllegalStateException notMade(BeingMade beingMade) {
        IllegalStateException failure = new IllegalStateException("Subscription " + beingMade.key.subscriptionId() + " was not made, since " + CompetingConsumerSubscriptionModel.class.getSimpleName()
                + " was shut down or had the subscription cancelled while it was being made");
        takeBack(beingMade, failure);
        return failure;
    }

    /**
     * Takes back what a subscribe has made when it throws, and gives up its registration. Only a subscription the user
     * cancelled is cancelled in the wrapped model, since cancelling can delete the position a durable subscription has
     * stored. Anything else it made is paused there, and one made before a shutdown is left for the wrapped model's own
     * {@code shutdown()}. Every failure on the way is added to {@code failure} as suppressed.
     */
    private void takeBack(BeingMade beingMade, Throwable failure) {
        SubscriptionIdAndSubscriberId key = beingMade.key;
        String subscriptionId = key.subscriptionId();
        mayRunWhileStopped.remove(key);
        if (beingMade.subscription != null) {
            try {
                if (beingMade.cancelled) {
                    cancelInTheWrappedModel(subscriptionId);
                } else if (isRunningInTheWrappedModel(subscriptionId)) {
                    pauseInTheWrappedModel(subscriptionId);
                }
            } catch (Throwable e) {
                addSuppressed(failure, e);
            }
        }
        try {
            giveUpTheRegistration(beingMade);
        } catch (Throwable e) {
            addSuppressed(failure, e);
        }
    }

    // A subscribe that LostStartHold asks to hold a lost start paused, and that the wrapped model refused before it made
    // anything. Held as a waiting consumer the user paused, so it competes again once the user resumes it, which makes
    // it in the wrapped model from what is stored then. Called under the subscription's lock
    private boolean holdsTheRefusedSubscribePaused(BeingMade beingMade, CatchupCannotResumeException refused) {
        if (shutDown || beingMade.cancelled || beingMade.subscription != null) {
            return false;
        }
        mayRunWhileStopped.remove(beingMade.key);
        holdTheRefusedStartPaused(beingMade.key, requireNonNull(beingMade.waiting), refused, beingMade.registered);
        beingMade.registered = false;
        beingMade.registrationReturned = false;
        return true;
    }

    /**
     * The wrapped model refused to start or resume a consumer with the {@link CatchupCannotResumeException} that a
     * catch-up throws once it no longer has the history back to the position stored for the subscription, and keeps
     * throwing until the user acts. A later grant would only be refused again, so the consumer is held as if the user
     * had paused it, which gives up its lease and competes for it again only once the user resumes it. A consumer that
     * waited is held as one paused while it waited, so that resume makes it in the wrapped model again. The refusal is
     * logged at {@code ERROR} and recorded as logged for the call under way. A catch-up whose replay from the beginning
     * lost its live start reports a hold that a resume doesn't refuse, since the replay then runs again from the
     * beginning, and the log says so.
     */
    private void holdTheRefusedStartPaused(SubscriptionIdAndSubscriberId key, CompetingConsumerState previous, CatchupCannotResumeException refused, boolean registered) {
        @Nullable Throwable unregisterFailure = holdAsPausedByTheUser(key, previous, registered, refused);
        if (unregisterFailure != null) {
            // Logged with the refusal below
            addSuppressed(refused, unregisterFailure);
        }
        LostStartHold.heldPaused();
        if (HistoryLossMessages.isHistoryLost(refused) && HistoryLossMessages.lostFromWhereAResumeSkipsEvents(refused) == null) {
            // Only a catch-up's replay from the beginning reports a loss that skips nothing, and a resume replays it again
            log.error("The wrapped subscription model holds a subscription paused because the live start its replay from the beginning would go live from is gone, so the subscription is held paused and doesn't compete for the lease."
                            + " A resume competes for the lease again, and the wrapped model replays the subscription from the beginning again when this node gets it (subscriberId={}, subscriptionId={})",
                    key.subscriberId(), key.subscriptionId(), refused);
        } else {
            log.error("The wrapped subscription model refused to start or resume a subscription from a position it no longer has the history back to, so the subscription is held paused and doesn't compete for the lease, since a grant would only be refused again. A resume competes for the lease again and is refused again when this node gets it."
                            + " When the subscription's position is stored, stop every instance of the application, delete that stored checkpoint or replace it with a checkpoint the application kept that the subscription model still has the history back to, and start every instance again with the same start, as " + SharedStorageMessages.GUIDE + " describes."
                            + " " + SharedStorageMessages.START_AT_THE_PRESENT_AFTER_A_DELETE
                            + " Otherwise stop every instance and start them all again subscribed from the beginning, or from a checkpoint the application kept that the subscription model still has the history back to (subscriberId={}, subscriptionId={})",
                    key.subscriberId(), key.subscriptionId(), refused);
        }
        warnedInThisCall(key, refused);
    }

    // A step without the subscription's lock failed. Answers whether the subscribe returns all the same, which it does
    // once the wrapped model has made the subscription, unless the model was shut down or the id cancelled.
    private boolean recordOrTakeBackAfterAFailedStep(BeingMade beingMade, Throwable failure) {
        if (shutDown || beingMade.cancelled || beingMade.subscription == null) {
            takeBack(beingMade, failure);
            return false;
        }
        recordAfterAFailure(beingMade, failure);
        return true;
    }

    /**
     * The wrapped model refused the subscribe because the checkpoint storage holds a write version newer than the one
     * this node wrote with, which a durable model does when another node has taken the lease since this node won it. A
     * grant whose start is refused that way waits for the lease again, and so does this subscribe. Nothing was made, so
     * the consumer is recorded as waiting for a grant and gives up a lease it still holds, so this node competes for
     * the lease again. While this model is stopped it gives up its registration instead, and {@code start()} registers
     * it again. The subscribe returns rather than throwing. Answers {@code false},
     * and the subscribe throws as for any other failure, when the refusal names no stored version newer than the
     * {@link CheckpointWriteCondition#notOlderThan(long) notOlderThan} version it refused, once the model was shut down
     * or the id cancelled, or when the wrapped model still holds the subscription, running or paused, or can't say
     * whether it does. An {@link Error} from asking whether it does is thrown, and the subscribe takes back what it made
     * and throws that {@code Error} with the refusal suppressed on it.
     * Called under the subscription's lock
     */
    private boolean waitsForTheLeaseAfterARefusedWrite(BeingMade beingMade, CheckpointWriteConditionNotFulfilledException refused) {
        if (!(refused.condition instanceof CheckpointWriteCondition.NotOlderThan notOlderThan)
            || refused.storedVersion.isEmpty() || refused.storedVersion.getAsLong() <= notOlderThan.writeVersion()) {
            return false;
        }
        // The last two checks can't be true here today. Waiting is set before the first step, and only a subscribe
        // step throws this refusal, which runs only while nothing is made. They stay so a later step's refusal, once
        // the wrapped model made the subscription, isn't recorded as waiting for a grant
        if (shutDown || beingMade.cancelled || beingMade.subscription != null || beingMade.waiting == null) {
            return false;
        }
        SubscriptionIdAndSubscriberId key = beingMade.key;
        try {
            // A durable model still holds the subscription, running or paused, when cancelling it in the model under it
            // failed after the refusal
            if (isRunningInTheWrappedModel(key.subscriptionId()) || isPausedInTheWrappedModel(key.subscriptionId())) {
                return false;
            }
        } catch (Exception e) {
            // Exception, since a wrapped model written in Kotlin can throw a checked exception. An Error goes to the
            // subscribe, which takes back what it made before throwing it
            interruptAgainIfInterrupted(e);
            addSuppressed(refused, e);
            return false;
        }
        // Nothing is held, so this records the consumer as waiting and gives up the lease or, while stopped, the registration.
        // Only a subscription the wrapped model runs may run while stopped
        mayRunWhileStopped.remove(key);
        waitForAGrant(beingMade);
        log.warn("The wrapped subscription model refused to start a subscription because its checkpoint storage holds a newer write version than this node's lease, so another node holds the lease. The subscription waits for a grant of the lease (subscriberId={}, subscriptionId={})",
                key.subscriberId(), key.subscriptionId(), refused);
        return true;
    }

    private void pauseSubscription(String subscriptionId, boolean pausedByUser) {
        logDebug("Trying to pause CompetingConsumer subscription (subscriptionId={}, pausedByUser={})", subscriptionId, pausedByUser);
        requireKnown(subscriptionId);
        CompetingConsumer competingConsumer = findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId)).orElse(null);
        if (pausedByUser && competingConsumer != null && competingConsumer.state instanceof CompetingConsumerState.Paused paused && !paused.pausedByUser) {
            logDebug("CompetingConsumer paused by the system, recording it as paused by user and unregistering it from the strategy (subscriptionId={}, subscriberId={})", subscriptionId, competingConsumer.getSubscriberId());
            // A consumer resumed without winning the lease waits for its grant, and the grant resumes it unless the
            // user paused it. Recorded first, so a grant out of the unregister below finds it paused by the user.
            competingConsumers.put(competingConsumer.subscriptionIdAndSubscriberId, competingConsumer.registerPaused(true));
            // A start() called on the wrapped model itself runs it there again, so it is paused there too. When that
            // pause fails, a try pauses it there and unregisters it, and the failure is thrown.
            try {
                if (isRunningInTheWrappedModel(subscriptionId)) {
                    pauseInTheWrappedModel(subscriptionId);
                }
            } catch (Throwable e) {
                reconcileLater(competingConsumer.subscriptionIdAndSubscriberId, e);
                throw e;
            }
            giveUpOnceDrained(competingConsumer.subscriptionIdAndSubscriberId, () -> unregisterCompetingConsumer(competingConsumer.getSubscriptionId(), competingConsumer.getSubscriberId()));
            return;
        }
        // The state recorded here, not the delegate's, since a consumer that won its lease before the wrapped model
        // was started is running here and paused there, and pausing it still has to give up the lease
        if (competingConsumer == null ? isPaused(subscriptionId) : competingConsumer.isPaused()) {
            throw new SubscriptionNotRunningException(subscriptionId, "Subscription " + subscriptionId + " is already paused.");
        }

        if (nonCompetingConsumersSubscriptions.contains(subscriptionId)) {
            delegate.pauseSubscription(subscriptionId);
        } else {
            if (competingConsumer == null) {
                logDebug("Failed to find CompetingConsumer for subscription (subscriptionId={}, pausedByUser={})", subscriptionId, pausedByUser);
                // The delegate refuses this as well, but never sees it: an id with no competing consumer here stops at
                // this branch, so returning quietly was the wrapper answering for the delegate, and answering wrongly.
                throw new SubscriptionNotRunningException(subscriptionId);
            } else if (competingConsumer.isWaiting()) {
                logDebug("CompetingConsumer in waiting state, pausing and unregistering from the strategy so the lock passes to another consumer (subscriptionId={}, subscriberId={}, pausedByUser={})", subscriptionId, competingConsumer.getSubscriberId(), pausedByUser);
                // A start() called on the wrapped model itself runs a subscription this model made there held paused,
                // also while it waits here for its lease, so it is paused there first. When that pause fails, the
                // consumer keeps waiting and the failure is thrown.
                if (((CompetingConsumerState.Waiting) competingConsumer.state).madeInTheWrappedModel() && isRunningInTheWrappedModel(subscriptionId)) {
                    pauseInTheWrappedModel(subscriptionId);
                }
                // Only pausedByUser=true reaches a waiting consumer here. The other caller, onConsumeProhibited,
                // only pauses a consumer it already found running, and a waiting one never is. Recorded first, so
                // a synchronous onConsumeProhibited out of the unregister below finds this consumer already
                // paused rather than still waiting.
                competingConsumers.put(competingConsumer.subscriptionIdAndSubscriberId, competingConsumer.registerPausedWhileWaiting());
                // Staying registered would mean competing for the lock while paused. The strategy's own refresh
                // re-registers every consumer that lacks the lock, so a registered-but-paused consumer would win
                // it back and sit on it, and every other node would stay locked out until this one is resumed. A
                // subscription the wrapped model ran keeps it until what it delivers there has ended.
                giveUpOnceDrained(competingConsumer.subscriptionIdAndSubscriberId, () -> unregisterCompetingConsumer(competingConsumer.getSubscriptionId(), competingConsumer.getSubscriberId()));
            } else {
                try {
                    if (!isPausedInTheWrappedModel(subscriptionId)) {
                        pauseInTheWrappedModel(subscriptionId);
                    }
                } catch (SubscriptionRefusedException e) {
                    // The delegate doesn't know this id, such as a catch-up subscription whose replay had already
                    // failed before this call, or it knows the id and doesn't run it. The lease still needs releasing
                    // below, otherwise this node reports itself Running while holding a lease no delegate is serving.
                    log.warn("The wrapped subscription model refused to pause subscription {} due to {} - {}. Releasing the lease anyway (subscriberId={}, pausedByUser={})",
                            subscriptionId, e.getClass().getName(), e.getMessage(), competingConsumer.getSubscriberId(), pausedByUser, e);
                } catch (Throwable e) {
                    // The pause can take effect before it throws, and the consumer is then paused here too
                    recordAsPausedUnlessItRuns(competingConsumer.subscriptionIdAndSubscriberId, pausedByUser, e);
                    reconcileLater(competingConsumer.subscriptionIdAndSubscriberId, e);
                    throw e;
                }
                pauseConsumer(competingConsumer, pausedByUser);
                if (pausedByUser) {
                    logDebug("Will unregister competing consumer because subscription was paused explicitly by user (subscriptionId={}, subscriberId={})", subscriptionId, competingConsumer.getSubscriberId());
                    // A user-paused subscription needs an explicit resume to restart, so unregister the competing
                    // consumer: it cannot become leader again until the subscription is explicitly resumed. Not before
                    // what it delivers in the wrapped model has ended, so no other node delivers the same events.
                    giveUpOnceDrained(competingConsumer.subscriptionIdAndSubscriberId, () -> unregisterCompetingConsumer(competingConsumer.getSubscriptionId(), competingConsumer.getSubscriberId()));
                } else {
                    logDebug("Will release competing consumer because subscription was paused by system (subscriptionId={}, subscriberId={})", subscriptionId, competingConsumer.getSubscriberId());
                    // Not paused by the user, so just release the competing consumer so it can re-gain leader
                    // status later without an explicit resume.
                    competingConsumerStrategy.releaseCompetingConsumer(competingConsumer.getSubscriptionId(), competingConsumer.getSubscriberId());
                }
            }
        }
    }

    /**
     * @see SubscriptionModelWrapper#getWrappedSubscriptionModel()
     */
    @Override
    public SubscriptionModel getWrappedSubscriptionModel() {
        return delegate;
    }

    /**
     * This model resolves the start position to find out whether to compete for the subscription. The model it wraps
     * receives the caller's own {@link StartAt} either way and resolves it under its own class, so where the
     * subscription starts is settled there rather than here.
     *
     * @return {@code false}
     * @see SubscriptionModelWrapper#decidesWhereTheSubscriptionStarts()
     */
    @Override
    public boolean decidesWhereTheSubscriptionStarts() {
        return false;
    }

    /**
     * Waits while a {@code start(..)} starts the wrapped model, for as long as the wrapped model takes to start. It does
     * not wait for a resume of a competing subscription that a {@code start(..)} handed to a try.
     * <p>
     * A {@code shutdown()} called while another one is under way returns at once, on any thread, without waiting for it.
     * It can return before this model is shut down, and it doesn't throw what the one under way throws. A caller that
     * needs the outcome calls {@code shutdown()} again once the one under way has returned.
     * <p>
     * The events the wrapped model is still delivering get at most 5 seconds from when this begins shutting the wrapped
     * model down, its own wait for its threads included. A MongoDB lease strategy goes on refreshing every lease this
     * node holds until those deliveries have ended or the 5 seconds are over, and is shut down then. The lease of a
     * subscription still delivering after that is not given up, so it expires after the lease time and no other node
     * delivers the same event until then. Giving up the other leases then takes at most 5 seconds more.
     * <p>
     * Called from an action, it doesn't wait for the delivery that runs that action, nor for one that delivers to the
     * action on the same thread, since those end only once this returns. Their leases are given up on a thread of its
     * own once those deliveries have ended, their checkpoint saves included, within the same 5 seconds. A lease
     * strategy that can stop acquiring is shut down without waiting for them, so their leases are not refreshed after
     * this returns, and one still delivering after the lease time can be taken over by another node.
     *
     * @see SubscriptionModelLifeCycle#shutdown()
     */
    @PreDestroy
    @Override
    public void shutdown() {
        logDebug("Trying to shutdown CompetingConsumer subscription model");
        synchronized (wrappedModelStart) {
            // Lets no further call into the wrapped model, also when this call returns at once below
            shutDown = true;
            wrappedModelStart.notifyAll();
        }
        if (!shutdownUnderWay.compareAndSet(false, true)) {
            // The one under way can wait for this thread, through the wrapped model or the lease strategy, so waiting
            // for it could last forever
            logDebug("Returning at once, since another shutdown is under way");
            return;
        }
        try {
            waitForEveryCallLetIntoTheWrappedModel();
            @Nullable Throwable failure = shutDownOnce();
            if (failure != null) {
                sneakyThrow(failure);
            }
        } finally {
            shutdownUnderWay.set(false);
        }
    }

    // Returns the first failure, with every later one added to it as suppressed, or null when nothing failed
    private @Nullable Throwable shutDownOnce() {
        synchronized (this) {
            tries.values().forEach(Try::wake);
        }
        // Until the wrapped model is shut down, each event waits for the lease, also one held since before shutdown()
        // began
        everyEventGoes = false;
        // Each instance is kept once, since a Throwable can't suppress itself
        List<Throwable> failures = new ArrayList<>();
        // Without the subscription locks, which a call waiting for the lease strategy through an outage can hold. A
        // strategy that can stop acquiring is shut down once the wait for the deliveries below is over, or at that wait's
        // deadline when the wrapped model's shutdown is still blocked then, so it goes on refreshing the leases this node
        // holds while an action or a checkpoint save still runs, but never past the deadline. Any other strategy is shut
        // down first, since its hasLock or register may wait for that.
        @Nullable StoppableLeaseAcquisition renewsWhileDraining = competingConsumerStrategy instanceof StoppableLeaseAcquisition stoppable ? stoppable : null;
        if (renewsWhileDraining == null) {
            shutDownTheLeaseStrategy(failures);
        } else {
            try {
                renewsWhileDraining.stopAcquiringLeases();
            } catch (Throwable e) {
                addOnce(failures, e);
            }
        }
        try {
            competingConsumerStrategy.removeListener(this);
        } catch (Throwable e) {
            addOnce(failures, e);
        }
        try {
            StartRefusalReportingSubscriptions.findIn(delegate).ifPresent(model -> model.removeStartRefusalListener(startRefusalListener));
        } catch (Throwable e) {
            addOnce(failures, e);
        }
        // Nothing acts on a refusal from here, so a handle waiting for that throws what the wrapped model refused with
        startRefusals.values().forEach(StartRefusal::forgotten);
        startRefusals.clear();
        givenUp.clear();
        heldAfterARefusal.clear();
        synchronized (this) {
            failing.clear();
        }
        Set<SubscriptionIdAndSubscriberId> leased = new HashSet<>(registrations.keySet());
        leased.addAll(competingConsumers.keySet());
        // Asked while each event still waits for the lease, and before the wrapped model is shut down, which forgets
        // what it runs. The wait for them counts from here, so the wrapped model's own wait for its executor counts too
        Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drains = drainsOf(leased);
        // The drain of a delivery that runs the action calling this ends only once this returns, so it is waited for on
        // a thread of its own below
        Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drainsOfThisThread = new HashMap<>();
        for (SubscriptionIdAndSubscriberId key : deliveringOnThisThread.get()) {
            @Nullable CompletableFuture<Void> drain = drains.remove(key);
            if (drain != null) {
                drainsOfThisThread.put(key, drain);
            }
        }
        long drainedBy = System.nanoTime() + LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN.toNanos();
        @Nullable RenewalDeadline renewalDeadline = renewsWhileDraining == null ? null : new RenewalDeadline(drainedBy);
        nonCompetingConsumersSubscriptions.clear();
        everyEventGoes = true;
        // Set before the call begins, so a held event is withdrawn without waiting for the call to return, which lasts
        // as long as the wrapped model waits for its executor to end. An event withdrawn before the wrapped model has
        // marked itself shut down can make it log the run as failed once, as the change stream subscriptions do, though
        // no position moves past the event.
        wrappedModelShutDownBegun = true;
        try {
            shutDownTheWrappedModel();
        } catch (Throwable e) {
            // A wrapped model that throws may still deliver, so each later event waits for the lease, and no lease is
            // given up while an action may still be running. The leases are kept for a later shutdown() to give up.
            everyEventGoes = false;
            wrappedModelShutDownBegun = false;
            if (renewalDeadline != null && renewalDeadline.notReached(failures)) {
                shutDownTheLeaseStrategy(failures);
            }
            // First, since it is the one that says the wrapped model may still deliver
            failures.removeIf(failure -> failure == e);
            failures.addFirst(e);
            return firstOf(failures);
        }
        boolean shutDownAtTheDeadline = renewalDeadline != null && !renewalDeadline.notReached(failures);
        if (shutDownAtTheDeadline) {
            // The leases were not renewed after the deadline, and the wrapped model has returned, so the lease of each
            // consumer whose deliveries have ended is given up below as before, and the rest expire after the lease time
            log.warn("The wrapped subscription model took longer than {} to shut down, so the leases were not renewed after that", LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN);
        }
        try {
            Set<SubscriptionIdAndSubscriberId> stillDelivering;
            try {
                stillDelivering = stillDeliveringAt(drainedBy, drains);
            } finally {
                if (renewsWhileDraining != null && !shutDownAtTheDeadline) {
                    shutDownTheLeaseStrategy(failures);
                }
            }
            leased.removeAll(stillDelivering);
            leased.removeAll(drainsOfThisThread.keySet());
            giveUpOnceTheDeliveriesOfThisThreadHaveEnded(drainedBy, drainsOfThisThread);
            giveUpEveryLeaseOnce(leased);
        } catch (Throwable e) {
            addOnce(failures, e);
        } finally {
            competingConsumers.clear();
            registrations.clear();
        }
        return firstOf(failures);
    }

    // Ends a register waiting between two attempts, makes each later unregister a single attempt, and stops the refresh
    // of each lease not given up, which then expires after the lease time
    private void shutDownTheLeaseStrategy(List<Throwable> failures) {
        try {
            competingConsumerStrategy.shutdown();
        } catch (Throwable e) {
            addOnce(failures, e);
        }
    }

    // Shuts down a strategy that can stop acquiring at the deadline of the wait for the deliveries, unless the wrapped
    // model's shutdown has returned or thrown by then, since a shutdown that blocks, such as a change stream cursor whose
    // close waits for the server, would otherwise keep every lease of this node refreshed for as long as it blocks
    private final class RenewalDeadline {
        private final AtomicBoolean decided = new AtomicBoolean();
        private final CompletableFuture<Void> notReachedInTime = new CompletableFuture<>();
        private final CompletableFuture<List<Throwable>> shutDownAtTheDeadline = new CompletableFuture<>();

        private RenewalDeadline(long drainedBy) {
            startAThreadOfItsOwn("occurrent-lease-renewal-deadline-on-shutdown", () -> {
                try {
                    notReachedInTime.get(Math.max(0, drainedBy - System.nanoTime()), TimeUnit.NANOSECONDS);
                    return;
                } catch (TimeoutException | InterruptedException | ExecutionException e) {
                    // The deadline is reached, since this model never interrupts its own threads nor fails the future
                }
                if (decided.compareAndSet(false, true)) {
                    List<Throwable> failures = new ArrayList<>();
                    shutDownTheLeaseStrategy(failures);
                    shutDownAtTheDeadline.complete(failures);
                }
            });
        }

        // Called once the wrapped model's shutdown has returned or thrown. True when the deadline was not reached, so the
        // caller shuts the strategy down itself. Otherwise waits for the shutdown begun at the deadline, so each of its
        // failures reaches what shutdown() throws.
        private boolean notReached(List<Throwable> failures) {
            if (decided.compareAndSet(false, true)) {
                notReachedInTime.complete(null);
                return true;
            }
            shutDownAtTheDeadline.join().forEach(failure -> addOnce(failures, failure));
            return false;
        }
    }

    private static @Nullable Throwable firstOf(List<Throwable> failures) {
        if (failures.isEmpty()) {
            return null;
        }
        Throwable first = failures.getFirst();
        failures.subList(1, failures.size()).forEach(later -> addSuppressed(first, later));
        return first;
    }

    /**
     * Waits for each call let into the wrapped model before {@code shutdown()} began to return, apart from the ones on
     * this thread, so none of them starts the wrapped model or runs a subscription there once it is
     * shut down. A lease callback or a try already under way is refused at its next such call. Like {@code stop()}, this
     * waits for as long as such a call waits inside the wrapped model.
     */
    private void waitForEveryCallLetIntoTheWrappedModel() {
        int runsOnThisThread = runsInTheWrappedModelOnThisThread.get()[0];
        boolean interrupted = false;
        synchronized (wrappedModelStart) {
            // A call waited for here can itself wait for a thread that delivers an event held for the lease
            everyEventGoes = true;
            while (runsInTheWrappedModel > runsOnThisThread) {
                try {
                    wrappedModelStart.wait();
                } catch (InterruptedException e) {
                    // Keeps waiting, since shutting the wrapped model down now would let a call still under way start
                    // it or run a subscription there alongside the shutdown. The interrupt is restored before returning.
                    interrupted = true;
                }
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    // The deliveries the wrapped model runs for each consumer, by consumer, leaving out a consumer with none running or
    // one the wrapped model cannot tell about
    private Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drainsOf(Set<SubscriptionIdAndSubscriberId> leased) {
        Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drains = new HashMap<>();
        if (!(delegate instanceof DrainingSubscriptions draining)) {
            return drains;
        }
        for (SubscriptionIdAndSubscriberId key : leased) {
            try {
                draining.drained(key.subscriptionId()).filter(drained -> !drained.isDone()).ifPresent(drained -> drains.put(key, drained));
            } catch (RuntimeException e) {
                log.warn("Could not ask the wrapped subscription model whether CompetingConsumer still delivers, so its lease is given up on shutdown as before (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), e);
            }
        }
        return drains;
    }

    // The consumers whose deliveries in the wrapped model have not ended by the deadline. Their leases are not given up,
    // so no other node delivers what this node still delivers, and they expire on their own after the lease time.
    private Set<SubscriptionIdAndSubscriberId> stillDeliveringAt(long deadline, Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drains) {
        Set<SubscriptionIdAndSubscriberId> stillDelivering = new HashSet<>();
        boolean interrupted = false;
        for (Map.Entry<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drain : drains.entrySet()) {
            if (!interrupted) {
                try {
                    drain.getValue().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                } catch (TimeoutException | ExecutionException e) {
                    // Not drained, or the drain failed, which isDone() below tells apart
                }
            }
            if (!drain.getValue().isDone()) {
                SubscriptionIdAndSubscriberId key = drain.getKey();
                log.warn("CompetingConsumer still delivers in the wrapped subscription model {} after shutdown began, so its lease is not given up and expires after the lease time (subscriberId={}, subscriptionId={})",
                        LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN, key.subscriberId(), key.subscriptionId());
                stillDelivering.add(key);
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        return stillDelivering;
    }

    // For a shutdown() called from an action, whose own deliveries end only once it returns. Each lease is given up on a
    // thread of its own once its deliveries have ended by the deadline, and expires after the lease time otherwise.
    private void giveUpOnceTheDeliveriesOfThisThreadHaveEnded(long deadline, Map<SubscriptionIdAndSubscriberId, CompletableFuture<Void>> drains) {
        if (drains.isEmpty()) {
            return;
        }
        startAThreadOfItsOwn("occurrent-lease-release-after-the-action-calling-shutdown", () -> {
            Set<SubscriptionIdAndSubscriberId> drained = new HashSet<>(drains.keySet());
            drained.removeAll(stillDeliveringAt(deadline, drains));
            giveUpEveryLeaseOnce(drained);
        });
    }

    // One attempt per lease, each on a thread of its own, since one hanging or throwing must not keep the rest. A lease
    // not given up by the deadline expires on its own after the lease time.
    private void giveUpEveryLeaseOnce(Set<SubscriptionIdAndSubscriberId> leased) {
        List<Thread> releases = new ArrayList<>();
        for (SubscriptionIdAndSubscriberId key : leased) {
            releases.add(startAThreadOfItsOwn("occurrent-lease-release-on-shutdown-" + key.subscriptionId(), () -> {
                try {
                    competingConsumerStrategy.unregisterCompetingConsumer(key.subscriptionId(), key.subscriberId());
                } catch (Throwable e) {
                    log.warn("Could not give up the lease of CompetingConsumer on shutdown, so it expires after the lease time (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), e);
                }
            }));
        }
        long deadline = System.nanoTime() + LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN.toNanos();
        try {
            for (Thread release : releases) {
                long left = deadline - System.nanoTime();
                if (left > 0) {
                    release.join(Duration.ofNanos(left));
                }
                if (release.isAlive()) {
                    log.warn("Giving up a lease on shutdown took longer than {}, so it expires after the lease time ({})", LEASE_RELEASE_TIMEOUT_ON_SHUTDOWN, release.getName());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void onConsumeGranted(String subscriptionId, String subscriberId) {
        logDebug("Consumption granted to CompetingConsumer (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
        onLeaseCallback(SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId), false, () -> granted(subscriptionId, subscriberId));
    }

    private void granted(String subscriptionId, String subscriberId) {
        CompetingConsumer competingConsumer = competingConsumers.get(SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId));
        if (competingConsumer == null) {
            logDebug("Failed to find CompetingConsumer, returning (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
            return;
        }
        // The strategy may have decided the grant before this callback got the lock, and a stop(), a pause or a
        // refresh may have given the lease up since. Acting on it would start a subscription without its lease.
        SubscriptionIdAndSubscriberId key = competingConsumer.subscriptionIdAndSubscriberId;
        boolean holdsTheLease;
        try {
            holdsTheLease = hasLock(subscriptionId, subscriberId);
        } catch (Throwable e) {
            log.warn("Could not find out whether CompetingConsumer still holds the lease it was granted, so it is tried again (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId, e);
            reconcileLater(key, e);
            if (e instanceof Error error) {
                throw error;
            }
            return;
        }
        if (!holdsTheLease) {
            logDebug("CompetingConsumer no longer holds the lease it was granted, ignoring the grant (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
            return;
        }

        // A subscription the user resumed since stop() runs once it wins the lease, on a later grant as much as on the
        // resume itself. Nothing else runs while this model is stopped.
        boolean mayRun = mayRunOnAGrant(key);
        switch (competingConsumer.state) {
            case CompetingConsumerState.Waiting waiting -> {
                if (mayRun) {
                    startWaitingConsumer(competingConsumer);
                } else {
                    logDebug("Won't start waiting consumer because subscription model was explicitly stopped by user (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
                    handBackGrantedLock(competingConsumer);
                }
            }
            case CompetingConsumerState.Paused paused -> {
                if (paused.pausedByUser) {
                    logDebug("Won't resume CompetingConsumer, because it was paused by user (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
                    handBackGrantedLock(competingConsumer);
                } else if (!mayRun) {
                    logDebug("Won't resume system-paused CompetingConsumer because subscription model was explicitly stopped by user (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
                    handBackGrantedLock(competingConsumer);
                } else {
                    // Not as asked for by the user, so a stop() that began since the lock was taken is not undone
                    try {
                        resume(subscriptionId, false);
                    } catch (SubscriptionAlreadyRunningException e) {
                        // The wrapped model runs it until the pause it was asked for takes effect, as a catch-up does
                        // until its replay has ended, so a try resumes it once it is paused there
                        logDebug("CompetingConsumer still runs in the wrapped model after its pause, so it is resumed once it is paused there (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
                        reconcileLater(key, false);
                    }
                }
            }
            case CompetingConsumerState.PausedWhileWaiting pausedWhileWaiting -> {
                logDebug("Won't start CompetingConsumer, because it was paused while waiting for the lock (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
                handBackGrantedLock(competingConsumer);
            }
            case CompetingConsumerState.Running running -> {
                // One the wrapped model runs already has what this callback would give it, and so does one a resume is
                // registering, which that resume runs once the register returns. One it does not run otherwise, which a
                // failed call or a pause called on the wrapped model itself can cause, is resumed, since no other grant
                // comes for it.
                if (resumedOnceRegistered.contains(key)) {
                    return;
                }
                boolean runs;
                try {
                    runs = isRunningInTheWrappedModel(subscriptionId);
                } catch (Throwable e) {
                    triedAgainAfter(key, e);
                    if (e instanceof Error error) {
                        throw error;
                    }
                    return;
                }
                if (!runs) {
                    if (mayRun) {
                        giveTheLeaseBackIfItThrows(key, running, () -> resumeInTheWrappedModel(key));
                    } else {
                        competingConsumers.put(key, competingConsumer.registerPaused(true));
                        handBackGrantedLock(competingConsumer);
                    }
                }
            }
        }
    }

    /**
     * Unregisters a consumer the strategy just granted the lock to but that the model will not let consume right
     * now, so the lock passes on rather than being held by a consumer that will never act on it.
     */
    private void handBackGrantedLock(CompetingConsumer cc) {
        // A give-up pending until the deliveries running in the wrapped model end keeps the lease, and the drain ending
        // gives it up
        if (pendingGiveUps.containsKey(cc.subscriptionIdAndSubscriberId)) {
            logDebug("Keeping the granted lock until the deliveries running in the wrapped model have ended (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), cc.getSubscriptionId());
            return;
        }
        logDebug("Handing the granted lock back because CompetingConsumer is not allowed to consume right now (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), cc.getSubscriptionId());
        try {
            unregisterCompetingConsumer(cc.getSubscriptionId(), cc.getSubscriberId());
        } catch (Throwable e) {
            triedAgainAfter(cc.subscriptionIdAndSubscriberId, e);
            if (e instanceof Error error) {
                throw error;
            }
        }
    }

    @Override
    public void onConsumeProhibited(String subscriptionId, String subscriberId) {
        logDebug("Consumption prohibited for CompetingConsumer (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
        onLeaseCallback(SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId), true, () -> prohibited(subscriptionId, subscriberId));
    }

    private void prohibited(String subscriptionId, String subscriberId) {
        SubscriptionIdAndSubscriberId subscriptionIdAndSubscriberId = SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId);
        CompetingConsumer competingConsumer = competingConsumers.get(subscriptionIdAndSubscriberId);
        if (competingConsumer == null) {
            logDebug("CompetingConsumer couldn't be found when calling onConsumeProhibited (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
            return;
        }

        if (competingConsumer.isRunning()) {
            logDebug("CompetingConsumer is running, will pause subscription and consumers (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
            // Pausing (not just stopping delivery) is what lets resume later use the checkpoint. Without it:
            // 1. Subscriber 1 loses lock
            // 2. An event is published (A)
            // 3. Subscriber 2 doesn't have lock yet
            // 4. No one has the lock is detected, Subscriber 2 is resumed, but A was already missed.
            // Also only one subscription can exist per id per CatchupSubscriptionModel instance.
            try {
                pauseSubscription(subscriptionId, false);
            } catch (Throwable e) {
                // An Error too, which is then thrown, and the strategy tells its other listeners first
                log.warn("Could not pause CompetingConsumer after this node lost its lease, so the pause is tried again (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId, e);
                leaveTheProhibitionToATry(subscriptionIdAndSubscriberId);
                reconcileLater(subscriptionIdAndSubscriberId, e);
                if (e instanceof Error error) {
                    throw error;
                }
            }
        } else if (competingConsumer.isPaused() && giveUpALostLeaseAtOnce(subscriptionIdAndSubscriberId)) {
            logDebug("CompetingConsumer is paused and lost the lease its give-up waited to release, so it no longer competes for it (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
        } else if (competingConsumer.isPaused()) {
            logDebug("CompetingConsumer is already paused, won't do anything (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
        } else {
            logDebug("CompetingConsumer is neither running nor paused, won't do anything (subscriberId={}, subscriptionId={}, state={})", subscriberId, subscriptionId, competingConsumer.state.getClass().getSimpleName());
        }
    }

    // A lease callback that found the lock taken, for a consumer that is recorded or that a subscribe is making. The
    // try decides from what holds once it has the lock, and for a consumer being made it starts once the subscribe
    // has returned. A callback for any other consumer is not this model's, since the lease strategy tells every
    // listener about every consumer.
    // callsWaitedBefore is as for the try, see reconcileLater(SubscriptionIdAndSubscriberId, boolean, long). A
    // prohibition is recorded first, also for a consumer being made, so the try that pauses it is the one that sees it.
    private synchronized void reconcileLaterIfKnown(SubscriptionIdAndSubscriberId key, boolean prohibition, long callsWaitedBefore) {
        if (isKnown(key)) {
            if (prohibition) {
                leaveTheProhibitionToATry(key);
            }
            reconcileLater(key, true, callsWaitedBefore);
        }
    }

    // Over a wrapped model that redelivers, an event of the consumer that waits for the lease then waits as without it
    // until a pause, cancel or stop in the wrapped model has returned, see prohibitionsLeftToATry
    private void leaveTheProhibitionToATry(SubscriptionIdAndSubscriberId key) {
        if (wrappedModelRedelivers) {
            prohibitionsLeftToATry.add(key);
        }
    }

    // Whether an event of the subscription is in awaitTheLease, also one whose first look at the lease is under way
    private boolean anEventWaitsFor(SubscriptionIdAndSubscriberId key) {
        @Nullable Delivery delivery = deliveries.get(key.subscriptionId());
        return delivery != null && delivery.waiting.get() > 0;
    }

    // Recorded, or being made by a subscribe
    private synchronized boolean isKnown(SubscriptionIdAndSubscriberId key) {
        BeingMade beingMade = subscriptionsBeingMade.get(key.subscriptionId());
        return competingConsumers.containsKey(key) || (beingMade != null && beingMade.key.equals(key));
    }

    /**
     * Acts on a lease callback under the consumer's lock. A callback out of a try's own call to the strategy is left to
     * that try, which decides again once the call returns. One for a consumer whose lock another thread holds is left
     * to a try on a thread of its own, also while a subscribe is making the consumer, since waiting for the lock would
     * hold up the strategy's notifier for as long as the call holding the lock waits for the database through an
     * outage. The try decides from what holds once the call holding the lock has returned, so no callback is lost. A
     * callback that finds a pause, resume or cancel waiting for the lock that began before the callback came is left to
     * a try the same way, and comes after that call. A pause, resume or cancel that began after the callback came waits
     * for it instead, also when the callback was left to a try, which then goes ahead of that call however the two
     * reach the lock. While a subscribe is still making the consumer, a call made then can come before a callback that
     * came earlier, since the try starts only once the subscribe has returned.
     * <p>
     * Over a wrapped model that redelivers, a prohibition is left to a try also when an event of the subscription waits
     * for the lease, since the pause that withdraws it can wait for its delivering thread, and it is recorded in
     * {@code prohibitionsLeftToATry} whenever it is left to a try. A prohibition out of a call of this model's own
     * still runs at once, as over any other wrapped model.
     * <p>
     * A callback on the strategy's own thread that a {@code stop()} overtook is left to a try too, since nothing failed
     * that the strategy could report. A {@link CatchupCannotResumeException} for a position the wrapped model no longer
     * has the history back to doesn't reach the strategy either, since the consumer it refused is held paused and
     * logged at {@code ERROR} already. Any other failure reaches the strategy, including any other
     * {@link CatchupCannotResumeException}. One out of a call of this model's own,
     * which holds the lock already, throws into that call, which decides what to do about it.
     * <p>
     * A callback that has the lock applies each {@code start(..)} and {@code stop()} handed over for the subscription
     * first. One that comes once {@code shutdown()} has begun does nothing. A grant under way then is refused when it
     * starts or resumes the subscription in the wrapped model, puts the consumer back as it was, and returns without
     * reporting a failure.
     */
    private void onLeaseCallback(SubscriptionIdAndSubscriberId key, boolean prohibition, Runnable callback) {
        if (shutDown) {
            return;
        }
        if (prohibition) {
            markTheLeaseLostWhileAGiveUpWaits(key);
        }
        if (key.equals(triedOnThisThread.get())) {
            // The try decides again once its call returns, and pauses the consumer also when it finds the lease back
            if (prohibition) {
                leaveTheProhibitionToATry(key);
            }
            return;
        }
        if (!isKnown(key)) {
            return;
        }
        long callsWaitedBefore = callsWaitedSoFar();
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        // An entry this thread holds stays while it does, so this finds it
        boolean outOfACallOfThisModel = held != null && held.lock.isHeldByCurrentThread();
        @Nullable SubscriptionLock lock = tryLockSubscription(key.subscriptionId());
        if (lock != null && !outOfACallOfThisModel && aCallWaitsFor(lock, callsWaitedBefore)) {
            lock.unlock();
            lock = null;
        }
        // A pause that withdraws a waiting event can wait for its delivering thread, about a second for a change
        // stream, so a try makes it rather than the strategy's notifier
        if (lock != null && !outOfACallOfThisModel && prohibition && wrappedModelRedelivers && anEventWaitsFor(key)) {
            lock.unlock();
            lock = null;
        }
        if (lock == null) {
            reconcileLaterIfKnown(key, prohibition, callsWaitedBefore);
            return;
        }
        try {
            applyWhatWasHandedOverFirst(key.subscriptionId(), lock);
            callback.run();
        } catch (ShutDownMeanwhile e) {
            if (outOfACallOfThisModel) {
                throw e;
            }
            logDebug("A lease callback for CompetingConsumer came while this model was being shut down, so it does nothing (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
        } catch (StoppedMeanwhile e) {
            if (outOfACallOfThisModel) {
                throw e;
            }
            triedAgainAfter(key, e);
        } catch (CatchupCannotResumeException e) {
            if (outOfACallOfThisModel || !HistoryLossMessages.isHistoryLost(e)) {
                throw e;
            }
            // Held paused and logged at ERROR by holdTheRefusedStartPaused, so there is nothing for the strategy to do
        } finally {
            lock.unlock();
        }
    }

    // A call to the wrapped model threw, and may have taken effect first. A consumer recorded as running is recorded as
    // paused unless the wrapped model says it still runs it. One the wrapped model cannot answer for is recorded as
    // paused too, with that failure added to failure, so a later try pauses it again rather than resuming it.
    private void recordAsPausedUnlessItRuns(SubscriptionIdAndSubscriberId key, boolean pausedByUser, Throwable failure) {
        CompetingConsumer current = competingConsumers.get(key);
        if (current != null && current.isRunning() && !saysItRunsInTheWrappedModel(key, failure)) {
            competingConsumers.put(key, current.registerPaused(pausedByUser));
        }
    }

    // False also when the wrapped model cannot answer, with its failure added to the one being handled
    private boolean saysItRunsInTheWrappedModel(SubscriptionIdAndSubscriberId key, Throwable failure) {
        try {
            return isRunningInTheWrappedModel(key.subscriptionId());
        } catch (Throwable e) {
            addSuppressed(failure, e);
            return false;
        }
    }

    // False when the wrapped model cannot answer with an Exception, also a checked one that a wrapped model written in
    // Kotlin can throw, so a call that throws afterwards is judged by what it runs then. An Error is thrown.
    private boolean runsInTheWrappedModelBefore(SubscriptionIdAndSubscriberId key) {
        try {
            return isRunningInTheWrappedModel(key.subscriptionId());
        } catch (Exception e) {
            interruptAgainIfInterrupted(e);
            return false;
        }
    }

    // True also when the wrapped model cannot answer, with its failure added to the one being handled
    private boolean runsInTheWrappedModel(SubscriptionIdAndSubscriberId key, Throwable failure) {
        try {
            return isRunningInTheWrappedModel(key.subscriptionId());
        } catch (Throwable e) {
            addSuppressed(failure, e);
            return true;
        }
    }

    // A blocking call that throws an InterruptedException clears the interrupt flag, so a catch that doesn't throw it on
    // sets the flag again for the caller of this model. A thread this model started gets no flag, since this model never
    // interrupts it, and on the threads that try a failure again the flag would end that loop.
    private void interruptAgainIfInterrupted(Exception failure) {
        if (failure instanceof InterruptedException && !onAThreadOfItsOwn.get()) {
            Thread.currentThread().interrupt();
        }
    }

    private Thread startAThreadOfItsOwn(String name, Runnable task) {
        return Thread.ofPlatform().daemon().name(name).start(() -> {
            onAThreadOfItsOwn.set(true);
            task.run();
        });
    }

    // A failure of the wrapped model or the lease strategy, thrown as it is
    private static RuntimeException thrownAsItIs(Throwable failure) {
        if (failure instanceof Error error) {
            throw error;
        } else if (failure instanceof RuntimeException e) {
            throw e;
        }
        throw new IllegalStateException(failure);
    }

    // Throws a checked failure too, unwrapped, so a caller can catch it by its own type. It never returns, and has a
    // return type only so a caller can write throw sneakyThrow(failure)
    @SuppressWarnings("unchecked")
    private static <T extends Throwable> RuntimeException sneakyThrow(Throwable failure) throws T {
        throw (T) failure;
    }

    private static void addOnce(List<Throwable> failures, Throwable failure) {
        if (failures.stream().noneMatch(added -> added == failure)) {
            failures.add(failure);
        }
    }

    // Called under the monitor. Keeps when the failures began, and a stop() that overtook a call is no failure, nor is a
    // pause in the wrapped model that has not taken effect yet.
    private void recordFailing(SubscriptionIdAndSubscriberId key, Throwable failure) {
        if (failure instanceof StoppedMeanwhile || failure instanceof NotPausedThereYet) {
            return;
        }
        failing.merge(key, new CompetingConsumerStatus.Failure(failure, Instant.now()), (was, now) -> new CompetingConsumerStatus.Failure(failure, was.since()));
    }

    // Logs the failure as a warning, and brings the consumer to where it belongs on a thread of its own
    private void triedAgainAfter(SubscriptionIdAndSubscriberId key, Throwable failure) {
        if (failure instanceof StoppedMeanwhile) {
            logDebug("A stop() overtook a call for CompetingConsumer, so it is brought to where it belongs (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
            // Leaves no prohibition to the try, since that stop() pauses the consumer in the wrapped model, which
            // withdraws a waiting event
            reconcileLater(key, true);
            return;
        }
        if (warnedAboutInThisCall(key, failure)) {
            logDebug("A call for CompetingConsumer failed, and what failed was logged with a warning already, so it is tried again (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
        } else {
            log.warn("A call for CompetingConsumer failed, so it is tried again (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), failure);
            warnedInThisCall(key, failure);
        }
        reconcileLater(key, failure);
    }

    // Recorded on the lock of the call under way on this thread for the consumer, which forgets it once that call lets
    // go of the lock. Nothing is recorded on a thread that doesn't hold that lock.
    private void warnedInThisCall(SubscriptionIdAndSubscriberId key, Throwable failure) {
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        if (held != null && held.lock.isHeldByCurrentThread()) {
            held.warnedAbout = failure;
            held.suppressedWhenWarned = failure.getSuppressed().length;
        }
    }

    // Whether the call under way on this thread for the consumer logged a warning with failure, and nothing was added
    // to it since, such as the failure of another listener of the lease strategy
    private boolean warnedAboutInThisCall(SubscriptionIdAndSubscriberId key, Throwable failure) {
        @Nullable SubscriptionLock held = subscriptionLocks.get(key.subscriptionId());
        return held != null && held.lock.isHeldByCurrentThread() && held.warnedAbout == failure && held.suppressedWhenWarned == failure.getSuppressed().length;
    }

    // A call for the consumer failed, so its try waits for the backoff first, and the consumer counts as failing until
    // a try brings it to where it belongs
    private void reconcileLater(SubscriptionIdAndSubscriberId key, Throwable failure) {
        reconcileLater(key, false, NO_LEASE_CALLBACK, failure);
    }

    /**
     * Brings a consumer to where it belongs, on a thread of its own, and tries again with a backoff until it is there.
     * While this model is started, or the user resumed the consumer since {@code stop()}, and the consumer is neither
     * cancelled nor paused by the user or by {@code stop()}, that is registered with the lease strategy, and running in
     * the wrapped model only while this node holds its lease. Otherwise it is unregistered, and paused in the wrapped
     * model when that model runs it. Each try decides from what the wrapped model does, not from what this model
     * recorded, since a call that threw may have taken effect first. Every fifth try that fails is logged as a warning.
     * A consumer that a subscribe is making is tried once that subscribe returns or throws.
     * <p>
     * With {@code atOnce} nothing failed, as for a lease callback that found the consumer's lock taken, and the try acts
     * as soon as it has the lock, also when it is waiting for the backoff after an earlier failure. Otherwise the first
     * try waits for the backoff too, so what failed a moment ago is not asked again straight away, and a call the
     * caller makes for the subscription right after gets its lock first.
     */
    private void reconcileLater(SubscriptionIdAndSubscriberId key, boolean atOnce) {
        reconcileLater(key, atOnce, NO_LEASE_CALLBACK);
    }

    // For a lease callback, callsWaitedBefore is the number of pause, resume and cancel calls that had waited for a lock
    // when it came, and otherwise NO_LEASE_CALLBACK. Until the try next goes ahead with the lock, it lets each pause,
    // resume or cancel numbered at most the earliest of those callbacks' numbers go first, and each one numbered above
    // waits for it, so the earliest callback comes after the calls that began before it and before the ones that began
    // after it. A try with no callback handed to it lets every one waiting go first. Merging takes the earliest
    // callback, so a failure handed to the try changes nothing.
    private void reconcileLater(SubscriptionIdAndSubscriberId key, boolean atOnce, long callsWaitedBefore) {
        reconcileLater(key, atOnce, callsWaitedBefore, null);
    }

    private synchronized void reconcileLater(SubscriptionIdAndSubscriberId key, boolean atOnce, long callsWaitedBefore, @Nullable Throwable failure) {
        if (shutDown) {
            return;
        }
        if (failure != null) {
            recordFailing(key, failure);
        }
        BeingMade beingMade = subscriptionsBeingMade.get(key.subscriptionId());
        if (beingMade != null && beingMade.key.equals(key)) {
            beingMade.triedAgainOnceMade = true;
            beingMade.callsWaitedBeforeALeaseCallback = Math.min(beingMade.callsWaitedBeforeALeaseCallback, callsWaitedBefore);
            if (atOnce) {
                beingMade.triedAgainAtOnce = true;
            }
            return;
        }
        @Nullable Try underWay = tries.get(key);
        if (underWay != null) {
            // The try under way may have asked the lease strategy and the wrapped model before this, so it asks again
            underWay.decideAgain = true;
            underWay.callsWaitedBefore = Math.min(underWay.callsWaitedBefore, callsWaitedBefore);
            if (atOnce) {
                underWay.actAtOnce();
            }
            return;
        }
        Try tried = new Try(atOnce, callsWaitedBefore);
        tries.put(key, tried);
        try {
            startAThreadOfItsOwn("occurrent-competing-consumer-reconcile-" + key.subscriptionId(), () -> keepTrying(key, tried));
        } catch (Throwable e) {
            // No thread tries it then, so the next failure for the consumer starts a try anew
            tries.remove(key, tried);
            throw e;
        }
    }

    // Ends once the consumer is where it belongs, this model is shut down, or the thread is interrupted, and removes
    // the try on each of those paths, so the next failure for the consumer starts a new one. The try is kept by the ids,
    // so once a cancel or a give-up frees the id and a subscribe with the same ids takes it, this try goes on for the new
    // subscription. Each try reads the state of the subscription under its lock and decides from that, as a try started
    // for the new one would. From the old subscription it keeps its backoff, its count of failures between warnings,
    // whether it acts at once or decides again, and where a lease callback handed to it puts it among the waiting
    // pause, resume and cancel calls. None of them makes a call into the lease strategy or the wrapped model.
    private void keepTrying(SubscriptionIdAndSubscriberId key, Try tried) {
        boolean ended = false;
        try {
            Duration backoff = RECONCILE_FIRST_BACKOFF;
            int failures = 0;
            while (tried.waitForTheBackoff(backoff)) {
                try {
                    reconcile(key, tried);
                    ended = true;
                    return;
                } catch (InterruptedException e) {
                    logDebug("Stopped trying CompetingConsumer again, since its thread was interrupted (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
                    return;
                } catch (Throwable e) {
                    // Recorded as failing by reconcile, which held the subscription's lock
                    onceAFailedTryHasLetGoOfTheLock.run();
                    failures++;
                    // One logged with a warning already counts, but is not warned about again
                    boolean warned = tried.lastFailureWarnedAbout;
                    tried.lastFailureWarnedAbout = false;
                    if (!warned && failures % RECONCILE_TRIES_BETWEEN_WARNINGS == 0) {
                        log.warn("Still could not bring CompetingConsumer to where it belongs after {} tries, so it is tried again (subscriberId={}, subscriptionId={})",
                                failures, key.subscriberId(), key.subscriptionId(), e);
                    }
                    if (failures > 1) {
                        Duration doubled = backoff.multipliedBy(2);
                        backoff = doubled.compareTo(RECONCILE_MAX_BACKOFF) > 0 ? RECONCILE_MAX_BACKOFF : doubled;
                    }
                }
            }
            logDebug("Stopped trying CompetingConsumer again, since the model is shut down or the thread was interrupted (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
        } finally {
            synchronized (this) {
                tries.remove(key, tried);
            }
            // An interrupted try still owes the pause, so a new one makes it. One that failed has backed off and tried
            // again above, and one that ended made the pause or found none owed.
            if (!ended && !shutDown && (prohibitionsLeftToATry.contains(key) || replaysOwed.contains(key))) {
                reconcileLater(key, true);
            }
        }
    }

    /**
     * The try under way for a consumer. {@code decideAgain} and {@code callsWaitedBefore} are read and written under
     * the monitor only, and {@code callsWaitedBefore} is {@link #NO_LEASE_CALLBACK} unless a lease callback was handed
     * to the try since it last went ahead with the lock. The try waits for its backoff on its own monitor, never on
     * this model's, and is woken there when it is to act at once or this model is shut down.
     */
    private final class Try {
        private boolean decideAgain;
        private long callsWaitedBefore;
        private volatile boolean atOnce;
        // Whether the last try that failed logged a warning with what failed, read and written by the try's thread only
        private boolean lastFailureWarnedAbout;

        private Try(boolean atOnce, long callsWaitedBefore) {
            this.atOnce = atOnce;
            this.callsWaitedBefore = callsWaitedBefore;
        }

        private void actAtOnce() {
            atOnce = true;
            wake();
        }

        private void wake() {
            synchronized (this) {
                notifyAll();
            }
        }

        // False once this model is shut down, or the thread is interrupted while it waits
        private boolean waitForTheBackoff(Duration backoff) {
            if (!atOnce) {
                beforeATryWaitsForItsBackoff.run();
            }
            long deadline = System.nanoTime() + backoff.toNanos();
            synchronized (this) {
                while (!atOnce && !shutDown) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        break;
                    }
                    try {
                        TimeUnit.NANOSECONDS.timedWait(this, left);
                    } catch (InterruptedException e) {
                        return false;
                    }
                }
                atOnce = false;
            }
            return !shutDown;
        }
    }

    // One try, which holds the consumer's lock and not the monitor while it calls the lease strategy or the wrapped
    // model. It asks them what holds before every decision, and decides under the monitor from those answers, so a
    // decision calls neither. Deciding that nothing is left removes the try there, unless a failure or a lease callback
    // was handed to this try since it last asked, and the try then asks again. So one reported during a call is seen by
    // the next decision or starts a new thread.
    private void reconcile(SubscriptionIdAndSubscriberId key, Try tried) throws InterruptedException {
        @Nullable SubscriptionLock lock = lockSubscriptionForATry(key.subscriptionId(), tried);
        if (lock == null) {
            return;
        }
        try {
            applyWhatWasHandedOverFirst(key.subscriptionId(), lock);
        } catch (Throwable e) {
            try {
                recordAFailedTry(key, e);
            } finally {
                lock.unlock();
            }
            throw e;
        }
        triedOnThisThread.set(key);
        try {
            boolean stillRunsAfterItsPause = false;
            for (int calls = 0; calls < CALLS_PER_RECONCILE_TRY; calls++) {
                forgetIfItsStartWasRefused(key);
                holdIfTheWrappedModelHeldItPaused(key);
                boolean known = competingConsumers.containsKey(key);
                boolean runs = known && isRunningInTheWrappedModel(key.subscriptionId());
                boolean holdsLease = known && Boolean.TRUE.equals(registrations.get(key)) && hasLock(key.subscriptionId(), key.subscriberId());
                // A wrapped model that reports the subscription running and paused has not applied the pause yet, as a
                // catch-up does not until its replay has ended. Resumed now, it would be paused once the pause takes
                // effect, so the try waits for the backoff and asks again.
                if (runs && holdsLease && pausedByTheLossOfItsLease(key) && isPausedInTheWrappedModel(key.subscriptionId())) {
                    throw new NotPausedThereYet(key);
                }
                // The same for one that no longer competes, such as one a stop() called from its replay's action paused,
                // whose lease is given up only once the pause has taken effect, so no other node delivers it meanwhile
                if (runs && registrations.containsKey(key) && !competesNow(key) && isPausedInTheWrappedModel(key.subscriptionId())) {
                    throw new IllegalStateException("CompetingConsumer (subscriberId=" + key.subscriberId() + ", subscriptionId=" + key.subscriptionId() + ") still runs in the wrapped subscription model until the pause it was asked for there takes effect, so it keeps its lease until it is paused there");
                }
                @Nullable BooleanSupplier call = nextCall(key, runs, holdsLease, stillRunsAfterItsPause);
                if (call == null) {
                    return;
                } else if (call != DECIDE_AGAIN) {
                    stillRunsAfterItsPause = call.getAsBoolean();
                }
            }
            throw new IllegalStateException("CompetingConsumer (subscriberId=" + key.subscriberId() + ", subscriptionId=" + key.subscriptionId() + ") was not where it belongs after " + CALLS_PER_RECONCILE_TRY + " calls");
        } catch (Throwable e) {
            // Asked before the lock is let go of, which forgets it
            tried.lastFailureWarnedAbout = warnedAboutInThisCall(key, e);
            recordAFailedTry(key, e);
            throw e;
        } finally {
            triedOnThisThread.remove();
            lock.unlock();
        }
    }

    // Called under the subscription's lock, so a cancel or a give-up that frees the id waits for it, and a subscribe that
    // takes the id again afterwards removes the failure. Recorded once the lock is let go of, the failure of a try for a
    // cancelled subscription could be recorded against a new subscription with the same ids. An interrupt is no failure.
    private synchronized void recordAFailedTry(SubscriptionIdAndSubscriberId key, Throwable failure) {
        if (!shutDown && !(failure instanceof InterruptedException)) {
            recordFailing(key, failure);
        }
    }

    // A try that waits for a pause in the wrapped model to take effect, as a catch-up's does until its replay has ended
    private static final class NotPausedThereYet extends IllegalStateException {
        private NotPausedThereYet(SubscriptionIdAndSubscriberId key) {
            super("CompetingConsumer (subscriberId=" + key.subscriberId() + ", subscriptionId=" + key.subscriptionId() + ") still runs in the wrapped subscription model until the pause it was asked for there takes effect, so it is resumed once it is paused there");
        }
    }

    private boolean pausedByTheLossOfItsLease(SubscriptionIdAndSubscriberId key) {
        @Nullable CompetingConsumer competingConsumer = competingConsumers.get(key);
        return competingConsumer != null && competingConsumer.isPausedByTheLossOfItsLease();
    }

    private boolean competesNow(SubscriptionIdAndSubscriberId key) {
        @Nullable CompetingConsumer competingConsumer = competingConsumers.get(key);
        return competingConsumer != null && competes(competingConsumer);
    }

    // Null once this model is shut down. Waits for each pause, resume or cancel that the try lets go first, see
    // reconcileLater(SubscriptionIdAndSubscriberId, boolean, long).
    private @Nullable SubscriptionLock lockSubscriptionForATry(String subscriptionId, Try tried) throws InterruptedException {
        while (true) {
            @Nullable SubscriptionLock lock = lockSubscriptionUnlessShutDown(subscriptionId);
            if (lock == null || goesAhead(lock, tried)) {
                return lock;
            }
            lock.unlock();
            Thread.sleep(LEFT_TO_A_CALL_WAITING);
        }
    }

    // Whether no pause, resume or cancel the try lets go first waits for the lock. The try then acts on each lease
    // callback handed to it so far, so it lets every call waiting go first from then on, and the calls that waited for
    // those callbacks go on once it lets go of the lock. Called under the lock.
    private synchronized boolean goesAhead(SubscriptionLock lock, Try tried) {
        if (aCallWaitsFor(lock, tried.callsWaitedBefore)) {
            return false;
        }
        if (tried.callsWaitedBefore != NO_LEASE_CALLBACK) {
            tried.callsWaitedBefore = NO_LEASE_CALLBACK;
            lock.callBeforeGone.signalAll();
        }
        return true;
    }

    // Whether a lease callback that came before the pause, resume or cancel numbered number was handed to a try of the
    // subscription that has not gone ahead with the lock since
    private synchronized boolean aLeaseCallbackComesBefore(String subscriptionId, long number) {
        for (Map.Entry<SubscriptionIdAndSubscriberId, Try> underWay : tries.entrySet()) {
            if (underWay.getKey().subscriptionId().equals(subscriptionId) && underWay.getValue().callsWaitedBefore < number) {
                return true;
            }
        }
        return false;
    }

    // What nextCall answers when nothing is left to call, but something was handed to the try since it last asked
    private static final BooleanSupplier DECIDE_AGAIN = () -> false;

    // Null once nothing is left to do. The call returns whether the wrapped model still runs the consumer after it paused
    // it there for a consumer that no longer competes.
    private synchronized @Nullable BooleanSupplier nextCall(SubscriptionIdAndSubscriberId key, boolean runs, boolean holdsLease, boolean stillRunsAfterItsPause) {
        @Nullable Try underWay = tries.get(key);
        boolean handedOverMeanwhile = underWay != null && underWay.decideAgain;
        if (underWay != null) {
            underWay.decideAgain = false;
        }
        @Nullable BooleanSupplier call = null;
        BeingMade beingMade = subscriptionsBeingMade.get(key.subscriptionId());
        if (!shutDown && beingMade != null && beingMade.key.equals(key)) {
            beingMade.triedAgainOnceMade = true;
        } else if (!shutDown) {
            CompetingConsumer competingConsumer = competingConsumers.get(key);
            if (!runs) {
                // Forgotten, or not run by the wrapped model, so no run is open that a pause would close. A resume of
                // one the wrapped model holds paused goes to the stored position, so it owes no replay either
                prohibitionsLeftToATry.remove(key);
                replaysOwed.remove(key);
            }
            call = competingConsumer != null && competes(competingConsumer)
                    ? nextCallToCompete(competingConsumer, runs, holdsLease)
                    : nextCallToStopCompeting(key, competingConsumer, runs, holdsLease, stillRunsAfterItsPause);
            if (call == null && handedOverMeanwhile) {
                return DECIDE_AGAIN;
            }
        }
        if (call == null) {
            tries.remove(key);
            if (!shutDown && (beingMade == null || !beingMade.key.equals(key))) {
                // Where it belongs, since a consumer being made is tried again once its subscribe returns
                failing.remove(key);
            }
        }
        return call;
    }

    private boolean competes(CompetingConsumer cc) {
        boolean paused = cc.isPausedWhileWaiting() || (cc.state instanceof CompetingConsumerState.Paused p && p.pausedByUser);
        return !paused && (!stoppedByUser.get() || mayRunWhileStopped.contains(cc.subscriptionIdAndSubscriberId));
    }

    // Registers the consumer, and then runs it in the wrapped model if this node holds its lease, or pauses it there if
    // not
    private @Nullable BooleanSupplier nextCallToCompete(CompetingConsumer cc, boolean runs, boolean holdsLease) {
        SubscriptionIdAndSubscriberId key = cc.subscriptionIdAndSubscriberId;
        String subscriptionId = key.subscriptionId();
        if (!Boolean.TRUE.equals(registrations.get(key))) {
            return () -> {
                if (!registerCompetingConsumer(subscriptionId, key.subscriberId())) {
                    laterStopsEndWithTheRegister(key);
                }
                return false;
            };
        }
        // A prohibition left to the try is a pause owed also when this node holds the lease again, since another node
        // may have delivered a waiting event meanwhile. The pause withdraws it, and the next decision resumes the
        // consumer. So is a replay owed, whose delivery ended at the refused save, and the resume replays from the
        // stored position
        boolean pauseOwed = runs && (prohibitionsLeftToATry.contains(key) || replaysOwed.contains(key));
        if (holdsLease && !pauseOwed) {
            CompetingConsumerState previous = cc.state;
            if (previous instanceof CompetingConsumerState.Waiting waiting) {
                logDebug("Start CompetingConsumer that has previously been waiting (subscriberId={}, subscriptionId={})", key.subscriberId(), subscriptionId);
                competingConsumers.put(key, cc.registerRunning());
                return () -> {
                    giveTheLeaseBackIfItThrows(key, previous, waiting::startSubscription);
                    return false;
                };
            } else if (cc.isPausedByTheLossOfItsLease() || cc.isRunning()) {
                // The try resumes it whatever paused it there, so it needs no resume on behalf of a stop of the wrapped
                // model after this
                pausedByAStopOfTheWrappedModel.remove(key);
                competingConsumers.put(key, cc.registerRunning());
                if (!runs) {
                    return () -> {
                        giveTheLeaseBackIfItThrows(key, previous, () -> resumeInTheWrappedModel(key));
                        return false;
                    };
                }
            }
            return null;
        }
        if (runs) {
            return () -> {
                try {
                    pauseInTheWrappedModel(subscriptionId);
                } catch (Throwable e) {
                    recordAsPausedUnlessItRuns(key, false, e);
                    throw e;
                }
                replaysOwed.remove(key);
                // Paused for the lease it lost. Recorded before the next decision, which records a consumer still
                // recorded as running as paused by the user once a stop() has begun. Recorded also when the wrapped
                // model still runs it until the pause takes effect, as a catch-up does until its replay has ended, so
                // a try that finds the lease held resumes it once it is paused there rather than leaving it paused.
                CompetingConsumer current = competingConsumers.get(key);
                if (current != null && current.isRunning()) {
                    competingConsumers.put(key, current.registerPaused(false));
                }
                if (isRunningInTheWrappedModel(subscriptionId)) {
                    throw new IllegalStateException("Subscription " + subscriptionId + " still runs in the wrapped subscription model after it was paused there, while this node does not hold its lease or still owes the pause for a lease it lost");
                }
                return false;
            };
        }
        // The wrapped model does not run it, whatever this model recorded
        if (cc.isRunning()) {
            competingConsumers.put(key, cc.registerPaused(false));
        }
        return null;
    }

    // Once a register of a try returned without the lease. A stop() that begins after it finds the consumer waiting for
    // its lease, as after a register on the thread of the call meant to run the consumer, so only one that began before
    // pauses it as by the user.
    private void laterStopsEndWithTheRegister(SubscriptionIdAndSubscriberId key) {
        long stopsSoFar;
        synchronized (wrappedModelStart) {
            stopsSoFar = lastStopBegun;
        }
        competingConsumers.computeIfPresent(key, (__, cc) -> cc.meantToRunBeforeStopsUpTo(stopsSoFar));
    }

    // Pauses the consumer in the wrapped model if that model runs it, as stop() does, and unregisters it. One the wrapped
    // model still runs after the pause keeps its registration and its lease, as with stop().
    private @Nullable BooleanSupplier nextCallToStopCompeting(SubscriptionIdAndSubscriberId key, @Nullable CompetingConsumer cc, boolean runs, boolean holdsLease, boolean stillRunsAfterItsPause) {
        String subscriptionId = key.subscriptionId();
        if (cc != null && runs) {
            if (stillRunsAfterItsPause) {
                return null;
            }
            return () -> {
                try {
                    pauseInTheWrappedModel(subscriptionId);
                } catch (Throwable e) {
                    recordAsPausedUnlessItRuns(key, true, e);
                    throw e;
                }
                return isRunningInTheWrappedModel(subscriptionId);
            };
        }
        // The wrapped model does not run it, whatever this model recorded
        if (cc != null && cc.isRunning()) {
            competingConsumers.put(key, cc.registerPaused(true));
        }
        if (!registrations.containsKey(key)) {
            return null;
        }
        // A give-up pending until the deliveries running in the wrapped model end keeps the registration, and the drain
        // ending tries the consumer again. With a strategy that cannot stop taking the consumer's lease, the registration
        // keeps nothing once the lease is lost, so it goes at once, but only while the try finds the lease still lost. A
        // lease the strategy has acquired again keeps another node from taking over while those deliveries run. With a
        // strategy that can stop, the registration stays until the drain ends, see stopsAcquiringPerConsumer
        @Nullable PendingGiveUp pending = pendingGiveUps.get(key);
        if (pending != null && (stopsAcquiringPerConsumer() || !pending.leaseLost || holdsLease)) {
            return null;
        }
        return () -> {
            if (pending != null && pendingGiveUps.remove(key, pending)) {
                logDebug("CompetingConsumer lost the lease its give-up waited to release, so it no longer competes for it (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
                unregisterOrAtLeastGiveUpTheLease(key);
            } else {
                giveUpOnceDrained(key, () -> unregisterOrAtLeastGiveUpTheLease(key));
            }
            return false;
        };
    }

    // When the unregister throws, an Error included, this tries at least to give the lease back, if the lease strategy
    // still reports it held
    private void unregisterOrAtLeastGiveUpTheLease(SubscriptionIdAndSubscriberId key) {
        try {
            unregisterCompetingConsumer(key.subscriptionId(), key.subscriberId());
        } catch (Throwable e) {
            try {
                if (hasLock(key.subscriptionId(), key.subscriberId())) {
                    competingConsumerStrategy.releaseCompetingConsumer(key.subscriptionId(), key.subscriberId());
                }
            } catch (Throwable releaseFailure) {
                addSuppressed(e, releaseFailure);
            }
            throw e;
        }
    }

    // A handle that throws once the wrapped model refused the start of the consumer, see forgetTheRefusedStart. One made
    // for a consumer already forgotten, or after shutdown, has nothing that would act on a refusal, so it doesn't wait
    private CompetingConsumerSubscription handleOf(SubscriptionIdAndSubscriberId key, @Nullable Subscription subscription) {
        @Nullable StartRefusal startRefusal = startRefusals.get(key);
        return new CompetingConsumerSubscription(key.subscriptionId(), key.subscriberId(), startRefusal == null ? new StartRefusal(false) : startRefusal, subscription);
    }

    // Told on the thread that would have read the subscription in the wrapped model, which holds none of its own locks
    // then. Acted on at once when the subscription's lock is free, and otherwise by a try once the call holding it has
    // returned, or once the subscribe making the consumer has returned
    private void startRefused(String subscriptionId, UnsupportedStartAtException refused) {
        actOnReport(subscriptionId, startRefusal -> startRefusal.reported(refused));
    }

    // Told as a refusal is, see startRefused, once the wrapped model holds a consumer paused, because it got no position
    // at the present or because the history its subscription would go live from is gone
    private void heldPausedInTheWrappedModel(String subscriptionId, RuntimeException refused) {
        actOnReport(subscriptionId, startRefusal -> startRefusal.heldPaused.add(refused));
    }

    // Told on the thread that delivered the event, while the wrapped model holds the lock it saves under, so this takes no
    // subscription lock and leaves the pause and the resume to a try. The delivery that reported it has ended by the time
    // the pause closes the run, or ends when it does
    private void replayFromTheStoredPosition(String subscriptionId) {
        @Nullable SubscriptionIdAndSubscriberId key = competingConsumerWithId(subscriptionId);
        if (key == null) {
            return;
        }
        replaysOwed.add(key);
        reconcileLater(key, true);
    }

    private void actOnReport(String subscriptionId, Consumer<StartRefusal> report) {
        @Nullable SubscriptionIdAndSubscriberId key = reportStartRefusal(subscriptionId, report);
        if (key == null) {
            return;
        }
        @Nullable SubscriptionLock held = subscriptionLocks.get(subscriptionId);
        @Nullable SubscriptionLock lock = held != null && held.lock.isHeldByCurrentThread() ? null : tryLockSubscription(subscriptionId);
        if (lock != null) {
            try {
                applyWhatWasHandedOverFirst(subscriptionId, lock);
                forgetIfItsStartWasRefused(key);
                holdIfTheWrappedModelHeldItPaused(key);
            } catch (Throwable e) {
                triedAgainAfter(key, e);
                if (e instanceof Error error) {
                    throw error;
                }
            } finally {
                lock.unlock();
            }
        }
        @Nullable StartRefusal startRefusal = startRefusals.get(key);
        if (startRefusal != null && (startRefusal.reported.get() != null || !startRefusal.heldPaused.isEmpty())) {
            reconcileLater(key, true);
        }
    }

    private synchronized @Nullable SubscriptionIdAndSubscriberId reportStartRefusal(String subscriptionId, Consumer<StartRefusal> report) {
        @Nullable SubscriptionIdAndSubscriberId key = competingConsumerWithId(subscriptionId);
        @Nullable StartRefusal startRefusal = key == null ? null : startRefusals.get(key);
        if (startRefusal == null) {
            return null;
        }
        report.accept(startRefusal);
        return key;
    }

    // The competing consumer that has the id here or that a subscribe is making, or null for an id this model doesn't
    // know, one that doesn't compete, and once this model is shut down
    private synchronized @Nullable SubscriptionIdAndSubscriberId competingConsumerWithId(String subscriptionId) {
        if (shutDown) {
            return null;
        }
        @Nullable BeingMade beingMade = subscriptionsBeingMade.get(subscriptionId);
        return beingMade != null ? beingMade.key
                : findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId)).map(cc -> cc.subscriptionIdAndSubscriberId).orElse(null);
    }

    private synchronized boolean isBeingMade(SubscriptionIdAndSubscriberId key) {
        @Nullable BeingMade beingMade = subscriptionsBeingMade.get(key.subscriptionId());
        return beingMade != null && beingMade.key.equals(key);
    }

    // Called under the subscription's lock. A consumer the wrapped model holds paused delivers nothing, so it is held as
    // one the user paused, which gives up its lease. One the wrapped model no longer holds for this report, since a
    // resume ran it again even when a pause or a stop holds it paused once more, is left as it is. One a subscribe
    // hasn't recorded yet is left to the try that starts once it returns.
    private void holdIfTheWrappedModelHeldItPaused(SubscriptionIdAndSubscriberId key) {
        @Nullable StartRefusal startRefusal = startRefusals.get(key);
        if (startRefusal == null || startRefusal.heldPaused.isEmpty()) {
            return;
        }
        if (competingConsumers.get(key) == null && isBeingMade(key)) {
            return;
        }
        for (RuntimeException report : List.copyOf(startRefusal.heldPaused)) {
            // Read again for each report, so once one holds it the others are taken without asking the wrapped model
            @Nullable CompetingConsumer cc = competingConsumers.get(key);
            if (report instanceof UnsupportedStartAtException refused) {
                holdIfHeldWithoutAPosition(key, startRefusal, cc, refused);
            } else if (report instanceof CatchupCannotResumeException refused) {
                // Asked before the report is taken, so the next try still finds it when the wrapped model throws. One that
                // doesn't run here is left as it is
                boolean hold = cc != null && cc.isRunning() && isHeldPausedInTheWrappedModelFor(key.subscriptionId(), refused);
                startRefusal.heldPaused.remove(refused);
                if (hold && cc != null) {
                    holdTheRefusedStartPaused(key, cc.state, refused, Boolean.TRUE.equals(registrations.get(key)));
                }
            }
        }
    }

    // A consumer that runs here, or that this node paused when it lost the lease, is held as one the user paused. It
    // delivers nothing while the wrapped model holds it, and a grant would resume it and ask MongoDB for the present
    // again. One the user paused or one that waits is left as it is. Asked before the report is taken, so the next try
    // still finds it when the wrapped model throws. A handle that caught the held refusal waits for this report, matched
    // by the refusal every copy has as its cause, whether the report holds the consumer or finds that a resume or a
    // cancel ended the hold first. So a late report of a subscribe cancelled since doesn't end the wait of a later
    // subscribe of the id, and a report of an earlier hold doesn't end the wait for a later one.
    private void holdIfHeldWithoutAPosition(SubscriptionIdAndSubscriberId key, StartRefusal startRefusal, @Nullable CompetingConsumer cc, UnsupportedStartAtException refused) {
        boolean held = isHeldPausedInTheWrappedModelFor(key.subscriptionId(), refused);
        startRefusal.heldPaused.remove(refused);
        if (held && cc != null && (cc.isRunning() || cc.state instanceof CompetingConsumerState.Paused paused && !paused.pausedByUser)) {
            holdTheStartHeldWithoutAPosition(key, cc.state, refused);
        }
        startRefusal.holdSettled(refused);
    }

    private void holdTheStartHeldWithoutAPosition(SubscriptionIdAndSubscriberId key, CompetingConsumerState previous, UnsupportedStartAtException refused) {
        boolean registered = Boolean.TRUE.equals(registrations.get(key));
        @Nullable Throwable unregisterFailure = holdAsPausedByTheUser(key, previous, registered, refused);
        log.warn("The wrapped subscription model holds a subscription this node started paused, since it got no position to start it from, so {}. A resume competes for the lease again and asks for a position again when this node gets it (subscriberId={}, subscriptionId={})",
                unregisterFailure == null ? "this node doesn't compete for its lease" : "a later try unregisters this node from its lease", key.subscriberId(), key.subscriptionId(), unregisterFailure);
    }

    // Held as one the user paused, which gives up the lease and competes for it again only once the user resumes it. One
    // that waited is held as paused while it waited, so that resume makes it in the wrapped model again. Answers what the
    // unregister threw, after which a later try unregisters the consumer.
    private @Nullable Throwable holdAsPausedByTheUser(SubscriptionIdAndSubscriberId key, CompetingConsumerState previous, boolean registered, RuntimeException refused) {
        heldAfterARefusal.put(key, new CompetingConsumerStatus.Failure(refused, Instant.now()));
        competingConsumers.put(key, new CompetingConsumer(key, previous instanceof CompetingConsumerState.Waiting waiting
                ? new CompetingConsumerState.PausedWhileWaiting(waiting)
                : new CompetingConsumerState.Paused(true)));
        @Nullable Throwable unregisterFailure = null;
        if (registered) {
            try {
                unregisterOrAtLeastGiveUpTheLease(key);
            } catch (Throwable e) {
                unregisterFailure = e;
            }
        }
        // A start(false) before any start(..) returned keeps it paused, as it keeps one the user paused
        pausedBeforeAStartReturned(key.subscriptionId());
        return unregisterFailure;
    }

    // Called under the subscription's lock. A consumer the wrapped model runs or holds paused was made there again after
    // the refusal. A waiting one was never started there, or the wrapped model refuses it again when this node starts
    // it, so neither is forgotten. One a subscribe hasn't recorded yet is left to the try that starts once it returns.
    private void forgetIfItsStartWasRefused(SubscriptionIdAndSubscriberId key) {
        @Nullable StartRefusal startRefusal = startRefusals.get(key);
        @Nullable UnsupportedStartAtException refused = startRefusal == null ? null : startRefusal.reported.get();
        if (startRefusal == null || refused == null) {
            return;
        }
        @Nullable CompetingConsumer cc = competingConsumers.get(key);
        if (cc == null && isBeingMade(key)) {
            return;
        }
        boolean forget = cc != null && (cc.isRunning() || cc.state instanceof CompetingConsumerState.Paused)
                && !isRunningInTheWrappedModel(key.subscriptionId()) && !isPausedInTheWrappedModel(key.subscriptionId());
        if (forget) {
            forgetTheRefusedStart(key, startRefusal, refused);
        } else {
            startRefusal.refusalSettled(refused);
        }
    }

    // One step under the monitor that a subscribe reserves the id under and a status is read under. The id stays in use,
    // with the refusal as its failure and STANDBY for one that ran, until its lease is given back.
    private synchronized void forgetKeepingTheIdUntilTheLeaseIsGivenBack(SubscriptionIdAndSubscriberId key, StartRefusal startRefusal, UnsupportedStartAtException refused) {
        leasesGivenBackAfterARefusal.put(key.subscriptionId(), readStatusOf(key).statusWhileGivingTheLeaseBack());
        startRefusals.remove(key, startRefusal);
        startRefusal.reported.compareAndSet(refused, null);
        failing.remove(key);
        heldAfterARefusal.remove(key);
        competingConsumers.remove(key);
    }

    // One step under the monitor that a subscribe reserves the id under and a status is read under, once giving the
    // lease back has returned or thrown. The given-up status shows exactly while the id is free, and a subscribe that
    // finds the id free also finds the given-up status and removes it. A cancel waits for the subscription's lock, which
    // the forget holds.
    private synchronized void freeTheIdAsGivenUp(SubscriptionIdAndSubscriberId key, StartRefusal startRefusal, UnsupportedStartAtException refused) {
        leasesGivenBackAfterARefusal.remove(key.subscriptionId());
        if (!shutDown) {
            @Nullable Instant reportedAt = startRefusal.reportedAt;
            givenUp.put(key.subscriptionId(), new CompetingConsumerStatus(key.subscriptionId(), key.subscriberId(), CompetingConsumerStatus.State.GIVEN_UP,
                    new CompetingConsumerStatus.Failure(refused, reportedAt == null ? Instant.now() : reportedAt)));
        }
        onceAGivenUpStatusIsRecorded.run();
    }

    /**
     * The wrapped model refused the start of a consumer this node started there, after the call that started it had
     * returned, and no longer has the subscription. The consumer is forgotten as a cancel forgets it, without a cancel
     * in the wrapped model, and its registration is given up, which gives the lease back. A forgotten consumer is never
     * registered again, so a node competes for a refused subscription only until its own start is refused. The handles
     * made for the consumer throw the refusal once the lease is given back, or once giving it back failed and was left to
     * a try. Called under the subscription's lock.
     * <p>
     * The id stays in use until giving the lease back has returned or thrown, so a subscribe of it meanwhile throws
     * {@link DuplicateSubscriptionIdException} at once rather than waiting for the lock this call holds, and the
     * unregister can't remove the lease such a subscribe would register.
     */
    private void forgetTheRefusedStart(SubscriptionIdAndSubscriberId key, StartRefusal startRefusal, UnsupportedStartAtException refused) {
        String subscriptionId = key.subscriptionId();
        pausedByTheUserBeforeAStartReturned.remove(subscriptionId);
        pausedByAStopOfTheWrappedModel.remove(key);
        mayRunWhileStopped.remove(key);
        forgetTheDeliveriesOf(subscriptionId);
        forgetKeepingTheIdUntilTheLeaseIsGivenBack(key, startRefusal, refused);
        boolean unregistered = true;
        try {
            unregisterOrAtLeastGiveUpTheLease(key);
        } catch (Throwable unregisterFailure) {
            // Logged with the refusal below. unregisterCompetingConsumer left a try that unregisters the consumer.
            unregistered = false;
            addSuppressed(refused, unregisterFailure);
        }
        freeTheIdAsGivenUp(key, startRefusal, refused);
        onceARefusedStartHasFreedTheId.run();
        startRefusal.refused(refused);
        log.error("The wrapped subscription model refused a subscription this node started, so the subscription id is free and {}. It said \"{}\". No node runs the subscription from a position the wrapped model refuses. Subscribe it again with the same id once the refusal is dealt with, at a start position the wrapped model accepts. A loss of the change stream's history is refused again at the same checkpoint (subscriberId={}, subscriptionId={})",
                unregistered ? "this node no longer competes for its lease" : "a later try unregisters this node from its lease", refused.getMessage(), key.subscriberId(), subscriptionId, refused);
    }

    private Subscription startWaitingConsumer(CompetingConsumer cc) {
        logDebug("Start CompetingConsumer that has previously been waiting (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), cc.getSubscriptionId());
        String subscriptionId = cc.getSubscriptionId();
        pausedByAStopOfTheWrappedModel.remove(cc.subscriptionIdAndSubscriberId);
        competingConsumers.put(SubscriptionIdAndSubscriberId.from(subscriptionId, cc.getSubscriberId()), cc.registerRunning());
        return giveTheLeaseBackIfItThrows(cc.subscriptionIdAndSubscriberId, cc.state, ((CompetingConsumerState.Waiting) cc.state)::startSubscription);
    }

    /**
     * Starts or resumes a consumer through the wrapped model while this node holds its lease, and gives the lease back
     * if the wrapped model throws. Holding on to it would leave the subscription with a lease nobody on this node
     * serves, and every other node locked out of it for as long as this node keeps refreshing.
     * <p>
     * The call can take effect before it throws. A consumer the wrapped model runs afterwards, and did not run before,
     * stays recorded as running and keeps the lease, since after giving the lease back it would go on delivering while
     * another node takes it. What the wrapped model ran before the call is not what the call started, such as a
     * subscription made there directly under the same id.
     * <p>
     * Otherwise {@code previous}, the state the consumer had before it was recorded as running, is put back first, so
     * a synchronous {@code onConsumeProhibited} out of giving the lease back finds nothing running to pause. The lease
     * is released, so the consumer stays a candidate and a later grant tries it again, also on a node with no other
     * node to take the subscription over. A waiting consumer is put back as waiting, which a grant starts. Any other is
     * put back as paused by the system, which a grant resumes, whoever paused it, since starting it again is what was
     * asked for. Put back as paused by the user, it would never compete for the
     * lease again. Put back as running, which is what a consumer the wrapped model does not run can be recorded as, a
     * grant would find nothing to do. Either way nothing would retry it.
     * <p>
     * A {@code stop()} that comes after the call, one that refused it included, pauses the consumer as by the user once
     * it is applied to it, as it would have paused it had the call run first.
     * <p>
     * A {@link CatchupCannotResumeException} for a position the catch-up no longer has the history back to is the
     * exception. The wrapped model throws it again for every later try
     * until the user acts, so a grant would only try it and give the lease back again, on this node and every other.
     * The consumer is held paused as by the user instead, its registration is given up, and the refusal is logged at
     * {@code ERROR}, see holdTheRefusedStartPaused.
     * <p>
     * The lease is given back before the warning is logged, so a single warning is logged with what the wrapped model
     * threw and any failure to give the lease back. A lease that could not be given back is warned about also when a
     * {@code stop()} overtook the call, and so is a failure to make the subscription paused in the wrapped model then.
     * What the wrapped model threw is thrown as it is. The call or try holding the consumer's lock doesn't warn about
     * it again, unless something was added to it since, such as the failure of another listener of the lease strategy.
     * A try still counts it as a failed try.
     */
    private Subscription giveTheLeaseBackIfItThrows(SubscriptionIdAndSubscriberId key, CompetingConsumerState previous, Supplier<Subscription> start) {
        // Asked inside the try, so an Error asking puts the consumer back and tries to give the lease back too
        boolean ranBefore = false;
        try {
            ranBefore = runsInTheWrappedModelBefore(key);
            return start.get();
        } catch (Throwable e) {
            // Nothing ran, so the consumer is put back as it was, unless shutdown() has forgotten it, and shutdown()
            // gives up the lease
            if (e instanceof ShutDownMeanwhile) {
                competingConsumers.computeIfPresent(key, (__, current) -> new CompetingConsumer(key, previous));
                throw e;
            }
            int suppressedBefore = e.getSuppressed().length;
            if (!ranBefore && runsInTheWrappedModel(key, e)) {
                log.warn("The wrapped subscription model threw while it started or resumed a subscription this node holds the lease for, but runs it, so the lease is kept (subscriberId={}, subscriptionId={})",
                        key.subscriberId(), key.subscriptionId(), e);
                warnedInThisCall(key, e);
                competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Running()));
                // Also tried again, for a wrapped model that could not say whether it runs the subscription
                reconcileLater(key, e);
                throw e;
            }
            if (HistoryLossMessages.isHistoryLost(e)) {
                holdTheRefusedStartPaused(key, previous, (CatchupCannotResumeException) e, true);
                throw e;
            }
            LaterStops laterStops = stopsAfter(key, e);
            if (previous instanceof CompetingConsumerState.Waiting waiting && laterStops.includeAny() && e instanceof StoppedMeanwhile && heldPausedInTheWrappedModel(key, waiting, e)) {
                competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Paused(false, laterStops)));
            } else if (previous instanceof CompetingConsumerState.Waiting waiting) {
                competingConsumers.put(key, new CompetingConsumer(key, waiting.meantToRunBefore(laterStops)));
            } else {
                competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Paused(false, laterStops)));
            }
            boolean givenBack = false;
            try {
                competingConsumerStrategy.releaseCompetingConsumer(key.subscriptionId(), key.subscriberId());
                givenBack = true;
            } catch (Throwable givingBackFailed) {
                addSuppressed(e, givingBackFailed);
                // A lease still held would never be granted again, so the consumer is tried again from here
                reconcileLater(key, givingBackFailed);
            }
            if (!(e instanceof StoppedMeanwhile)) {
                log.warn(givenBack
                                ? "The wrapped subscription model failed to start itself, or to start or resume a subscription this node holds the lease for, so the lease is given back (subscriberId={}, subscriptionId={})"
                                : "The wrapped subscription model failed to start itself, or to start or resume a subscription this node holds the lease for, and the lease could not be given back, so it is tried again (subscriberId={}, subscriptionId={})",
                        key.subscriberId(), key.subscriptionId(), e);
                warnedInThisCall(key, e);
            } else if (!givenBack) {
                log.warn("A stop() overtook the start or resume of a subscription this node holds the lease for, and the lease could not be given back, so it is tried again (subscriberId={}, subscriptionId={})",
                        key.subscriberId(), key.subscriptionId(), e);
            } else if (e.getSuppressed().length > suppressedBefore) {
                log.warn("A stop() overtook the start of a subscription this node holds the lease for, and the wrapped subscription model could not make it paused there, so the lease is given back (subscriberId={}, subscriptionId={})",
                        key.subscriberId(), key.subscriptionId(), e);
            } else {
                logDebug("A stop() overtook the start or resume of a subscription this node holds the lease for, so the lease is given back (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
            }
            throw e;
        }
    }

    /**
     * Whether the wrapped model holds a waiting consumer paused, once a {@code stop()} refused to start it for a call
     * that comes before that {@code stop()}. In that order the call would have made the subscription in the wrapped
     * model, and the {@code stop()} paused it there, so it is made there paused, as a subscribe while this model is
     * stopped makes it. False when the wrapped model cannot hold it paused, or fails to, and the consumer then stays
     * waiting, which the next grant makes it from.
     */
    private boolean heldPausedInTheWrappedModel(SubscriptionIdAndSubscriberId key, CompetingConsumerState.Waiting waiting, Throwable refused) {
        synchronized (wrappedModelStart) {
            if (shutDown) {
                return false;
            }
        }
        try {
            if (!isPausedInTheWrappedModel(key.subscriptionId())) {
                waiting.holdPaused();
            }
            return true;
        } catch (UnsupportedOperationException e) {
            logDebug("Wrapped model cannot hold the subscription paused, so it stays waiting (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
            return false;
        } catch (Throwable e) {
            addSuppressed(refused, e);
            return false;
        }
    }

    /**
     * Registers a waiting consumer with the strategy and starts it if that grants the lock there and then.
     * <p>
     * Registering can win the lock synchronously, and {@link #onConsumeGranted(String, String)} then starts
     * the consumer itself, but only on a change of status. A register that finds the lock already held gets no
     * callback, so the answer is read from the return value, and the state is re-read afterwards to see
     * whether the callback already acted on it.
     */
    private Subscription registerAndStartIfGranted(CompetingConsumer cc) {
        String subscriptionId = cc.getSubscriptionId();
        String subscriberId = cc.getSubscriberId();
        boolean acquiredLock = registerCompetingConsumer(subscriptionId, subscriberId);
        CompetingConsumer current = competingConsumers.get(cc.subscriptionIdAndSubscriberId);
        // hasLock as well, since a callback that failed to start the consumer left it waiting and gave the lease back
        if (acquiredLock && current != null && current.isWaiting() && hasLock(subscriptionId, subscriberId)) {
            return startWaitingConsumer(current);
        }
        return handleOf(cc.subscriptionIdAndSubscriberId, null);
    }

    // For a resume of a waiting consumer. A stop() that began while the register was under way comes after the resume,
    // so it pauses the consumer as by the user once the register returns without the lease, as in registerAsRunning.
    private Subscription registerWaitingAndStartIfGranted(CompetingConsumer cc) {
        SubscriptionIdAndSubscriberId key = cc.subscriptionIdAndSubscriberId;
        long stopsBeforeTheRegister;
        synchronized (wrappedModelStart) {
            stopsBeforeTheRegister = lastStopBegun;
        }
        Subscription subscription = registerAndStartIfGranted(cc);
        @Nullable LaterStops whileRegistering = stopsWhileRegistering(key, stopsBeforeTheRegister);
        if (whileRegistering != null) {
            competingConsumers.computeIfPresent(key, (__, current) -> current.state instanceof CompetingConsumerState.Waiting waiting
                    ? new CompetingConsumer(key, waiting.meantToRunBefore(whileRegistering))
                    : current);
        }
        return subscription;
    }

    void pauseConsumer(CompetingConsumer cc, boolean pausedByUser) {
        logDebug("Pausing CompetingConsumer (subscriberId={}, subscriptionId={}, pausedByUser={})", cc.getSubscriberId(), cc.getSubscriptionId(), pausedByUser);
        SubscriptionIdAndSubscriberId subscriptionIdAndSubscriberId = SubscriptionIdAndSubscriberId.from(cc);
        pausedByAStopOfTheWrappedModel.remove(subscriptionIdAndSubscriberId);
        competingConsumers.put(subscriptionIdAndSubscriberId, cc.registerPaused(pausedByUser));
    }

    private record SubscriptionIdAndSubscriberId(String subscriptionId, String subscriberId) {

        private static SubscriptionIdAndSubscriberId from(String subscriptionId, String subscriberId) {
            return new SubscriptionIdAndSubscriberId(subscriptionId, subscriberId);
        }

        private static SubscriptionIdAndSubscriberId from(CompetingConsumer cc) {
            return from(cc.getSubscriptionId(), cc.getSubscriberId());
        }
    }


    private record CompetingConsumer(SubscriptionIdAndSubscriberId subscriptionIdAndSubscriberId, CompetingConsumerState state) {

        boolean hasId(String subscriptionId, String subscriberId) {
            return hasSubscriptionId(subscriptionId) && Objects.equals(getSubscriberId(), subscriberId);
        }

        boolean hasSubscriptionId(String subscriptionId) {
            return Objects.equals(getSubscriptionId(), subscriptionId);
        }

        boolean isPaused() {
            return state instanceof CompetingConsumerState.Paused || state instanceof CompetingConsumerState.PausedWhileWaiting;
        }

        boolean isRunning() {
            return state instanceof CompetingConsumerState.Running;
        }

        boolean isWaiting() {
            return state instanceof CompetingConsumerState.Waiting;
        }

        boolean isPausedWhileWaiting() {
            return state instanceof CompetingConsumerState.PausedWhileWaiting;
        }

        boolean isPausedByTheLossOfItsLease() {
            return state instanceof CompetingConsumerState.Paused paused && !paused.pausedByUser;
        }

        // A call that comes before the stop() meant to run this consumer, and did not
        boolean isMeantToRunBefore(Lifecycle stop) {
            @Nullable LaterStops laterStops = null;
            if (state instanceof CompetingConsumerState.Paused paused) {
                laterStops = paused.laterStops;
            } else if (state instanceof CompetingConsumerState.Waiting waiting) {
                laterStops = waiting.laterStops;
            }
            return laterStops != null && laterStops.include(stop);
        }

        // The same consumer, which a stop() numbered above stop no longer pauses as by the user
        CompetingConsumer meantToRunBeforeStopsUpTo(long stop) {
            if (state instanceof CompetingConsumerState.Paused paused && paused.laterStops != null) {
                return new CompetingConsumer(subscriptionIdAndSubscriberId, new CompetingConsumerState.Paused(paused.pausedByUser, paused.laterStops.upToStop(stop)));
            } else if (state instanceof CompetingConsumerState.Waiting waiting && waiting.laterStops != null) {
                return new CompetingConsumer(subscriptionIdAndSubscriberId, waiting.meantToRunBefore(waiting.laterStops.upToStop(stop)));
            }
            return this;
        }

        boolean isPausedFor(String subscriptionId) {
            return isPaused() && hasSubscriptionId(subscriptionId);
        }

        String getSubscriptionId() {
            return subscriptionIdAndSubscriberId.subscriptionId;
        }

        String getSubscriberId() {
            return subscriptionIdAndSubscriberId.subscriberId;
        }

        CompetingConsumer registerRunning() {
            return new CompetingConsumer(subscriptionIdAndSubscriberId, new CompetingConsumerState.Running());
        }

        CompetingConsumer registerPaused(boolean pausedByUser) {
            return new CompetingConsumer(subscriptionIdAndSubscriberId, new CompetingConsumerState.Paused(pausedByUser));
        }

        // Only for a currently-Waiting consumer. The Waiting is kept rather than discarded, because it holds
        // the start supplier that is the only way to bring this consumer up. It never subscribed, so there is
        // nothing for delegate.resumeSubscription to resume.
        CompetingConsumer registerPausedWhileWaiting() {
            return new CompetingConsumer(subscriptionIdAndSubscriberId, new CompetingConsumerState.PausedWhileWaiting((CompetingConsumerState.Waiting) state));
        }

        // Only for a currently-PausedWhileWaiting consumer. Restores the Waiting it was paused from, supplier
        // intact. A resume records the consumer anew, so the stop() calls that an earlier failed call left on it are
        // dropped.
        CompetingConsumer restoreWaiting() {
            CompetingConsumerState.Waiting waiting = ((CompetingConsumerState.PausedWhileWaiting) state).waiting;
            return new CompetingConsumer(subscriptionIdAndSubscriberId, new CompetingConsumerState.Waiting(waiting.supplier, waiting.pausedSupplier, waiting.madeInTheWrappedModel));
        }
    }

    sealed interface CompetingConsumerState {

        final class Running implements CompetingConsumerState {
        }

        final class Waiting implements CompetingConsumerState {
            private final Supplier<Subscription> supplier;
            private final Supplier<Subscription> pausedSupplier;
            // Set once the wrapped model has made the subscription for this consumer
            private final AtomicBoolean madeInTheWrappedModel;
            private final @Nullable LaterStops laterStops;

            Waiting(Supplier<Subscription> supplier, Supplier<Subscription> pausedSupplier, AtomicBoolean madeInTheWrappedModel) {
                this(supplier, pausedSupplier, madeInTheWrappedModel, null);
            }

            private Waiting(Supplier<Subscription> supplier, Supplier<Subscription> pausedSupplier, AtomicBoolean madeInTheWrappedModel, @Nullable LaterStops laterStops) {
                this.supplier = supplier;
                this.pausedSupplier = pausedSupplier;
                this.madeInTheWrappedModel = madeInTheWrappedModel;
                this.laterStops = laterStops;
            }

            // The same consumer, which those stop() calls pause as by the user
            private Waiting meantToRunBefore(LaterStops laterStops) {
                return new Waiting(supplier, pausedSupplier, madeInTheWrappedModel, laterStops);
            }

            private boolean madeInTheWrappedModel() {
                return madeInTheWrappedModel.get();
            }

            private Subscription startSubscription() {
                return supplier.get();
            }

            // Makes the subscription in the wrapped model held paused there
            private void holdPaused() {
                pausedSupplier.get();
            }
        }

        final class Paused implements CompetingConsumerState {
            private final boolean pausedByUser;
            private final @Nullable LaterStops laterStops;

            Paused(boolean pausedByUser) {
                this(pausedByUser, null);
            }

            private Paused(boolean pausedByUser, @Nullable LaterStops laterStops) {
                this.pausedByUser = pausedByUser;
                this.laterStops = laterStops;
            }
        }

        final class PausedWhileWaiting implements CompetingConsumerState {
            private final Waiting waiting;

            PausedWhileWaiting(Waiting waiting) {
                this.waiting = waiting;
            }
        }
    }

    // Keyed by consumer, the give-up that waits for the deliveries the wrapped model admitted before the pause or
    // stop. Compared by reference, so a drain that ends after a resume and a second pause gives up nothing. While one is
    // pending a try keeps the registration, and with it the lease, see nextCallToStopCompeting. With a strategy that
    // stops taking the consumer's lease meanwhile it is kept until the drain ends, see stopsAcquiringPerConsumer. With
    // any other strategy it is kept until the lease is lost and not acquired again, since kept after that it would let
    // the strategy acquire the lease again and renew it for a consumer that delivers nothing. A resume drops it.
    private final ConcurrentMap<SubscriptionIdAndSubscriberId, PendingGiveUp> pendingGiveUps = new ConcurrentHashMap<>();
    private volatile Duration giveUpOverdueAfter = GIVE_UP_OVERDUE_AFTER;

    private static final class PendingGiveUp {
        private final CompletableFuture<Void> drained;
        private final long since = System.nanoTime();
        // Set by a prohibition. With a strategy that cannot stop taking the consumer's lease, the try that comes after
        // it gives the lease up only if it finds the lease still lost, since a lease acquired again meanwhile keeps
        // another node from taking over while the deliveries run
        private volatile boolean leaseLost;

        private PendingGiveUp(CompletableFuture<Void> drained) {
            this.drained = drained;
        }
    }

    // Package-private for the test of the warning about a give-up still pending. Not public, and not part of this
    // model's contract.
    void warnAboutAPendingGiveUpAfter(Duration overdueAfter) {
        this.giveUpOverdueAfter = requireNonNull(overdueAfter, "overdueAfter cannot be null");
    }

    // Gives up the lease, by unregistering or releasing, once no delivery the wrapped model admitted before its pause or
    // stop returned is still running, so no other node delivers an event this node is still handling or storing the
    // position of. Called once that pause or stop has returned. It never waits. When the wrapped model cannot tell, or
    // nothing is running, it gives up at once, as before. Otherwise a try gives up once the drain ends, on a thread of
    // its own, since the drain ends on the thread delivering, and only if the consumer still does not compete then. A
    // pending give-up keeps the lease however long the delivery runs, with a warning every giveUpOverdueAfter.
    private void giveUpOnceDrained(SubscriptionIdAndSubscriberId key, Runnable giveUp) {
        giveUpOnceDrained(key, giveUp, () -> reconcileLater(key, true));
    }

    private void giveUpOnceDrained(SubscriptionIdAndSubscriberId key, Runnable giveUp, Runnable onceDrained) {
        @Nullable CompletableFuture<Void> drained = unfinishedDeliveries(key.subscriptionId());
        if (drained == null || !holdsTheLeaseAsFarAsKnown(key)) {
            pendingGiveUps.remove(key);
            giveUp.run();
            return;
        }
        logDebug("CompetingConsumer gives up its lease once the deliveries running in the wrapped model have ended (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
        // Before the give-up is pending, so a refresh in between takes back no lease this node has lost. One that kept
        // the lease before the stop counts as held, and a granted lock is kept until the drain ends, see handBackGrantedLock
        stopAcquiringTheLease(key);
        PendingGiveUp pending = new PendingGiveUp(drained);
        pendingGiveUps.put(key, pending);
        warnOnceOverdue(key, pending);
        drained.whenComplete((__, ___) -> {
            if (pendingGiveUps.remove(key, pending) && !shutDown) {
                startAThreadOfItsOwn("occurrent-competing-consumer-give-up-" + key.subscriptionId(), onceDrained);
            }
        });
    }

    // Completes once the deliveries the wrapped model runs for the subscription have ended. Null when none runs, or when
    // the wrapped model cannot tell
    private @Nullable CompletableFuture<Void> unfinishedDeliveries(String subscriptionId) {
        @Nullable CompletableFuture<Void> drained = delegate instanceof DrainingSubscriptions draining ? draining.drained(subscriptionId).orElse(null) : null;
        return drained == null || drained.isDone() ? null : drained;
    }

    // Runs once the deliveries that held back the give-up of a waiting consumer have ended. While the consumer still
    // competes the strategy may take its lease again, and the try starts the consumer if this node still holds the lease.
    // A give-up that a later pause left pending keeps the lease acquisition stopped
    private void competeAgainOnceDrained(SubscriptionIdAndSubscriberId key) {
        synchronized (this) {
            if (!shutDown && !pendingGiveUps.containsKey(key) && competesNow(key)) {
                resumeAcquiringTheLease(key);
            }
        }
        reconcileLater(key, true);
    }

    // With a strategy that can stop taking the lease of one consumer, the registration a pending give-up keeps renews a
    // lease this node holds and takes none it has lost, so the give-up keeps the registration until the drain ends,
    // whatever hasLock answers. Both MongoDB strategies answer hasLock no while their listeners have not all heard of a
    // lost lease, also once they hold a newer one, and unregistering then would give that lease to another node while
    // the deliveries still run. The unregister that ends the give-up, or a resume, lets the strategy take it again.
    private boolean stopsAcquiringPerConsumer() {
        return competingConsumerStrategy instanceof StoppableSubscriptionLeaseAcquisition;
    }

    private void stopAcquiringTheLease(SubscriptionIdAndSubscriberId key) {
        if (competingConsumerStrategy instanceof StoppableSubscriptionLeaseAcquisition stoppable) {
            stoppable.stopAcquiringLease(key.subscriptionId(), key.subscriberId());
        }
    }

    private void resumeAcquiringTheLease(SubscriptionIdAndSubscriberId key) {
        if (competingConsumerStrategy instanceof StoppableSubscriptionLeaseAcquisition stoppable) {
            stoppable.resumeAcquiringLease(key.subscriptionId(), key.subscriberId());
        }
    }

    // With any other strategy a registration kept for a consumer that holds no lease could only acquire one, so the
    // give-up goes at once once hasLock answers no. When the strategy cannot tell, the lease is taken as held, so the
    // give-up waits as it would anyway
    private boolean holdsTheLeaseAsFarAsKnown(SubscriptionIdAndSubscriberId key) {
        if (stopsAcquiringPerConsumer()) {
            return true;
        }
        try {
            return hasLock(key.subscriptionId(), key.subscriberId());
        } catch (RuntimeException e) {
            logDebug("Could not find out whether CompetingConsumer holds its lease, so its give-up waits for its deliveries (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId());
            return true;
        }
    }

    // Recorded before the callback looks for the subscription's lock, so a try that the callback leaves it to, or one
    // already under way, sees it. With no give-up pending yet, such as during the pause that records one, the give-up
    // asks the strategy itself, see giveUpOnceDrained
    private void markTheLeaseLostWhileAGiveUpWaits(SubscriptionIdAndSubscriberId key) {
        @Nullable PendingGiveUp pending = pendingGiveUps.get(key);
        if (pending != null) {
            pending.leaseLost = true;
        }
    }

    // Under the subscription's lock. True when the consumer had a give-up pending, does not compete and still has no
    // lease as far as known, which then unregisters it, since the lease it waited to give up is gone. A lease the
    // strategy has acquired again is kept until the deliveries the give-up waits for end, so no other node takes over
    // while they run
    private boolean giveUpALostLeaseAtOnce(SubscriptionIdAndSubscriberId key) {
        @Nullable PendingGiveUp pending = pendingGiveUps.get(key);
        if (pending == null || competesNow(key) || holdsTheLeaseAsFarAsKnown(key) || !pendingGiveUps.remove(key, pending)) {
            return false;
        }
        unregisterOrAtLeastGiveUpTheLease(key);
        return true;
    }

    private void warnOnceOverdue(SubscriptionIdAndSubscriberId key, PendingGiveUp pending) {
        Duration overdueAfter = giveUpOverdueAfter;
        CompletableFuture.delayedExecutor(overdueAfter.toNanos(), TimeUnit.NANOSECONDS, Runnable::run).execute(() -> {
            if (pendingGiveUps.get(key) == pending && !shutDown) {
                // A resume keeps the lease, and the entry stays until the delivery ends, so there is nothing to warn
                // about while the consumer competes
                if (!competesNow(key)) {
                    log.warn("CompetingConsumer still holds its lease {} after it was paused or stopped, since a delivery in the wrapped model has not ended. It gives up the lease once that delivery ends (subscriberId={}, subscriptionId={})",
                            Duration.ofNanos(System.nanoTime() - pending.since), key.subscriberId(), key.subscriptionId());
                }
                warnOnceOverdue(key, pending);
            }
        });
    }

    private void unregisterCompetingConsumer(CompetingConsumer cc, Consumer<CompetingConsumer> and) {
        logDebug("Unregistering CompetingConsumer (subscriberId={}, subscriptionId={})", cc.getSubscriberId(), cc.getSubscriptionId());
        and.accept(cc);
        unregisterCompetingConsumer(cc.getSubscriptionId(), cc.getSubscriberId());
    }

    // Every register and unregister goes through these two, so the registrations recorded here follow the strategy.
    // After one that throws the registration is unknown, and the consumer is tried again.
    private boolean registerCompetingConsumer(String subscriptionId, String subscriberId) {
        logDebug("Registering CompetingConsumer (subscriberId={}, subscriptionId={})", subscriberId, subscriptionId);
        SubscriptionIdAndSubscriberId key = SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId);
        registrations.put(key, false);
        final boolean acquired;
        try {
            acquired = competingConsumerStrategy.registerCompetingConsumer(subscriptionId, subscriberId);
        } catch (Throwable e) {
            reconcileLater(key, e);
            throw e;
        }
        if (shutDown) {
            // shutdown() does not wait for a register, and may have given up the leases before this register returned
            giveUpALeaseTakenAfterShutdownBegan(key);
            return false;
        }
        registrations.put(key, true);
        return acquired;
    }

    // One attempt, as shutdown() makes for every other lease. One not given up expires after the lease time. An Error
    // is thrown once the registration is forgotten.
    private void giveUpALeaseTakenAfterShutdownBegan(SubscriptionIdAndSubscriberId key) {
        @Nullable Error error = null;
        try {
            competingConsumerStrategy.unregisterCompetingConsumer(key.subscriptionId(), key.subscriberId());
        } catch (Throwable e) {
            log.warn("Could not give up the lease of CompetingConsumer registered while this model was shut down, so it expires after the lease time (subscriberId={}, subscriptionId={})", key.subscriberId(), key.subscriptionId(), e);
            if (e instanceof Error thrown) {
                error = thrown;
            }
        } finally {
            registrations.remove(key);
        }
        if (error != null) {
            throw error;
        }
    }

    private void unregisterCompetingConsumer(String subscriptionId, String subscriberId) {
        SubscriptionIdAndSubscriberId key = SubscriptionIdAndSubscriberId.from(subscriptionId, subscriberId);
        registrations.put(key, false);
        try {
            competingConsumerStrategy.unregisterCompetingConsumer(subscriptionId, subscriberId);
        } catch (Throwable e) {
            reconcileLater(key, e);
            throw e;
        }
        registrations.remove(key);
    }

    /**
     * Records the consumer as running, registers it, and records it as paused by the system if registering did not win
     * the lock. The consumer stays registered, so the grant that comes once the lease is free resumes it. Recorded as
     * paused by the user instead, as a consumer {@link #stop()} paused is, that grant would hand the lease back and the
     * consumer would never compete for it again.
     * <p>
     * The order matters. Registering can be granted the lock there and then, and {@link #onConsumeGranted(String, String)}
     * resumes a paused consumer itself, so a consumer still recorded as paused when registration is granted is resumed
     * once by that callback and once by the caller here, and the second resume finds the delegate already running.
     * Recording it as running first leaves the callback nothing to do.
     * <p>
     * Only for a paused consumer. A waiting one has to stay waiting across the call, because that is what makes
     * {@code onConsumeGranted} subscribe it.
     * <p>
     * A register that throws, an {@link Error} included, records the consumer as paused by the system, which competes,
     * so the registration is tried again. Left recorded as running, no grant would ever come for a consumer the
     * strategy never registered, and a start(..) tried again would find it running and do nothing.
     */
    private boolean registerAsRunning(CompetingConsumer competingConsumer) {
        SubscriptionIdAndSubscriberId key = competingConsumer.subscriptionIdAndSubscriberId;
        putOutOfTheHold(competingConsumer.registerRunning());
        final boolean acquired;
        final long stopsBeforeTheRegister;
        synchronized (wrappedModelStart) {
            stopsBeforeTheRegister = lastStopBegun;
        }
        resumedOnceRegistered.add(key);
        try {
            acquired = registerCompetingConsumer(key.subscriptionId(), key.subscriberId());
        } catch (Throwable e) {
            competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Paused(false, stopsAfter(key, e))));
            throw e;
        } finally {
            resumedOnceRegistered.remove(key);
        }
        if (!acquired) {
            // A stop() that began while the register was under way comes after it, as it would have had the register
            // won the lock before another node took it, so it pauses the consumer as by the user. One that began
            // before the register is one the strategy answered after, so it finds the consumer paused by the system.
            competingConsumers.put(key, new CompetingConsumer(key, new CompetingConsumerState.Paused(false, stopsWhileRegistering(key, stopsBeforeTheRegister))));
        }
        return acquired;
    }

    private boolean hasLock(String subscriptionId, String subscriberId) {
        return competingConsumerStrategy.hasLock(subscriptionId, subscriberId);
    }

    // A resume ends a hold after a refusal where it moves the consumer out of the pause the hold put it in, and not
    // before, so a resume that throws first or waits keeps the refusal as the failure. Under the monitor the status is
    // read under, so a status never sees the pause without the hold.
    private synchronized void putOutOfTheHold(CompetingConsumer resumed) {
        competingConsumers.put(resumed.subscriptionIdAndSubscriberId, resumed);
        heldAfterARefusal.remove(resumed.subscriptionIdAndSubscriberId);
    }

    /**
     * Uniqueness is scoped to this instance, and only to this instance. Several instances subscribing to one
     * subscription id is the competing consumer pattern itself, and the strategy is what coordinates them. Several
     * subscriptions for one id <i>inside</i> one instance is a different thing, and nothing here can express it:
     * {@link #cancelSubscription(String)}, {@link #pauseSubscription(String)} and {@link #resumeSubscription(String)}
     * all resolve by subscription id alone, so the second one would be unreachable through every one of them, and both
     * would be sharing the single delegate that refuses a duplicate id in its own right.
     * <p>
     * Both collections count, because a subscription whose start position opted out of competing consumption occupies
     * the id just as much as a competing one does.
     */
    // A subscription id is unique per model instance, so an id neither collection here holds is unknown to this
    // model, whatever the delegate may separately know about it.
    private void requireKnown(String subscriptionId) {
        if (!isSubscriptionIdInUse(subscriptionId)) {
            throw new UnknownSubscriptionException(subscriptionId);
        }
    }

    private boolean isSubscriptionIdInUse(String subscriptionId) {
        return nonCompetingConsumersSubscriptions.contains(subscriptionId)
                || findFirstCompetingConsumerMatching(cc -> cc.hasSubscriptionId(subscriptionId)).isPresent();
    }

    private Optional<CompetingConsumer> findFirstCompetingConsumerMatching(Predicate<CompetingConsumer> predicate) {
        return findCompetingConsumersMatching(predicate).findFirst();
    }

    private Stream<CompetingConsumer> findCompetingConsumersMatching(Predicate<CompetingConsumer> predicate) {
        return competingConsumers.values().stream().filter(predicate);
    }

    private static void logDebug(String message, Object... params) {
        if (log.isDebugEnabled()) {
            log.debug(message, params);
        }
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", CompetingConsumerSubscriptionModel.class.getSimpleName() + "[", "]")
                .add("delegate=" + delegate)
                .add("competingConsumerStrategy=" + competingConsumerStrategy)
                .add("competingConsumers=" + competingConsumers)
                .add("nonCompetingConsumersSubscriptions=" + nonCompetingConsumersSubscriptions)
                .toString();
    }
}