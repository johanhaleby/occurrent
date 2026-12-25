# 198. A competing consumer gives up its lease once its delivery has ended

Date: 2026-12-23

## Status

Accepted. Amends [ADR 139](0139-a-node-that-gave-up-a-lease-writes-with-the-token-it-held.md), which shipped in 0.34.0
and is therefore corrected by reference rather than edited. Resolves
[#1513](https://github.com/johanhaleby/occurrent/issues/1513).

## Context

ADR 139 says a handler that started while this node held the lease can still be running after the node gave the lease
up, and lets the fence refuse that handler's late checkpoint write. The fence protects the checkpoint, and it can't stop
the handler from running on two nodes at once.

`CompetingConsumerSubscriptionModel` gave up the lease of a subscription right after the wrapped model's
`pauseSubscription` or `stop()` returned. `NativeMongoSubscriptionModel` and `SpringMongoSubscriptionModel` return from
both after waiting at most 1 second for the running action, and `DurableSubscriptionModel` stores the checkpoint after
the action. An action that ran for 3 seconds therefore lost its lease after 1 second. Another node got the lease,
resumed from the checkpoint before the event, and ran the same action for the same event while the first node was still
in it. A checkpoint save that stalled past the second had the same effect, and a pause called from inside the action
gave the lease up at once, before the action had returned. `shutdown()` gave up every lease after the wrapped model's
shutdown, whether or not an action was still running.

Counting running actions in the competing consumer doesn't fix it, because it wraps only the user's action, and the
checkpoint save of `DurableSubscriptionModel` runs after that wrapper has returned.

## Decision

**A voluntary give-up of a lease waits, without blocking the caller, until the wrapped model has finished delivering
the events it admitted before the pause or stop.**

The internal capability `DrainingSubscriptions` has one method, `drained(subscriptionId)`, which returns a future that
completes once no delivery of that subscription admitted before the call is still running. For the MongoDB models a
delivery is the action, its retries, the checkpoint save of a wrapping `DurableSubscriptionModel` and the quiet position
write, which all run on the delivering thread. Empty means the model can't tell. The call never blocks, and on the
delivering thread the future completes once that delivery has ended. `DurableSubscriptionModel` and the blocking
catch-up models answer for the model they wrap. The drain of a catch-up also covers each event its replay let through
to the action, from any replay of the subscription, a parked one and one another replay took over included. Such an
event counts until its action and the catch-up checkpoint save after it have ended. The competing consumer only asks the model it wraps directly,
so every wrapper keeps its own bookkeeping.

After a user pause, a stop, or a try that gives up the lease of a consumer that no longer competes, the competing
consumer asks for the drain. An empty or completed drain gives the lease up at once. Otherwise it records a give-up
token for the consumer, keeps the registration and the lease, and returns. When the drain completes, a try on a thread
of its own gives the lease up, provided the token is still the one recorded and the consumer still doesn't compete. A
resume before then keeps the lease, and a later pause records a new token, so a drain that ends late can't give up the
lease of the second pause. Neither the pause nor the stop waits under the subscription's lock or on the lease
strategy's notification thread, so a slow action holds up no other subscription.

There is no time limit. A give-up still pending after 10 seconds logs a WARN, again every 10 seconds, and the lease keeps
being renewed. A resume ends the warnings. Giving it up at a limit would let another node run the same event while this
node's slow action is still running, which is the defect this fixes.

`shutdown()` asks for the drains before it shuts the wrapped model down and waits for them at most 5 seconds from there.
A lease strategy that implements the internal `StoppableLeaseAcquisition`, as the MongoDB lease strategies do, is only
stopped from taking new leases at first and shut down once that wait is over, so it goes on renewing the leases this
node holds while an action or a checkpoint save still runs. Any other strategy is shut down before the wait, as in
0.34.0, since its `hasLock` or register may wait for that. A subscription still delivering after that keeps its lease
document, which is no longer renewed and expires after the lease time, and its checkpoint is left as it is. Its late writes are refused by the fence of ADR 139 once another node has written.

A system pause after the strategy prohibited the consumer still releases at once. The strategy prohibits once the lease
is lost or may have expired, so another node can already hold it and keeping it would protect nothing.

A consumer whose give-up is pending stays registered, so a strategy left to itself could take a lost lease back for it
and renew it while its action is blocked. A lease strategy that implements the internal
`StoppableSubscriptionLeaseAcquisition`, as the MongoDB lease strategies do, is told to stop taking the lease of that
consumer when the give-up is recorded. It goes on renewing a lease this node holds and takes none it doesn't hold. The
unregister once the drain has ended ends the stop, and so does a resume or a `start(false)` that makes the consumer
compete again. Recording the stop waits for no MongoDB call. A refresh round that is taking the lease when the stop is
recorded looks for the stop before each attempt, and an attempt after the stop only extends a lease that already names
the consumer. The round keeps a lease an earlier attempt got, and the unregister gives it up once the drain has ended.
MongoDB may have granted that lease before the stop was recorded, while the delivery still ran, so giving it up at once
would let another node deliver the same events.

With such a strategy the model keeps the registration until the drain has ended, whatever `hasLock` answers. Both
MongoDB lease strategies answer `false` while their listeners haven't all been told of a lost lease, also when they
already hold a newer lease, and unregistering on that answer gave the newer lease to another node while the delivery
still ran.

With any other strategy the model unregisters a consumer whose give-up is pending once `hasLock` answers `false`, at the
pause or after a prohibition, so the strategy can't take the lease back for it. If the strategy has acquired the lease
again by the time the model acts, the consumer keeps it until the delivery has ended.

A cancel gives the lease up at once, since it removes the subscription.

## Consequences

`pauseSubscription` and `stop()` return as fast as before, and the lease moves a little later, once the delivery has
ended. An action that never returns keeps its lease for as long as the node runs.

A node only gives up its lease this way once it runs 0.35.0, since it is the node giving the lease up that waits.

Over a wrapped model that doesn't implement `DrainingSubscriptions`, a pause, a stop or a shutdown gives the lease up
once the wrapped model's pause, stop or shutdown has returned, as in 0.34.0, so a slow action there can still run on two
nodes at once.
