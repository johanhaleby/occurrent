# Runbook: a quarantined saga instance

## Who this is for

You run a saga on 0.34.0 or later, an instance of it has stopped, and you want to know what it stopped on and what to
do with it. The `SagaStatus.QUARANTINED` state is new in 0.34.0, so nothing before that release can produce one.

If you are deciding whether to keep quarantine on, and how to upgrade a cluster from 0.34.0, that question is in
[Upgrading to 0.35.0](../migration/upgrading-to-0.35.0.md#a-quarantined-saga-instance-can-be-released-and-quarantine-is-on-by-default).
[Section 8 of Upgrading to 0.34.0](../migration/upgrading-to-0.34.0.md#8-a-saga-instance-that-keeps-failing-can-be-quarantined-and-four-saga-types-change-with-it)
covers the two cases where a saga never quarantines anything. This runbook starts from the point where you already
have one.

## Why an instance stops

Each saga gets one subscription, and that subscription delivers the events for all of its instances. When handling an event for one instance
throws, the executor rethrows, and on a subscription model that offers the event again the instance tries again. Usually that is
the instance's `evolve`, its `react`, or its command dispatcher, and it can also be the read that loads the instance,
which is how an instance whose state no longer decodes ends up here. Up to 0.33.0 that went on without limit.

What the failing event holds up in the meantime is decided by whatever feeds the subscription, and the javadoc on
`SagaStatus.QUARANTINED` says what that can be.

Quarantine is off by default in 0.34.0, so there an instance can only be quarantined if you turned it on, with
`SagaRunnerConfig.withQuarantineAfter(..)` or `occurrent.saga.quarantine-after` on the annotation path. From 0.35.0 it
is on by default, after 5 minutes, and `SagaRunnerConfig.disableQuarantine()` or
`occurrent.saga.quarantine-enabled=false` turns it off. With quarantine on, the executor times how long the event it is
failing on has been failing. Once that reaches the budget, the instance can move to
`SagaStatus.QUARANTINED`, and when it does the executor stops rethrowing.

Reaching the budget is not enough on its own. The javadoc on `SagaStatus.QUARANTINED` lists what else has to hold, so
an instance past its budget can still be `ACTIVE`. Read its status rather than working it out from the time.

A quarantined instance applies no further events and fires no timers, and its redelivery watermarks stop moving, so
nothing it skipped is recorded as handled. The subscription still delivers those events, and the runner still reads
the instance before skipping each one, which step 6 comes back to.

From 0.35.0 the runner also records the key and the event of the inputs it skips, in the order they arrive, as a
record of its own outside the instance's document, and step 5 releases the instance by replaying them. In 0.34.0 nothing brings an instance out of quarantine, and deleting it in
step 6 is the only ending.

### When no instance stopped at all

One thing that looks like a stuck instance is not one. The saga reads the CloudEvent and asks its id extractor which
instance the event belongs to before anything else happens, so a converter or an id extractor that throws gives the
runner no instance to stop. The runner never lets the subscription past that event, whatever the budget. An event the saga cannot route may still belong to an
instance, and once the subscription moved past it the next event for that instance would mark the instance as having
handled it, so it could not be fed to the saga again.

Nothing is written for it, so `findByStatus(QUARANTINED, ..)` does not list it and the rest of this runbook does not
apply. What you get is a `WARN` from `SagaExecution` on the first failure and an `ERROR` once per interval after that,
each saying the saga could not work out which instance the event belongs to and logging what stopped it. That interval
is the quarantine budget when one is configured, and a fixed five minutes when it is not, so this `ERROR` still
fires for a saga with quarantine off, for as long as each offer of the event comes within twice that interval of the
one before. A model that
offers it further apart gets a `WARN` on every offer, because the saga forgets an event it hasn't been offered for
that long. A model that does not offer a refused delivery again gets only the first `WARN`, and `DeliveryFailurePolicy` is where a broker source's choice is configured. The event is named by its
redelivery key when it has one, and otherwise by its CloudEvent
id and `source` attribute, which stay the same from one delivery of it to the next. Where the event is offered again, repair the
converter or the id extractor and the saga applies it in the order it was written, with nothing to feed to it again.

`OutOfMemoryError` is the other thing that never quarantines. It says the JVM ran out of heap while some instance held
the thread rather than anything about that instance, so it is rethrown and the instance keeps its state. Every other
failure counts, including an `Error`, so a recursive `evolve` raising `StackOverflowError` quarantines like any other
failure does.

## How you find out

Three log lines from `org.occurrent.dsl.saga.blocking.SagaExecution`, a fourth when the runner cannot record a
failure because the instance kept changing, and an `ERROR` when the store can't take the failure record at all, all naming the saga's subscription id and the instance's saga id, and all logging the exception with its
stack trace. There is no metric and no health indicator for any of this, in 0.34.0 or 0.35.0.

The first `WARN` says the instance failed on an event and leaves it to whatever feeds the subscription whether the
event is offered again. The duration in that line is the budget it has to exhaust, not how long it has been failing so far.

That line does not repeat for every redelivery. The runner only logs it when it writes a failure record, and the same
input failing again inside the budget records nothing new, so the redeliveries after the first are silent. The one
exception is a record that doesn't list the event as pending, one written before 0.35.0 or one the store couldn't take
in full, where the first redelivery the store can list the event on logs the line once more. A different input
failing writes a record and logs again. When that write loses a compare-and-set to something else touching the
instance, the runner reads the instance again and writes again, up to `SagaRunnerConfig.maxCasAttempts()` times. Only
when every attempt loses does it give up, and it then logs the fourth line, a `WARN` saying it could not record the
failure because the instance kept changing. The exception goes back to whatever feeds the subscription, and the next
failure of the event tries again.

So silence after that first line tells you nothing on its own. The instance may still be failing on the same event, or
a later delivery may have succeeded and cleared the record, which the runner does without logging anything. Read the
instance's status with step 1 rather than reading the quiet either way.

When an instance is quarantined, the same logger logs an `ERROR` saying it is now `QUARANTINED`. That line is the one
to alert on. It names two durations, how long the event had been failing and then the budget, in that order.

Alert on the `ERROR` saying the instance "could not record the failure" too. The runner logs it when the store can't
write the instance with the failure recorded, even with no failure message, as the section on writes that don't fit
below describes. Nothing is written, so the instance stays `ACTIVE`, isn't quarantined on that event while the store
can't take that write, and doesn't appear in step 1. The line names the event, and repeats at most once per quarantine
budget for that event, however often it's offered again. Another event of the instance that fails the same way gets a
line of its own.

A release in step 5 logs lines of its own from the same logger. The one to alert on is an `ERROR` saying the instance
is `QUARANTINED` again, and step 5 lists the others.

The third line is a `WARN` for one of the ways an instance past its budget is not quarantined, where the subscription
could not confirm it still holds the failing event. That instance stays `ACTIVE`, so it does not appear in step 1,
and this line is the only log line that says so.

The other ways log no quarantine line. When the store read or write behind it throws, none appears. A quarantine write
that loses a compare-and-set to another writer is worked out again from what is stored and tried again, up to
`SagaRunnerConfig.maxCasAttempts()` times, so the quarantine line appears if a later attempt quarantines the instance.
When every attempt loses, the runner logs the fourth line instead. Read the instance's status with step 1 or step 2
rather than working it out from the time or from which lines you saw.

That refusal is not final. The runner asks the subscription again on every redelivery, so a check that failed because
a store was briefly unreachable can succeed later, and the same instance can be quarantined then. That recovery needs a later
delivery to the instance, which for the event it stopped on means the subscription model offering that event again.
Keep looking for it in step 1 rather than treating this warning as the end of the story.

That third line is not logged on every redelivery. The runner holds the instance's id in memory and logs it once per
run of refusals, so it says nothing on the redeliveries that follow. It says it again after any event that instance
handles successfully, and again after a restart, since that memory does not survive one. An alert on it should
therefore neither expect one line per redelivery nor treat a second line as a second instance.

The elapsed duration is how long the named event has been failing, measured from when it first failed. Each failing
event keeps its own clock, so an instance where two events fail in turn renames the record to whichever event failed
last, with that event's own instant.

## The sequence

Steps are all marked **[you]**, since there is no tool for this. Nothing in steps 1 through 3 writes to the store,
and steps 5 and 6 are the ones that change it.

### 1. [you] List the quarantined instances

`SagaInstances` is the read-only view over one saga's instances. On the Spring stack the `@Saga` registrar publishes
one per saga under the bean name `sagaInstances-<id>`. Running a saga programmatically, `SagaSubscription.instances()`
hands you the same thing.

```java
SagaInstances instances = applicationContext.getBean("sagaInstances-order-fulfilment", SagaInstances.class);
List<SagaInstance> quarantined = instances.findByStatus(SagaStatus.QUARANTINED, Instant.now(), 100);
```

Three things about that query. `Instant.now()` as the second argument means every instance in the status, and passing
`Instant.now().minus(threshold)` instead restricts it to the ones that have not been updated for longer than
`threshold`. The results come back least recently updated first, so the instance that has been stopped the longest is
first. And the third argument is a bound rather than a page, with no cursor behind it, so a saga with more quarantined
instances than that needs a higher number rather than a second call.

`findByStatus` throws `UnsupportedOperationException` on a store that does not implement `SagaStateStoreQueries`.
`SpringMongoSagaStateStore` and the in-memory store both do. If yours does not, go to the store directly, which for
MongoDB is:

```javascript
db.getCollection("saga-order-fulfilment")
  .find({ status: { $in: ["QUARANTINED", "QUARANTINED_RECORDING"] } }, { state: 0 })
  .sort({ updatedAt: 1 })
  .limit(100)
```

Match both strings. `SpringMongoSagaStateStore` stores an instance that 0.35.0 quarantined with the status
`QUARANTINED_RECORDING`, and one that 0.34.0 quarantined with `QUARANTINED`. Both read back as
`SagaStatus.QUARANTINED`, and `findByStatus` matches both.

`saga-<sagaId>` is the collection the Spring Boot starter uses when you never named one. If you built the
`SpringMongoSagaStateStore` yourself, use the name you passed it.

Keep the limit, and raise it when you have to. An index the store creates for itself on `status` and `updatedAt`
serves the match and the sort, so this never scans the collection, but without a bound it still reads and returns
every quarantined instance, which during an incident is exactly when there are most of them.

Keep the `{ state: 0 }` too. `findByStatus` projects the state away for the same reason, and a flow saga's state holds
the events it has retained, so printing a hundred of them is a lot of data none of this step needs. `updatedAt` is
stored as epoch milliseconds rather than a date.

### 2. [you] Read what the instance stopped on

`SagaInstance.failure()` answers a `SagaFailure` for a quarantined instance, and `null` for an instance that has no
failure recorded.

A `null` does not mean the instance is not failing. Several ways of failing record nothing, a failing timeout among
them, so an instance can fail on every delivery and every timer poll and still answer `null` with an `ACTIVE` status.
The javadoc on `SagaStatus.QUARANTINED` lists which ways those are.

```java
SagaInstance instance = quarantined.getFirst();
SagaFailure failure = instance.failure();
// failure.input()          the failing event's redelivery key, a stream id with its stream version
// failure.position()       the event's global position when the store assigns one, otherwise null
// failure.firstFailedAt()  when the event the record names first failed, strictly when that failure
//                          was first recorded, on the record or on the event's pending entry, which is
//                          later than the first failure itself if an earlier failure recorded nothing
// failure.failureType()    the class name of the exception that stopped the processing. Usually one the
//                          saga or its command dispatcher threw, and it can also be a store or
//                          converter failure, since the runner catches the whole path including the
//                          read that decodes the state
// failure.failureMessage() that exception's message, or null when it had none or the store couldn't
//                          take the record with it. Cut to the first
//                          1000 characters with "... (truncated)" appended when it was longer,
//                          so the log lines are where a long message survives whole
// failure.releasedAt()     when a release of the instance started, or null when none is running
```

Read `firstFailedAt()` as how long `failure.input()` has been failing. Each failing event keeps its own clock, so
another event that failed on the same instance before it does not move it. A record written before 0.35.0 can hold an
earlier instant, from when the instance started failing on some other event.

It is a ceiling rather than an exact incident start. The value is when the failure was first recorded, and an earlier
failure of the same event that recorded nothing, one whose writes all lost their compare-and-set for instance, makes
that later than when the event started failing. So the event may have been failing for longer than the difference
between `firstFailedAt()` and now.

The record holds the exception's class name and message, and not its stack trace. Take the stack trace from the log
lines under "How you find out" above, which are the only place it exists.

`SagaInstance.currentStep()` tells you which step a flow saga's instance was on. `updatedAt()` is when the quarantine
was written.

Reading one instance by id works on any store, including one whose `findByStatus` refused you in step 1, since
enumeration is the optional capability and a by-id lookup is not.

```java
Optional<SagaInstance> one = instances.find("order-4711");
```

It reads through `SagaStateStore.findWithoutState`, so it answers for an instance whose state no longer decodes as
well.

### 3. [you] Read the state, if you need it and it still decodes

Nothing `SagaInstance` answers comes from the saga's own state, which is why step 1 works on the instance you are most
likely to be looking at. `findByStatus` reads no state on any store, since that is what the `SagaStateStoreQueries`
contract requires of it. Step 2's by-id read reads no state either.

An instance whose state can no longer be decoded, after an event class was renamed or a converter changed, is
quarantined like any other. Its state is still stored, untouched, so repairing the converter and reading it again
gets the state back. The instance stays quarantined.

`SagaStateStore.find(sagaId)` returns the instance as the store keeps it, and decoding that with `SagaCodec` throws on
such an instance. Use the two when the state itself is what you need:

```java
SagaCodec<OrderFulfilment> codec = SagaCodec.of(stateStore.stateCodec(), null);
Optional<SagaEnvelope<OrderFulfilment>> envelope = stateStore.find("order-4711").map(codec::decode);
```

For a flow saga, pass the application's `CloudEventConverter` instead of `null`.

Every store implements the two members that read and write an instance without its state,
`SagaStateStore.findWithoutState` and `SagaStateStore.compareAndSaveWithoutState`. The executor quarantines an
instance whose state does not decode with them, so that works on any store.

### 4. [you] Fix the cause, or decide there is nothing to fix

Fixing the cause does not release the instance on its own. It is what lets the release in step 5 succeed, since a
release replays the event the instance stopped on first. Three common causes, and what each one tells you.

**The saga's own code is wrong.** Deploy the fix, then release the instance in step 5. Until then it stays
quarantined, and the input it stopped on is never handed to the saga again no matter how many later events reach the
runner. On 0.34.0 nothing replays it, and step 6 is what ends it.

**The state cannot be decoded.** That shows up as a store or converter class in `failureType()` rather than
anything of your saga's. Repair the converter or restore the event class, deploy, and read the instance again with
`SagaStateStore.find` and `SagaCodec`, as in step 3. If it decodes now, you know what the instance held, and step 5 can release it. A release reads
the instance with its state, so while the state still doesn't decode, `release` throws an `IllegalStateException`
that names the decoding failure, unless a release of the instance is running already.

**A downstream service was refusing the command.** The instance stopped on an event it would handle correctly today,
and step 5 replays it. On 0.34.0 nothing does.

In every case the instance stays where it is until step 5 or step 6. What you have gained is knowing whether the
process it was running finished some other way, which decides between releasing it and deleting it.

**Replaying a parked event costs its whole clock.** A parked event's clock keeps running while it is parked. When you
replay it on an instance with quarantine on and it fails again after `quarantineAfter` has passed since its first
failure, that first replay failure quarantines the instance, and the `ERROR` line comes with no `WARN` before it. Fix
the cause before you replay. Turning quarantine on works the same way for an event that failed while it was off, since
that event has been failing since then.

### 5. [you] Release the instance

From 0.35.0 `SagaSubscription.release(sagaId)` brings a quarantined instance back. A quarantined instance records the
event of the input it stopped on, and of the inputs it skips, so the release reads nothing from the event store. It
applies the event the instance stopped on the way a delivery is applied, and then does the same for every input the
instance recorded while it was quarantined, in the order they arrived. The instance stays `QUARANTINED` while that
runs and becomes `ACTIVE` once no recorded input is left, so an event that arrives during the release is recorded and
replayed too. Once it is `ACTIVE`, its timers fire again.

A timer that came due while the instance was quarantined fires after every recorded input has been replayed,
including inputs that arrived after its deadline, because a saga's timers run on processing time. For a saga that uses
a timer as a deadline, a replayed input from after the deadline that cancels or re-arms the timer means the timeout
never fires.

On the Spring stack the `@Saga` registrar publishes the saga's `SagaSubscription` under the bean name
`sagaSubscription-<id>`. Running a saga programmatically, `SagaRunner.run` returns it.

```java
SagaSubscription subscription = applicationContext.getBean("sagaSubscription-order-fulfilment", SagaSubscription.class);
SagaSubscription.ReleaseResult result = subscription.release("order-4711");
```

A release takes no lease and pauses nothing, so you can call it on any node. It dispatches the commands the replayed
inputs produce. Those are the commands the inputs would have produced had the instance never stopped, except where a
timer is involved. A timer that came due fires only after the replay, as the paragraph on timers above says, and a
timer a replayed input sets counts from the release, not from when the input arrived. Make sure the
process has not finished some other way in the meantime, which is what step 4 was for.

What `release` returns, and what to do next:

| Result | What it means | What to do |
|---|---|---|
| `RELEASED` | The instance replayed every input and is `ACTIVE`, or `COMPLETED` when one of them completed it. | Go to step 7. |
| `STILL_RELEASING` | An input failed again during the release. The instance is still `QUARANTINED`, with the release under way. | See below. The timer poller tries the input again. |
| `QUARANTINED_AGAIN` | An input kept failing during the release until its quarantine budget ran out, or the store couldn't write the instance with the next input applied, see below. The instance is quarantined on that input, and the release has stopped. | When the `ERROR` says the store couldn't write the input applied, do what it says, see below. Otherwise go back to step 2. The failure record names the new input, which stays recorded with the inputs after it, so the next release starts from it. When the release replayed nothing, check that the stored instance has `failureReleasedAt`. A store that drops it ends every release this way, and the `INFO` line a release logs when it starts names that cause. |
| `NOT_QUARANTINED` | The instance is not quarantined, so there was nothing to release. | Nothing. Another call or node may have released it already. |
| `NOT_FOUND` | No instance has that id. | Check the saga id and the bean name. |

**When an input fails again.** `release` logs a `WARN` that the instance failed on the event while it was releasing,
and returns `STILL_RELEASING`. After every poll the timer poller goes
on with each instance that is releasing, which with a competing-consumer strategy happens on the node that holds the
saga's timer lease, and without one on every node. The poller also goes on with a release that a crash or a restart
interrupted. It does either only once the instance's `updatedAt` is a whole `timerPollInterval` old, 15 seconds by
default. A release writes the instance for every input it applies and the first time an input fails, and an input the
instance skips doesn't change `updatedAt`, so the poller skips a release that is still running. You can call `release`
again too, and it goes on where the release stands.

The poller and a release, or two polls, can still replay the same input, and both dispatch its commands, in five
cases:

- The release takes longer than `timerPollInterval` over one input.
- The poller's clock is `timerPollInterval` or more ahead of the clock of the node that wrote.
- You call `release` while the poller is replaying the instance. Your call goes on beside the poller.
- The release spends longer than `timerPollInterval` on inputs the stream marks show as applied. It deletes their
  records in writes that leave the instance's `updatedAt` as it is, so the poller goes on beside it. Neither
  dispatches anything for those inputs, so only the first input that isn't applied can have its commands dispatched
  twice.
- Two polls read the instance at the same time, once its `updatedAt` is `timerPollInterval` old, and both go on with
  it. Without a competing-consumer strategy every node polls. With one, two nodes can poll at once while the timer
  lease moves from one to the other, so the lease does not rule this case out. An input that fails again within its
  budget writes nothing, so while it keeps failing, every node that polls tries it again.

A receiver handles such a repeat the way it handles a live input delivered twice.

The poller polls only while the saga's `timersEnabled` returns `true`, so a release that is under way waits with the
timers while that gate is closed, only because the poller is what goes on with it. The gate exists for timers, which
fire on the clock and can decide against state the subscription hasn't caught up to. A release applies only inputs the
subscription has delivered and the instance recorded, in order. On a subscription model that reports
whether it runs, the Spring Boot starter keeps the gate closed while the saga's subscription isn't running, which with
`occurrent.subscription.mode=manual` lasts until the application resumes the subscription. On a model that also
reports a replay, the gate stays closed while the subscription is still catching up. The first poll after the gate
opens goes on with the release. A `release` call doesn't wait for the gate.

One poll replays at most `timerBatchLimit` records, 100 by default, shared evenly among the releasing instances it
lists, at least one each, and the next poll goes on where the last one stopped. A `release` call has no such bound and
replays on the calling thread until it returns one of the results above.

Fix the cause the
same way as in step 4. If the input keeps failing until its quarantine budget runs out, measured from the start of the
release for the input the instance stopped on, the instance is quarantined again and the release stops, which is
`QUARANTINED_AGAIN`. With quarantine off the poller keeps trying the input until it succeeds.

**When the write doesn't fit.** A release keeps every stream version it applies in the instance's stream marks until it
ends, so the instance's document grows by one number per replayed stream event. The release asks the store before
every write whether it can take it, and for the write that applies an input it asks before it dispatches the input's
commands. On MongoDB the store refuses a document of more than 16 MiB, and a write of more than 16 MiB and 16 KiB with its compare-and-set filter, which holds the saga id, so a long saga id lowers the limit. When the store can't take the instance with the
input applied, or with the input's failure recorded, the release doesn't apply that input. An attempt the store
refuses that way dispatches none of the input's commands, but an earlier attempt can have dispatched them already with
a write that then lost to another writer, and the `ERROR` says how many. The instance is quarantined again on that input with its marks trimmed, the release returns
`QUARANTINED_AGAIN`, and an `ERROR` names the instance and the input. That happens with quarantine off too, and on a
store that doesn't write atomically. The `ERROR` says which of two cases it is:

- The store can write the input applied to the trimmed instance. Call `release` again, and it goes on from that input.
  A long enough backlog takes more than one release.
- A further release stops on that input too, since the instance doesn't fit even with the marks trimmed, such as an
  instance with tens of thousands of streams or a large state. Delete the instance, or handle that input and the ones
  after it by hand. They stay recorded until you do.

When the store can't take the write that quarantines the instance again either, even with no pending entry for the
input and no failure message, the release writes nothing and returns `STILL_RELEASING`. Its `ERROR` names the instance
and says to delete it. When an earlier write of the input that lost to another writer had dispatched its commands, the
`ERROR` says how many. The timer poller tries the instance again on every poll and logs that `ERROR`
again until you do. The same happens when the store can't take the write that releases the instance, or the one that
deletes the record of an input the instance applied already. Deleting the instance deletes the inputs it recorded, so
dump them first with `mongodump`, as step 6 of the rollback below does. When the store can't take the write that starts a release,
the release starts with the marks trimmed to the reorder window instead. When the store can't take that either, `release` throws
an `IllegalStateException` that names the instance and says the same.

A live input outside a release asks the store the same way, on every compare-and-set attempt, before that attempt
dispatches the input's commands. When the store can't take the instance with the input applied, the attempt dispatches
nothing and the input fails with an `IllegalStateException`. An earlier attempt can have dispatched its commands
already and then lost its compare-and-set to another writer, and the exception message says how many the attempts of
this delivery of the event, or this poll of the timer, dispatched, so check it before you send any of them by hand. An
earlier delivery or poll can have dispatched them too.

The quarantined record in step 2 holds at most the message of the delivery that quarantined the instance, so it can
say that no attempt of that delivery dispatched anything when an earlier delivery did. Before you send a command by
hand, read the `WARN` lines saying the instance failed on the event as well, from the first one on, since each logs
the exception of the delivery it was written for. A redelivery the runner logs nothing for hands its exception only to
whatever feeds the subscription, and [How you find out](#how-you-find-out) says which redeliveries those are.

- An event that fails this way gets a failure record and, with quarantine on, is quarantined once its budget runs out,
  like any other failing event. When the store can't take the full failure record, the runner writes it without its failure message,
  so `failure.failureMessage()` reads `null`.
- When the store can't take even that, the runner writes nothing and logs the `ERROR` saying it "could not record the
  failure", at most once per quarantine budget for the event. The event fails on every delivery and the instance
  isn't quarantined on it while the store can't take that write, so delete the instance or handle the event by hand.
- A timeout that fails this way never quarantines the instance. Its timer stays due, the instance stays `ACTIVE`, and
  later polls try the timer again and log the `WARN` "Failed to fire saga timer" each time the store refuses it.

A store of your own whose `SagaStateStoreSkippedInputs.fits` answers `true` to every instance refuses nothing, so a
release on it, or a live input, dispatches the commands of an input whose write the store then fails.

**When `release` throws.** It throws an `IllegalStateException` before it writes anything when:

- The instance was quarantined by 0.34.0, which recorded none of the inputs it skipped.
- The instance's state doesn't decode, and no release of it is running. The message names the decoding failure.
- The event of a held record doesn't decode, and no release of it is running. `release` throws the failure of the read
  as the store threw it.
- The state store doesn't implement `SagaStateStoreSkippedInputs`. The message names the interface. `release`
  throws for it even when the store doesn't hold the saga id, instead of returning `NOT_FOUND`.
- The instance is stored as `QUARANTINED_RECORDING` without its failure input, quarantine id or skip count, which a
  state store of your own does when it doesn't persist every field it is given. The message names the missing field.
- The state store holds no record of the input the instance was quarantined on, as for an instance restored from a
  backup without its records in `<sagaCollection>_skipped_inputs`. Releasing it would make it `ACTIVE` without ever
  applying that input. The message names the input.

The first can't be released at all. Its message names `SagaStateStore.delete(sagaId)`, and step 6 is what is left.
For the second, fix how the state decodes, as in step 4, and release the instance again, or delete it in step 6.
For a record that doesn't decode, restore the event class or repair the converter the same way, and release the
instance again, or delete it in step 6.
For the last, fix the store so it persists every field. An instance it already wrote stays without the field, so set
the field on it by hand or delete it in step 6. Until then every delivery to the instance throws the same refusal, and
so does a `findByStatus` page that holds it. For a missing record, restore the records from the same backup as the
instance and release it again, or delete it in step 6.

An instance whose state stops decoding while it is releasing stays releasing, and each poll that fails to read it
counts against the budget of the record the release is on, the way an input that fails again does. A `release` call
on it returns `STILL_RELEASING` instead of throwing. Once the budget runs out, the instance is quarantined again on
that record, and `release` throws the decoding failure until the state decodes. A held record whose event stops
decoding while the instance is releasing counts against its own budget the same way, and the instance is quarantined
again on it once that budget runs out.

When the replay that saved the state that no longer decodes applied the last record, no record is left to count the
failure against. The release then ends the quarantine and returns `RELEASED`. It writes no state, so the stored state
stays as the replay saved it. The instance is `ACTIVE`, and its next input fails on the decoding the way it does for any `ACTIVE` instance,
so it can be quarantined again on that input, as [Why an instance stops](#why-an-instance-stops) describes.

**Checking on a release.** `SagaInstance.failure().isReleasing()` is `true` while a release is under way, and
`failure().releasedAt()` says when it started. Against MongoDB:

```javascript
db.getCollection("saga-order-fulfilment")
  .find({ status: { $in: ["QUARANTINED", "QUARANTINED_RECORDING"] }, failureReleasedAt: { $exists: true } }, { state: 0 })
  .limit(100)
```

`failureReleasedAt` is stored as epoch milliseconds. The inputs still to replay are documents in the collection named
after the saga collection with `_skipped_inputs` appended, one per skipped input and one for the input the instance
stopped on, each with `sagaId`, `quarantineId`, `seq`, `key` and `event`, and `extensions`, `dataDocument`, `data` and
`dataClass` when the event has them. A record too large for one document holds `chunks` and `size` in place of the
event, and the event is in the collection named after the saga collection with `_skipped_input_chunks` appended. A
release replays them in order of `seq`, and only those under the instance's `failureQuarantineId`:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs")
  .find({ sagaId: "order-4711", quarantineId: "<failureQuarantineId>" })
  .sort({ seq: 1 })
  .limit(100)
```

A key is `<streamId>@<streamVersion>` for an event from a stream.

`event` holds the event's attributes as a CloudEvents JSON string, and `extensions` its extensions. A `URI`, an
`OffsetDateTime`, a `Byte`, a `Short`, a `Float`, a `BigInteger` and a `BigDecimal` extension is stored as a string
with a tag that names the class. A `String` with an unpaired surrogate is stored as its UTF-16 code units with the tag
`utf16`. A subclass of `BigInteger` or `BigDecimal` is stored with the `bigInteger` or `bigDecimal` tag, and a `Number` of any other
class than those and `Integer`, `Long`, `Double` and `Decimal128`, such as an `AtomicLong`, with the tag `number` and
the name of its class. Any other extension is stored as it is. Data delivered
as a map, which is how the MongoDB event store delivers a JSON object, is held in `dataDocument`, with its bytes in
`data` unless they are the document's own JSON. Other data is held in `data` as its bytes in BSON binary, and a release
hands it to the converter as a `BytesCloudEventData`.

A release hands back every extension as it was delivered, except a subclass of `BigInteger` or `BigDecimal` and one
stored with the tag `number`. A subclass comes back as a plain `BigInteger` or `BigDecimal` with its value, and a `BigDecimal` keeps its scale. One
stored with the tag `number` comes back with its value as a `Long` when the value is an integer that fits in one,
otherwise as a `BigDecimal` with its value and scale, and as a `Double` when the number's `toString` isn't a decimal,
such as for `NaN` or an infinity. The value is the decimal the number's `toString` writes, and a `Double` is the
number's `doubleValue`. Once the record is written, the store logs a `WARN` that names the instance, the input, the
extension, the delivered class and the class a release hands back. It logs nothing for an event it refuses, a write
that loses its compare-and-set, or an event whose key it has recorded already. Inside a MongoDB transaction of yours,
it logs once the record is written in that transaction, before you commit it. When you then roll back, the `WARN` is for a
record that was never kept, and the store logs one again only when a redelivery records the event. Outside such a
transaction, it logs once its own transaction commits. When MongoDB can't tell whether that commit took effect, and the
commit still fails after the retries the store's `RetryStrategy` allows, the store throws and logs no `WARN`. When that
commit took effect, a redelivery finds the key recorded and logs none either. The MongoDB event store never delivers such an extension,
so it comes from an in-memory event store or one of your own. `InMemorySagaStateStore` hands such an extension back by
the same rule and logs the same `WARN`, and it hands a `Decimal128` extension back as the same `Decimal128`.

Before it writes anything, `compareAndSaveSkipped` checks the record with a round trip. It encodes the record to BSON
the way MongoDB stores it, decodes it, and reads the event back the way a release does. It writes the copy of the
record it checked, decoded from the record's BSON, so a change your application makes to the delivered event after the
check doesn't reach the record. It reads each extension once and checks a copy of a `byte[]`, so an extension your
application changes during the check is recorded as it was first read. When the data read back isn't
the data that was delivered, or doesn't encode at all, the record holds the data's bytes in `data` instead and the
name of the data's class in `dataClass`, and once the record is written the store logs a `WARN` that names the
instance, the input and the difference. It logs that `WARN` at the same point as the `WARN` for a number, inside a
MongoDB transaction of yours and outside one, and logs neither when it throws on a commit of its own whose result MongoDB can't
tell. A `BigDecimal` in a map comes back as a `Decimal128`, a map at any depth with a key that isn't a `String`
doesn't encode, and the `JsonCloudEventData` the CloudEvents JSON format reads a JSON object into comes back as a
`BytesCloudEventData`, so all three are held this way. A release hands the converter a `JsonCloudEventData` read from
those bytes when `dataClass` names one, and a `BytesCloudEventData` for data of any other class, so a converter that
reads a map or an object from the data gets its bytes instead. The bytes are read the way a `JsonFormat` with its
default options reads them, so a JSON format you register with `withForceJsonDataToBase64()` doesn't turn the
`JsonCloudEventData` into a `BytesCloudEventData`. When a `double` can't hold one of the decimal numbers in the data,
such as `1234567890.123456789`, every decimal number in it is read as a `BigDecimal`, so each number comes back with
its value, though `1.10` may come back as `1.1`.

A record that doesn't fit in the 16 MiB MongoDB stores in one document is split into chunks of 8 MiB in
`<sagaCollection>_skipped_input_chunks`, each with `sagaId`, `quarantineId`, `key`, `chunk` and `bytes`. The record
then holds `chunks`, the number of chunks, and `size`, their total size in bytes, in place of the event, and a release
joins the chunks again.

`compareAndSaveSkipped` throws an `IllegalStateException`, so the instance and its records stay as they were, only when
an attribute or an extension doesn't come back as it was delivered, such as a `UUID` that a `CloudEventExtension` sets
as an extension, when the record doesn't encode even with the data held as its bytes, when JSON data reads back from its bytes as
another value, such as a binary value that comes back as its base64 text, or when the saga id, the quarantine id and the
key take about 8 MiB between them and leave no room for a chunk. The message names the instance, the input and, when
it's known, where in the event the difference is. A subscription that retries such an event stops on it.

Neither that message nor the `WARN` quotes the event. A value in the data is named by its position, such as
`entry 2 > element 0`, which counts the entries of a map, the fields of a JSON object and the elements of a list from
0, and by its class. Look the value up in the event in the event store. When the record is kept, it also holds the
data's bytes in `data`.

These records and their chunks are the only copy of the skipped events that the saga keeps, and erasing an event
from the event store doesn't erase its copy here. Release or delete the quarantined instances before you erase an
event from the event store, or a later release applies the event you erased. The same goes for an event you redact in place with
`EventStoreOperations.updateEvent`. The record keeps the event as it was when the instance skipped it, and a release
applies that copy, not the redacted one.

To find the records that hold the events of a stream, look up their `key` in the saga's `_skipped_inputs` collection.
An event with a stream id and a stream version is recorded under `<streamId>@<streamVersion>`, and every event the event
store hands a saga has both. Escape any character of the stream id that a regular expression treats as special, such
as `.`:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").find(
  { key: { $regex: "^order-42@[0-9]+$" } },
  { sagaId: 1, quarantineId: 1, key: 1 }
)
```

The `[0-9]+$` keeps out the records of a stream whose id starts with `order-42@`. For one event, ask for its key
exactly, such as `{ key: "order-42@7" }`. No index starts with `key`, so both read the whole collection. Each record
names the `sagaId` of the instance that holds it, the one to release or delete before you erase the event. An event
that reached the saga without a stream id and a stream version, such as one from a broker, is recorded under
`cloudevent:<length of the id>:<id>:<source>@cloudevent` instead.

**What a release logs.** All from the same logger as the quarantine `ERROR`:

- `INFO` when the release starts, with the event it replays first.
- `WARN` when an input fails again and the instance stays releasing.
- `ERROR` when the instance is `QUARANTINED` again, because an input ran out of budget.

### 6. [you] Delete the instance, once you have decided not to recover it

Read `SagaStateStore.delete`'s own javadoc before you run either of the two deletes below. Deleting an instance
discards its redelivery watermarks along with its status, so if the event source can still redeliver an event this
instance already consumed, a delete that races that redelivery lets the event recreate the instance and run the
process a second time. A subscription replay, a reset checkpoint, and a redelivery after a crash are all ways that
happens.

So delete an instance only once its source can no longer redeliver any of its events. Leaving it in `QUARANTINED`
until then is safe, because the runner skips every event addressed to it. It is not free, though. Every later event
addressed to that instance is still delivered and still reads the instance from the state store before the runner
skips it. From 0.35.0 the skip also records the event, in one write of the instance and the record together, a
transaction on MongoDB, so a correlation id that keeps receiving events costs a read and that write for each one.

Deleting a quarantined instance deletes the only copy the saga keeps of what it skipped. The records hold the events the instance
skipped, and both deletes below remove them with the instance, so nothing can apply those events afterwards. Release
the instance in step 5 instead when any of them matter. The Java delete logs a `WARN` with the number of records it
deletes, and the shell commands log nothing. Inside a MongoDB transaction of yours, the Java delete logs it before you
commit, so a rollback can leave a `WARN` for a delete that was never kept. When the store throws on a commit of its own
whose result MongoDB can't tell, it logs none. A TTL index or a retention job that removes instances from the
collection deletes none of their records. The records and their chunks stay with no instance, where no release can
replay them and nothing deletes them, so keep quarantined instances out of such a job.

`SagaStateStore.delete(sagaId)` is the call, and whether you have anything to call it on depends on how the store was
wired.

If your application defines its own `SagaStateStore` bean, which is also the case when a `@Saga` names one through
`store` or `storeName`, inject that bean and call it:

```java
stateStore.delete("order-4711");
```

If you let the Spring Boot starter default the store, there is nothing to inject. It builds a
`SpringMongoSagaStateStore` over `saga-<sagaId>` inside the provider and never publishes it as a bean, so
`SagaInstances` is the only handle you were given and it is deliberately read-only. Delete the document instead:

```javascript
const sagaId = "order-4711"
const removeInstance = (database) => {
  const removed = database.getCollection("saga-order-fulfilment").findOneAndDelete({ _id: sagaId }, { projection: { failureQuarantineId: 1 } })
  if (removed) {
    const quarantineIds = removed.failureQuarantineId ? ["held", removed.failureQuarantineId] : ["held"]
    const records = { sagaId: sagaId, quarantineId: { $in: quarantineIds } }
    database.getCollection("saga-order-fulfilment_skipped_inputs").deleteMany(records)
    database.getCollection("saga-order-fulfilment_skipped_input_chunks").deleteMany(records)
  }
}
```

On a replica set run it in a transaction, so that an instance that starts over under this saga id can't write a record
between the deletes:

```javascript
const session = db.getMongo().startSession()
session.withTransaction(() => removeInstance(session.getDatabase(db.getName())))
session.endSession()
```

A standalone server has no transactions, and it writes no record under either id, so call `removeInstance(db)` there.

The commands remove the same document as the Java call, since the instance is one document keyed by its saga id. From
0.35.0 both also delete the records of the inputs the instance skipped, under the quarantine id the instance had, the
records of the events it held before its start event, under `quarantineId: "held"`, and their chunks. On a standalone
server the Java call throws for an instance that has a quarantine id, so use the commands there for such an instance.

Don't delete the records by saga id alone. An event can start a new instance with the same saga id after the delete,
and when that instance is quarantined, its records are kept under a quarantine id of its own. A delete by saga id
alone would delete those too, and the events they stand for have already been acknowledged.

Neither delete resets the retained-event warning a flow saga logs when an instance crosses the size threshold. Each
runner keeps in memory which saga ids have warned, and forgets one when it inserts an instance under it, so the runner
that starts a new instance under this saga id warns when that instance crosses the threshold. A runner on another node
that warned before keeps its entry until the entry is evicted or the node restarts.

The business process the instance was running is a separate question, and Occurrent has no answer for it. An order
half way through fulfilment when its instance stopped is still half way through it after you delete the row. Finish or
compensate it through whatever your application uses for that, before or after the delete, and not by expecting the
saga to pick it up again.

### 7. [you] Verify

After a release, the instance is `ACTIVE`, or `COMPLETED` when a replayed input completed it, and has no failure
record:

```java
instances.find("order-4711").map(SagaInstance::status);
```

Or against MongoDB, where a released instance no longer matches:

```javascript
db.getCollection("saga-order-fulfilment").countDocuments({ _id: "order-4711", status: { $in: ["QUARANTINED", "QUARANTINED_RECORDING"] } })
```

The document of a released `ACTIVE` instance usually reads `ACTIVE_MARKED` in MongoDB, which `find` reads back as
`ACTIVE`. The
[0.35.0 upgrade guide](../migration/upgrading-to-0.35.0.md#stored-saga-state-1) says why.

After a delete, the instance is gone:

```java
instances.find("order-4711").isEmpty();
```

Or against MongoDB:

```javascript
db.getCollection("saga-order-fulfilment").countDocuments({ _id: "order-4711" })
```

No `ERROR` follows for a deleted instance, because there is no longer an instance or a failure record for the runner
to find. A new `ERROR` naming the same id means a redelivery recreated the instance and it was quarantined again,
which is the race in step 6.

## Preventing the next one

`SagaRunnerConfig.quarantineAfter` is how long one event has to keep failing before its instance can be quarantined
on it. `SagaRunnerConfig.defaults()` sets it to 5 minutes from 0.35.0, and in 0.34.0 it was empty, which means never.
On the annotation path it is `occurrent.saga.quarantine-after` instead, which is 5 minutes when it is left out. A
blank value stops an application with at least one `@Saga` from starting while quarantine is enabled.

Quarantine applies whichever subscription model feeds the saga, a push feed included. A saga refuses to start when its
state store doesn't implement `SagaStateStoreSkippedInputs`, with quarantine on or off, since the store records there
what a quarantined instance skips and keeps an event that reaches an instance before its start event. `SagaRunner.run`
throws. On the annotation path the application fails at startup, with quarantine on or off. The in-memory store and `SpringMongoSagaStateStore` implement it, so
only a store of your own can hit this. A decorator around one of them, for metrics or caching, hides the interface
unless it implements `SagaStateStoreSkippedInputs` too and passes each call on, so make every decorator around such a
store do that.

On a standalone MongoDB server, `SpringMongoSagaStateStore` makes a saga refuse to start too, since the server refuses
the transactions that a quarantine writes and that keeping an event that reaches an instance before its start event
writes. Run MongoDB as a replica set, which can have a single member, or turn both off. On the annotation path set
`occurrent.saga.quarantine-enabled=false` and `occurrent.saga.keep-events-before-the-start=false`, and on a
`SagaRunner` call `SagaRunnerConfig.disableQuarantine().dropEventsBeforeTheStart()`. With keeping off such an event is
acknowledged and never applied, so it is lost. Restart the application after you
convert a standalone server to a replica set. The store asks the server what it is once, when it's created, so until
the restart it still refuses quarantine, and it skips the read that makes sure an instance it doesn't find right after
an election really is missing.

An instance quarantined while the data was on a replica set, such as data restored from one onto a standalone server,
can't record the inputs it skips there. A redelivery of an input it applied before it was quarantined needs no record,
so it's skipped and acknowledged as on a replica set. Every other input addressed to it fails, a redelivery of one it
recorded as skipped on the replica set included, which a replica set acknowledges. The subscription delivers the input
again. A subscription that delivers an event again before any
later one, as a MongoDB subscription does, holds up every later event of that saga subscription meanwhile, for every
instance of the saga, not only the events of the quarantined instance. That lasts until you do one of two things.
Move the data back to a replica set and release the instance there in step 5, or delete it by hand with the shell
commands in step 6. The release in step 5 throws on a standalone server before it reads or writes anything, and the
timer poller doesn't go on with an instance marked releasing there. The Java `delete(sagaId)` in step 6 doesn't work on
a standalone server either, since it writes in a transaction that the server refuses.

An event that an instance held on the replica set because it came before the instance's start event isn't applied on a
standalone server either, quarantined instance or not, and the replica set acknowledged it already. Each one is a record
with `quarantineId: "held"` in `<sagaCollection>_skipped_inputs`. Before you move the data, release or delete every
quarantined instance, and let the instances that hold events apply them on the replica set, until this finds nothing:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").find({ quarantineId: "held" }, { sagaId: 1, key: 1 })
```

An instance that has not started applies the events it holds once its start event applies, and one that has started
applies what is left at its next event. Deleting the instance by hand instead loses the events it holds.

A saga with quarantine and keeping both off refuses to start on the standalone server while this query finds a record,
with an `IllegalStateException`. To recover, list the affected saga ids there:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").distinct("sagaId", { quarantineId: "held" })
```

The way to keep the events is to move the data back to a replica set and apply them there, as above. If you can't,
delete each of those instances, which loses the events it holds. The Java `delete(sagaId)` removes an instance that has
no quarantine id, together with its held records and their chunks. It also removes the records and chunks of an id whose
instance is already gone. For an instance that has a quarantine id it throws on a standalone server, so run
`removeInstance(db)` from step 6 with `sagaId` set to that id.

If you have no store bean to call `delete(sagaId)` on, run `removeInstance(db)` for each id. It removes nothing for an
id whose instance is already gone, so delete those records and chunks by themselves:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").deleteMany({ sagaId: "order-4711", quarantineId: "held" })
db.getCollection("saga-order-fulfilment_skipped_input_chunks").deleteMany({ sagaId: "order-4711", quarantineId: "held" })
```

Restart the application only once the `find` query above returns nothing.

Lower it when you would rather find out sooner and are willing to quarantine an instance whose downstream service was
only briefly unavailable. Raise it when your dispatcher talks to something that is routinely down for longer than five
minutes, so an instance is not quarantined for an outage that would have resolved.

Turning quarantine off restores the 0.33.0 behaviour, where the saga is never quarantined. How you say that differs
by path. On the annotation path set `occurrent.saga.quarantine-enabled=false`, and otherwise call
`SagaRunnerConfig.disableQuarantine()`. Removing `occurrent.saga.quarantine-after` gives the default of 5 minutes, not
off. Zero is refused on both paths, because a reader can take it to mean "never" or "immediately". A blank value or
zero in the property stops the application from starting when it has at least one `@Saga` while quarantine is
enabled, and `withQuarantineAfter(Duration.ZERO)` throws an `IllegalArgumentException`.

Either way this stops the next instance being quarantined. It does not bring back one you already have, and step 5
still can.

Whether an instance should be quarantined at all is a question about your saga rather than about the budget. An
`evolve` that throws on an event it does not recognise, rather than ignoring it, quarantines an instance for something
that was never a failure. `SagaRunnerConfig.redeliveryDetection` under `REQUIRED`, which is its default, already
refuses an event with no redelivery key before the saga sees it.

## Rollback considerations

Downgrading to 0.33.0 does not remove the quarantined instances from the store, and 0.33.0 does not know the status.
What that does depends on your store. `SpringMongoSagaStateStore` on 0.33.0 reads `status` with `SagaStatus.valueOf`, which
throws `IllegalArgumentException` on the string `QUARANTINED`, so every read of such an instance fails and the
subscription blocks on it exactly as it did before quarantine existed. Delete the quarantined instances before you
downgrade, under the same rule as step 6, or accept that.

Stop every 0.34.0 node that runs sagas before any 0.35.0 node starts, as the
[0.35.0 upgrade guide](../migration/upgrading-to-0.35.0.md#upgrading-from-0340-and-rolling-back-to-it) says. A 0.34.0
node throws on every event addressed to an instance that 0.35.0 stored as `QUARANTINED_RECORDING`, and
`findByStatus(QUARANTINED, ..)` on 0.34.0 doesn't find such an instance. A broker source that parks that event
acknowledges it, and a push feed loses it unless its caller pushes it again. The 0.34.0 node records nothing, so a
release doesn't replay such an event. A subscription model stores no position past that event. On a live subscription it retries the event in place and keeps the saga's competing-consumer
lease while it does, so the saga's subscription stalls. The stall holds up every later event of that saga
subscription, not only the events of the quarantined instance. It ends when a 0.35.0 node takes the lease, or when a
0.35.0 node deletes the instance. A release doesn't end it, because a released instance is stored as `ACTIVE_MARKED`
when it holds stream marks, which 0.34.0 can't decode either. A node whose catch-up replay failed on the event also
has to restart before its subscription goes live. After a downgrade no 0.35.0 node is left to take the lease, so the
stall lasts until the instance is stored with a status 0.34.0 reads, as step 6 does, or deleted. It ends then because
the 0.34.0 node reads the instance again on every retry, and no 0.35.0 node is left to store it as
`QUARANTINED_RECORDING` or `ACTIVE_MARKED` again. To downgrade without that stall, do steps 1 to 5 while the nodes run
0.35.0:

1. Turn quarantine off on every node, with `SagaRunnerConfig.disableQuarantine()` or
   `occurrent.saga.quarantine-enabled=false`, and have that running on every node before step 2. A node that still has
   quarantine on can quarantine another instance after you have listed them.
2. List the quarantined instances and call `release` on each whose failure record has a quarantine id. On MongoDB,
   `db.getCollection("saga-order-fulfilment").find({ status: "QUARANTINED_RECORDING" }, { _id: 1 })`, with your saga's
   collection, lists exactly those, and its cursor reaches every one. On another store,
   `findByStatus(QUARANTINED, ..)` returns at most `limit` instances and has no cursor, so you know a call listed them
   all only when it returns fewer than its `limit`. Raise the limit until it does.
3. When a release returns `STILL_RELEASING`, an input failed again. With quarantine off there is no budget to run out,
   so the instance stays releasing and the timer poller retries the input until it succeeds. Fix what makes the input
   fail and call `release` again. When the release's `ERROR` says instead that the store can't write the instance,
   nothing moves that release on, and the instance counts as one that keeps failing in step 5. Don't delete the instance while a 0.35.0 node runs. `SagaStateStore.delete(sagaId)`
   takes no expected version, so a delete that reaches the store after the poller has finished the release deletes
   the released instance.
4. When a release throws, the instance stays quarantined. Fix the cause the exception names, such as a state that no
   longer decodes, and release the instance again.
5. Repeat steps 2 to 4 until every instance step 2 lists has a release that returned `RELEASED`, or that keeps
   failing for a cause you can't fix. With quarantine off, a release returns `QUARANTINED_AGAIN` only when the store
   couldn't write the instance with the next input applied, or with that input's failure recorded, and its `ERROR` says
   what to do. When it says
   to release the instance again, call `release` again on that instance, since after step 6 nothing replays the inputs
   it still holds recorded. When it says a further release stops on that input too, the instance can't be released and
   stays quarantined through the downgrade, like an instance that keeps failing. Every instance that keeps failing
   still holds records of inputs that were acknowledged and never applied, and after step 6 no release replays them.
6. Stop every 0.35.0 node. Before you change any instance, dump every record still in
   `<sagaCollection>_skipped_inputs`, and every chunk in `<sagaCollection>_skipped_input_chunks`, with `mongodump`.
   Those records are the only copy of the inputs the instances that keep failing never applied, so handle them by hand
   from that dump. On MongoDB, run this for each saga's collection, with your own connection string, which names the
   database the saga collection is in:

   ```
   mongodump --uri "<connection string>" --collection "saga-order-fulfilment_skipped_inputs" --out skipped-inputs-dump
   mongodump --uri "<connection string>" --collection "saga-order-fulfilment_skipped_input_chunks" --out skipped-inputs-dump
   ```

   `mongodump` writes the records as BSON to `skipped-inputs-dump/<database>/saga-order-fulfilment_skipped_inputs.bson`,
   and the chunks to `saga-order-fulfilment_skipped_input_chunks.bson` next to it, where `<database>` is the database
   in your connection string. BSON keeps the type of every value, so the dump is the copy to keep and to rebuild events
   from. It holds personal data when the events hold any, so keep it where such data
   may be kept.

   Don't rebuild events from a JSON export, such as the one `mongoexport` writes, also with `--jsonFormat=canonical`.
   Extended JSON writes a `Long` as `{"$numberLong": "42"}`, and it writes a map in the data that holds the key
   `$numberLong` the same way, so a parser of Extended JSON, such as `Document.parse` in the Java driver, reads that map
   back as a `Long`. A map with the key `$date` or `$binary` reads back as a date or as binary data in the same way.

   To read the records, restore the dump into a database of its own, here `skipped-inputs`, with a connection string
   that names no database:

   ```
   mongorestore --uri "<connection string without a database>" --nsInclude "<database>.saga-order-fulfilment_skipped_inputs" \
     --nsFrom "<database>.saga-order-fulfilment_skipped_inputs" --nsTo "skipped-inputs.saga-order-fulfilment_skipped_inputs" \
     skipped-inputs-dump
   mongorestore --uri "<connection string without a database>" --nsInclude "<database>.saga-order-fulfilment_skipped_input_chunks" \
     --nsFrom "<database>.saga-order-fulfilment_skipped_input_chunks" --nsTo "skipped-inputs.saga-order-fulfilment_skipped_input_chunks" \
     skipped-inputs-dump
   ```

   `--nsInclude` names the one collection to restore. Without it `mongorestore` restores every collection in
   `skipped-inputs-dump`, and `--nsFrom` and `--nsTo` only rename the one they match. A dump of another saga's
   collection in the same directory, or of a collection you have deleted since, would then be written back into the
   database it came from.

   Read the restored collection with a MongoDB driver that has the UUID representation of the application's client,
   such as the one `spring.mongodb.representation.uuid` sets. With another one, the Java driver reads a UUID in the data
   as an `org.bson.types.Binary`. Each record holds `sagaId` and `quarantineId`, and `seq` and then `key` give the order
   the instance would have applied them in. A record holds its event in up to five fields:

   | Field | What it holds |
   | --- | --- |
   | `event` | The attributes, such as `id`, `source`, `type` and `time`, as a CloudEvents JSON string, with no data and no extensions. |
   | `extensions` | The extensions, when the event has any. |
   | `dataDocument` | The data, when it was delivered as a map. |
   | `data` | The data as bytes. A record with `dataDocument` has `data` only when the delivered bytes differ from the JSON of `dataDocument`. |
   | `dataClass` | The class of the data, when the record holds as bytes data it couldn't hold as it was delivered. |

   A record too large for one document holds `chunks` and `size` in place of those fields. Its chunks are the
   documents in the restored `saga-order-fulfilment_skipped_input_chunks` with the record's `sagaId`, `quarantineId` and
   `key`. Take those whose `chunk` is below `chunks`, in order of `chunk`, and join their `bytes`, read as bytes the
   way binary data in an extension is. The joined bytes, `size` of them, are a BSON document that holds the record's
   `seq` and the five fields above. Decode it, such as with `new RawBsonDocument(bytes).decode(codec)` in the Java
   driver, and rebuild the event from that document. A record whose chunks are missing, or whose joined bytes aren't
   `size` long, can't be rebuilt from this dump.

   Rebuild each event from its record the way a release in `SpringMongoSagaStateStore` reads it:

   - Read the attributes from `event` with the CloudEvents JSON format.
   - Add each entry of `extensions` as an extension. A string, a 32-bit or 64-bit integer, a double, a decimal128 or a
     boolean is the value of the extension as it is, and the Java driver reads a decimal128 as an
     `org.bson.types.Decimal128`. Binary data is its bytes. The Java driver reads it as an
     `org.bson.types.Binary`, and its bytes are `getData()`. A value the driver gives as a `byte[]` is those bytes. A
     document holds a value in `value` and its class in `type`. For `uri`, `timestamp`, `byte`, `short`, `float`,
     `bigInteger` and `bigDecimal` the value is a string, and the extension is a `URI`, an `OffsetDateTime`, a `Byte`, a
     `Short`, a `Float`, a `BigInteger` or a `BigDecimal` of it.
   - For `utf16` the value is binary, and the extension is the `String` whose UTF-16 code units, big-endian, are its
     bytes. Read them without a charset decoder, such as with `ByteBuffer.wrap(bytes).asCharBuffer().toString()`, since
     a decoder replaces an unpaired surrogate.
   - For `number` the extension is the one a release hands back. A 64-bit integer is a `Long`, a double a `Double`,
     and a string a `BigDecimal` of it.
   - When the record has `dataClass`, the data is `data`, read as bytes the way binary data in an extension is. When
     `dataClass` is `io.cloudevents.jackson.JsonCloudEventData`, it is a `JsonCloudEventData` of those bytes read as
     JSON, the way the CloudEvents JSON format reads the data of an event whose `datacontenttype` is JSON. When a
     `double` can't hold one of its decimal numbers, read it with Jackson's `USE_BIG_DECIMAL_FOR_FLOATS` instead, so
     the number keeps its value. Data of any other class is a `BytesCloudEventData` of those bytes.
   - When the record has `dataDocument`, the data is a `PojoCloudEventData` of that document. Its bytes are `data` when
     the record has it, read as bytes the way binary data in an extension is, and otherwise the document as the Java
     driver's `Document.toJson()` writes it, in UTF-8.
   - When the record has `data` and neither `dataDocument` nor `dataClass`, the data is those bytes, read as bytes the
     same way.
   - A record with neither field holds an event without data.

   Then, from a process that runs no `SagaRunner`, store every instance that is still
   `QUARANTINED_RECORDING` as `QUARANTINED`, without its quarantine id, skip count and release time, and every
   `ACTIVE_MARKED` instance as `ACTIVE`. A released instance is `ACTIVE_MARKED` when it holds stream marks. On MongoDB,
   run this on each saga's collection:

   ```
   db.getCollection("saga-order-fulfilment").updateMany(
     { status: "QUARANTINED_RECORDING" },
     { $set: { status: "QUARANTINED" }, $unset: { failureQuarantineId: "", quarantineSkipCount: "", failureReleasedAt: "" } })
   db.getCollection("saga-order-fulfilment").updateMany({ status: "ACTIVE_MARKED" }, { $set: { status: "ACTIVE" } })
   ```

   Before the second update, list the instances that hold a version 0.34.0 may never apply, with the query in
   [the 0.35.0 upgrade guide](../migration/upgrading-to-0.35.0.md#stored-saga-state-1), which also says what else 0.34.0 loses. A store of your own needs the
   same change in the form it stores. With no `SagaRunner` running, nothing releases an instance or delivers it an
   input while the updates run.
7. Start the 0.34.0 nodes.

No step deletes an instance. 0.34.0 reads an instance that step 6 updated as one it quarantined itself, with its state
and the input it stopped on. It skips every input addressed to the instance and fires none of its timers, and the
instance stays quarantined until you delete it, as in 0.34.0. After a later upgrade to 0.35.0, `release` refuses it,
because 0.34.0 skipped inputs without recording them. The records of the inputs it skipped on 0.35.0 stay in
`<sagaCollection>_skipped_inputs`, with their chunks in `<sagaCollection>_skipped_input_chunks`. Each one holds a full
copy of the event it stands for, personal data included when the event holds any, and 0.34.0 never reads or deletes
them. Step 6 removed the quarantine ids they are filed under, so no release can replay them either, also after a later
upgrade to 0.35.0. Delete them once step 6 has run, and only when the collections restored from the dump in step 6
hold as many records as `<sagaCollection>_skipped_inputs` and as many chunks as
`<sagaCollection>_skipped_input_chunks`, since the delete removes the last copy of every input that was never applied.
A JSON export is not such a copy. Rebuild the events you still need from the restored records first, as step 6
describes:

```javascript
db.getCollection("saga-order-fulfilment_skipped_inputs").deleteMany({})
db.getCollection("saga-order-fulfilment_skipped_input_chunks").deleteMany({})
```

The
[0.35.0 upgrade guide](../migration/upgrading-to-0.35.0.md#upgrading-from-0340-and-rolling-back-to-it) also
covers the upgrade from 0.34.0.

Deleting an instance is not reversible from inside Occurrent. Take a backup first if you want one, of both the saga
collection, `<sagaCollection>_skipped_inputs` and `<sagaCollection>_skipped_input_chunks`. The delete removes the instance's skipped-input records too, and
`release` refuses an instance restored without them, since it has no record of the input it was quarantined on.
