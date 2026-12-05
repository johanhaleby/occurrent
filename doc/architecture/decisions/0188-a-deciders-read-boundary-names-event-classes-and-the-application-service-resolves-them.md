# 188. A decider's read boundary names event classes, and the application service resolves them

Date: 2026-12-03

## Status

Accepted. Amends [ADR 66](0066-kotlin-first-dcb-criteria-construction.md), because a `DcbCriteriaBuilder` seeded with
a boundary no longer refuses `tagsAnyOf`. #1224 and #1273, for 0.35.0.

#1614 builds `DcbCriterion.tagsAnyOf` and the seeded `DcbCriteriaBuilder.tagsAnyOf`, and #1615 builds
`DecisionBoundary`. #1636 builds `DcbApplicationService.getCloudEventType`, `DcbDecider` holding a `DecisionBoundary`
and the OpenRewrite recipe for the blocking stack, and the consequences below that name them apply from there. It also
amends [ADR 52](0052-couple-decider-with-dcb-boundary-and-tags.md) on the type of a decider's read boundary, and ADR 52's
Status points here. The reactor `DcbApplicationService` and its executors follow in a later pull request.

## Context

A `DcbDecider` (ADR 52) holds a `Function<C, DcbCriteria>`, and a `DcbCriteria` names CloudEvent type strings (ADR 47).
The decider has no `CloudEventConverter`, so it can't turn an event class into the type string the events are written
under. `DcbCriteriaBuilder` (ADR 66) does that, but it needs a converter or a `CloudEventTypeMapper`, which only the
queries and the subscriptions have.

The examples in this repository show what that costs. The appointment-scheduling deciders write
`DcbCriteria.type(ClinicianRegistered.class.getSimpleName())`, which matches only while `Bootstrap` configures
`ReflectionCloudEventTypeMapper.simple(DomainEvent.class)`. Change the mapper to `qualified()` and every one of those
deciders reads nothing and appends under a condition that matches nothing, with no error. word-guessing has its own
`KClass.eventType()` helper. course-enrollment uses tags only and gives up on narrowing by type.

#1224 is the second problem. When two rules need the same event types under different tags, the criteria repeat the
type list once per tag:

```kotlin
criteria.anyOf(
    criteria.types<StudentEnrolledInCourse, StudentDroppedCourse>().tags(course),
    criteria.types<StudentEnrolledInCourse, StudentDroppedCourse>().tags(student),
)
```

`DcbCriteria.tagsAnyOf(course, student)` takes no types, so it also matches every other event tagged with the course
or the student.

## Decision

**`DcbCriterion.tagsAnyOf(first, rest...)` and `tagsAnyOf(Collection<Tag>)` keep the criterion and add one of the
tags to each alternative.** `DcbCriteria.types("A", "B").tags(tenant).tagsAnyOf(course, student)` is
`DcbCriteria.anyOf(DcbCriteria.types("A", "B").tags(tenant, course), DcbCriteria.types("A", "B").tags(tenant, student))`.
Types and excluded types are kept in every alternative. One tag gives the single criterion `tags(existing + that tag)`
gives, and a tag supplied twice gives one alternative. The result is the same `Items` a hand-written `anyOf` builds, so the matcher, the MongoDB query, the
conflict markers and `DcbSnapshotKeys.canonicalKey` see nothing new, and the model stays the OR of items ADR 32
decided.

Keeping the existing tags is the reading the issue asked for. Replacing them, the way `tags(...)` does, would drop a
tenant tag without an error and leave "tenant and (course or student)" expressible only as a hand-written `anyOf`.
The javadoc says plainly that `tags(...)` replaces and `tagsAnyOf(...)` adds, because the two names read alike.

**A seeded `DcbCriteriaBuilder.tagsAnyOf` returns `boundary.tagsAnyOf(first, rest...)` instead of throwing.** ADR 66
made it throw because an OR of tags contradicted a single boundary. With the tags kept, it no longer does.
`all()` and `anyOf()` still throw on a seeded builder.

**A decider describes its read boundary as a `DecisionBoundary<E>`, a value in `dcb-dsl-common` that names event
classes and tags and holds no converter.** It is one of four kinds.

| Kind | Built with | Resolves to |
| --- | --- | --- |
| `EventSelector<E>` | `events(A.class, B.class)`, `taggedWith(tag, ...)`, `taggedWithAnyOf(tag, ...)` | one `DcbCriterion`, or the `Items` of `DcbCriterion.tagsAnyOf` |
| `AnyOf<E>` | `anyOf(boundary, ...)` | `DcbCriteria.anyOf` of each alternative's criteria |
| `Criteria<E>` | `of(dcbCriteria)` | the `DcbCriteria` it was given |
| `MatchAll<E>` | `all()` | `DcbCriteria.all()` |

An `EventSelector` has a set of classes matched as any-of, a set of tags matched as all-of, and at most one group of
tags where one is enough. It needs at least one class or tag, since "every event" is `DecisionBoundary.all()`. A second
`taggedWithAnyOf` on one selector is refused with a message that says to put every tag in one group, or to write one
selector per tag of the second group. Two groups would multiply into one alternative per pair of tags, and nothing in
the repository needs that. Excluded types are left out of `EventSelector`, since `of(DcbCriteria)` covers them.

`toCriteria(CloudEventTypeGetter<? super E>)` is the only place classes become strings. It expands a sealed type or an
enum with `EventTypeExpansion` (ADR 126) and refuses a type whose concrete types can't all be found, with the same
helper and the same messages `DcbCriteriaBuilder` uses. An `events(..)` call that has no `taggedWithAnyOf` resolves to
one criterion that holds the type strings of all its classes, and a boundary lifted with `of(...)` resolves to exactly
the criteria it was given. `DcbSnapshotKeys.canonicalKey` follows the structure of the criteria, so criteria written
another way, such as an `anyOf` with one criterion per type, get another key.

Tags start a selector as well as classes do. Kotlin and Java read like this:

```kotlin
decisionBoundary<DomainEvent> {
    events<StudentEnrolledInCourse, StudentUnenrolledFromCourse> { taggedWithAnyOf(course, student) }
    events<CourseDefined, CourseCancelled> { taggedWith(course) }
    taggedWith(student)
}
```

```java
DecisionBoundary.anyOf(
        DecisionBoundary.events(ClinicianRegistered.class).taggedWith(clinician),
        DecisionBoundary.taggedWithAnyOf(course, student));
```

The Kotlin `events<A>()`, `events<A, B>()` and `events<A, B, C>()` are reified members, each with an optional block,
and `events(A::class, ...)` takes any number of classes. Each call in the block adds one alternative. The model stores
`Class` rather than `KClass` or `KType`, because the type getter takes a `Class`, Java callers can build it, and
generic arguments mean nothing to an erased type mapping. `anyOf` takes `DecisionBoundary<? extends E>`, so a selector
over `CourseEvent` and one over `StudentEvent` combine into a `DecisionBoundary<DomainEvent>`.

Java infers the type of a call that another call follows from that call's arguments alone. So
`DecisionBoundary.events(CourseDefined.class).taggedWith(course)` is an `EventSelector<CourseDefined>`, and
`DecisionBoundary.taggedWith(tenant).taggedWithAnyOf(course, student)` is an `EventSelector<Object>`. Neither can be
returned as a `DecisionBoundary<DomainEvent>`, and the second can't be an alternative in an `anyOf` of `DomainEvent`
either. The caller names the base type, `DecisionBoundary.<DomainEvent>events(..)` or
`DecisionBoundary.<DomainEvent>taggedWith(..)`, and the javadoc of the three factories shows it. Kotlin callers of the
factories write `DecisionBoundary.taggedWith<DomainEvent>(..)`, and `decisionBoundary<DomainEvent> { }` needs neither.
Making the selector's narrowing methods generic would remove the need only with an unchecked cast, which also lets a
`CourseDefined` selector be typed as a selector of `String`.

`DcbDecider` takes the wildcard in its factories and not in its component. `fromBoundary` and `createWithBoundary` take
a `Function<C, ? extends DecisionBoundary<? extends E>>`, so a lambda that returns a boundary of a subtype of `E`, such as
the `EventSelector<CourseDefined>` that `events(CourseDefined.class)` infers, is accepted without naming `E`. That
doesn't fix a chain that starts from tags, which still needs the type named. The component stays
`Function<C, DecisionBoundary<E>>`. A wildcard component would make `boundary()` return `DecisionBoundary<? extends E>`,
and `adapt`, `compose` and the executors would have to capture it to combine or resolve two of them. The factory makes
the one unchecked widening from `? extends E` to `E`. It is safe because `toCriteria` takes a
`CloudEventTypeGetter<? super E>`, and a getter that accepts every `E` accepts the subtype the boundary names.

**The application service resolves the boundary with the `CloudEventConverter` it writes events with.**
`DcbApplicationService` gets a default `getCloudEventType(Class<? extends E>)` that throws
`UnsupportedOperationException` naming the fix, and `GenericDcbApplicationService` answers it with its converter.
Every path that runs a decider holds a `DcbApplicationService`, so one method reaches all of them. The boundary names
the type strings that converter's `getCloudEventType` returns for each class at resolution. A `CloudEventTypeMapper` is
optional for a `GenericCloudEventConverter`, so binding to the mapper would leave its users without class-based
boundaries.

Whether those strings are the ones the service writes is a separate promise. A `GenericCloudEventConverter` built with
the two-argument constructor has a getter that is `Class.getSimpleName()` whatever its conversion writes, and the
three-argument constructor is where its user gives the getter. Both DCB services compare the type the converter writes
for each event they append with `getCloudEventType` for the event's class, and refuse the append, writing nothing, when
they differ (#1625).

That check is narrower than a guarantee that a read is complete. It looks only at the events a command appends. A
command that appends nothing is never checked, and a converter that disagrees for some classes passes every command
that appends the others. A class selector reads only the events stored under the string the getter returns for that
class now. It misses an event stored under another string, whether written before a rename or a mapper change, by an
older converter or by another writer, and its append condition misses a concurrent write under that string. The escape
is a raw `DcbCriteria` that names those strings, composed with the class selector through `DecisionBoundary.anyOf(...)`
and `DecisionBoundary.of(DcbCriteria)`. The escape reads the old events only while the converter can still decode
them, because both DCB services decode the matched history before the decider runs. A rename keeps a decoder for the
old string for as long as history under it is read. With `GenericCloudEventConverter` that is the
`convertToDomainEvent` function, which can map the old string to the new class. With
`ReflectionCloudEventTypeMapper.simple(Function)` it is the function from the stored string to the class. A
`ReflectionCloudEventTypeMapper.qualified()` has no such mapping and loads the class the stored string names with
`Class.forName`, so the old class has to stay on the classpath. If the converter can't decode the old string, every
command whose boundary reads that history fails before its decider runs. The same limit held in 0.34.0, where a hand-written `DcbCriteria.type(...)`
string, and the Kotlin DCB DSL's class resolution through `getCloudEventType`, miss an event stored under another string
in the same way. A per-class set of stored type strings, read by every filter built from a class, would close renames.
This ADR doesn't decide it.

**`DcbDecider` holds a `Function<C, DecisionBoundary<E>>`, named `boundary`.** `from`, `create`, Kotlin's
`dcbDecider(criteria = ...)` and `toDcb` keep their signatures and lift a `DcbCriteria` with `DecisionBoundary.of`.
`criteria()` stays, deprecated, with the same JVM descriptor. It returns the raw function for a boundary built from
`DcbCriteria` and throws for a class-based one. The component is renamed so that Kotlin `inline` bodies compiled
against 0.34.0, which call `criteria()`, get the deprecated function rather than a `DecisionBoundary` cast to the wrong
type. The canonical constructor and record patterns change, and an OpenRewrite recipe rewrites
`new DcbDecider<>(...)` to `DcbDecider.from(...)` for callers that rebuild. The old and the new canonical constructor
erase to the same JVM descriptor, so a library compiled against 0.34.0 still links and passes a function that returns
`DcbCriteria`. The constructor wraps every boundary function in a `BoundaryFunction`, which lifts a `DcbCriteria` the
function returns with `DecisionBoundary.of`, so that library keeps working without a rebuild. A `BoundaryFunction` made
by `from` also keeps the `DcbCriteria` function it was given, so `criteria()` returns that function itself and a
decider that keeps its criteria behaves as in 0.34.0.

The Kotlin forms that take a `DecisionBoundary` can't share the names `dcbDecider` and `toDcb` with the forms that take
a `DcbCriteria`. Two overloads with the same JVM signature need a `@JvmName`, and that part compiled, but a call with two
positional lambdas, `dcbDecider(decider, { c -> .. }, { e -> .. })`, failed with "Overload resolution
ambiguity". The same call compiles against 0.34.0, so the overload would have broken source that this release doesn't
otherwise break. The
boundary forms are named `dcbDeciderWithBoundary` and `toDcbWithBoundary`, which are also the JVM names they had.
The criteria forms keep their names, signatures and positional calls.

Three alternatives were rejected.

- Teaching `DcbCriteria` to hold classes. Every consumer of `DcbCriteria`, the event stores, the subscription filters,
  `DcbCriteriaIdentity` and the snapshot keys, would need a converter or would have to refuse an unresolved criteria,
  and equality would depend on a converter. That reverses ADR 47.
- Placeholder type strings that the service rewrites. A caller that passes the criteria straight to `DcbEventStore`
  gets a read that matches nothing and an append condition that protects nothing, with no error.
- A converter passed to the decider factory. It puts the converter in domain code, and the decider's converter and the
  service's can disagree, which is the appointment-scheduling problem again.

A second decider type next to `DcbDecider` would keep 0.35.0 additive, but every executor on both stacks would exist
twice, and a typed decider and a raw one couldn't be composed without converting one of them.

## Consequences

- Once `DcbDecider` holds a `DecisionBoundary`, a decider names event classes and the service turns them into type
  strings through its converter, so the boundary follows the type mapper. The type a class selector resolves to is
  exactly the string the converter's getter returns at resolution, so that selector doesn't match an event stored under
  another string. A blank getter result is refused with an `IllegalArgumentException` that names the event class and
  the string. Any other result is kept as written, whitespace included, since `DcbCriterion` matches a type exactly as
  written. This ADR doesn't decide how to rename a persisted type.
- `DcbCriteria`, `DcbSnapshotKeys.canonicalKey`, the marker versions and the consistency tokens don't change. A decider
  that keeps its `DcbCriteria` gets the same criteria and the same snapshot key. A decider whose boundary moves to
  classes usually gets a different `DcbCriteria`, so a new snapshot key and one full read before the next snapshot, which is
  what ADR 61 intends when a boundary changes.
- A class-based boundary that misses a type `evolve` handles reads less than the decider needs and protects less than
  its invariant needs, with no error. A tags-only boundary can't make that mistake. The javadoc says so.
- `tagsAnyOf` pairs every tag with all of the criterion's types. A boundary that needs one type by course and another by
  student needs two criteria or two selectors, and the javadoc says so.
- Once `DcbApplicationService` has `getCloudEventType`, a hand-written decorator around it has to forward that method
  for a class-based boundary. One that doesn't makes such a boundary fail with `UnsupportedOperationException`.
  Boundaries built from `DcbCriteria` never call it.
- Every command handler whose event store may hold events under a type string decodes, reads and conflict-checks that
  string for as long as the store may hold such events. A rollout or a rollback changes which string is written, never
  which strings are read. When an application changes a type string while it moves to a class-based boundary, every
  handler reads both strings before any node writes the new one. After one event under the new string has committed,
  the earliest safe rollback target is the version that reads both, since an older handler filters that event out and
  can append from an incomplete state. A one-step cutover follows the same rule. The migration guide gives the order.
- Until the reactor pull request is merged, a boundary that names event classes runs on the blocking services only. The
  reactor executors still resolve the boundary without a converter and throw `IllegalStateException` for it, so a
  decider that a reactor service runs keeps the criteria forms.
- A Kotlin module compiled against 0.34.0 keeps the inlined `execute` bodies that call `dcbCriteriaFor`, which has no
  application service and throws for a boundary of event classes. Such a module has to be rebuilt before it gets one.
- The queries and the subscriptions keep `DcbCriteriaBuilder`. Both use the same expansion helper and the same
  `tagsAnyOf`. Accepting a `DecisionBoundary` in them is an additive overload for later.
