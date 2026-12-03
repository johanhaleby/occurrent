# 190. An expanded event type set holds only classes an event can have

Date: 2026-12-03

## Status

Accepted. Amends [ADR 124](0124-a-saga-expands-a-declared-sealed-event-type.md) on whether a declared interface or
abstract class stays in the set `EventTypeExpansion.expand` returns. Ships in 0.35.0.

## Context

ADR 124 kept the declared type in the expanded set, so that a `CloudEventTypeMapper` mapping a whole hierarchy onto
the type string of its root would keep matching. That reason holds only for a mapper whose `getCloudEventType` returns
the root's string for the root and another string for each concrete type, while it writes every event under the root's
string. Such a mapper writes a type that `getCloudEventType` of the event's own class doesn't return, and the DCB
application services refuse that append from 0.35.0.

A mapper that writes every event of the hierarchy under the root's string, and returns that string for each concrete
class too, matches through the concrete types alone. So the root adds nothing to a filter for it.

Keeping the root does cost something. Every caller that maps the expanded set to CloudEvent types asks the converter for
the type of a sealed interface or abstract class, and a converter that maps only the concrete events throws there. A
`DcbCriteriaBuilder.type(OrderEvent.class)` over such a converter fails before it builds the criterion.

## Decision

`expand` returns the concrete types each declared type covers. A declared interface or abstract class is left out, and a
concrete declared type stays in, first in its own expansion. A concrete class that is neither final nor sealed is
refused, as it was in 0.34.0.

`expandWhatCanBeFound` returns the same set as `expand` for a declared type whose concrete types can all be found. For
one whose concrete types can't all be found it still adds the declared type, since an event of an open hierarchy may be
written under that type. A saga with a `replacementFilter` reports the same `eventTypes()` as one without, which ADR 124
relies on.

## Consequences

- `Saga.eventTypes()` of a saga that declares a sealed interface or abstract class no longer contains it, and the
  derived filters of subscriptions, queries, projections, snapshot views, `ExecuteFilter` and DCB criteria no longer
  name its CloudEvent type.
- A mapper that writes every event of a hierarchy under the root's string while `getCloudEventType` returns another
  string for a concrete class no longer matches those events through a derived filter. Its `getCloudEventType` has to
  return the type it writes, the same rule the DCB application services enforce on append.
- `ExecuteFilter.excludeTypes` of a sealed root no longer excludes the root's own CloudEvent type, which no event of a
  consistent converter has.
