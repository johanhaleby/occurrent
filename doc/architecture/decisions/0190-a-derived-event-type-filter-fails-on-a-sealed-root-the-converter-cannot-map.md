# 190. A derived event type filter fails on a sealed root the converter cannot map

Date: 2026-12-03

## Status

Accepted. Ships in 0.35.0.

## Context

[ADR 124](0124-a-saga-expands-a-declared-sealed-event-type.md) keeps a declared sealed interface or abstract class in
the expanded set, so that a `CloudEventTypeMapper` that writes a whole hierarchy under the root's type keeps matching.
Every caller that maps the set to CloudEvent types then asks the converter for the root's type. A converter that maps
only the concrete events throws there. In 0.34.0 the derivation failed with that exception as it was, so the message
named neither the declared type nor what to change.

## Considered and rejected

Leaving the root's type out of the filter when `getCloudEventType` throws a `RuntimeException` for it would let a
converter that maps only the concrete events work. It would also leave the type out when the converter fails only for a
moment. The filter then names fewer types than the declared type covers, with no error, so a durable subscription can store a
checkpoint past events stored under the root's type, and a DCB append condition can miss a concurrent append of that
type. AGENTS.md says no design may lose events, so I rejected it.

## Decision

A filter derived from a declared type names the CloudEvent type of the declared type and of every concrete type it
covers, as in 0.34.0. Whatever `getCloudEventType` throws fails the derivation. When it throws a `RuntimeException` for
an interface or an abstract class, such as a declared sealed root, the derivation throws an `IllegalStateException`
with the converter's exception as the cause. Its message names the type and says to return a CloudEvent type for it
from `getCloudEventType`, and to return the type events were already stored under for it if there are any. It says to
declare the concrete event types instead only if no event was ever stored under a CloudEvent type for the root, because
a filter derived from them leaves that type out, and a durable subscription with that filter would store a checkpoint
past those events. An `Error`, and an exception for a concrete type, propagate as they are.

`EventTypeExpansion.cloudEventTypesOf` wraps the exception, and every place that derives a filter maps its types
through it.

## Consequences

- A converter that maps the root gets the filters it got in 0.34.0.
- A converter that maps only the concrete events still fails a filter derived from the root, with a message that names
  the root.
- A caller that caught the converter's own exception from a derivation gets an `IllegalStateException` with that
  exception as its cause.
