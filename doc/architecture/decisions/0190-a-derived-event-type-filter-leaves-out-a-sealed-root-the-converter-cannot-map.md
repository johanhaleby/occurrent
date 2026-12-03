# 190. A derived event type filter leaves out a sealed root the converter cannot map

Date: 2026-12-03

## Status

Accepted. Amends [ADR 124](0124-a-saga-expands-a-declared-sealed-event-type.md) on the CloudEvent types a filter
derived from a declared sealed interface or abstract class names. Ships in 0.35.0.

## Context

ADR 124 keeps a declared sealed interface or abstract class in the expanded set, so that a `CloudEventTypeMapper` that
writes a whole hierarchy under the root's type keeps matching. Every caller that maps the set to CloudEvent types then
asks the converter for the root's type. A converter that maps only the concrete events throws there, and a
`DcbCriteriaBuilder.type(OrderEvent.class)` over it fails before it builds the criterion.

Leaving the root out of the set fixes that converter, but a filter would then stop reading events stored under the
root's type by a converter that maps the root.

## Decision

A filter derived from a declared type names the CloudEvent type of every concrete type the declared type covers. For a
declared sealed interface or abstract class it also names the type `getCloudEventType` returns for it, and leaves that
type out when the call throws a `RuntimeException`. `getCloudEventType` declares no checked exception, and a converter
that refuses a class with `require` or `error` throws a `RuntimeException`. An `Error`, Kotlin's `TODO()` say, or an
exception for a concrete type still fails the filter.

`EventTypeExpansion.expand` returns the concrete types. `withSealedRoots` puts each declared sealed root in front of
them, and `cloudEventTypesOf` maps the result. `Saga.eventTypes()` holds the root, as in 0.34.0.

## Consequences

- A converter that maps only the concrete events works with a sealed root in sagas, subscriptions, queries,
  projections, snapshot views, `ExecuteFilter` and `DcbCriteriaBuilder`.
- A converter that maps the root gets the filters it got in 0.34.0, and `ExecuteFilter.excludeTypes` of a sealed root
  still excludes the root's type.
- A Kotlin `subscribe<E>()` declared with the root and no subscription id still asks the converter for the root's type,
  since that type is its default id.
