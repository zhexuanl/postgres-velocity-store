# 0002 — User-authored feature definitions

**Accepted architecture boundary.** The authored model and first supported subset below are provisional until the SDK and service contract pass conformance tests.

Users declare their event projections, entities, aggregations, windows and joins through a Chronon-style SDK. The SDK builds declarative definitions. The Java service validates, compiles and executes them, with gRPC using Protocol Buffers as the service contract. This path has no Thrift dependency. V001's `ALL`, `FAILED` and single nullable amount exercise the storage and coverage contract. The fraud catalogue provides representative definitions and load shapes. [V001 storage decision](0001-single-shard-prefix-and-fixed-tiles.md) · [Reference workload](../reference-workload.md) · [Definition fixture](../definitions-reference.json)

## Provisional authored model

| Object | Authored semantics |
| --- | --- |
| Event projection | Select a source event type and schema version. Declare typed field bindings and their presence, and project event identity, event time, key components and aggregate inputs. Each source in a common feature group must produce compatible types. |
| Entity | Declare an ordered tuple of typed key components. A single field and a composite tuple use the same model. Resolve the full tuple in the authenticated tenant's namespace and encode it without collisions across types, component boundaries or entity definitions. |
| GroupBy and aggregation | Bind projections to an entity. Declare a typed predicate, input or row count, optional dimensions such as currency, aggregate operation and named windows. The Java compiler determines the required mergeable state and which outputs can share it. |
| Window | Declare how a named window resolves from the request's evaluation time to an exact half-open UTC interval `[start, end)`. Use trailing fixed durations for the first slice. Calendar windows need explicit timezone, anchor and daylight-saving semantics before admission. |
| Join | Select versioned feature groups and map typed request fields to each group's entity keys. Return named outputs and optionally evaluate typed derivations over those outputs and declared request inputs. A join assembles feature reads. Cross-entity snapshot and write guarantees require their own contract. |

The Chronon SDK's `GroupBy`, `Aggregation`, `Window`, `JoinPart` and `Join` inform this vocabulary. Its compiler and service transport are independent implementation choices. [Source evidence](../research/source-evidence.md)

## Exact values across the SDK and service

- Carry event and evaluation instants as signed UTC epoch microseconds within the supported domain. Reject out-of-range or sub-microsecond inputs that would require truncation. Keep window bounds exact through Java execution.
- Carry money as an exact signed decimal value with declared scale and currency. Convert to signed minor units only when the conversion is exact and fits the admitted representation. Keep currency in the aggregation scope and preserve exact wide sums and rational averages over the wire. Fixed-scale decimal or integer components can use lossless encodings through client languages with limited numeric precision.
- Preserve field presence. A missing required input is an error. Optional absence and explicit null follow the projection's declared policy. Legitimate zero and false are values. Counts are zero for empty matches, and amount aggregates with no non-null amounts return null. Apply a default or rounding rule only when explicitly supported and authored. [Protobuf field presence](https://protobuf.dev/programming-guides/field_presence/)

## Definition versions and stored state

Register immutable, tenant-scoped definition versions. A request resolves its selected version and all referenced projection and group versions before executing. The Java compiler normalizes typed semantics into a versioned representation. Define identity over that representation, including the semantics of defaults and types. Protobuf field numbers identify wire fields. A fingerprint of serialized message bytes cannot identify semantic equivalence across client or schema versions. [Protobuf serialization and fingerprinting](https://protobuf.dev/programming-guides/serialization-not-canonical/)

Stored state compatibility depends on tenant and entity scope, source selection, projection and predicate semantics, dimensions, value type and null rules, and aggregate state semantics and format. Output names and requested windows may share window-independent state when those elements match and the stored coverage proves it. Incompatible definitions need compatible retained inputs to evaluate or rebuild. When the required inputs are unavailable, return an explicit history-unavailable error. Each state version needs independently established coverage before serving its summaries. [Committed prefix and publication](0001-single-shard-prefix-and-fixed-tiles.md)

## Rejection and conformance

Reject type errors, invalid key mappings, missing dependencies and cycles before making a definition available. Validate schema versions, operations and time bounds against supported capabilities. An error identifies the declaration and its failing condition. An accepted definition with an empty input region returns the defined empty value. The first conformance gate registers independently authored definitions via gRPC, compiles a fixed-duration count or exact sum in Java and compares results against the scan oracle. Include cross-language vectors for signed timestamps, precision, null and zero, and verify equivalent state reuse, incompatible version rejection and tenant isolation.

SDK implementation language, expression syntax, final wire fields and error codes remain open. Current-event inclusion, atomic evaluate-and-append, corrections, calendar and timezone policy, currency normalization, retention, variance and exact or approximate distinct need separate decisions before enabling their respective behavior.
