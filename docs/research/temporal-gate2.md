# Gate 2 temporal experiment

## Contract and exact cover

- Indexed event time uses UTC epoch microseconds in `[0001-01-01T00:00Z, 10000-01-01T00:00Z)`, or `[-62135596800000000, 253402300800000000)`. A query can use the final tick as its exclusive endpoint. Root width is 1 µs through 366 days. Floor alignment follows mathematical division for negative timestamps. Under these bounds, alignment, midpoint calculation and the last occupied tick plus one all fit signed 64-bit arithmetic. PostgreSQL prototypes store the coordinate as `bigint`.
- The immutable base represents a complete, distinct logical event set. The overlay takes exact event projections. The caller supplies snapshot and coverage authority and the evaluator rejects any repeated identity. A late event's timestamp may fall anywhere in base time coverage. Commit coverage and event-time coverage are independent.
- Each entity/currency finds occupied roots by range seek. Nodes can overlap their ancestors, so choose the parent summary or descend into its disjoint children. Choose the summary only when its occupied span lies in one query band. Otherwise descend, or read the terminal's sorted timestamp atoms once across the shared request. Each atom contains exact predicate states for all contributions at that tick, so even a million tied events consume one atom per entity/currency. Gaps and omitted subtrees are empty by construction of the complete in-memory snapshot. A missing PostgreSQL row needs the stronger publication and directory contract.
- Fixed uses one terminal per occupied root. Adaptive splits a root only when it exceeds the terminal timestamp threshold, discarding unary branches. Partial terminals are disjoint and each contains at least one internal endpoint, giving at most `Q × T` boundary atoms per entity/currency for `Q` distinct nonempty query endpoints in that scope and a leaf cap of `T`. Sum those bounds across scopes. Fixed can read every atom in a crossing tile. Both still pay for selected summaries, occupied-root seeks and candidate traversal. Shorter fixed widths or binary seeks in large exact leaves remain comparators worth profiling against the extra adaptive nodes.
- A late append builds a new generation from prior timestamp atoms and new exact projections. Unaffected roots are shared. The experiment copies the global identity set and affected scopes' root directories, then rebuilds each touched root. Treat this as a compaction correctness model. A bounded overlay is the candidate foreground path. Its validation pass visits every supplied delta entry, including unrequested scopes.
- Timestamp atoms answer the two registered predicates in this prototype. Rebuilding a newly registered predicate, correcting a contributing identity or serving exact distinct requires authority over the retained source values and membership. Keep raw projections and state-version decisions open in the physical design.

The planner shares bands across windows and state across outputs with identical scope and interval. Linear folding uses as many as `O(WQ)` merges for `W` distinct windows. Range tree uses `O(Q)` merge preparation and `O(log Q)` merges per window. Suffix uses `O(Q)` merge preparation and one endpoint lookup plus direct state access per common-endpoint window. Arbitrary endpoints use the range tree. These bounds count merges. They exclude endpoint sorting, hash lookups and integer arithmetic.

## Reproduce

```powershell
mvn -B verify
java -cp 'target/classes;target/test-classes' io.velocity.TemporalExperiment
```

Use `:` as the classpath separator on Linux. The experiment builds both layouts with daily roots and a 32-atom cap. Checks use the verified raw evaluator before and during timing. The separate JetCheck suite compares all six layout/fold pairs directly to `ScanOracle` for fresh build, late append and base plus delta. Fixtures cover a 730-row sparse key, a 12,000-row gateway, 11 common-endpoint windows to match the catalogue's widest key by window count, and 128-window stress shapes. The 11 selected durations are synthetic.

## Observations

Observed on the local Windows JDK 25, compiling for Java 21. One directory seek in these contiguous query unions. Candidate count includes in-memory directory entries and examined adaptive children. The encoded byte estimate includes node ranges, a type marker, leaf counts, timestamp ticks and two exact aggregate states per node/atom. It excludes identity, entity/currency directories, Java object overhead and PostgreSQL framing. Allocation is measured on the current JVM thread. Each query pair has 100 warmups and 30 measured samples. Figures are useful for work comparisons. They do not represent a throughput or tail-latency test.

| Fixture | Layout / fold | Candidates / summaries | Boundary atoms / represented events | Merges | Numeric bytes | Build allocated B | Median query allocated B | Median µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Sparse, 128 common | Fixed / linear | 129 / 127 | 0 / 0 | 8,383 | 130,726 | 608,776 | 646,720 | 470.4 |
| Sparse, 128 common | Fixed / suffix | 129 / 127 | 0 / 0 | 383 | 130,726 | 608,776 | 176,816 | 269.4 |
| Gateway, 11 common | Fixed / linear | 2 / 0 | 6,000 / 6,000 | 6,066 | 996,401 | 5,614,136 | 847,960 | 256.1 |
| Gateway, 11 common | Adaptive / linear | 56 / 23 | 85 / 85 | 174 | 1,132,199 | 5,920,432 | 33,880 | 16.4 |
| Gateway, 11 common | Adaptive / suffix | 56 / 23 | 85 / 85 | 130 | 1,132,199 | 5,920,432 | 31,152 | 24.2 |
| Gateway, 128 common | Adaptive / linear | 460 / 162 | 1,148 / 1,148 | 9,566 | 1,132,199 | 5,897,640 | 770,432 | 362.9 |
| Gateway, 128 common | Adaptive / range tree | 460 / 162 | 1,148 / 1,148 | 2,141 | 1,132,199 | 5,897,640 | 368,264 | 217.6 |
| Gateway, 128 common | Adaptive / suffix | 460 / 162 | 1,148 / 1,148 | 1,566 | 1,132,199 | 5,897,640 | 344,536 | 177.4 |
| Gateway, 128 arbitrary | Fixed / range tree | 2 / 0 | 12,000 / 12,000 | 10,094 | 996,401 | 5,614,072 | 1,696,520 | 879.6 |
| Gateway, 128 arbitrary | Adaptive / linear | 784 / 201 | 3,190 / 3,190 | 19,763 | 1,132,199 | 5,897,616 | 1,585,792 | 683.9 |
| Gateway, 128 arbitrary | Adaptive / range tree | 784 / 201 | 3,190 / 3,190 | 4,785 | 1,132,199 | 5,897,616 | 700,736 | 388.4 |

Daily fixed roots fail the gateway boundary-work comparison. Adaptive cuts 6,000 boundary atoms to 85 in the 11-window fixture, while raising candidates from 2 to 56 and numeric representation size by 13.6%. The 128 arbitrary windows examine 784 adaptive candidates. Mapping those directly to database lookups could erase the CPU and allocation savings. Packed delivery must earn its place via fewer physical reads and acceptable transfer, TOAST and rewrite costs. Suffix and range tree reduce stress-case merge counts. The 11-window case gives little reason to force either across every request. Retain linear as a control and choose a planner threshold only after repeated runs across traffic shapes.
