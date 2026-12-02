# PostgreSQL Velocity Store

Java 21 and PostgreSQL engine for exact event-time velocity features. The single-primary slice exposes `PostgresVelocityStore` for schema initialization, atomic contribution batches, multi-window queries and explicit summary publication. The standalone Java evaluator remains available for exact snapshot comparisons.

```powershell
mvn clean verify
python scripts/capacity.py
```

### Real PostgreSQL verification

Provide a fresh, disposable UTF-8 PostgreSQL database writable by the test role. Set its credentials in the process environment and run the same Maven suite. Without `VELOCITY_JDBC_URL`, the database tests skip.

```powershell
$env:VELOCITY_JDBC_URL = 'jdbc:postgresql://127.0.0.1:55423/velocity_java'
$env:VELOCITY_JDBC_USER = 'velocity'
$env:VELOCITY_JDBC_PASSWORD = '<disposable database password>'
mvn -B verify
```

`PostgresVelocityStore(DataSource, maxOverlayRows, maxReadRows)` accepts typed `Velocity.Event` and `Velocity.Feature` records. Call `initialize()` once before invoking `append` and `evaluate`. Use the same overlay budget across writers targeting the primary. Acknowledged append sequences can be retrieved by retrying the original batch. Call `compact(entity)` to publish the entity's accumulated state and free its overlay capacity.

Use a DataSource that leases independent primary connections with finite acquisition, network I/O and cancellation timeouts. The store defaults to 30 seconds per statement and 5 seconds per write lock wait. The five-argument constructor accepts explicit bounds in seconds. The Maven build treats Java compiler warnings as errors.

- [Architecture reconciliation and aggregation contract](docs/architecture.md)
- [Dependency-aware build plan](docs/build-plan.md)
- [User-authored feature definitions](docs/adr/0002-user-authored-definitions.md)
- [Reference evidence](docs/research/source-evidence.md)
- [Gate 2 workload reconciliation](docs/research/gate2-workload.md)
- [Gate 2 temporal experiment](docs/research/temporal-gate2.md)
- [Gate 2 PostgreSQL experiment](docs/research/postgres-gate2.md)
- [Capacity model and PostgreSQL experiment](docs/research/capacity.md)
- [Verification record](progress.md)
