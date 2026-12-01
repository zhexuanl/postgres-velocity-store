# PostgreSQL Velocity Store

Java 21 mathematical core for exact event-time velocity features. The evaluator accepts a caller-supplied snapshot of committed contributions. Maven 3.9 and JDK 21 or newer can build the jar and run the JUnit and JetCheck suite.

```powershell
mvn clean verify
python scripts/capacity.py
```

- [Architecture reconciliation and aggregation contract](docs/architecture.md)
- [Reference evidence](docs/research/source-evidence.md)
- [Gate 2 workload reconciliation](docs/research/gate2-workload.md)
- [Gate 2 temporal experiment](docs/research/temporal-gate2.md)
- [Gate 2 PostgreSQL experiment](docs/research/postgres-gate2.md)
- [Capacity model and PostgreSQL experiment](docs/research/capacity.md)
- [Verification record](progress.md)
