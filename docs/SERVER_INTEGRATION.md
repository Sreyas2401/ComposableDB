# Single-node server integration

The server accepts SQL over Arrow Flight SQL, plans and executes it with DataFusion, and streams Arrow record batches back to the existing client. The only application table is the deterministic in-memory `sales` fixture.

## Integration effort

The server contains **202 lines of production Rust** and **204 lines of test Rust**, counting nonblank lines excluding standalone comments. These counts include startup, the demo table, the ticket registry, and the Flight SQL handlers. Cargo configuration and documentation are counted separately from Rust. Parsing, name and type resolution, logical and physical planning, optimization, operators, and Arrow encoding come from dependencies.

The lockfile resolves DataFusion 56.1.0, sqlparser 0.63.0, Arrow Flight 60.2.0, Arrow array and schema crates 60.3.0, Tokio 1.55.0, and Tonic 0.14.9. It contains one version per Arrow crate, so DataFusion and Flight resolve to the same crate identity for `RecordBatch` and `Schema`. The server build still needs registry access to download the locked dependencies.

## Documentation and API quality

| Component | Assessment |
| --- | --- |
| Tokio | The runtime and listener APIs are small and well documented. The server uses the runtime macro, `TcpListener`, and Ctrl+C shutdown directly. [Tokio documentation](https://docs.rs/tokio/1/tokio/) |
| Tonic | The transport API covers serving an existing listener and graceful shutdown. The status API lets the server distinguish invalid SQL, missing tickets, and a full pending registry. [Tonic server API](https://docs.rs/tonic/0.14.9/tonic/transport/struct.Server.html) |
| Arrow Flight SQL | The service trait, response builders, and encoder cover the wire integration. The server source and example help explain wrapping `TicketStatementQuery` in a protobuf `Any` and how the service dispatches it. Pending query lifetime and capacity are application policy. [Flight SQL service source](https://arrow.apache.org/rust/src/arrow_flight/sql/server.rs.html) · [Flight encoder API](https://arrow.apache.org/rust/arrow_flight/encode/struct.FlightDataEncoderBuilder.html) |
| DataFusion and sqlparser-rs | The SQL and planning guides cover the common path. The versioned API and source were needed to confirm the read-only flags and how to preserve a task context while splitting planning from streaming execution. DataFusion owns the parser boundary, so the server does not depend on the parser's AST types. The upgrade guide documents changes to shared Arrow types, so check compatibility when updating either library. [DataFusion 56 planning guide](https://datafusion.apache.org/versions/56.0.0/library-user-guide/building-logical-plans.html) · [DataFusion 56 upgrade guide](https://datafusion.apache.org/versions/56.0.0/library-user-guide/upgrading/56.0.0.html) |

## Missing functionality

- The server implements statement queries and result retrieval. Prepared statements, parameter binding, protocol catalog metadata, transactions, uploads, SQL writes, and session mutations are outside this milestone.
- The server listens on loopback and uses plaintext gRPC. Remote access, server TLS, and authentication are deferred.
- Pending tickets are bounded. Active query quotas, managed caching, and failure recovery are future work.
- The remaining prototype sequence is local Parquet, remote Parquet over object storage, Balista distributed execution, DataFusion and Foyer caching and resource management, then benchmarking and reliability testing.

## Verification

The gRPC tests cover a literal query, grouped aggregation and ordering, empty results with schema, multiple batches, invalid SQL, missing tables, rejected mutations, ticket reuse, expiry, and capacity. Formatting and manifest checks passed, and the client-only build passed with the updated lockfile. The server build and gRPC tests were blocked on downloading dependencies, so the query results below are expected outcomes.

```sh
cargo build --locked
cargo test --locked --features server --bin composable-sql-server
cargo run --locked --features server --bin composable-sql-server
```

In a second terminal, run `cargo run --locked` to open the client shell, or use `-c` to run a single query. `SELECT 1 AS answer` should return `1`. The grouped query below should return `east = 30` and `west = 5`.

```sql
SELECT region, SUM(amount) AS total
FROM sales
GROUP BY region
ORDER BY region;
```
