# ComposableDB architecture

ComposableDB is a research prototype for assembling a distributed analytical database from open source components. `composable-sql` is the Rust terminal client. `composable-sql-server` is the single-node Flight SQL server. The client submits statements and displays results. The server delegates SQL parsing, planning, and execution to DataFusion.

The Flight SQL interface is the boundary between the terminal client and the database. A compatible backend can serve the same client regardless of the language or libraries it uses internally.

## Client components

| Module | Libraries | Responsibility |
| --- | --- | --- |
| [`src/client/main.rs`](../src/client/main.rs) | Clap, Reedline, Tokio | Parses flags, opens the connection, and runs the interactive shell or a single statement. |
| [`src/client/flight.rs`](../src/client/flight.rs) | Arrow Flight SQL, Tonic | Manages the connection and fetches Arrow result streams from the server or its advertised locations. |
| [`src/client/output.rs`](../src/client/output.rs) | Arrow, `comfy-table` | Converts values from Arrow `RecordBatch` columns into terminal cells and counts the rows received. |

Under [`src/server`](../src/server), `main.rs` starts the local gRPC listener, `catalog.rs` registers the in-memory table, and `service.rs` handles statement planning, tickets, and result streaming.

The [gRPC tests](../src/server/service/tests.rs) live beside the service so the expiry test can access its private ticket registry. The test sets a ticket's expiration time directly, then sends a gRPC request to verify the server rejects it. This avoids waiting for the 60-second timeout. The service declares the module under `#[cfg(test)]`, so Rust compiles it only for test builds.

## Startup and query flow

The client connects to `--endpoint` before it shows the Reedline prompt or runs a statement passed with `-c`. The default is `http://127.0.0.1:50051`. If the connection fails, the process exits before opening the prompt. The interactive shell reuses its initial connection to submit later statements.

```mermaid
sequenceDiagram
    actor User
    participant Client as composable-sql
    participant Server as Flight SQL server
    participant Result as Advertised result location

    Client->>Server: Connect to --endpoint
    User->>Client: Submit SELECT 1 AS answer
    Client->>Server: GetFlightInfo with SQL statement
    Server-->>Client: FlightInfo with result endpoints and optional schema
    loop Each result endpoint in response order
        alt Reuse the original connection
            Client->>Server: DoGet with endpoint ticket
            Server-->>Client: Arrow data stream
        else Fetch from an advertised location
            Client->>Result: DoGet with endpoint ticket
            Result-->>Client: Arrow data stream
        end
    end
    Client-->>User: Terminal table and total row count
```

A result endpoint describes a stream to fetch. Its ticket identifies the data, and its locations say where the stream can be opened. A query can return multiple endpoints. The client reads them sequentially. When an endpoint lists no locations or explicitly advertises connection reuse, the client can fetch its stream from the original server. For endpoints that list alternatives, the client can try another location if opening a stream fails. An error while reading an open stream fails the query. The shell reports the error and returns to the prompt.

Arrow Flight decodes the streams into `RecordBatch` values. Each batch holds a group of rows as typed columns. The formatter uses the Arrow schema for column names and stores formatted cells for up to `--max-rows` rows, which defaults to 100. The client reads all batches for the final count and prints the table once all streams finish.

Statements submitted with `--update` or `\update` use a separate Flight SQL call that returns an affected row count.

## Single-node server

Tokio runs the server and Tonic serves Arrow Flight SQL over gRPC. The server registers a demo `sales` table in DataFusion using `MemTable`. DataFusion parses SQL through `sqlparser-rs`, resolves names and types, builds and optimizes the logical and physical plans, and executes the physical plan against the in-memory table.

`GetFlightInfo` runs planning and returns the result schema and one ticket. The server retains the physical plan and its DataFusion task context under that ticket. `DoGet` consumes the ticket, runs the plan, and passes the resulting Arrow record batch stream to Flight's encoder. The encoder receives the schema explicitly so an empty result still has column names. Tickets can be redeemed once within 60 seconds. The server holds at most 128 pending plans and discards expired entries when issuing a new ticket.

The server accepts read-only statements over plaintext gRPC on loopback. Write operations and session changes are disabled. The client can also connect to compatible external servers using plaintext or TLS.

## Scope of the prototype

Future milestones add local Parquet tables, remote Parquet over object storage, distributed execution with Balista, and caching and resource management with DataFusion and Foyer. Timing a CLI query includes statement submission, result transfer, Arrow decoding, and terminal formatting. Planning time, shuffle volume, and worker resource use require server instrumentation.

See [USAGE_NOTES.md](USAGE_NOTES.md) for run commands and [SERVER_INTEGRATION.md](SERVER_INTEGRATION.md) for engineering effort, functionality gaps, and API findings.
