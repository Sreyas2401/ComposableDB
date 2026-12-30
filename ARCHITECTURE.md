# ComposableDB architecture

ComposableDB is a research prototype for assembling a distributed analytical database from open source components. The first component is `composable-sql`, a Rust terminal client. It submits statements to an external Arrow Flight SQL server. The server and its query engine handle SQL parsing, planning, and execution. The client displays the results.

The Flight SQL interface is the boundary between the terminal client and the database. A compatible backend can serve the same client regardless of the language or libraries it uses internally.

## Client components

| Module | Libraries | Responsibility |
| --- | --- | --- |
| [`src/main.rs`](src/main.rs) | Clap, Reedline, Tokio | Parses flags, opens the connection, and runs the interactive shell or a single statement. |
| [`src/flight.rs`](src/flight.rs) | Arrow Flight SQL, Tonic | Manages the connection and fetches Arrow result streams from the server or its advertised locations. |
| [`src/output.rs`](src/output.rs) | Arrow, `comfy-table` | Converts values from Arrow `RecordBatch` columns into terminal cells and counts the rows received. |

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

## Scope of the prototype

The client supports plaintext gRPC and TLS with certificates verified against the system trust store. The server must accept clients without credentials.

The database side of the prototype will supply SQL execution, storage, scheduling, shuffle, and worker recovery. Those components will also need to report their own metrics. Timing a CLI query includes statement submission, result transfer, Arrow decoding, and terminal formatting, so it measures the client experience. Planning time, shuffle volume, and worker resource use require server instrumentation.

See [USAGE_NOTES.md](USAGE_NOTES.md) for run commands and connection troubleshooting.
