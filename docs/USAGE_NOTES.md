`composable-sql` is the Rust terminal client for the distributed database prototype.
It requires a running Arrow Flight SQL server that accepts unauthenticated clients.
The server determines which SQL statements and dialects are supported.

The client is where you type SQL. Arrow Flight SQL is the protocol it uses to
send statements to the server and receive results. If you type `SELECT 1`, the
client sends that statement, the server executes it, and the client displays
the returned value. This repo includes a single-node Flight SQL server that
uses DataFusion as its query engine.

The current startup sequence connects to the server before showing the
interactive prompt. By default, it connects to `http://127.0.0.1:50051`.
If you see `Connection refused`, check that a server is listening at that
address. If your server runs elsewhere, pass its address with
`--endpoint http://HOST:PORT`.

Start the local server from the repo in one terminal:

```sh
cargo run --features server --bin composable-sql-server
```

Then open another terminal and use one of the client commands below. The
local server accepts read-only queries and comes with an in-memory `sales`
table. Try `SELECT region, SUM(amount) AS total FROM sales GROUP BY region ORDER BY region`.

| File | Role |
| --- | --- |
| [src/client/main.rs](../src/client/main.rs) | Parses CLI arguments with Clap, then opens the Reedline shell or runs a single statement. |
| [src/client/flight.rs](../src/client/flight.rs) | Sends statements over Arrow Flight SQL and receives results as Arrow `RecordBatch` values. |
| [src/client/output.rs](../src/client/output.rs) | Formats query results as terminal tables with `comfy-table`. |

```sh
# Open the interactive shell
cargo run -- --endpoint http://127.0.0.1:50051

# Run one query and exit
cargo run -- --endpoint http://127.0.0.1:50051 -c 'SELECT 1 AS answer'
```

In the shell, Enter submits the current statement and Ctrl+O inserts a newline.
Use the Up and Down arrows to navigate session history. Type `\help` for shell
commands or `\q` to exit. Use `\update SQL` in the shell or `--update -c 'SQL'`
on the command line for statements that return an affected row count.

Use `https://` to connect with TLS and verify the server certificate against the
system trust store. The client reads Flight SQL result endpoints in the order
returned by the server, decoding each stream into Arrow record batches.
It displays up to 100 rows by default and reads the remaining rows to count
the full result. Change the display limit with `--max-rows`.
