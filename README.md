# Composable SQL

`ComposableDB` is a distributed analytics database built on the concept of building a data management system using existing open-source libraries. This is inspired from the paper `Composable Data Management System Manifesto`.

- [Client source](src/client) contains the command-line interface, Flight SQL connection, and terminal output.
- [Server source](src/server) contains the Flight SQL service, in-memory catalog, and protocol tests.
- [Usage notes](docs/USAGE_NOTES.md) cover running the client and server. See the [architecture](docs/ARCHITECTURE.md) for the query flow and the [integration notes](docs/SERVER_INTEGRATION.md) for research findings.
