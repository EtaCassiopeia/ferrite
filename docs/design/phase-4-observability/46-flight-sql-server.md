# Task 46: Arrow Flight SQL Server

**Phase**: 4 - Observability & Query Layer
**Depends on**: 45 (DataFusion TableProvider for workflow_journal)
**Blocks**: None
**Estimated size**: Large PR

---

## Objective

Implement a `FerriteFlightSqlServer` that wraps the DataFusion SessionContext (with registered workflow and journal table providers) behind the Arrow Flight SQL protocol. This exposes ferrite's workflow data over a gRPC endpoint that any Flight SQL-compatible client (DBeaver, Tableau, custom scripts using `arrow-flight` or `adbc`) can connect to and query with standard SQL.

## What to Implement

### `ferrite-datafusion/Cargo.toml` (additional dependencies)

```toml
[dependencies]
# ... existing from task 44 ...
arrow-flight = { version = "54", features = ["flight-sql-experimental"] }
tonic = "0.12"
prost = "0.13"
futures = "0.3"
tokio-stream = "0.1"
bytes = "1"
```

### `ferrite-datafusion/src/flight.rs`

#### Server Struct

```rust
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any as ProstAny, CommandGetCatalogs,
    CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes, CommandGetTables,
    CommandPreparedStatementQuery, CommandStatementQuery, ProstMessageExt,
    SqlInfo, TicketStatementQuery,
};
use arrow_flight::{
    FlightDescriptor, FlightEndpoint, FlightInfo, HandshakeRequest,
    HandshakeResponse, SchemaAsIpc, Ticket,
};
use datafusion::execution::context::SessionContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::stream::BoxStream;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

/// Arrow Flight SQL server backed by DataFusion with ferrite table providers.
pub struct FerriteFlightSqlServer {
    /// DataFusion session with registered ferrite tables.
    ctx: Arc<SessionContext>,
    /// Active prepared statements, keyed by handle.
    prepared_statements: Arc<Mutex<HashMap<String, String>>>,
}

impl FerriteFlightSqlServer {
    pub fn new(ctx: Arc<SessionContext>) -> Self {
        Self {
            ctx,
            prepared_statements: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Create a new server with ferrite tables pre-registered.
    pub async fn with_backend(
        backend: Arc<dyn ferrite_core::backend::QueryableBackend>,
    ) -> datafusion::error::Result<Self> {
        let ctx = SessionContext::new();
        crate::register_ferrite_tables(&ctx, backend)?;
        Ok(Self::new(Arc::new(ctx)))
    }

    /// Execute a SQL query and return a stream of RecordBatches.
    async fn execute_query(
        &self,
        query: &str,
    ) -> Result<SendableRecordBatchStream, Status> {
        let df = self
            .ctx
            .sql(query)
            .await
            .map_err(|e| Status::internal(format!("query planning failed: {e}")))?;

        df.execute_stream()
            .await
            .map_err(|e| Status::internal(format!("query execution failed: {e}")))
    }
}
```

#### FlightSqlService Implementation

```rust
#[tonic::async_trait]
impl FlightSqlService for FerriteFlightSqlServer {
    type FlightService = FerriteFlightSqlServer;

    // ---- GetFlightInfo: Plan the query, return schema ----

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let sql = &query.query;
        tracing::info!(%sql, "Flight SQL: GetFlightInfo for statement");

        // Plan the query to get the schema
        let df = self
            .ctx
            .sql(sql)
            .await
            .map_err(|e| Status::internal(format!("planning failed: {e}")))?;

        let schema = df.schema().into();
        let arrow_schema = SchemaAsIpc::new(&schema, &Default::default());

        // Create a ticket that encodes the query for DoGet
        let ticket = TicketStatementQuery {
            statement_handle: sql.as_bytes().into(),
        };
        let ticket_bytes = ticket.as_any().encode_to_vec();

        let endpoint = FlightEndpoint::new()
            .with_ticket(Ticket::new(ticket_bytes));

        let flight_info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("schema encoding failed: {e}")))?
            .with_endpoint(endpoint)
            .with_descriptor(FlightDescriptor::new_cmd(sql.as_bytes().to_vec()));

        Ok(Response::new(flight_info))
    }

    // ---- DoGet: Execute the query, stream RecordBatches ----

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<BoxStream<'static, Result<arrow_flight::FlightData, Status>>>, Status> {
        let sql = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid statement handle"))?;

        tracing::info!(%sql, "Flight SQL: DoGet for statement");

        let stream = self.execute_query(&sql).await?;
        let flight_stream = flight_data_stream_from_batches(stream);

        Ok(Response::new(Box::pin(flight_stream)))
    }

    // ---- Prepared statements ----

    async fn do_action_create_prepared_statement(
        &self,
        query: ActionCreatePreparedStatementRequest,
        _request: Request<arrow_flight::Action>,
    ) -> Result<ActionCreatePreparedStatementResult, Status> {
        let handle = Uuid::new_v4().to_string();
        let sql = query.query.clone();

        tracing::debug!(handle = %handle, sql = %sql, "creating prepared statement");

        // Validate the query by planning it
        let df = self
            .ctx
            .sql(&sql)
            .await
            .map_err(|e| Status::internal(format!("invalid query: {e}")))?;

        let schema = df.schema().into();
        let schema_bytes = schema_to_ipc_bytes(&schema)?;

        self.prepared_statements
            .lock()
            .await
            .insert(handle.clone(), sql);

        Ok(ActionCreatePreparedStatementResult {
            prepared_statement_handle: handle.into(),
            dataset_schema: schema_bytes.into(),
            parameter_schema: Default::default(),
        })
    }

    async fn do_action_close_prepared_statement(
        &self,
        query: ActionClosePreparedStatementRequest,
        _request: Request<arrow_flight::Action>,
    ) -> Result<(), Status> {
        let handle = String::from_utf8(query.prepared_statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid handle"))?;

        self.prepared_statements.lock().await.remove(&handle);
        Ok(())
    }

    async fn get_flight_info_prepared_statement(
        &self,
        cmd: CommandPreparedStatementQuery,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let handle = String::from_utf8(cmd.prepared_statement_handle.to_vec())
            .map_err(|_| Status::invalid_argument("invalid handle"))?;

        let sql = self
            .prepared_statements
            .lock()
            .await
            .get(&handle)
            .cloned()
            .ok_or_else(|| Status::not_found("prepared statement not found"))?;

        // Delegate to statement handler
        let query = CommandStatementQuery { query: sql, transaction_id: None };
        self.get_flight_info_statement(query, Request::new(FlightDescriptor::default()))
            .await
    }

    // ---- Metadata queries ----

    async fn get_flight_info_catalogs(
        &self,
        _query: CommandGetCatalogs,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        // Return a single catalog "ferrite"
        Err(Status::unimplemented("catalogs not yet supported"))
    }

    async fn get_flight_info_schemas(
        &self,
        _query: CommandGetDbSchemas,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("schemas not yet supported"))
    }

    async fn get_flight_info_tables(
        &self,
        _query: CommandGetTables,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        // Return workflow_instances and workflow_journal
        Err(Status::unimplemented("table listing not yet supported"))
    }

    async fn get_flight_info_table_types(
        &self,
        _query: CommandGetTableTypes,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("table types not yet supported"))
    }

    async fn get_flight_info_sql_info(
        &self,
        _query: CommandGetSqlInfo,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("sql info not yet supported"))
    }

    // ---- Handshake (no auth by default) ----

    async fn do_handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<BoxStream<'static, Result<HandshakeResponse, Status>>>, Status> {
        // No authentication required by default
        let response = HandshakeResponse {
            protocol_version: 0,
            payload: Default::default(),
        };
        let stream = futures::stream::once(async { Ok(response) });
        Ok(Response::new(Box::pin(stream)))
    }
}
```

#### Helper: RecordBatch Stream to FlightData Stream

```rust
use arrow_flight::{FlightData, SchemaAsIpc, utils::flight_data_from_arrow_batch};
use arrow::ipc::writer::IpcWriteOptions;
use futures::StreamExt;

fn flight_data_stream_from_batches(
    mut batch_stream: SendableRecordBatchStream,
) -> impl futures::Stream<Item = Result<FlightData, Status>> {
    let schema = batch_stream.schema();
    let options = IpcWriteOptions::default();

    // First message: schema
    let schema_flight_data = SchemaAsIpc::new(&schema, &options)
        .try_into()
        .map_err(|e: arrow::error::ArrowError| Status::internal(e.to_string()));

    let data_stream = async_stream::stream! {
        // Yield schema first
        yield schema_flight_data;

        // Then yield each RecordBatch
        while let Some(batch_result) = batch_stream.next().await {
            match batch_result {
                Ok(batch) => {
                    let (flight_dicts, flight_batch) =
                        flight_data_from_arrow_batch(&batch, &options);
                    for dict in flight_dicts {
                        yield Ok(dict);
                    }
                    yield Ok(flight_batch);
                }
                Err(e) => {
                    yield Err(Status::internal(format!("batch error: {e}")));
                }
            }
        }
    };

    data_stream
}

fn schema_to_ipc_bytes(schema: &arrow::datatypes::Schema) -> Result<Vec<u8>, Status> {
    let options = IpcWriteOptions::default();
    let ipc = SchemaAsIpc::new(schema, &options);
    let ipc_bytes: FlightData = ipc
        .try_into()
        .map_err(|e: arrow::error::ArrowError| Status::internal(e.to_string()))?;
    Ok(ipc_bytes.data_header.to_vec())
}
```

### Engine Integration

Expose the Flight SQL server as an engine configuration option in `ferrite-core/src/engine.rs`:

```rust
impl EngineBuilder {
    /// Enable the Arrow Flight SQL server on the given address.
    /// This exposes workflow data for SQL querying via gRPC.
    pub fn flight_sql(mut self, listen_addr: &str) -> Self {
        self.flight_sql_addr = Some(listen_addr.to_string());
        self
    }
}
```

And the startup logic in `ferrite-datafusion/src/flight.rs`:

```rust
use arrow_flight::sql::server::FlightSqlServiceServer;
use tonic::transport::Server;

/// Start the Arrow Flight SQL gRPC server.
pub async fn start_flight_sql_server(
    addr: &str,
    backend: Arc<dyn QueryableBackend>,
) -> Result<(), Box<dyn std::error::Error>> {
    let service = FerriteFlightSqlServer::with_backend(backend).await?;
    let svc = FlightSqlServiceServer::new(service);

    let addr: std::net::SocketAddr = addr.parse()?;
    tracing::info!(%addr, "Arrow Flight SQL server starting");

    Server::builder()
        .add_service(svc)
        .serve(addr)
        .await?;

    Ok(())
}
```

### Usage Example

```rust
let engine = Engine::builder()
    .backend(SqliteBackend::open("./ferrite.db").await?)
    .flight_sql("0.0.0.0:50051")
    .build()
    .await?;

engine.start().await?;
// Flight SQL is now available at grpc://localhost:50051
```

Clients connect with any Flight SQL driver:

```python
# Python client using adbc_driver_flightsql
import adbc_driver_flightsql.dbapi

conn = adbc_driver_flightsql.dbapi.connect("grpc://localhost:50051")
cursor = conn.cursor()
cursor.execute("""
    SELECT w.id, w.name, COUNT(j.seq) as steps
    FROM workflow_instances w
    JOIN workflow_journal j ON w.id = j.workflow_id
    GROUP BY w.id, w.name
""")
for row in cursor.fetchall():
    print(row)
```

```bash
# Or using the arrow-flight CLI
echo "SELECT * FROM workflow_instances WHERE status = 'running'" | \
    flight_sql_client --host localhost --port 50051
```

## Design Notes

- The Flight SQL server is stateless except for prepared statement handles. Each query creates a fresh DataFusion execution plan, which reads from SQLite via the table providers. This means the server reflects the latest data on every query.
- We use `TicketStatementQuery` to pass the SQL string from `GetFlightInfo` to `DoGet`. This is the simplest approach. A production system might use a query ID and cache the physical plan, but for ferrite's use case (operational queries, not high-throughput analytics), the simplicity is preferable.
- Authentication is not implemented in the initial version (`do_handshake` accepts all connections). This is intentional -- ferrite is an embedded engine, and the Flight SQL endpoint is typically only exposed on localhost or within a trusted network. Authentication can be added later via tonic interceptors.
- The `CommandGetTables`, `CommandGetCatalogs`, etc. metadata endpoints return `Unimplemented` initially. These are needed for full JDBC/ODBC compatibility but not for basic SQL querying. They can be implemented incrementally.
- The server runs as a tokio task spawned during engine startup. It shares the same backend connection pool as the engine, so there is no additional SQLite connection overhead.
- Arrow Flight SQL was chosen over a custom REST API because it provides zero-copy data transfer for large result sets and has broad client support (JDBC, ODBC, Python ADBC, Rust `arrow-flight`).

## Acceptance Criteria

- [ ] `FerriteFlightSqlServer` implements `FlightSqlService`
- [ ] `get_flight_info_statement` plans a SQL query and returns the result schema
- [ ] `do_get_statement` executes a SQL query and streams RecordBatches as FlightData
- [ ] Prepared statement creation validates the query and returns a schema
- [ ] Prepared statement execution runs the stored query
- [ ] Prepared statement close removes the handle from the map
- [ ] `do_handshake` accepts connections without authentication
- [ ] `start_flight_sql_server()` binds to the configured address and serves gRPC
- [ ] `engine.builder().flight_sql("0.0.0.0:50051")` enables the server at startup
- [ ] Schema FlightData message is sent before RecordBatch data messages
- [ ] RecordBatch streaming handles multiple batches correctly
- [ ] Error in query planning returns gRPC `INTERNAL` status with descriptive message
- [ ] Error in query execution returns gRPC `INTERNAL` status with descriptive message
- [ ] Integration test: start server, connect with Rust `FlightSqlServiceClient`, execute query, verify results
- [ ] Integration test: `SELECT * FROM workflow_instances` returns correct schema and data
- [ ] Integration test: `SELECT * FROM workflow_journal WHERE workflow_id = ?` returns filtered results
- [ ] Integration test: JOIN query between both tables returns correct results
