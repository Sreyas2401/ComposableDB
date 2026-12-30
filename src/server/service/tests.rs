use anyhow::Result;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_flight::flight_service_server::FlightServiceServer;
use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_schema::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::{Channel, Endpoint, Server};

use super::*;
use crate::{catalog::demo_context, serve};

async fn start(context: SessionContext) -> Result<FlightSqlServiceClient<Channel>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    tokio::spawn(serve(
        listener,
        SqlService::new(context),
        std::future::pending(),
    ));
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .connect()
        .await?;
    Ok(FlightSqlServiceClient::new(channel))
}

fn ticket(info: &mut FlightInfo) -> Ticket {
    assert_eq!(info.endpoint.len(), 1);
    let endpoint = info.endpoint.pop().unwrap();
    assert!(endpoint.location.is_empty());
    endpoint.ticket.unwrap()
}

fn status_code(error: FlightError) -> Code {
    Status::from(error).code()
}

#[tokio::test]
async fn plans_and_streams_over_grpc() -> Result<()> {
    let context = demo_context()?;
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let chunks = (0..4)
        .map(|_| {
            RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1; 8192]))],
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    context.register_table(
        "numbers",
        Arc::new(MemTable::try_new(schema, vec![chunks])?),
    )?;
    let mut client = start(context).await?;

    let mut info = client.execute("SELECT 1 AS answer".into(), None).await?;
    assert_eq!(info.clone().try_decode_schema()?.field(0).name(), "answer");
    let batches: Vec<RecordBatch> = client
        .do_get(ticket(&mut info))
        .await?
        .try_collect()
        .await?;
    let answer = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(answer.values().as_ref(), &[1]);

    let mut info = client
        .execute(
            "SELECT region, SUM(amount) AS total FROM sales GROUP BY region ORDER BY region".into(),
            None,
        )
        .await?;
    let read_ticket = ticket(&mut info);
    let batches: Vec<RecordBatch> = client
        .do_get(read_ticket.clone())
        .await?
        .try_collect()
        .await?;
    let mut rows = Vec::new();
    for batch in &batches {
        let names = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let totals = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend((0..batch.num_rows()).map(|row| (names.value(row), totals.value(row))));
    }
    assert_eq!(rows, [("east", 30), ("west", 5)]);
    assert_eq!(
        status_code(client.do_get(read_ticket).await.err().unwrap()),
        Code::NotFound
    );

    let mut info = client
        .execute("SELECT amount FROM sales WHERE false".into(), None)
        .await?;
    let mut stream = client.do_get(ticket(&mut info)).await?;
    let mut row_count = 0;
    while let Some(batch) = stream.try_next().await? {
        row_count += batch.num_rows();
    }
    assert_eq!(row_count, 0);
    assert_eq!(stream.schema().unwrap().field(0).name(), "amount");

    let mut info = client
        .execute("SELECT id FROM numbers".into(), None)
        .await?;
    let mut stream = client.do_get(ticket(&mut info)).await?;
    let (mut batches, mut rows) = (0, 0);
    while let Some(batch) = stream.try_next().await? {
        batches += 1;
        rows += batch.num_rows();
    }
    assert!(batches > 1);
    assert_eq!(rows, 32_768);

    Ok(())
}

#[tokio::test]
async fn rejects_invalid_and_mutating_statements_then_accepts_a_query() -> Result<()> {
    let mut client = start(demo_context()?).await?;
    for sql in [
        "SELCT 1",
        "SELECT * FROM missing_table",
        "CREATE TABLE other (n BIGINT)",
        "INSERT INTO sales VALUES ('east', 99)",
        "COPY sales TO '/tmp/composable-sql-copy.csv' STORED AS CSV",
        "SET datafusion.execution.batch_size = 1",
    ] {
        let error = client.execute(sql.into(), None).await.unwrap_err();
        assert_eq!(status_code(error), Code::InvalidArgument, "{sql}");
    }
    let error = client
        .execute_update("INSERT INTO sales VALUES ('east', 99)".into(), None)
        .await
        .unwrap_err();
    assert_eq!(status_code(error), Code::Unimplemented);

    let mut info = client
        .execute("SELECT SUM(amount) FROM sales".into(), None)
        .await?;
    let batches: Vec<RecordBatch> = client
        .do_get(ticket(&mut info))
        .await?
        .try_collect()
        .await?;
    let sum = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(sum.values().as_ref(), &[35]);
    Ok(())
}

#[tokio::test]
async fn enforces_ticket_capacity_and_expiration() -> Result<()> {
    let context = demo_context()?;
    let frame = context.sql("SELECT 1").await?;
    let task = Arc::new(frame.task_ctx());
    let plan = frame.create_physical_plan().await?;
    let service = Arc::new(SqlService::new(context));
    let mut first = None;
    for _ in 0..MAX_PENDING_TICKETS {
        let ticket = service.issue_ticket(Arc::clone(&plan), Arc::clone(&task))?;
        first.get_or_insert(ticket);
    }
    let err = service
        .issue_ticket(Arc::clone(&plan), Arc::clone(&task))
        .unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);

    // Expire the first ticket explicitly so the test does not wait for the TTL.
    let first = first.unwrap();
    let envelope = arrow_flight::sql::Any::decode(first.ticket.clone())?;
    let handle = envelope
        .unpack::<TicketStatementQuery>()?
        .unwrap()
        .statement_handle;
    service
        .pending()?
        .get_mut(handle.as_ref())
        .unwrap()
        .expires_at = Instant::now();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = Arc::clone(&service);
    tokio::spawn(async move {
        Server::builder()
            .add_service(FlightServiceServer::from_arc(server))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
    });
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .connect()
        .await?;
    let mut client = FlightSqlServiceClient::new(channel);
    assert_eq!(
        status_code(client.do_get(first).await.err().unwrap()),
        Code::NotFound
    );
    client.execute("SELECT 1".into(), None).await?;
    Ok(())
}
