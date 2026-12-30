use std::time::Duration;

use anyhow::{Context, Result, anyhow, ensure};
use arrow_flight::FlightEndpoint;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::TryStreamExt;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

use crate::output::QueryOutput;

type FlightClient = FlightSqlServiceClient<Channel>;

pub struct SqlClient {
    coordinator: FlightClient,
    tls: bool,
}

impl SqlClient {
    pub async fn connect(address: &str) -> Result<Self> {
        let tls = address.starts_with("https://");
        Ok(Self {
            coordinator: connect(address).await?,
            tls,
        })
    }

    pub async fn update(&mut self, sql: String) -> Result<i64> {
        self.coordinator
            .execute_update(sql, None)
            .await
            .context("executing Flight SQL update")
    }

    pub async fn query(&mut self, sql: String, max_rows: usize) -> Result<QueryOutput> {
        let mut info = self
            .coordinator
            .execute(sql, None)
            .await
            .context("submitting Flight SQL query")?;
        let endpoints = std::mem::take(&mut info.endpoint);
        let schema = if info.schema.is_empty() {
            None
        } else {
            Some(
                info.try_decode_schema()
                    .context("decoding Flight SQL result schema")?,
            )
        };
        let mut output = QueryOutput::new(schema.as_ref(), max_rows);

        for (index, endpoint) in endpoints.into_iter().enumerate() {
            let mut stream = self
                .open_stream(endpoint)
                .await
                .with_context(|| format!("opening result endpoint {}", index + 1))?;
            while let Some(batch) = stream
                .try_next()
                .await
                .with_context(|| format!("reading result endpoint {}", index + 1))?
            {
                output.push(&batch)?;
            }
            if let Some(schema) = stream.schema() {
                output.set_header(schema);
            }
        }
        Ok(output)
    }

    async fn open_stream(&mut self, endpoint: FlightEndpoint) -> Result<FlightRecordBatchStream> {
        let ticket = endpoint.ticket.context("result endpoint has no ticket")?;
        if endpoint.location.is_empty() {
            return Ok(self.coordinator.do_get(ticket).await?);
        }

        let mut last_error = anyhow!("no supported result locations");
        for location in endpoint.location {
            if location.uri == "arrow-flight-reuse-connection://?" {
                match self.coordinator.do_get(ticket.clone()).await {
                    Ok(stream) => return Ok(stream),
                    Err(error) => last_error = error.into(),
                }
                continue;
            }
            let address = if let Some(host) = location.uri.strip_prefix("grpc+tls://") {
                format!("https://{host}")
            } else if !self.tls {
                let Some(host) = location
                    .uri
                    .strip_prefix("grpc+tcp://")
                    .or_else(|| location.uri.strip_prefix("grpc://"))
                else {
                    continue;
                };
                format!("http://{host}")
            } else {
                continue;
            };

            let result = async {
                let mut worker = connect(&address).await?;
                Ok(worker.do_get(ticket.clone()).await?)
            }
            .await;
            match result {
                Ok(stream) => return Ok(stream),
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    }
}

async fn connect(address: &str) -> Result<FlightClient> {
    ensure!(
        address.starts_with("http://") || address.starts_with("https://"),
        "endpoint must use http:// or https://"
    );
    let mut endpoint = Endpoint::from_shared(address.to_owned())
        .context("invalid Flight SQL endpoint")?
        .connect_timeout(Duration::from_secs(5));
    if address.starts_with("https://") {
        endpoint = endpoint.tls_config(ClientTlsConfig::new().with_native_roots())?;
    }
    let channel = endpoint
        .connect()
        .await
        .with_context(|| format!("connecting to Flight SQL at {address}"))?;
    Ok(FlightClient::new(channel))
}
