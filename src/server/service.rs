use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt, TicketStatementQuery};
use arrow_flight::{FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use datafusion::execution::TaskContext;
use datafusion::execution::context::SQLOptions;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use prost::Message;
use tonic::{Request, Response, Status};

const TICKET_TTL: Duration = Duration::from_secs(60);
const MAX_PENDING_TICKETS: usize = 128;
type TicketId = [u8; 16];

struct PendingQuery {
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    expires_at: Instant,
}

pub(super) struct SqlService {
    context: SessionContext,
    pending: Mutex<HashMap<TicketId, PendingQuery>>,
}

impl SqlService {
    pub(super) fn new(context: SessionContext) -> Self {
        Self {
            context,
            pending: Mutex::new(HashMap::new()),
        }
    }

    fn pending(&self) -> Result<MutexGuard<'_, HashMap<TicketId, PendingQuery>>, Status> {
        self.pending
            .lock()
            .map_err(|_| Status::internal("pending query registry unavailable"))
    }

    fn issue_ticket(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        context: Arc<TaskContext>,
    ) -> Result<Ticket, Status> {
        let mut id = TicketId::default();
        getrandom::fill(&mut id)
            .map_err(|error| Status::internal(format!("generating query ticket: {error}")))?;
        let mut pending = self.pending()?;
        let now = Instant::now();
        pending.retain(|_, query| query.expires_at > now);
        if pending.len() >= MAX_PENDING_TICKETS {
            return Err(Status::resource_exhausted("too many pending query tickets"));
        }

        match pending.entry(id) {
            Entry::Vacant(entry) => entry.insert(PendingQuery {
                plan,
                context,
                expires_at: now + TICKET_TTL,
            }),
            Entry::Occupied(_) => return Err(Status::internal("query ticket collision")),
        };
        let handle = TicketStatementQuery {
            statement_handle: id.to_vec().into(),
        };
        Ok(Ticket::new(handle.as_any().encode_to_vec()))
    }

    fn take_query(&self, ticket: &TicketStatementQuery) -> Result<PendingQuery, Status> {
        let id = TicketId::try_from(ticket.statement_handle.as_ref())
            .map_err(|_| Status::not_found("unknown or expired query ticket"))?;
        self.pending()?
            .remove(&id)
            .filter(|query| query.expires_at > Instant::now())
            .ok_or_else(|| Status::not_found("unknown or expired query ticket"))
    }
}

#[tonic::async_trait]
impl FlightSqlService for SqlService {
    type FlightService = Self;

    async fn get_flight_info_statement(
        &self,
        query: CommandStatementQuery,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        if query.transaction_id.is_some() {
            return Err(Status::unimplemented("transactions are unavailable"));
        }

        let options = SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_copy(false)
            .with_allow_statements(false);
        let frame = self
            .context
            .sql_with_options(&query.query, options)
            .await
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let context = Arc::new(frame.task_ctx());
        let plan = frame
            .create_physical_plan()
            .await
            .map_err(|error| Status::invalid_argument(error.to_string()))?;
        let info = FlightInfo::new()
            .with_descriptor(request.into_inner())
            .try_with_schema(plan.schema().as_ref())
            .map_err(|error| Status::internal(error.to_string()))?;
        let ticket = self.issue_ticket(plan, context)?;
        Ok(Response::new(
            info.with_endpoint(FlightEndpoint::new().with_ticket(ticket)),
        ))
    }

    async fn do_get_statement(
        &self,
        ticket: TicketStatementQuery,
        _request: Request<Ticket>,
    ) -> Result<Response<<Self as FlightService>::DoGetStream>, Status> {
        let query = self.take_query(&ticket)?;
        let batches = execute_stream(query.plan, query.context)
            .map_err(|error| Status::internal(error.to_string()))?;
        let data = FlightDataEncoderBuilder::new()
            .with_schema(batches.schema())
            .build(batches.map_err(|error| FlightError::from(Status::internal(error.to_string()))))
            .map_err(Status::from);
        Ok(Response::new(Box::pin(data)))
    }
}

#[cfg(test)]
mod tests;
