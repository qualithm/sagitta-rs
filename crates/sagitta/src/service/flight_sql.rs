//! Flight SQL commands: statements, prepared statements and metadata.

use std::sync::Arc;
use std::time::Instant;

use arrow_flight::{
  FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, PutResult,
  sql::{
    Command, CommandPreparedStatementQuery, CommandPreparedStatementUpdate,
    DoPutPreparedStatementResult, DoPutUpdateResult,
  },
};
use futures::{Stream, StreamExt};
use prost::Message;
use tonic::{Response, Status};
use tracing::{debug, info, warn};

use crate::interceptor::InterceptContext;
use crate::metadata::{MetadataEngine, MetadataQuery};
use crate::service::auth::require_write;
use crate::service::{SagittaService, stream_read_status, to_completion};
use crate::sql::SqlEngine;
use crate::ticket::{TicketKind, ticket};

impl SagittaService {
  /// Run a Flight SQL metadata command as `ctx`'s caller. `GetTables` and `GetDbSchemas` read
  /// through the caller's store ([`Store::for_caller`](crate::Store::for_caller)), so they list
  /// only what it lists; the rest read no stored data and never ask for it.
  pub(super) async fn run_metadata_query(
    &self,
    query: &MetadataQuery,
    ctx: &InterceptContext,
  ) -> Result<(arrow_schema::SchemaRef, Vec<Arc<arrow_array::RecordBatch>>), Status> {
    let result = if MetadataEngine::reads_store(query) {
      let store = self.caller_store(ctx).await?;
      self
        .metadata_engine
        .with_store(store)
        .execute_metadata_query(query)
        .await?
    } else {
      self.metadata_engine.execute_metadata_query(query).await?
    };
    Ok(result)
  }

  /// Handle Flight SQL commands via CMD descriptor with the remaining stream.
  ///
  /// `CommandPreparedStatementQuery` binds parameters, which any authenticated
  /// caller may do. Every other command, including one this server does not
  /// recognise, requires write access.
  #[allow(clippy::result_large_err)]
  pub(super) async fn do_put_cmd_with_stream<S>(
    &self,
    cmd: bytes::Bytes,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let command = SqlEngine::parse_command(&cmd)?;

    match command {
      Command::CommandPreparedStatementQuery(prepared_cmd) => {
        // Parameter binding: client sends parameter values in the stream
        self
          .do_put_prepared_statement_parameters(prepared_cmd, first, stream, ctx)
          .await
      }
      Command::CommandPreparedStatementUpdate(prepared_cmd) => {
        require_write(ctx)?;
        self
          .do_put_prepared_statement_update(prepared_cmd, first, stream, ctx)
          .await
      }
      _ => {
        require_write(ctx)?;
        self.do_put_cmd(cmd, ctx).await
      }
    }
  }

  /// Handle parameter binding via DoPut for prepared statement queries.
  ///
  /// The client sends parameter values as Arrow IPC data to bind to the statement.
  #[allow(clippy::result_large_err)]
  async fn do_put_prepared_statement_parameters<S>(
    &self,
    cmd: CommandPreparedStatementQuery,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let handle = &cmd.prepared_statement_handle;
    debug!(handle = %String::from_utf8_lossy(handle), "binding parameters via DoPut");
    self.sql_engine.check_prepared_statement(handle, ctx)?;

    let batches = self.decode_parameters(first, stream).await?;

    // Each binding gets its own handle, which the client executes with.
    let bound = if batches.is_empty() {
      handle.clone()
    } else {
      let batches = batches.into_iter().map(Arc::new).collect();
      self
        .sql_engine
        .bind_parameters_with_context(handle, batches, ctx)?
    };

    let result = DoPutPreparedStatementResult {
      prepared_statement_handle: Some(bound.clone()),
    };
    let app_metadata = result.encode_to_vec().into();

    info!(
        handle = %String::from_utf8_lossy(&bound),
        "parameters bound to prepared statement"
    );

    Ok(PutResult { app_metadata })
  }

  /// Run a prepared update once per parameter row the client streams with
  /// it, or, with none, with the binding its handle names.
  #[allow(clippy::result_large_err)]
  async fn do_put_prepared_statement_update<S>(
    &self,
    cmd: CommandPreparedStatementUpdate,
    first: FlightData,
    stream: S,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let handle = cmd.prepared_statement_handle.clone();
    debug!(handle = %String::from_utf8_lossy(&handle), "CommandPreparedStatementUpdate");
    self.sql_engine.check_prepared_statement(&handle, ctx)?;

    // Decoded in full before anything runs, so a malformed stream writes nothing.
    let batches = self.decode_parameters(first, stream).await?;
    let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
    let result = to_completion(async move {
      let update =
        engine.execute_prepared_statement_update_with_parameters(&cmd, &batches, &caller);
      update.await.map_err(Status::from)
    })
    .await?;

    let update_result = DoPutUpdateResult {
      record_count: result.record_count,
    };
    info!(
        handle = %String::from_utf8_lossy(&handle),
        record_count = result.record_count,
        "prepared_statement_update_completed"
    );
    Ok(PutResult {
      app_metadata: update_result.encode_to_vec().into(),
    })
  }

  /// Decode the parameter batches a prepared-statement `DoPut` carries, if
  /// any: in the first message with the descriptor, or in the messages after.
  #[allow(clippy::result_large_err)]
  async fn decode_parameters<S>(
    &self,
    first: FlightData,
    mut rest: S,
  ) -> Result<Vec<arrow_array::RecordBatch>, Status>
  where
    S: Stream<Item = Result<FlightData, Status>> + Unpin + Send + 'static,
  {
    let first = if !first.data_header.is_empty() || !first.data_body.is_empty() {
      first
    } else {
      match rest.next().await {
        None => return Ok(Vec::new()),
        Some(message) => {
          message.map_err(|e| stream_read_status("failed to read parameter data", &e))?
        }
      }
    };
    let decoded = self
      .decode_flight_stream(first, rest, "parameter data", None)
      .await?;
    Ok(decoded.batches)
  }

  /// Handle Flight SQL commands via CMD descriptor.
  #[allow(clippy::result_large_err)]
  pub(super) async fn get_flight_info_cmd(
    &self,
    cmd: bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<Response<FlightInfo>, Status> {
    let command = SqlEngine::parse_command(&cmd)?;

    if let Some(query) = MetadataQuery::from_command(&command) {
      debug!(type_url = %command.type_url(), "metadata command");
      let (schema, batches) = self.run_metadata_query(&query, ctx).await?;
      let total_records: i64 = batches.iter().map(|b| b.num_rows() as i64).sum();

      // DoGet runs the command again from the ticket, so it keeps every filter.
      let ticket = ticket(TicketKind::MetadataCmd(cmd.clone()));
      let info = FlightInfo::new()
        .try_with_schema(&self.wire_schema(&schema))
        .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
        .with_descriptor(FlightDescriptor::new_cmd(cmd))
        .with_endpoint(FlightEndpoint::new().with_ticket(ticket))
        .with_total_records(total_records)
        .with_total_bytes(-1);

      info!(total_records, "returning metadata info");
      return Ok(Response::new(info));
    }

    match command {
      Command::CommandStatementQuery(query_cmd) => {
        debug!("statement_query_info_requested");

        let result = self
          .sql_engine
          .execute_statement_query_with_context(&query_cmd, ctx)
          .await?;

        let ticket = ticket(TicketKind::Statement(result.handle));
        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let mut info = FlightInfo::new()
          .try_with_schema(&self.wire_schema(&result.schema))
          .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
          .with_endpoint(endpoint)
          .with_total_records(result.total_records)
          .with_total_bytes(-1);
        // The descriptor is optional: echoing a long query would double the answer's size and
        // push it past a client's decode limit.
        if cmd.len() <= MAX_ECHOED_COMMAND_BYTES {
          info = info.with_descriptor(FlightDescriptor::new_cmd(cmd));
        }

        info!(
          total_records = result.total_records,
          "statement_query_info_returned"
        );

        Ok(Response::new(info))
      }
      Command::CommandPreparedStatementQuery(prepared_cmd) => {
        let handle = &prepared_cmd.prepared_statement_handle;
        debug!(handle = %String::from_utf8_lossy(handle), "CommandPreparedStatementQuery");

        let result = self
          .sql_engine
          .execute_prepared_statement_query_with_context(&prepared_cmd, ctx)
          .await?;

        let ticket = ticket(TicketKind::Prepared(result.handle.clone()));

        // Create CMD descriptor for the response
        let response_descriptor = FlightDescriptor::new_cmd(cmd);

        let endpoint = FlightEndpoint::new().with_ticket(ticket);

        let info = FlightInfo::new()
          .try_with_schema(&self.wire_schema(&result.schema))
          .map_err(|e| crate::error::internal_status(format!("failed to encode schema: {e}")))?
          .with_descriptor(response_descriptor)
          .with_endpoint(endpoint)
          .with_total_records(result.total_records)
          .with_total_bytes(-1);

        info!(
            handle = %String::from_utf8_lossy(handle),
            total_records = result.total_records,
            "returning prepared statement query info"
        );

        Ok(Response::new(info))
      }
      Command::Unknown(any) => {
        warn!(type_url = %any.type_url, "unknown Flight SQL command");
        Err(Status::unimplemented(format!(
          "unsupported command: {}",
          any.type_url
        )))
      }
      other => {
        let type_url = other.type_url();
        warn!(type_url = %type_url, "unimplemented Flight SQL command");
        Err(Status::unimplemented(format!(
          "command not yet implemented: {type_url}"
        )))
      }
    }
  }

  /// Handle Flight SQL commands via CMD descriptor in DoPut.
  #[allow(clippy::result_large_err)]
  pub(super) async fn do_put_cmd(
    &self,
    cmd: bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status> {
    let command = SqlEngine::parse_command(&cmd)?;

    match command {
      Command::CommandStatementUpdate(update_cmd) => {
        let started = Instant::now();
        let statement_fingerprint = crate::statement_log::statement_fingerprint(&update_cmd.query);
        debug!(statement_fingerprint, "statement_update_received");

        let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
        let result = to_completion(async move {
          let update = engine.execute_statement_update_with_context(&update_cmd, &caller);
          update.await.map_err(Status::from)
        })
        .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
          statement_fingerprint,
          record_count = result.record_count,
          duration_ms = started.elapsed().as_millis(),
          "statement_update_completed"
        );

        Ok(PutResult { app_metadata })
      }
      Command::CommandPreparedStatementUpdate(prepared_cmd) => {
        let handle = prepared_cmd.prepared_statement_handle.clone();
        debug!(handle = %String::from_utf8_lossy(&handle), "CommandPreparedStatementUpdate");

        let (engine, caller) = (self.sql_engine.clone(), ctx.clone());
        let result = to_completion(async move {
          let update =
            engine.execute_prepared_statement_update_with_context(&prepared_cmd, &caller);
          update.await.map_err(Status::from)
        })
        .await?;

        // Return DoPutUpdateResult in app_metadata
        let update_result = DoPutUpdateResult {
          record_count: result.record_count,
        };
        let app_metadata = update_result.encode_to_vec().into();

        info!(
            handle = %String::from_utf8_lossy(&handle),
            record_count = result.record_count,
            "prepared_statement_update_completed"
        );

        Ok(PutResult { app_metadata })
      }
      Command::Unknown(any) => {
        warn!(type_url = %any.type_url, "unknown Flight SQL command in DoPut");
        Err(Status::unimplemented(format!(
          "unsupported command: {}",
          any.type_url
        )))
      }
      other => {
        let type_url = other.type_url();
        warn!(type_url = %type_url, "unimplemented Flight SQL command in DoPut");
        Err(Status::unimplemented(format!(
          "command not yet implemented for DoPut: {type_url}"
        )))
      }
    }
  }
}

/// The largest statement command a FlightInfo echoes back as its descriptor.
const MAX_ECHOED_COMMAND_BYTES: usize = 64 * 1024;

#[cfg(test)]
mod tests {
  use super::*;
  use crate::service::testing::*;

  #[tokio::test]
  async fn test_do_put_cmd_threads_principal_to_interceptor() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::SqlResult;
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    #[derive(Default)]
    struct RecordingInterceptor {
      seen: std::sync::Mutex<Vec<Option<String>>>,
    }

    #[async_trait::async_trait]
    impl StatementInterceptor for RecordingInterceptor {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
      async fn intercept_update_with_context(
        &self,
        ctx: &InterceptContext,
        sql: &str,
      ) -> SqlResult<Option<i64>> {
        if sql.contains("DELETE") {
          self.seen.lock().unwrap().push(ctx.principal.clone());
          return Ok(Some(3));
        }
        Ok(None)
      }
    }

    let interceptor = Arc::new(RecordingInterceptor::default());
    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let service = SagittaService::with_user_store(store, Arc::new(TestUsers::new().store))
      .await
      .with_interceptor(interceptor.clone());

    let cmd = CommandStatementUpdate {
      query: "DELETE FROM whatever".to_string(),
      transaction_id: None,
    };
    let cmd_bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
    let ctx = InterceptContext {
      principal: Some("carol".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let result = service.do_put_cmd(cmd_bytes, &ctx).await.unwrap();

    let update = DoPutUpdateResult::decode(result.app_metadata.as_ref()).unwrap();
    assert_eq!(update.record_count, 3);
    assert_eq!(
      interceptor.seen.lock().unwrap().as_slice(),
      &[Some("carol".to_string())]
    );
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_not_supported() {
    use crate::MemoryStore;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let descriptor = FlightDescriptor::new_cmd("SELECT * FROM test");
    let result = service
      .get_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
  }

  #[tokio::test]
  async fn test_metadata_ticket_keeps_the_commands_filters() {
    use arrow_flight::sql::{CommandGetSqlInfo, ProstMessageExt, SqlInfo};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let mut rows = Vec::new();
    for info in [vec![], vec![SqlInfo::FlightSqlServerName as u32]] {
      let cmd = CommandGetSqlInfo { info };
      let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
      let info = service
        .get_flight_info(token_request(descriptor, &token))
        .await
        .unwrap()
        .into_inner();
      let ticket = info.endpoint[0].ticket.clone().unwrap();
      let streamed = do_get_rows(&service, ticket, &token).await.unwrap();
      assert_eq!(streamed as i64, info.total_records);
      rows.push(streamed);
    }
    assert_eq!(rows[1], 1);
    assert!(rows[0] > rows[1]);
  }

  /// Run `cmd` through GetFlightInfo, check its ticket carries `cmd` unchanged, then DoGet the
  /// ticket and return the reported total and the streamed batches.
  async fn metadata_round_trip<C>(
    service: &SagittaService,
    token: &crate::AuthToken,
    cmd: C,
  ) -> (i64, Vec<arrow_array::RecordBatch>)
  where
    C: arrow_flight::sql::ProstMessageExt + Clone,
  {
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd.clone()), token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let TicketKind::MetadataCmd(carried) = decode_ticket(&ticket.ticket).unwrap() else {
      panic!("not a metadata ticket");
    };
    assert_eq!(
      SqlEngine::parse_command(&carried).unwrap().into_any(),
      cmd.as_any()
    );
    let batches = do_get_batches(service, ticket, token).await;
    let streamed: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(streamed as i64, info.total_records);
    (info.total_records, batches)
  }

  #[tokio::test]
  async fn test_metadata_do_get_runs_the_request_get_flight_info_ran() {
    use arrow_flight::sql::{
      CommandGetCrossReference, CommandGetDbSchemas, CommandGetExportedKeys,
      CommandGetImportedKeys, CommandGetPrimaryKeys, CommandGetSqlInfo, CommandGetTables,
      CommandGetXdbcTypeInfo, XdbcDataType,
    };

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let tables = |catalog: Option<&str>, table_types: &[&str]| CommandGetTables {
      catalog: catalog.map(str::to_string),
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: table_types.iter().map(|t| t.to_string()).collect(),
      include_schema: false,
    };

    // GetTables: an unknown catalog and a type no dataset has stream nothing.
    let (total, _) = metadata_round_trip(&service, &token, tables(Some("nope"), &[])).await;
    assert_eq!(total, 0);
    let (total, _) = metadata_round_trip(&service, &token, tables(None, &["VIEW"])).await;
    assert_eq!(total, 0);
    let (all, _) = metadata_round_trip(&service, &token, tables(None, &[])).await;
    assert!(all > 0);
    let (total, batches) =
      metadata_round_trip(&service, &token, tables(Some(DEFAULT_CATALOG), &["TABLE"])).await;
    assert_eq!(total, all);
    assert!(
      string_column(&batches, 0)
        .iter()
        .all(|c| c == DEFAULT_CATALOG)
    );
    // The schema and table patterns reach DoGet in the ticket.
    let patterned = CommandGetTables {
      db_schema_filter_pattern: Some("test".to_string()),
      table_name_filter_pattern: Some("integers".to_string()),
      include_schema: true,
      ..tables(None, &[])
    };
    metadata_round_trip(&service, &token, patterned).await;

    // GetDbSchemas.
    let schemas = |catalog: &str| CommandGetDbSchemas {
      catalog: Some(catalog.to_string()),
      db_schema_filter_pattern: Some("test".to_string()),
    };
    let (total, _) = metadata_round_trip(&service, &token, schemas("nope")).await;
    assert_eq!(total, 0);
    let (total, _) = metadata_round_trip(&service, &token, schemas(DEFAULT_CATALOG)).await;
    assert!(total > 0);

    // GetSqlInfo: one code streams one row.
    let (total, _) =
      metadata_round_trip(&service, &token, CommandGetSqlInfo { info: vec![0] }).await;
    assert_eq!(total, 1);

    // GetXdbcTypeInfo: a data type streams only rows of that type.
    let (every, _) =
      metadata_round_trip(&service, &token, CommandGetXdbcTypeInfo { data_type: None }).await;
    let integer = XdbcDataType::XdbcInteger as i32;
    let (total, batches) = metadata_round_trip(
      &service,
      &token,
      CommandGetXdbcTypeInfo {
        data_type: Some(integer),
      },
    )
    .await;
    assert!(total > 0 && total < every, "{total} of {every}");
    for batch in &batches {
      let types = batch
        .column_by_name("data_type")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .unwrap();
      assert!(types.iter().all(|t| t == Some(integer)));
    }

    // Key commands: DoGet runs on the table the request names.
    let named = || (Some("test".to_string()), "integers".to_string());
    let (db_schema, table) = named();
    let primary = CommandGetPrimaryKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, primary).await;
    let (db_schema, table) = named();
    let exported = CommandGetExportedKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, exported).await;
    let (db_schema, table) = named();
    let imported = CommandGetImportedKeys {
      catalog: Some(DEFAULT_CATALOG.to_string()),
      db_schema,
      table,
    };
    metadata_round_trip(&service, &token, imported).await;
    let cross = CommandGetCrossReference {
      pk_catalog: Some(DEFAULT_CATALOG.to_string()),
      pk_db_schema: Some("test".to_string()),
      pk_table: "customers".to_string(),
      fk_catalog: Some(DEFAULT_CATALOG.to_string()),
      fk_db_schema: Some("test".to_string()),
      fk_table: "orders".to_string(),
    };
    metadata_round_trip(&service, &token, cross).await;
  }

  #[tokio::test]
  async fn test_malformed_metadata_ticket_is_invalid_argument() {
    use arrow_flight::sql::{CommandGetTables, CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let full = CommandGetTables {
      catalog: Some("nope".to_string()),
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: vec![],
      include_schema: false,
    }
    .as_any()
    .encode_to_vec();
    let not_metadata = CommandStatementQuery {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let bodies: [&[u8]; 4] = [
      &full[..full.len() / 2],
      &full[..1],
      &[0xff; 8],
      &not_metadata,
    ];
    for body in bodies {
      let ticket = ticket(TicketKind::MetadataCmd(bytes::Bytes::copy_from_slice(body)));
      let err = do_get_rows(&service, ticket, &token).await.unwrap_err();
      assert_eq!(err.code(), tonic::Code::InvalidArgument, "{body:?}");
    }
  }

  /// A read-only caller binds parameters to a prepared query over a real
  /// Flight SQL client, but every `DoPut` that writes is still refused.
  #[tokio::test]
  async fn do_put_lets_read_only_callers_bind_query_parameters_but_not_write() {
    use arrow_array::Int64Array;
    use arrow_flight::error::FlightError;
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::sql::{
      CommandPreparedStatementUpdate, CommandStatementIngest, ProstMessageExt,
    };
    use arrow_schema::{DataType, Field, Schema};
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let users = InMemoryUserStore::new();
    let reader = users
      .create_token(&User::new("reader", AccessLevel::ReadOnly))
      .as_str()
      .to_string();
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::with_test_fixtures()),
      Arc::new(users),
    )
    .await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel.clone());
    client.set_token(reader.clone());

    let params = |value: i64| {
      let schema = Arc::new(Schema::new(vec![Field::new("$1", DataType::Int64, false)]));
      arrow_array::RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![value]))])
        .unwrap()
    };

    // Binding parameters to a prepared SELECT goes through DoPut and succeeds.
    let mut prepared = client
      .prepare(
        "SELECT id, value FROM test.integers WHERE id = ?".to_string(),
        None,
      )
      .await
      .unwrap();
    prepared.set_parameters(params(7)).unwrap();
    let info = prepared.execute().await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<_> = client
      .do_get(ticket)
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    let rows: Vec<(i64, i64)> = batches
      .iter()
      .flat_map(|batch| {
        let ids = batch
          .column(0)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        let values = batch
          .column(1)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        ids
          .values()
          .iter()
          .copied()
          .zip(values.values().iter().copied())
          .collect::<Vec<_>>()
      })
      .collect();
    assert_eq!(rows, vec![(7, 70)]);

    let refused = |result: Result<i64, FlightError>| match result.unwrap_err() {
      FlightError::Tonic(status) => {
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{status}");
        assert_eq!(status.message(), "write access required");
      }
      other => panic!("expected a refusal, got {other}"),
    };

    // CommandStatementUpdate.
    refused(
      client
        .execute_update("DELETE FROM test.integers WHERE id = 1".to_string(), None)
        .await,
    );

    // CommandPreparedStatementUpdate: the bind succeeds, the update does not.
    let mut prepared_update = client
      .prepare("DELETE FROM test.integers WHERE id = ?".to_string(), None)
      .await
      .unwrap();
    prepared_update.set_parameters(params(1)).unwrap();
    refused(prepared_update.execute_update().await);

    // CommandPreparedStatementUpdate sent directly, before any handle lookup.
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: bytes::Bytes::from_static(b"unknown"),
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let put = client
      .do_put(futures::stream::iter(vec![FlightData {
        flight_descriptor: Some(descriptor),
        ..Default::default()
      }]))
      .await
      .map(|_| 0);
    refused(put);

    // CommandStatementIngest.
    let ingest = CommandStatementIngest {
      table: "ingested".to_string(),
      ..Default::default()
    };
    let batch = params(1);
    refused(
      client
        .execute_ingest(ingest, futures::stream::once(async move { Ok(batch) }))
        .await,
    );

    // An unrecognised command requires write too.
    let unknown = Any {
      type_url: "type.googleapis.com/example.Unknown".to_string(),
      value: bytes::Bytes::new(),
    };
    let descriptor = FlightDescriptor::new_cmd(unknown.encode_to_vec());
    let put = client
      .do_put(futures::stream::iter(vec![FlightData {
        flight_descriptor: Some(descriptor),
        ..Default::default()
      }]))
      .await
      .map(|_| 0);
    refused(put);

    // PATH ingest.
    let path = flight_put(channel, &reader, &["ingest", "first"])
      .await
      .unwrap_err();
    assert_eq!(path.code(), tonic::Code::PermissionDenied);
    assert_eq!(path.message(), "write access required");

    server.abort();
  }

  /// Prepared inserts over a real Flight SQL client apply every parameter row,
  /// whether bound first (as arrow-rs does) or streamed with the update (as
  /// JDBC, ADBC and the JS client do), and interleaved query bindings each
  /// return their own rows.
  #[tokio::test]
  async fn prepared_statements_bind_per_execution_over_a_real_client() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};
    use arrow_schema::{DataType, Field, Schema};
    use tonic::transport::server::TcpIncoming;
    use tonic::transport::{Channel, Server};

    let users = InMemoryUserStore::new();
    let writer = users
      .create_token(&User::new("writer", AccessLevel::FullAccess))
      .as_str()
      .to_string();
    let service = SagittaService::with_user_store(
      Arc::new(crate::MemoryStore::with_test_fixtures()),
      Arc::new(users),
    )
    .await;
    let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = incoming.local_addr().unwrap();
    let server = tokio::spawn(
      Server::builder()
        .add_service(FlightServiceServer::new(service))
        .serve_with_incoming(incoming),
    );
    let channel = Channel::from_shared(format!("http://{addr}"))
      .unwrap()
      .connect()
      .await
      .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.set_token(writer);

    let rows = |ids: &[i64], values: &[i64]| {
      let schema = Arc::new(Schema::new(vec![
        Field::new("$1", DataType::Int64, false),
        Field::new("$2", DataType::Int64, false),
      ]));
      RecordBatch::try_new(
        schema,
        vec![
          Arc::new(Int64Array::from(ids.to_vec())),
          Arc::new(Int64Array::from(values.to_vec())),
        ],
      )
      .unwrap()
    };
    let one = |id: i64| {
      let schema = Arc::new(Schema::new(vec![Field::new("$1", DataType::Int64, false)]));
      RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![id]))]).unwrap()
    };

    let mut insert = client
      .prepare(
        "INSERT INTO test.integers (id, value) VALUES (?, ?)".to_string(),
        None,
      )
      .await
      .unwrap();
    assert_eq!(insert.parameter_schema().unwrap().fields().len(), 2);

    // arrow-rs binds, then runs the update on the handle the bind returned.
    insert.set_parameters(rows(&[1000], &[1])).unwrap();
    assert_eq!(insert.execute_update().await.unwrap(), 1);
    insert.set_parameters(rows(&[1001], &[2])).unwrap();
    assert_eq!(insert.execute_update().await.unwrap(), 1);

    // Rows streamed with the update itself, across two batches.
    let create = client
      .do_action(arrow_flight::Action {
        r#type: "CreatePreparedStatement".to_string(),
        body: ActionCreatePreparedStatementRequest {
          query: "INSERT INTO test.integers (id, value) VALUES (?, ?)".to_string(),
          transaction_id: None,
        }
        .as_any()
        .encode_to_vec()
        .into(),
      })
      .await
      .unwrap()
      .try_collect::<Vec<_>>()
      .await
      .unwrap();
    let created: arrow_flight::sql::ActionCreatePreparedStatementResult =
      Any::decode(create[0].body.as_ref())
        .unwrap()
        .unpack()
        .unwrap()
        .unwrap();
    let cmd = CommandPreparedStatementUpdate {
      prepared_statement_handle: created.prepared_statement_handle,
    };
    let descriptor = FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec());
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_flight_descriptor(Some(descriptor))
      .build(futures::stream::iter(vec![
        Ok(rows(&[1002, 1003], &[3, 4])),
        Ok(rows(&[1004], &[5])),
      ]))
      .try_collect()
      .await
      .unwrap();
    let put = client
      .do_put(futures::stream::iter(flight_data))
      .await
      .unwrap()
      .message()
      .await
      .unwrap()
      .unwrap();
    let result = DoPutUpdateResult::decode(put.app_metadata.as_ref()).unwrap();
    assert_eq!(result.record_count, 3);

    // Every row landed with its own values.
    let mut select = client
      .prepare(
        "SELECT id, value FROM test.integers WHERE id >= ? ORDER BY id".to_string(),
        None,
      )
      .await
      .unwrap();
    select.set_parameters(one(1000)).unwrap();
    let info = select.execute().await.unwrap();
    let batches: Vec<_> = client
      .do_get(info.endpoint[0].ticket.clone().unwrap())
      .await
      .unwrap()
      .try_collect()
      .await
      .unwrap();
    let pairs: Vec<(i64, i64)> = batches
      .iter()
      .flat_map(|batch| {
        let ids = batch
          .column(0)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        let values = batch
          .column(1)
          .as_any()
          .downcast_ref::<Int64Array>()
          .unwrap();
        ids
          .values()
          .iter()
          .copied()
          .zip(values.values().iter().copied())
          .collect::<Vec<_>>()
      })
      .collect();
    assert_eq!(
      pairs,
      vec![(1000, 1), (1001, 2), (1002, 3), (1003, 4), (1004, 5)]
    );

    // Two bindings executed before either is fetched each return their own rows.
    let mut by_id = client
      .prepare(
        "SELECT id FROM test.integers WHERE id = ?".to_string(),
        None,
      )
      .await
      .unwrap();
    by_id.set_parameters(one(1)).unwrap();
    let first = by_id.execute().await.unwrap();
    by_id.set_parameters(one(2)).unwrap();
    let second = by_id.execute().await.unwrap();
    for (info, expected) in [(second, 2), (first, 1)] {
      let batches: Vec<_> = client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
      let ids = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
      assert_eq!(ids.values().to_vec(), vec![expected]);
    }

    // Closing with the handle a bind returned closes the statement.
    by_id.close().await.unwrap();
    insert.close().await.unwrap();

    server.abort();
  }

  #[tokio::test]
  async fn test_prepared_update_refuses_a_malformed_parameter_stream() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};

    let service = SagittaService::builder(Arc::new(MemoryStore::with_test_fixtures()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "DELETE FROM test.integers WHERE id = ?".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let command = CommandPreparedStatementUpdate {
      prepared_statement_handle: prepared.handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let err = service
      .do_put_inner(panicking_stream(descriptor), &InterceptContext::default())
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
      err.message().contains("failed to decode parameter data"),
      "{err}"
    );

    // Nothing ran: every fixture row is still there.
    let count = service
      .sql_engine
      .session_ctx()
      .sql("SELECT * FROM test.integers")
      .await
      .unwrap()
      .count()
      .await
      .unwrap();
    assert_eq!(count, 100);
  }

  #[tokio::test]
  async fn test_prepared_statement_parameters_refuse_a_panicking_decode() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT 1".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let err = service
      .do_put_inner(panicking_stream(descriptor), &InterceptContext::default())
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(
      err
        .message()
        .contains("failed to decode parameter data: malformed ipc message"),
      "{err}"
    );
  }

  #[tokio::test]
  async fn test_prepared_statement_parameters_refuse_an_oversized_decompressed_length() {
    use crate::MemoryStore;
    use arrow_flight::sql::ProstMessageExt;

    let service = SagittaService::builder(Arc::new(MemoryStore::new()))
      .build()
      .await;
    let prepared = service
      .sql_engine
      .create_prepared_statement(&ActionCreatePreparedStatementRequest {
        query: "SELECT 1".to_string(),
        transaction_id: None,
      })
      .await
      .unwrap();
    let seed = include_bytes!("../../../../fuzz/seeds/do_put_ingest/compressed_length_overflow");
    let mut messages = grpc_frames(seed);
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: prepared.handle,
    };
    messages[0].flight_descriptor =
      Some(FlightDescriptor::new_cmd(command.as_any().encode_to_vec()));
    let stream = futures::stream::iter(messages.into_iter().map(Ok)).boxed();

    let err = service
      .do_put_inner(stream, &InterceptContext::default())
      .await
      .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("decompressed bytes"), "{err}");
  }

  #[tokio::test]
  async fn test_a_prepared_statement_keeps_the_schema_it_was_created_in() {
    use arrow_flight::sql::{ActionCreatePreparedStatementResult, CommandPreparedStatementQuery};

    let (service, _, token) = service_with_schemas().await;
    let metrics = [("schema", string_option("metrics"))];
    let (_, cookie) = set_options(&service, &metrics, &token, None).await;
    let cookie = cookie.as_deref();
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT id FROM t".to_string(),
      transaction_id: None,
    };
    let body = request.as_any().encode_to_vec();
    let (created, _): (Any, _) =
      session_action(&service, "CreatePreparedStatement", body, &token, cookie)
        .await
        .unwrap();
    let created: ActionCreatePreparedStatementResult = created.unpack().unwrap().unwrap();

    let other = [("schema", string_option("other"))];
    set_options(&service, &other, &token, cookie).await;
    let prepared = cmd_descriptor(CommandPreparedStatementQuery {
      prepared_statement_handle: created.prepared_statement_handle,
    });
    let read = session_ids(&service, prepared, &token, cookie).await;
    assert_eq!(read.unwrap(), [2]);
  }

  #[tokio::test]
  async fn test_a_long_statement_query_answers_without_echoing_it() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    let padding = "x".repeat(5 * 512 * 1024);
    let query = format!("SELECT id FROM test.integers -- {padding}");
    let cmd = CommandStatementQuery {
      query: query.clone(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let info = service
      .get_flight_info(token_request(FlightDescriptor::new_cmd(cmd), &token))
      .await
      .unwrap()
      .into_inner();

    assert!(info.encoded_len() < 64 * 1024, "{}", info.encoded_len());
    assert!(info.flight_descriptor.is_none());
    let ticket = &info.endpoint[0].ticket.as_ref().unwrap().ticket;
    assert!(
      !ticket
        .windows(padding.len())
        .any(|w| w == padding.as_bytes())
    );

    // A short query is still echoed.
    let short = CommandStatementQuery {
      query: "SELECT id FROM test.integers".to_string(),
      transaction_id: None,
    }
    .as_any()
    .encode_to_vec();
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(short.clone()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    assert_eq!(info.flight_descriptor.unwrap().cmd, short);
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_statement_query() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Create a CommandStatementQuery command
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes.clone());
    let response = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let info = response.into_inner();

    // Verify we have an endpoint with a ticket
    assert_eq!(info.endpoint.len(), 1);
    assert!(!info.endpoint[0].ticket.as_ref().unwrap().ticket.is_empty());

    // DataFusion returns -1 for total_records until execution
    assert_eq!(info.total_records, -1);

    // Verify schema has expected columns (must be last as it consumes info)
    let schema = info.try_decode_schema().expect("valid Arrow IPC schema");
    assert_eq!(schema.fields().len(), 2);
    assert_eq!(schema.field(0).name(), "id");
    assert_eq!(schema.field(1).name(), "value");
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_reports_its_size_as_unknown() {
    use arrow_flight::sql::{CommandGetTableTypes, CommandPreparedStatementQuery};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;
    let admin = InterceptContext {
      principal: Some("admin".to_string()),
      ..InterceptContext::default()
    };
    let request = ActionCreatePreparedStatementRequest {
      query: "SELECT 1".to_string(),
      transaction_id: None,
    };
    let prepared = service
      .sql_engine
      .create_prepared_statement_with_context(&request, &admin)
      .await
      .unwrap();
    for (command, descriptor) in [
      ("metadata", cmd_descriptor(CommandGetTableTypes {})),
      ("statement", statement("SELECT 1")),
      (
        "prepared",
        cmd_descriptor(CommandPreparedStatementQuery {
          prepared_statement_handle: prepared.handle,
        }),
      ),
    ] {
      let info = flight_info(&service, descriptor, &token).await;
      assert_eq!(info.total_bytes, -1, "{command}");
    }
  }

  #[tokio::test]
  async fn test_get_flight_info_cmd_table_not_found() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Query for non-existent table
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM nonexistent".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let result = service
      .get_flight_info(token_request(descriptor, &token))
      .await;
    assert!(result.is_err());

    let status = result.unwrap_err();
    assert_eq!(status.code(), tonic::Code::NotFound);
  }

  #[tokio::test]
  async fn test_do_get_statement_query_ticket() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};
    use futures::TryStreamExt;

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // First get flight info to get a ticket
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.integers".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let info = service
      .get_flight_info(token_request(descriptor, &token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();

    // Now use the ticket with do_get
    let response = service.do_get(token_request(ticket, &token)).await.unwrap();
    let stream = response.into_inner();

    // Collect all flight data
    let flight_data: Vec<FlightData> = stream.try_collect().await.unwrap();

    // First message is schema, rest are data
    assert!(!flight_data.is_empty());
  }

  #[tokio::test]
  async fn test_poll_flight_info_cmd_descriptor() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let store = Arc::new(MemoryStore::with_test_fixtures());
    let (service, _, token) = service_with_auth(store).await;

    // Poll for a Flight SQL query
    let cmd = CommandStatementQuery {
      query: "SELECT * FROM test.strings".to_string(),
      transaction_id: None,
    };
    let any = cmd.as_any();
    let cmd_bytes = any.encode_to_vec();

    let descriptor = FlightDescriptor::new_cmd(cmd_bytes);
    let response = service
      .poll_flight_info(token_request(descriptor, &token))
      .await
      .unwrap();
    let poll_info = response.into_inner();

    // Query is complete
    assert!(poll_info.flight_descriptor.is_none());
    assert_eq!(poll_info.progress, Some(1.0));

    // Has valid flight info with schema
    let info = poll_info.info.expect("should have flight info");
    let schema = info.try_decode_schema().expect("valid Arrow IPC schema");
    assert_eq!(schema.fields().len(), 2);
  }

  async fn prepare(
    service: &SagittaService,
    query: &str,
    token: &crate::AuthToken,
  ) -> Result<bytes::Bytes, Status> {
    use arrow_flight::sql::ActionCreatePreparedStatementResult;

    let request = ActionCreatePreparedStatementRequest {
      query: query.to_string(),
      transaction_id: None,
    };
    let body = run_action(service, "CreatePreparedStatement", request, token).await?;
    Ok(unpack::<ActionCreatePreparedStatementResult>(body).prepared_statement_handle)
  }

  /// Bind one Int64 parameter to `handle` through DoPut as `ctx`.
  async fn bind_parameter(
    service: &SagittaService,
    handle: &bytes::Bytes,
    ctx: &InterceptContext,
  ) -> Result<PutResult, Status> {
    use arrow_array::Int64Array;
    use arrow_flight::sql::ProstMessageExt;
    use arrow_schema::{DataType, Field, Schema};

    let schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))])
        .unwrap();
    let command = CommandPreparedStatementQuery {
      prepared_statement_handle: handle.clone(),
    };
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_cmd(
        command.as_any().encode_to_vec(),
      )))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    let stream = futures::stream::iter(flight_data.into_iter().map(Ok)).boxed();
    service.do_put_inner(stream, ctx).await
  }

  async fn do_get_prepared(
    service: &SagittaService,
    handle: &bytes::Bytes,
    token: &crate::AuthToken,
  ) -> Result<usize, Status> {
    let ticket = ticket(TicketKind::Prepared(handle.clone()));
    let response = service.do_get(token_request(ticket, token)).await?;
    let frames: Vec<FlightData> = response.into_inner().try_collect().await?;
    Ok(frames.len())
  }

  /// No event, at any level, on the query, stream, update, prepared statement
  /// or DoExchange paths carries a literal from the SQL or data.
  #[tokio::test]
  async fn test_statement_events_never_carry_sql_literals() {
    use arrow_flight::sql::{
      CommandPreparedStatementUpdate, CommandStatementQuery, CommandStatementUpdate,
      ProstMessageExt,
    };
    use tracing_subscriber::layer::SubscriberExt;

    let sentinel = format!("sentinel{:032x}", rand::random::<u128>());
    let captured = CapturedEvents::default();
    let subscriber = tracing_subscriber::registry()
      .with(captured.clone())
      .with(tracing_subscriber::filter::LevelFilter::TRACE);
    let _guard = tracing::subscriber::set_default(subscriber);

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let admin = caller("admin");
    let update = |query: String| -> bytes::Bytes {
      CommandStatementUpdate {
        query,
        transaction_id: None,
      }
      .as_any()
      .encode_to_vec()
      .into()
    };

    // Query and stream.
    let command = CommandStatementQuery {
      query: format!("SELECT * FROM test.strings WHERE name <> '{sentinel}'"),
      transaction_id: None,
    };
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let frames: Vec<FlightData> = service
      .do_get(token_request(ticket, &token))
      .await
      .unwrap()
      .into_inner()
      .try_collect()
      .await
      .unwrap();
    assert!(!frames.is_empty());

    // An update.
    let insert = format!("INSERT INTO test.strings VALUES (1000, '{sentinel}')");
    service.do_put_cmd(update(insert), &admin).await.unwrap();

    // Prepared query and update.
    let query = prepare(
      &service,
      &format!("SELECT id FROM test.strings WHERE name = '{sentinel}'"),
      &token,
    )
    .await
    .unwrap();
    do_get_prepared(&service, &query, &token).await.unwrap();
    let delete = prepare(
      &service,
      &format!("DELETE FROM test.strings WHERE name = '{sentinel}'"),
      &token,
    )
    .await
    .unwrap();
    service
      .do_put_cmd(
        CommandPreparedStatementUpdate {
          prepared_statement_handle: delete,
        }
        .as_any()
        .encode_to_vec()
        .into(),
        &admin,
      )
      .await
      .unwrap();

    // DoExchange echoes data that carries the sentinel.
    let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
      "name",
      arrow_schema::DataType::Utf8,
      false,
    )]));
    let batch = arrow_array::RecordBatch::try_new(
      schema.clone(),
      vec![Arc::new(arrow_array::StringArray::from(vec![
        sentinel.clone(),
      ]))],
    )
    .unwrap();
    let flight_data: Vec<FlightData> = FlightDataEncoderBuilder::new()
      .with_schema(schema)
      .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![
        "exchange".to_string(),
        "echo".to_string(),
      ])))
      .build(futures::stream::iter([Ok(batch)]))
      .try_collect()
      .await
      .unwrap();
    service
      .do_exchange_inner(
        futures::stream::iter(flight_data.into_iter().map(Ok)),
        &InterceptContext::default(),
      )
      .await
      .unwrap();

    let events = captured.0.lock().unwrap();
    for name in [
      "query_validated",
      "query_stream_started",
      "update_executed",
      "prepared_statement_created",
      "prepared_statement_stream_started",
      "prepared_statement_update_executed",
      "statement_update_completed",
    ] {
      let event = events
        .iter()
        .find(|event| event.contains(&format!("message={name}")))
        .unwrap_or_else(|| panic!("no {name} event in {events:#?}"));
      if name != "prepared_statement_stream_started" && name != "prepared_statement_update_executed"
      {
        assert!(event.contains("statement_fingerprint="), "{event}");
      }
    }
    let leaks: Vec<&String> = events
      .iter()
      .filter(|event| event.contains(&sentinel))
      .collect();
    assert!(leaks.is_empty(), "{leaks:#?}");
  }

  /// Intercepted queries, query data and updates log no literal from the SQL either.
  #[tokio::test]
  async fn test_intercepted_statement_events_never_carry_sql_literals() {
    use arrow_flight::sql::{CommandStatementQuery, CommandStatementUpdate, ProstMessageExt};
    use tracing_subscriber::layer::SubscriberExt;

    struct Claims;
    #[tonic::async_trait]
    impl crate::StatementInterceptor for Claims {
      async fn intercept_update(&self, _sql: &str) -> crate::SqlResult<Option<i64>> {
        Ok(Some(1))
      }
      async fn intercept_query(
        &self,
        _sql: &str,
      ) -> crate::SqlResult<Option<crate::QueryInterception>> {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
          "n",
          arrow_schema::DataType::Int64,
          false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
          schema.clone(),
          vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64]))],
        )
        .unwrap();
        Ok(Some(crate::QueryInterception::Batches {
          schema,
          batches: vec![batch],
        }))
      }
    }

    let sentinel = format!("sentinel{:032x}", rand::random::<u128>());
    let captured = CapturedEvents::default();
    let subscriber = tracing_subscriber::registry()
      .with(captured.clone())
      .with(tracing_subscriber::filter::LevelFilter::TRACE);
    let _guard = tracing::subscriber::set_default(subscriber);

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    let service = service.with_interceptor(Arc::new(Claims));

    let command = CommandStatementQuery {
      query: format!("SELECT * FROM test.strings WHERE name = '{sentinel}'"),
      transaction_id: None,
    };
    let info = service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
        &token,
      ))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let _: Vec<FlightData> = service
      .do_get(token_request(ticket, &token))
      .await
      .unwrap()
      .into_inner()
      .try_collect()
      .await
      .unwrap();
    service
      .do_put_cmd(
        CommandStatementUpdate {
          query: format!("DELETE FROM test.strings WHERE name = '{sentinel}'"),
          transaction_id: None,
        }
        .as_any()
        .encode_to_vec()
        .into(),
        &caller("admin"),
      )
      .await
      .unwrap();

    let events = captured.0.lock().unwrap();
    for name in ["query_intercepted", "update_intercepted"] {
      let event = events
        .iter()
        .find(|event| event.contains(&format!("message={name}")))
        .unwrap_or_else(|| panic!("no {name} event in {events:#?}"));
      assert!(event.contains("statement_fingerprint="), "{event}");
    }
    let leaks: Vec<&String> = events
      .iter()
      .filter(|event| event.contains(&sentinel))
      .collect();
    assert!(leaks.is_empty(), "{leaks:#?}");
  }

  /// A query the caller got wrong is the caller's error, with a message naming what is wrong,
  /// not an internal failure.
  #[tokio::test]
  async fn test_bad_queries_are_caller_errors() {
    use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt};

    let (service, _, token) =
      service_with_auth(Arc::new(crate::MemoryStore::with_test_fixtures())).await;
    for (query, code) in [
      ("SELECT * FROM test.missing_table", tonic::Code::NotFound),
      (
        "SELECT missing_column FROM test.strings",
        tonic::Code::InvalidArgument,
      ),
      ("SELEC 1", tonic::Code::InvalidArgument),
    ] {
      let command = CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let status = service
        .get_flight_info(token_request(
          FlightDescriptor::new_cmd(command.as_any().encode_to_vec()),
          &token,
        ))
        .await
        .expect_err(query);
      assert_eq!(status.code(), code, "{query}: {}", status.message());
      assert!(!status.message().contains("request id"), "{query}");
    }
  }

  /// Begin, delete in the transaction, roll back: the delete must never report success and
  /// keep its rows deleted.
  #[tokio::test]
  async fn test_rolled_back_delete_never_keeps_its_write() {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    let store = Arc::new(crate::MemoryStore::with_test_fixtures());
    let path = DataPath::from(vec!["test", "strings"]);
    let rows = store.get(&path).await.unwrap().total_records;
    assert!(rows > Some(0));
    let (service, _, token) = service_with_auth(store.clone()).await;

    let begun = begin_transaction(&service, &token).await;
    let transaction_id = begun
      .clone()
      .unwrap_or_else(|_| bytes::Bytes::from("tx_00000000000000000000000000000000"));
    let delete = CommandStatementUpdate {
      query: "DELETE FROM test.strings WHERE id > 0".to_string(),
      transaction_id: Some(transaction_id.clone()),
    };
    let deleted = service
      .do_put_cmd(delete.as_any().encode_to_vec().into(), &caller("admin"))
      .await;
    let _ = run_action(
      &service,
      "EndTransaction",
      ActionEndTransactionRequest {
        transaction_id,
        action: EndTransaction::Rollback as i32,
      },
      &token,
    )
    .await;

    assert_eq!(store.get(&path).await.unwrap().total_records, rows);
    let refusal = deleted.unwrap_err();
    assert_eq!(refusal.code(), tonic::Code::Unimplemented);
    assert_eq!(refusal.message(), "transactions are not supported");
    assert_eq!(begun.unwrap_err().code(), tonic::Code::Unimplemented);
  }

  #[tokio::test]
  async fn test_other_principal_gets_not_found_for_handles_it_did_not_create() {
    use arrow_flight::sql::ProstMessageExt;

    let (service, admin, bob, _) = service_with_principals(HandleLimits::default()).await;
    let statement = prepare(&service, "SELECT ? AS p", &admin).await.unwrap();

    // Closing another principal's statement succeeds and changes nothing.
    run_action(
      &service,
      "ClosePreparedStatement",
      ActionClosePreparedStatementRequest {
        prepared_statement_handle: statement.clone(),
      },
      &bob,
    )
    .await
    .unwrap();

    let attempts = [
      do_get_prepared(&service, &statement, &bob)
        .await
        .map(|_| ()),
      bind_parameter(&service, &statement, &caller("bob"))
        .await
        .map(|_| ()),
      service
        .get_flight_info(token_request(
          FlightDescriptor::new_cmd(
            CommandPreparedStatementQuery {
              prepared_statement_handle: statement.clone(),
            }
            .as_any()
            .encode_to_vec(),
          ),
          &bob,
        ))
        .await
        .map(|_| ()),
      service
        .do_put_cmd(
          arrow_flight::sql::CommandPreparedStatementUpdate {
            prepared_statement_handle: statement.clone(),
          }
          .as_any()
          .encode_to_vec()
          .into(),
          &caller("bob"),
        )
        .await
        .map(|_| ()),
    ];
    for attempt in attempts {
      assert_eq!(attempt.unwrap_err().code(), tonic::Code::NotFound);
    }

    // The owner's handles all still work.
    bind_parameter(&service, &statement, &caller("admin"))
      .await
      .unwrap();
    assert!(do_get_prepared(&service, &statement, &admin).await.unwrap() > 0);
    run_action(
      &service,
      "ClosePreparedStatement",
      ActionClosePreparedStatementRequest {
        prepared_statement_handle: statement,
      },
      &admin,
    )
    .await
    .unwrap();
  }

  #[tokio::test]
  async fn test_prepared_paths_reach_the_interceptor_as_the_caller() {
    use crate::interceptor::{QueryInterception, StatementInterceptor};
    use crate::sql::{SqlError, SqlResult};
    use arrow_array::Int64Array;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};
    use arrow_schema::{DataType, Field, Schema};

    /// Records every context it sees and refuses every `DELETE`.
    #[derive(Default)]
    struct Recorder {
      seen: std::sync::Mutex<Vec<InterceptContext>>,
    }

    #[async_trait::async_trait]
    impl StatementInterceptor for Recorder {
      async fn intercept_update(&self, _sql: &str) -> SqlResult<Option<i64>> {
        Ok(None)
      }
      async fn intercept_query(&self, _sql: &str) -> SqlResult<Option<QueryInterception>> {
        Ok(None)
      }
      async fn intercept_query_with_context(
        &self,
        ctx: &InterceptContext,
        _sql: &str,
      ) -> SqlResult<Option<QueryInterception>> {
        self.seen.lock().unwrap().push(ctx.clone());
        Ok(None)
      }
      async fn intercept_update_with_context(
        &self,
        ctx: &InterceptContext,
        sql: &str,
      ) -> SqlResult<Option<i64>> {
        self.seen.lock().unwrap().push(ctx.clone());
        if sql.starts_with("DELETE") {
          return Err(SqlError::InvalidCommand("delete refused".into()));
        }
        Ok(None)
      }
    }

    let (service, _, bob, _) = service_with_principals(HandleLimits::default()).await;
    let recorder = Arc::new(Recorder::default());
    let service = service.with_interceptor(recorder.clone());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
      arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![7]))])
        .unwrap();
    service
      .store
      .put(
        crate::DataPath::new(vec!["test".to_string(), "table".to_string()]),
        schema,
        vec![batch],
      )
      .await
      .unwrap();

    // CreatePreparedStatement, GetFlightInfo and DoGet on a prepared query.
    let query = prepare(&service, "SELECT 1 AS p", &bob).await.unwrap();
    service
      .get_flight_info(token_request(
        FlightDescriptor::new_cmd(
          CommandPreparedStatementQuery {
            prepared_statement_handle: query.clone(),
          }
          .as_any()
          .encode_to_vec(),
        ),
        &bob,
      ))
      .await
      .unwrap();
    assert!(do_get_prepared(&service, &query, &bob).await.unwrap() > 0);

    // DoPut(CommandPreparedStatementUpdate) without its parameter is refused
    // before it runs; with the binding a bind returned, the interceptor refuses it.
    let delete = prepare(&service, "DELETE FROM test.\"table\" WHERE id = ?", &bob)
      .await
      .unwrap();
    let update = |handle: &bytes::Bytes| -> bytes::Bytes {
      CommandPreparedStatementUpdate {
        prepared_statement_handle: handle.clone(),
      }
      .as_any()
      .encode_to_vec()
      .into()
    };
    let err = service
      .do_put_cmd(update(&delete), &caller("bob"))
      .await
      .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    let bound = bind_parameter(&service, &delete, &caller("bob"))
      .await
      .unwrap();
    let binding = DoPutPreparedStatementResult::decode(bound.app_metadata.as_ref())
      .unwrap()
      .prepared_statement_handle
      .unwrap();
    let err = service
      .do_put_cmd(update(&binding), &caller("bob"))
      .await
      .unwrap_err();
    assert!(err.message().contains("delete refused"), "{err}");

    // Every prepared path saw the authenticated caller; only the create asked
    // for the schema alone, and only the second DoGet asked again.
    let creating = InterceptContext {
      schema_only: true,
      ..caller("bob")
    };
    let again = InterceptContext {
      reexecution: true,
      ..caller("bob")
    };
    assert_eq!(
      recorder.seen.lock().unwrap().clone(),
      vec![creating, caller("bob"), again, caller("bob")]
    );
  }

  #[tokio::test]
  async fn test_handle_caps_return_resource_exhausted() {
    let limits = HandleLimits {
      max_prepared_statements_per_principal: 1,
      ..HandleLimits::default()
    };
    let (service, admin, bob, _) = service_with_principals(limits).await;

    prepare(&service, "SELECT 1", &admin).await.unwrap();
    let err = prepare(&service, "SELECT 1", &admin).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::ResourceExhausted);

    // The cap is per principal.
    prepare(&service, "SELECT 1", &bob).await.unwrap();
  }

  #[tokio::test]
  async fn test_for_caller_scopes_sql_updates() {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};
    let (service, inner, seen, _, _) = scoped_service().await;
    let bob = InterceptContext {
      principal: Some("bob".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in [
      "INSERT INTO test.billing VALUES (3)",
      "UPDATE test.billing SET id = 9",
      "DELETE FROM test.billing",
      "CREATE TABLE test.billing AS SELECT * FROM test.open",
      "DROP TABLE test.billing",
      // Reads of billing into tables bob may write are refused too.
      "INSERT INTO test.open SELECT * FROM test.billing",
      "CREATE TABLE test.mine AS SELECT * FROM test.billing",
      "DELETE FROM test.open WHERE id IN (SELECT id FROM test.billing)",
    ] {
      let cmd = CommandStatementUpdate {
        query: query.to_string(),
        transaction_id: None,
      };
      let bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
      let err = service.do_put_cmd(bytes, &bob).await.unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
      assert_eq!(row_count(&inner, &billing()).await, Some(2), "{query}");
      let open = DataPath::new(vec!["test".to_string(), "open".to_string()]);
      assert_eq!(row_count(&inner, &open).await, Some(2), "{query}");
      let mine = DataPath::new(vec!["test".to_string(), "mine".to_string()]);
      assert_eq!(row_count(&inner, &mine).await, None, "{query}");
    }
    assert!(
      seen
        .lock()
        .unwrap()
        .iter()
        .all(|p| p.as_deref() == Some("bob"))
    );

    let alice = InterceptContext {
      principal: Some("alice".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let cmd = CommandStatementUpdate {
      query: "INSERT INTO test.billing VALUES (3)".to_string(),
      transaction_id: None,
    };
    let bytes: bytes::Bytes = cmd.as_any().encode_to_vec().into();
    service.do_put_cmd(bytes, &alice).await.unwrap();
    assert_eq!(row_count(&inner, &billing()).await, Some(3));
  }

  #[tokio::test]
  async fn test_for_caller_scopes_sql_queries_and_information_schema() {
    let (service, inner, seen, bob, alice) = scoped_service().await;
    let tables = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'test'";
    let columns =
      "SELECT DISTINCT table_name FROM information_schema.columns WHERE table_schema = 'test'";
    for query in [tables, columns] {
      let bob_rows = sql_rows(&service, &bob, query).await.unwrap();
      assert_eq!(string_column(&bob_rows, 0), ["open"], "{query}");
      let alice_rows = sql_rows(&service, &alice, query).await.unwrap();
      assert_eq!(
        string_column(&alice_rows, 0),
        ["billing", "open"],
        "{query}"
      );
    }

    let rows = |batches: Vec<arrow_array::RecordBatch>| -> usize {
      batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
    };
    assert_eq!(
      rows(
        sql_rows(&service, &bob, "SELECT * FROM test.open")
          .await
          .unwrap()
      ),
      2
    );
    assert_eq!(
      rows(
        sql_rows(&service, &alice, "SELECT * FROM test.billing")
          .await
          .unwrap()
      ),
      2
    );

    let hidden = [
      "SELECT * FROM test.billing",
      "SELECT * FROM billing",
      "SELECT o.id FROM test.open o JOIN test.billing b ON o.id = b.id",
      "SELECT id FROM test.open WHERE id IN (SELECT id FROM test.billing)",
    ];
    let mut before = Vec::new();
    for query in hidden {
      let (code, message) = refusal(sql_rows(&service, &bob, query).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      before.push((code, message));
    }
    // The refusal is the store's, whether or not the table exists.
    inner.remove(&billing()).await.unwrap();
    for (query, expected) in hidden.into_iter().zip(before) {
      assert_eq!(
        refusal(sql_rows(&service, &bob, query).await),
        expected,
        "{query}"
      );
    }

    // A caller refused any store can run no query, not even one that names no table.
    let mallory = InterceptContext {
      principal: Some("mallory".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in ["SELECT 1", tables] {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let err = service
        .get_flight_info_cmd(cmd_descriptor(cmd).cmd, &mallory)
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
    }

    // A store that refuses to list refuses information_schema and every plan over it, rather
    // than answering an empty listing.
    let carol = InterceptContext {
      principal: Some("carol".to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    for query in [tables, columns, "SELECT * FROM test.open", "SHOW TABLES"] {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: query.to_string(),
        transaction_id: None,
      };
      let err = service
        .get_flight_info_cmd(cmd_descriptor(cmd).cmd, &carol)
        .await
        .unwrap_err();
      assert_eq!(err.code(), tonic::Code::PermissionDenied, "{query}: {err}");
      assert_eq!(err.message(), "listing is not yours", "{query}");
    }

    assert!(
      seen.lock().unwrap().iter().all(Option::is_some),
      "a query ran with no caller"
    );
  }

  #[tokio::test]
  async fn test_for_caller_scopes_prepared_statements() {
    use arrow_flight::sql::CommandPreparedStatementQuery;
    let (service, inner, _, bob, alice) = scoped_service().await;
    let hidden = [
      "SELECT * FROM test.billing",
      "SELECT * FROM information_schema.tables t JOIN test.billing b ON true",
      "INSERT INTO test.billing VALUES (3)",
      "UPDATE test.billing SET id = 9",
      "DELETE FROM test.billing",
    ];
    let mut before = Vec::new();
    for query in hidden {
      let (code, message) = refusal(prepare(&service, query, &bob).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      before.push((code, message));
      prepare(&service, query, &alice).await.unwrap();
    }

    // A prepared query bob may read plans and runs through his store.
    let handle = prepare(&service, "SELECT * FROM test.open", &bob)
      .await
      .unwrap();
    let cmd = CommandPreparedStatementQuery {
      prepared_statement_handle: handle,
    };
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
      .await
      .unwrap()
      .into_inner();
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    assert_eq!(
      batches
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum::<usize>(),
      2
    );

    // The refusal is the store's, whether or not the table exists.
    inner.remove(&billing()).await.unwrap();
    for (query, expected) in hidden.into_iter().zip(before) {
      assert_eq!(
        refusal(prepare(&service, query, &bob).await),
        expected,
        "{query}"
      );
    }
  }

  #[tokio::test]
  async fn test_for_caller_scopes_explain_show_tables_and_describe() {
    let (service, _, _, bob, alice) = scoped_service().await;
    let show = sql_rows(&service, &bob, "SHOW TABLES").await.unwrap();
    let names = string_column(&show, 2);
    assert!(names.contains(&"open".to_string()), "{names:?}");
    assert!(!names.contains(&"billing".to_string()), "{names:?}");
    let show = sql_rows(&service, &alice, "SHOW TABLES").await.unwrap();
    assert!(string_column(&show, 2).contains(&"billing".to_string()));

    let describe = sql_rows(&service, &bob, "DESCRIBE test.open")
      .await
      .unwrap();
    assert_eq!(string_column(&describe, 0), ["id"]);
    let explain = sql_rows(&service, &bob, "EXPLAIN SELECT * FROM test.open")
      .await
      .unwrap();
    assert!(!explain.is_empty());

    for query in [
      "DESCRIBE test.billing",
      "EXPLAIN SELECT * FROM test.billing",
      "EXPLAIN ANALYZE SELECT * FROM test.billing",
    ] {
      let (code, message) = refusal(sql_rows(&service, &bob, query).await);
      assert_eq!(code, tonic::Code::PermissionDenied, "{query}: {message}");
      sql_rows(&service, &alice, query).await.unwrap();
    }
  }

  #[tokio::test]
  async fn test_scan_refusals_keep_their_status() {
    use arrow_flight::sql::{CommandPreparedStatementQuery, CommandStatementQuery};
    let (service, _, _, bob, _, scan_refusal) = scoped_service_with_scan_refusal().await;
    type Refusal = (fn() -> crate::Error, tonic::Code, &'static str);
    let refusals: [Refusal; 3] = [
      (
        || crate::Error::PermissionDenied("scan is not yours".to_string()),
        tonic::Code::PermissionDenied,
        "scan is not yours",
      ),
      (
        || crate::Error::Unavailable("scan backend is down".to_string()),
        tonic::Code::Unavailable,
        "scan backend is down",
      ),
      (
        || crate::Error::Internal("secret backend detail".to_string()),
        tonic::Code::Internal,
        "",
      ),
    ];
    for (refuse, code, message) in refusals {
      // Planning succeeds; the store refuses only once the scan runs at DoGet.
      *scan_refusal.lock().unwrap() = None;
      let cmd = CommandStatementQuery {
        query: "SELECT * FROM test.open".to_string(),
        transaction_id: None,
      };
      let statement = service
        .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
        .await
        .unwrap()
        .into_inner();
      let handle = prepare(&service, "SELECT * FROM test.open", &bob)
        .await
        .unwrap();
      let cmd = CommandPreparedStatementQuery {
        prepared_statement_handle: handle,
      };
      let prepared = service
        .get_flight_info(token_request(cmd_descriptor(cmd), &bob))
        .await
        .unwrap()
        .into_inner();

      *scan_refusal.lock().unwrap() = Some(refuse);
      for info in [statement, prepared] {
        let ticket = info.endpoint[0].ticket.clone().unwrap();
        let err = service
          .do_get(token_request(ticket, &bob))
          .await
          .err()
          .expect("scan should be refused");
        assert_eq!(err.code(), code, "{err}");
        if code == tonic::Code::Internal {
          assert!(!err.message().contains("secret"), "{err}");
        } else {
          assert_eq!(err.message(), message, "{err}");
        }
      }
    }
  }

  /// A write whose RPC [`assert_survives_a_drop_at_every_poll`] drops part-way.
  #[derive(Debug, Clone, Copy)]
  enum Write {
    /// An update statement.
    Sql(&'static str),
    /// A `DoPut` of two rows to `t`.
    Put,
    /// An `EndTransaction`. The engine keeps no transactions, so it must change nothing.
    EndTransaction,
  }

  /// What the store holds at each path: column names, and rows as text in no order. A schema made
  /// by name is an entry with neither.
  type Contents = std::collections::BTreeMap<String, (Vec<String>, Vec<String>)>;

  async fn contents(store: &crate::MemoryStore) -> Contents {
    use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};

    let mut contents = Contents::new();
    for dataset in store.list(None).await.unwrap() {
      let stream = store.get_batches(&dataset.path).await.unwrap();
      let batches: Vec<_> = stream.try_collect().await.unwrap();
      let mut rows = Vec::new();
      for batch in &batches {
        let options = FormatOptions::default().with_null("null");
        let columns: Vec<_> = batch
          .columns()
          .iter()
          .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
          .collect();
        for row in 0..batch.num_rows() {
          let values: Vec<_> = columns.iter().map(|c| c.value(row).to_string()).collect();
          rows.push(values.join(","));
        }
      }
      rows.sort();
      let names = dataset.schema.fields().iter().map(|f| f.name().clone());
      contents.insert(dataset.path.to_string(), (names.collect(), rows));
    }
    for schema in store.list_schemas().await.unwrap() {
      contents.insert(format!("schema {schema}"), Default::default());
    }
    contents
  }

  /// A service over a [`YieldingStore`](crate::yielding_store::YieldingStore) whose table `t` holds
  /// the rows 1 and 2, beside an empty schema `spare`.
  async fn yielding_service() -> (
    SagittaService,
    Arc<crate::yielding_store::YieldingStore>,
    crate::AuthToken,
  ) {
    let store = Arc::new(crate::yielding_store::YieldingStore::default());
    let (service, _, token) = service_with_auth(store.clone()).await;
    run_write(&service, &token, Write::Put).await.unwrap();
    store.create_schema("spare").await.unwrap();
    // A table made by path is read by name at once, but listed only from the next refresh.
    service.sql_engine.refresh_tables().await;
    (service, store, token)
  }

  async fn run_write(
    service: &SagittaService,
    token: &crate::AuthToken,
    write: Write,
  ) -> Result<(), Status> {
    use arrow_flight::sql::{CommandStatementUpdate, ProstMessageExt};

    let ctx = InterceptContext::default();
    match write {
      Write::Sql(query) => {
        let update = CommandStatementUpdate {
          query: query.to_string(),
          transaction_id: None,
        };
        let command = update.as_any().encode_to_vec().into();
        service.do_put_cmd(command, &ctx).await.map(|_| ())
      }
      Write::Put => {
        let messages = exchange_messages(&["t"]).await;
        let stream = futures::stream::iter(messages.into_iter().map(Ok));
        service.do_put_inner(stream, &ctx).await.map(|_| ())
      }
      Write::EndTransaction => {
        let end = ActionEndTransactionRequest {
          transaction_id: bytes::Bytes::from("tx"),
          action: EndTransaction::Commit as i32,
        };
        let ended = run_action(service, "EndTransaction", end, token).await;
        assert_eq!(ended.unwrap_err().code(), tonic::Code::Unimplemented);
        Ok(())
      }
    }
  }

  /// The tables SQL lists and can read, which must be the ones the store holds.
  async fn assert_catalog_agrees(service: &SagittaService, contents: &Contents, case: &str) {
    let query = async |sql: String| {
      let cmd = arrow_flight::sql::CommandStatementQuery {
        query: sql,
        transaction_id: None,
      };
      let info = service.sql_engine.execute_statement_query(&cmd).await?;
      let ticket = arrow_flight::sql::TicketStatementQuery {
        statement_handle: info.handle,
      };
      let (_, batches) = service.sql_engine.get_statement_query_data(&ticket).await?;
      Ok::<usize, SqlError>(batches.iter().map(|b| b.num_rows()).sum())
    };
    for table in ["t", "made"] {
      let held = contents.get(table).map(|(_, rows)| rows.len());
      let read = query(format!("SELECT * FROM {table}")).await;
      assert_eq!(read.ok(), held, "{case}: rows SQL reads from {table}");
      let listed = query(format!(
        "SELECT * FROM information_schema.tables WHERE table_name = '{table}'"
      ))
      .await
      .unwrap();
      assert_eq!(
        listed,
        usize::from(held.is_some()),
        "{case}: {table} listed"
      );
    }
  }

  /// Drop `write`'s RPC after one poll, then two, and so on until it completes, on a new service
  /// each time. The store must hold the tables as they were before the write or after it, at every
  /// step and once all work has stopped; the catalog must agree, and the table take another write.
  async fn assert_survives_a_drop_at_every_poll(write: Write) {
    let (service, store, token) = yielding_service().await;
    let before = contents(&store.inner).await;
    run_write(&service, &token, write).await.unwrap();
    let after = contents(&store.inner).await;
    let whole = |now: &Contents, case: &str| {
      assert!(now == &before || now == &after, "{case}: torn: {now:?}");
    };

    for polls in 1.. {
      assert!(polls < 5_000, "{write:?} never completes");
      let (service, store, token) = yielding_service().await;
      let metrics = tokio::runtime::Handle::current().metrics();
      let idle = metrics.num_alive_tasks();
      let case = format!("{write:?} dropped after {polls} polls");

      let mut finished = false;
      {
        let mut call = std::pin::pin!(run_write(&service, &token, write));
        for _ in 0..polls {
          if let std::task::Poll::Ready(result) = futures::poll!(call.as_mut()) {
            result.unwrap();
            finished = true;
            break;
          }
          whole(&contents(&store.inner).await, &case);
          tokio::task::yield_now().await;
        }
      }
      // Whatever the call left running ends, or the test does.
      let settled = async {
        while metrics.num_alive_tasks() > idle {
          whole(&contents(&store.inner).await, &case);
          tokio::task::yield_now().await;
        }
      };
      let limit = std::time::Duration::from_secs(10);
      let settled = tokio::time::timeout(limit, settled).await;
      assert!(settled.is_ok(), "{case}: work still running");

      let now = contents(&store.inner).await;
      whole(&now, &case);
      assert_catalog_agrees(&service, &now, &case).await;
      if finished {
        assert_eq!(now, after, "{case}");
        return;
      }
      let next = run_write(
        &service,
        &token,
        Write::Sql("CREATE OR REPLACE TABLE t AS SELECT 1 AS x"),
      );
      let next = tokio::time::timeout(limit, next).await;
      next.expect("the table takes another write").unwrap();
    }
  }

  #[tokio::test]
  async fn test_create_table_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("CREATE TABLE made (id BIGINT)")).await;
  }

  #[tokio::test]
  async fn test_create_or_replace_table_survives_a_drop() {
    let sql = "CREATE OR REPLACE TABLE t AS SELECT 'new' AS name";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_alter_table_survives_a_drop() {
    let sql = "ALTER TABLE t ADD COLUMN note VARCHAR";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_insert_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("INSERT INTO t VALUES (3), (4)")).await;
  }

  #[tokio::test]
  async fn test_update_survives_a_drop() {
    let sql = "UPDATE t SET x = x + 10 WHERE x = 2";
    assert_survives_a_drop_at_every_poll(Write::Sql(sql)).await;
  }

  #[tokio::test]
  async fn test_delete_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DELETE FROM t WHERE x = 1")).await;
  }

  #[tokio::test]
  async fn test_truncate_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("TRUNCATE TABLE t")).await;
  }

  #[tokio::test]
  async fn test_drop_table_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DROP TABLE t")).await;
  }

  #[tokio::test]
  async fn test_create_schema_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("CREATE SCHEMA extra")).await;
  }

  #[tokio::test]
  async fn test_drop_schema_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Sql("DROP SCHEMA spare")).await;
  }

  #[tokio::test]
  async fn test_do_put_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::Put).await;
  }

  #[tokio::test]
  async fn test_end_transaction_survives_a_drop() {
    assert_survives_a_drop_at_every_poll(Write::EndTransaction).await;
  }

  /// Answers `SELECT` with the rows it holds and claims `DELETE`, which empties them, and `ALTER`,
  /// which renames their column.
  struct MutableTable {
    rows: std::sync::Mutex<(String, i64)>,
  }

  #[async_trait::async_trait]
  impl crate::StatementInterceptor for MutableTable {
    async fn intercept_update(&self, sql: &str) -> crate::SqlResult<Option<i64>> {
      let mut rows = self.rows.lock().unwrap();
      if sql.starts_with("DELETE") {
        return Ok(Some(std::mem::take(&mut rows.1)));
      }
      rows.0 = "renamed".to_string();
      Ok(Some(0))
    }

    async fn intercept_query(&self, _: &str) -> crate::SqlResult<Option<crate::QueryInterception>> {
      let (name, rows) = self.rows.lock().unwrap().clone();
      let field = arrow_schema::Field::new(name, arrow_schema::DataType::Int64, false);
      let schema = Arc::new(arrow_schema::Schema::new(vec![field]));
      let ids = arrow_array::Int64Array::from_iter_values(0..rows);
      let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(ids)]);
      Ok(Some(crate::QueryInterception::Batches {
        schema,
        batches: vec![batch.unwrap()],
      }))
    }
  }

  /// A ticket reads the caller's own later write, whether or not its rows were held, and fails
  /// when the columns it was promised are gone.
  #[tokio::test]
  async fn test_a_ticket_follows_the_callers_writes() {
    for max_held in [128, 0] {
      let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
      let (service, _, token) = service_with_auth(store).await;
      let table = MutableTable {
        rows: std::sync::Mutex::new(("id".to_string(), 3)),
      };
      let service = service
        .with_interceptor(Arc::new(table))
        .with_interception_limits(crate::InterceptionLimits {
          max_held,
          ..crate::InterceptionLimits::default()
        });
      let ticket = async || {
        let info = flight_info(&service, statement("SELECT * FROM t"), &token).await;
        info.endpoint[0].ticket.clone().unwrap()
      };
      let rows = |batches: &[arrow_array::RecordBatch]| -> usize {
        batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
      };

      let before = ticket().await;
      let (_, batches) = do_get_decoded(&service, before, &token).await.unwrap();
      assert_eq!(rows(&batches), 3);

      let held = ticket().await;
      update(&service, "DELETE FROM t", &token).await.unwrap();
      let (_, batches) = do_get_decoded(&service, held, &token).await.unwrap();
      assert_eq!(rows(&batches), 0, "max_held {max_held}");

      let held = ticket().await;
      update(
        &service,
        "ALTER TABLE t RENAME COLUMN id TO renamed",
        &token,
      )
      .await
      .unwrap();
      let changed = do_get_decoded(&service, held, &token).await;
      assert_eq!(refusal(changed).0, tonic::Code::FailedPrecondition);
    }
  }

  #[tokio::test]
  async fn test_a_schema_change_fails_the_ticket() {
    use arrow_flight::sql::CommandPreparedStatementQuery;

    let store: Arc<dyn crate::Store> = Arc::new(crate::MemoryStore::new());
    let (service, _, token) = service_with_auth(store).await;
    update(&service, "CREATE TABLE t AS SELECT 1 AS id", &token)
      .await
      .unwrap();
    let handle = prepare(&service, "SELECT * FROM t", &token).await.unwrap();
    let prepared = || {
      cmd_descriptor(CommandPreparedStatementQuery {
        prepared_statement_handle: handle.clone(),
      })
    };
    let mut tickets = Vec::new();
    for descriptor in [statement("SELECT * FROM t"), prepared()] {
      let info = flight_info(&service, descriptor, &token).await;
      tickets.push(info.endpoint[0].ticket.clone().unwrap());
    }
    update(&service, "ALTER TABLE t ADD COLUMN note VARCHAR", &token)
      .await
      .unwrap();
    for ticket in tickets {
      let changed = do_get_decoded(&service, ticket, &token).await;
      assert_eq!(refusal(changed).0, tonic::Code::FailedPrecondition);
    }
    // A new GetFlightInfo advertises the new columns.
    let info = flight_info(&service, prepared(), &token).await;
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let (schema, _) = do_get_decoded(&service, ticket, &token).await.unwrap();
    assert_eq!(schema.fields().len(), 2);
  }

  #[tokio::test]
  async fn test_unscoped_caller_plans_on_the_engine_context() {
    let (service, _, _, bob, alice) = scoped_service().await;
    // A view lives on the engine's own context: a caller whose store is the engine's plans
    // there and sees it; a scoped caller plans over its own store and does not.
    service
      .sql_engine
      .session_ctx()
      .sql("CREATE VIEW only_shared AS SELECT * FROM test.open")
      .await
      .unwrap();
    let batches = sql_rows(&service, &alice, "SELECT * FROM only_shared")
      .await
      .unwrap();
    assert_eq!(
      batches
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum::<usize>(),
      2
    );
    let (code, _) = refusal(sql_rows(&service, &bob, "SELECT * FROM only_shared").await);
    assert_eq!(code, tonic::Code::NotFound);
  }

  /// The sorted strings in column `column` of `batches`.
  fn string_column(batches: &[arrow_array::RecordBatch], column: usize) -> Vec<String> {
    let mut values: Vec<String> = batches
      .iter()
      .flat_map(|batch| {
        let strings = batch
          .column(column)
          .as_any()
          .downcast_ref::<arrow_array::StringArray>()
          .unwrap();
        (0..arrow_array::Array::len(strings))
          .map(|row| strings.value(row).to_string())
          .collect::<Vec<_>>()
      })
      .collect();
    values.sort();
    values
  }

  /// Run a Flight SQL metadata command through GetFlightInfo and DoGet as `token`'s caller, and
  /// return its total record count and the strings in column `column`.
  async fn metadata_column(
    service: &SagittaService,
    token: &crate::AuthToken,
    cmd: impl arrow_flight::sql::ProstMessageExt,
    column: usize,
  ) -> (i64, Vec<String>) {
    let info = service
      .get_flight_info(token_request(cmd_descriptor(cmd), token))
      .await
      .unwrap()
      .into_inner();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = do_get_batches(service, ticket, token).await;
    (info.total_records, string_column(&batches, column))
  }

  fn get_tables(include_schema: bool) -> arrow_flight::sql::CommandGetTables {
    arrow_flight::sql::CommandGetTables {
      catalog: None,
      db_schema_filter_pattern: None,
      table_name_filter_pattern: None,
      table_types: vec![],
      include_schema,
    }
  }

  fn get_db_schemas() -> arrow_flight::sql::CommandGetDbSchemas {
    arrow_flight::sql::CommandGetDbSchemas {
      catalog: None,
      db_schema_filter_pattern: None,
    }
  }

  #[tokio::test]
  async fn test_for_caller_scopes_flight_sql_metadata() {
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_flight::sql::{
      CommandGetCrossReference, CommandGetExportedKeys, CommandGetImportedKeys,
      CommandGetPrimaryKeys,
    };
    use arrow_schema::{DataType, Field, Schema};
    let (service, inner, seen, bob, alice) = scoped_service().await;
    // A schema whose only table bob may not read, and an explicitly created schema he may not see.
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch =
      RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
    inner
      .put(
        DataPath::new(vec!["derived".to_string(), "billing".to_string()]),
        schema.clone(),
        vec![batch],
      )
      .await
      .unwrap();
    inner.create_schema("hidden").await.unwrap();

    for include_schema in [false, true] {
      assert_eq!(
        metadata_column(&service, &bob, get_tables(include_schema), 2).await,
        (1, vec!["open".to_string()])
      );
      assert_eq!(
        metadata_column(&service, &alice, get_tables(include_schema), 2).await,
        (
          3,
          vec![
            "billing".to_string(),
            "billing".to_string(),
            "open".to_string()
          ]
        )
      );
    }

    // include_schema carries each listed table's schema as IPC bytes.
    let info = service
      .get_flight_info(token_request(cmd_descriptor(get_tables(true)), &bob))
      .await
      .unwrap()
      .into_inner();
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    let schemas = batches[0]
      .column(4)
      .as_any()
      .downcast_ref::<arrow_array::BinaryArray>()
      .unwrap();
    assert_eq!(arrow_array::Array::len(schemas), 1);
    let decoded = Schema::try_from(arrow_flight::IpcMessage(bytes::Bytes::copy_from_slice(
      schemas.value(0),
    )))
    .unwrap();
    assert_eq!(&decoded, schema.as_ref());

    let (_, bob_schemas) = metadata_column(&service, &bob, get_db_schemas(), 1).await;
    for hidden in ["derived", "hidden"] {
      assert!(
        !bob_schemas.contains(&hidden.to_string()),
        "{bob_schemas:?}"
      );
    }
    assert!(bob_schemas.contains(&"test".to_string()), "{bob_schemas:?}");
    let (_, alice_schemas) = metadata_column(&service, &alice, get_db_schemas(), 1).await;
    for shown in ["derived", "hidden", "test"] {
      assert!(
        alice_schemas.contains(&shown.to_string()),
        "{alice_schemas:?}"
      );
    }

    // Key commands track no keys, so they answer empty for every table, readable or not.
    let key = CommandGetPrimaryKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(metadata_column(&service, &bob, key, 2).await, (0, vec![]));
    let exported = CommandGetExportedKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(
      metadata_column(&service, &bob, exported, 2).await,
      (0, vec![])
    );
    let imported = CommandGetImportedKeys {
      catalog: None,
      db_schema: Some("test".to_string()),
      table: "billing".to_string(),
    };
    assert_eq!(
      metadata_column(&service, &bob, imported, 2).await,
      (0, vec![])
    );
    let cross = CommandGetCrossReference {
      pk_catalog: None,
      pk_db_schema: Some("test".to_string()),
      pk_table: "billing".to_string(),
      fk_catalog: None,
      fk_db_schema: Some("test".to_string()),
      fk_table: "open".to_string(),
    };
    assert_eq!(metadata_column(&service, &bob, cross, 2).await, (0, vec![]));

    let seen = seen.lock().unwrap();
    assert!(
      seen.iter().all(Option::is_some),
      "a metadata command ran with no caller: {seen:?}"
    );
    // GetFlightInfo and DoGet each ask for bob's store for the three GetTables runs and
    // GetDbSchemas; the key commands read no stored data and never ask.
    assert_eq!(
      seen.iter().filter(|p| p.as_deref() == Some("bob")).count(),
      2 * 4
    );
  }

  #[tokio::test]
  async fn test_metadata_ticket_runs_as_the_redeeming_caller() {
    let (service, _, _, bob, alice) = scoped_service().await;
    let info = service
      .get_flight_info(token_request(cmd_descriptor(get_tables(false)), &alice))
      .await
      .unwrap()
      .into_inner();
    assert_eq!(info.total_records, 2);
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches = do_get_batches(&service, ticket, &bob).await;
    assert_eq!(string_column(&batches, 2), ["open"]);
  }

  #[tokio::test]
  async fn test_poll_flight_info_scopes_metadata() {
    let (service, _, seen, bob, _) = scoped_service().await;
    let poll = service
      .poll_flight_info(token_request(cmd_descriptor(get_tables(false)), &bob))
      .await
      .unwrap()
      .into_inner();
    let info = poll.info.unwrap();
    assert_eq!(info.total_records, 1);
    let batches = do_get_batches(&service, info.endpoint[0].ticket.clone().unwrap(), &bob).await;
    assert_eq!(string_column(&batches, 2), ["open"]);
    assert_eq!(
      seen.lock().unwrap().as_slice(),
      &[Some("bob".to_string()), Some("bob".to_string())]
    );
  }

  #[tokio::test]
  async fn test_metadata_keeps_store_refusals() {
    use arrow_flight::sql::{CommandGetCatalogs, CommandGetSqlInfo, CommandGetTableTypes};
    let (service, _, _, _, _) = scoped_service().await;
    let caller = |name: &str| InterceptContext {
      principal: Some(name.to_string()),
      read_only: false,
      ..InterceptContext::default()
    };
    let bytes = |descriptor: FlightDescriptor| descriptor.cmd;
    // mallory's for_caller refuses, and carol's store refuses every listing: both reach the
    // client as PermissionDenied, at GetFlightInfo and at DoGet.
    for name in ["mallory", "carol"] {
      for cmd in [
        bytes(cmd_descriptor(get_tables(false))),
        bytes(cmd_descriptor(get_db_schemas())),
      ] {
        let err = service
          .get_flight_info_cmd(cmd.clone(), &caller(name))
          .await
          .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{name}: {err}");
        let err = service
          .do_get_ticket(TicketKind::MetadataCmd(cmd), &caller(name))
          .await
          .err()
          .unwrap();
        assert_eq!(err.code(), tonic::Code::PermissionDenied, "{name}: {err}");
      }
    }
    // Commands that read no stored data still answer a caller refused any store, so a driver
    // can connect.
    for cmd in [
      bytes(cmd_descriptor(CommandGetSqlInfo { info: vec![] })),
      bytes(cmd_descriptor(CommandGetCatalogs {})),
      bytes(cmd_descriptor(CommandGetTableTypes {})),
    ] {
      service
        .get_flight_info_cmd(cmd, &caller("mallory"))
        .await
        .unwrap();
    }
  }

  /// A binding's rows are counted before any is read out.
  #[tokio::test]
  async fn test_binding_refuses_many_rows_before_reading_them() {
    use crate::MemoryStore;
    use arrow_flight::sql::{CommandPreparedStatementUpdate, ProstMessageExt};

    let service = Arc::new(
      SagittaService::builder(Arc::new(MemoryStore::with_test_fixtures()))
        .build()
        .await,
    );
    let prepare = |query: &str| ActionCreatePreparedStatementRequest {
      query: query.to_string(),
      transaction_id: None,
    };
    let reader = InterceptContext {
      read_only: true,
      ..InterceptContext::default()
    };
    let bind = |handle: bytes::Bytes, rows: usize| {
      let command = CommandPreparedStatementQuery {
        prepared_statement_handle: handle,
      };
      let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
      let messages = batch_messages(descriptor, &null_rows(rows));
      let (service, reader) = (service.clone(), reader.clone());
      async move {
        service
          .do_put_inner(futures::stream::iter(messages), &reader)
          .await
      }
    };

    let query = service
      .sql_engine
      .create_prepared_statement_with_context(&prepare("SELECT ?"), &reader)
      .await
      .unwrap();
    bind(query.handle.clone(), 1).await.expect("one row");
    let err = bind(query.handle.clone(), 10_000_000).await.unwrap_err();
    assert!(
      err
        .message()
        .contains("a prepared query takes one parameter row, got 10000000"),
      "{err}"
    );
    let err = bind(query.handle, 1 << 50).await.unwrap_err();
    assert!(
      err.message().contains("failed to decode parameter data"),
      "{err}"
    );

    // An update takes many rows, up to a limit on what they take in memory.
    let update = service
      .sql_engine
      .create_prepared_statement_with_context(
        &prepare("DELETE FROM test.integers WHERE id = ?"),
        &reader,
      )
      .await
      .unwrap();
    bind(update.handle.clone(), 1_000)
      .await
      .expect("a thousand rows");
    let err = bind(update.handle.clone(), 10_000_000).await.unwrap_err();
    assert!(
      err.message().contains("the parameter rows take over"),
      "{err}"
    );
    let command = CommandPreparedStatementUpdate {
      prepared_statement_handle: update.handle,
    };
    let descriptor = FlightDescriptor::new_cmd(command.as_any().encode_to_vec());
    let messages = batch_messages(descriptor, &null_rows(10_000_000));
    let writer = InterceptContext::default();
    let err = service
      .do_put_inner(futures::stream::iter(messages), &writer)
      .await
      .unwrap_err();
    assert!(
      err.message().contains("the parameter rows take over"),
      "{err}"
    );
  }
}
