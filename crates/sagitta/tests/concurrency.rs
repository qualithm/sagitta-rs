//! Sessions that overlap on one server: what one client does must not lose, or reach, another's.

mod common;

use std::sync::Arc;

use common::Server;
use futures::TryStreamExt;
use prost::Message;
use sagitta::arrow_array::{Int64Array, RecordBatch};
use sagitta::arrow_flight::encode::FlightDataEncoderBuilder;
use sagitta::arrow_flight::error::FlightError;
use sagitta::arrow_flight::sql::{
  ActionCreatePreparedStatementRequest, ActionCreatePreparedStatementResult, Any,
  CommandPreparedStatementQuery, ProstMessageExt,
};
use sagitta::arrow_flight::{Action, FlightDescriptor};
use tokio::sync::Barrier;
use tokio::task::JoinSet;

async fn join(mut sessions: JoinSet<()>) {
  while let Some(session) = sessions.join_next().await {
    session.unwrap();
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rewrites_lose_no_insert_from_another_session() {
  const INSERTS: usize = 60;
  let server = Server::start().await;
  let mut ada = server.sql("ada").await;
  ada
    .run("CREATE TABLE t AS SELECT value AS id FROM generate_series(1, 1000)")
    .await;

  let start = Arc::new(Barrier::new(3));
  let mut sessions = JoinSet::new();
  for (user, count, statement) in [
    ("bob", INSERTS, "INSERT INTO t VALUES (5000)"),
    ("cat", 20, "DELETE FROM t WHERE id < 0"),
    ("dan", 20, "UPDATE t SET id = id WHERE id <= 1000"),
  ] {
    let (start, mut sql) = (start.clone(), server.sql(user).await);
    sessions.spawn(async move {
      start.wait().await;
      for _ in 0..count {
        sql.run(statement).await;
      }
    });
  }
  join(sessions).await;

  let counts = "SELECT count(*), count(DISTINCT id) FROM t";
  assert_eq!(ada.rows(counts).await, [format!("{}|1001", 1000 + INSERTS)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn first_puts_to_one_path_keep_every_row() {
  const WRITERS: i64 = 8;
  let server = Server::start().await;
  let mut ada = server.sql("ada").await;
  for round in 0..25 {
    let table = format!("t{round}");
    let start = Arc::new(Barrier::new(WRITERS as usize));
    let mut sessions = JoinSet::new();
    for id in 0..WRITERS {
      let (start, table) = (start.clone(), table.clone());
      let mut client = server.flight(&format!("writer{id}")).await;
      sessions.spawn(async move {
        let ids = Arc::new(Int64Array::from(vec![id]));
        let batch = RecordBatch::try_from_iter([("id", ids as _)]).unwrap();
        let put = FlightDataEncoderBuilder::new()
          .with_flight_descriptor(Some(FlightDescriptor::new_path(vec![table])))
          .build(futures::stream::iter([Ok::<_, FlightError>(batch)]));
        start.wait().await;
        let results = client.do_put(put).await.unwrap();
        results.try_collect::<Vec<_>>().await.unwrap();
      });
    }
    join(sessions).await;
    let rows = ada.rows(&format!("SELECT id FROM {table}")).await;
    let expected: Vec<String> = (0..WRITERS).map(|id| id.to_string()).collect();
    assert_eq!(rows, expected, "round {round}");
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_of_two_creates_of_a_table_wins() {
  let server = Server::start().await;
  for round in 0..25 {
    let start = Arc::new(Barrier::new(2));
    let mut sessions = JoinSet::new();
    for user in ["ada", "bob"] {
      let (start, mut sql) = (start.clone(), server.sql(user).await);
      sessions.spawn(async move {
        start.wait().await;
        let create = format!("CREATE TABLE t{round} AS SELECT 1 AS id");
        sql.try_run(&create).await
      });
    }
    let results = sessions.join_all().await;
    let refused: Vec<&String> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    assert_eq!(refused.len(), 1, "round {round}: {results:?}");
    assert!(refused[0].contains("already exists"), "{refused:?}");
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_statement_is_unknown_to_another_user() {
  let server = Server::start().await;
  let (mut ada, mut bob) = (server.flight("ada").await, server.flight("bob").await);
  let request = ActionCreatePreparedStatementRequest {
    query: "SELECT 1".to_string(),
    transaction_id: None,
  };
  let action = Action::new("CreatePreparedStatement", request.as_any().encode_to_vec());
  let body: Vec<_> = ada
    .do_action(action)
    .await
    .unwrap()
    .try_collect()
    .await
    .unwrap();
  let prepared: ActionCreatePreparedStatementResult = Any::decode(body[0].clone())
    .unwrap()
    .unpack()
    .unwrap()
    .unwrap();
  let query = CommandPreparedStatementQuery {
    prepared_statement_handle: prepared.prepared_statement_handle,
  };
  let descriptor = FlightDescriptor::new_cmd(query.as_any().encode_to_vec());

  let (asked, refused) = tokio::join!(
    ada.get_flight_info(descriptor.clone()),
    bob.get_flight_info(descriptor)
  );
  asked.unwrap();
  match refused.unwrap_err() {
    FlightError::Tonic(status) => assert_eq!(status.code(), tonic::Code::NotFound),
    other => panic!("{other}"),
  }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_on_their_own_tables_see_only_their_rows() {
  let server = Server::start().await;
  let start = Arc::new(Barrier::new(4));
  let mut sessions = JoinSet::new();
  for session in 0..4 {
    let (start, mut sql) = (start.clone(), server.sql(&format!("user{session}")).await);
    sessions.spawn(async move {
      let table = format!("own{session}");
      sql
        .run(&format!("CREATE TABLE {table} AS SELECT 0 AS id"))
        .await;
      start.wait().await;
      for id in 1..=15 {
        sql.run(&format!("INSERT INTO {table} VALUES ({id})")).await;
        let query = format!("SELECT count(*), max(id) FROM {table}");
        assert_eq!(sql.rows(&query).await, [format!("{}|{id}", id + 1)]);
      }
    });
  }
  join(sessions).await;
}
