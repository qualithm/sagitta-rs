//! A sagitta server on a free port, and Flight SQL clients for named users.

#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::TryStreamExt;
use sagitta::arrow_array::RecordBatch;
use sagitta::arrow_flight::FlightClient;
use sagitta::arrow_flight::sql::client::FlightSqlServiceClient;
use sagitta::datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use sagitta::{AccessLevel, AuthToken, Config, MemoryStore, Sagitta, User, UserStore};
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// Signs in the bearer of any token as the user the token names, with full access.
struct NamedByToken;

impl UserStore for NamedByToken {
  fn authenticate(&self, _: &str, _: &str) -> Option<User> {
    None
  }

  fn user_for_token(&self, token: &AuthToken) -> Option<User> {
    Some(User::new(token.as_str(), AccessLevel::FullAccess))
  }

  fn create_token(&self, user: &User) -> AuthToken {
    AuthToken::new(&user.username)
  }
}

/// A server over an empty `MemoryStore`, stopped when the test's runtime is.
pub struct Server {
  pub address: SocketAddr,
  channel: Endpoint,
}

impl Server {
  pub async fn start() -> Self {
    Self::start_with(Config::default(), None).await
  }

  /// Serve `config` on a free port, to clients that connect with `tls`.
  pub async fn start_with(config: Config, tls: Option<ClientTlsConfig>) -> Self {
    let address = free_address();
    let config = config.with_listen_addr(address.to_string());
    let server = Sagitta::builder()
      .config(config)
      .store(Arc::new(MemoryStore::new()))
      .user_store(Arc::new(NamedByToken));
    tokio::spawn(async move { server.serve().await.unwrap() });
    let scheme = if tls.is_some() { "https" } else { "http" };
    let mut channel = Endpoint::from_shared(format!("{scheme}://{address}")).unwrap();
    if let Some(tls) = tls {
      channel = channel.tls_config(tls).unwrap();
    }
    for _ in 0..200 {
      if channel.connect().await.is_ok() {
        return Self { address, channel };
      }
      tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the server never listened on {address}");
  }

  /// A Flight SQL client signed in as `user`, on a connection of its own.
  pub async fn sql(&self, user: &str) -> Sql {
    let mut client = FlightSqlServiceClient::new(self.channel.connect().await.unwrap());
    client.set_token(user.to_string());
    Sql { client }
  }

  /// A Flight client signed in as `user`, on a connection of its own.
  pub async fn flight(&self, user: &str) -> FlightClient {
    let mut client = FlightClient::new(self.channel.connect().await.unwrap());
    let token = format!("Bearer {user}");
    client.add_header("authorization", &token).unwrap();
    client
  }
}

fn free_address() -> SocketAddr {
  let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
  listener.local_addr().unwrap()
}

pub struct Sql {
  client: FlightSqlServiceClient<Channel>,
}

impl Sql {
  /// Run `statement`, returning its row count or the error's text.
  pub async fn try_run(&mut self, statement: &str) -> Result<i64, String> {
    let result = self.client.execute_update(statement.to_string(), None);
    result.await.map_err(|e| format!("{e} {e:?}"))
  }

  pub async fn run(&mut self, statement: &str) -> i64 {
    match self.try_run(statement).await {
      Ok(count) => count,
      Err(error) => panic!("{statement}: {error}"),
    }
  }

  /// The rows of `query`, sorted, each as its values joined by `|`, or the error's text.
  pub async fn try_rows(&mut self, query: &str) -> Result<Vec<String>, String> {
    let text = |e: &dyn std::error::Error| e.to_string();
    let info = self.client.execute(query.to_string(), None).await;
    let info = info.map_err(|e| text(&e))?;
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let stream = self.client.do_get(ticket).await.map_err(|e| text(&e))?;
    let batches: Vec<RecordBatch> = stream.try_collect().await.map_err(|e| text(&e))?;
    let mut rows: Vec<String> = batches.iter().flat_map(format_rows).collect();
    rows.sort();
    Ok(rows)
  }

  pub async fn rows(&mut self, query: &str) -> Vec<String> {
    match self.try_rows(query).await {
      Ok(rows) => rows,
      Err(error) => panic!("{query}: {error}"),
    }
  }
}

fn format_rows(batch: &RecordBatch) -> Vec<String> {
  let options = FormatOptions::default().with_null("NULL");
  let columns: Vec<ArrayFormatter> = batch
    .columns()
    .iter()
    .map(|column| ArrayFormatter::try_new(column, &options).unwrap())
    .collect();
  (0..batch.num_rows())
    .map(|row| {
      let values: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
      values.join("|")
    })
    .collect()
}
