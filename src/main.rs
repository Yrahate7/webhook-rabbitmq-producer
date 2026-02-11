use actix_web::{App, HttpResponse, HttpServer, web};
use anyhow::Result;
use dotenvy::dotenv;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::*,
    types::{FieldTable, LongString},
};
use mongodb::{
    Client,
    bson::{DateTime, Document, doc},
    error::{ErrorKind, WriteFailure},
};
use sha2::{Digest, Sha256};
use std::env;
use std::{collections::HashSet, ops::Deref, sync::Arc};
use tokio::sync::{Mutex, RwLock, Semaphore, mpsc};

//
// ============================
//  APP STATE
// ============================
//

#[derive(Clone)]
struct AppState {
    mongo: Client,
    rabbit_pool: ChannelPool,
    tx: mpsc::Sender<QueuedJob>,
    declared_queues: Arc<RwLock<HashSet<String>>>,
}

#[derive(Debug)]
struct QueuedJob {
    queue: String,
    raw_payload: Vec<u8>,
}

//
// ============================
//  HASHING
// ============================
//

fn payload_hash(payload: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(payload);
    hex::encode(hasher.finalize())
}

//
// ============================
//  MONGODB IDEMPOTENCY
// ============================
//

async fn check_and_insert_hash(
    mongo: &Client,
    collection: &str,
    hash: &str,
    raw_payload: &[u8],
) -> Result<bool> {
    let coll = mongo
        .database("webhooks")
        .collection::<Document>(collection);

    // Parse JSON safely
    let payload_json: serde_json::Value = match serde_json::from_slice(raw_payload) {
        Ok(v) => v,
        Err(_) => {
            // If payload is not JSON, store raw as string
            serde_json::json!({
                "raw": String::from_utf8_lossy(raw_payload)
            })
        }
    };

    let document = doc! {
        "payload_hash": hash,
        "queue": collection,
        "payload": mongodb::bson::to_bson(&payload_json)?,
        "created_at": DateTime::now(),
        "status": "received"
    };

    let res = coll.insert_one(document, None).await;

    match res {
        Ok(_) => Ok(true),
        Err(e) => {
            if let ErrorKind::Write(WriteFailure::WriteError(ref w)) = *e.kind {
                if w.code == 11000 {
                    return Ok(false);
                }
            }
            Err(e.into())
        }
    }
}

//
// ============================
//  RABBITMQ TOPOLOGY
// ============================
//

async fn setup_queue(channel: &Channel, name: &str) -> Result<()> {
    let retry_queue = format!("{name}.retry");
    let dlq = format!("{name}.dlq");

    // Main queue
    channel
        .queue_declare(name, QueueDeclareOptions::default(), {
            let mut args = FieldTable::default();

            args.insert("x-dead-letter-exchange".into(), LongString::from("").into());

            args.insert(
                "x-dead-letter-routing-key".into(),
                LongString::from(retry_queue.clone()).into(),
            );

            args
        })
        .await?;

    // Retry queue
    channel
        .queue_declare(&retry_queue, QueueDeclareOptions::default(), {
            let mut args = FieldTable::default();

            args.insert("x-message-ttl".into(), 10_000.into());

            args.insert(
                "x-dead-letter-routing-key".into(),
                LongString::from(name).into(),
            );

            args
        })
        .await?;

    // DLQ
    channel
        .queue_declare(&dlq, QueueDeclareOptions::default(), FieldTable::default())
        .await?;

    Ok(())
}

//
// ============================
//  CHANNEL POOL (SEMAPHORE + RAII)
// ============================
//

#[derive(Clone)]
struct ChannelPool {
    connection: Arc<Connection>,
    channels: Arc<Mutex<Vec<Channel>>>,
    semaphore: Arc<Semaphore>,
}

impl ChannelPool {
    async fn new(conn: Connection, size: usize) -> Result<Self> {
        let connection = Arc::new(conn);

        let mut channels = Vec::with_capacity(size);
        for _ in 0..size {
            channels.push(connection.create_channel().await?);
        }

        Ok(Self {
            connection,
            channels: Arc::new(Mutex::new(channels)),
            semaphore: Arc::new(Semaphore::new(size)),
        })
    }

    async fn acquire(&self) -> Result<PooledChannel> {
        let permit = self.semaphore.clone().acquire_owned().await?;

        let mut guard = self.channels.lock().await;

        let channel = guard
            .pop()
            .expect("Semaphore and channel vector out of sync");

        Ok(PooledChannel {
            channel: Some(channel),
            pool: self.clone(),
            _permit: permit,
        })
    }
}

struct PooledChannel {
    channel: Option<Channel>,
    pool: ChannelPool,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Deref for PooledChannel {
    type Target = Channel;

    fn deref(&self) -> &Self::Target {
        self.channel.as_ref().unwrap()
    }
}

impl Drop for PooledChannel {
    fn drop(&mut self) {
        if let Some(channel) = self.channel.take() {
            let pool = self.pool.clone();

            tokio::spawn(async move {
                let healthy_channel = if channel.status().connected() {
                    channel
                } else {
                    match pool.connection.create_channel().await {
                        Ok(ch) => ch,
                        Err(e) => {
                            eprintln!("Failed to recreate channel: {e:?}");
                            return;
                        }
                    }
                };

                let mut guard = pool.channels.lock().await;
                guard.push(healthy_channel);
            });
        }
    }
}

//
// ============================
//  WORKER
// ============================
//

async fn worker_loop(rx: Arc<Mutex<mpsc::Receiver<QueuedJob>>>, state: AppState) {
    loop {
        let job = {
            let mut guard = rx.lock().await;
            guard.recv().await
        };

        let Some(job) = job else { break };

        let hash = payload_hash(&job.raw_payload);

        match check_and_insert_hash(&state.mongo, &job.queue, &hash, &job.raw_payload).await {
            Ok(true) => {
                let _ = setup_queue_once(&state, &job.queue).await;

                if let Ok(ch) = state.rabbit_pool.acquire().await {
                    if let Ok(confirm) = ch
                        .basic_publish(
                            "",
                            &job.queue,
                            BasicPublishOptions::default(),
                            &job.raw_payload,
                            BasicProperties::default(),
                        )
                        .await
                    {
                        let _ = confirm.await;
                    }
                }
            }
            Ok(false) => {}
            Err(e) => eprintln!("Worker error: {e:?}"),
        }
    }
}

//
// ============================
//  QUEUE SETUP CACHE
// ============================
//

async fn setup_queue_once(state: &AppState, queue: &str) -> Result<()> {
    {
        let read = state.declared_queues.read().await;
        if read.contains(queue) {
            return Ok(());
        }
    }

    let mut write = state.declared_queues.write().await;

    if write.insert(queue.to_string()) {
        let ch = state.rabbit_pool.acquire().await?;
        setup_queue(&ch, queue).await?;
    }

    Ok(())
}

//
// ============================
//  HTTP HANDLER
// ============================
//

async fn webhook(
    path: web::Path<String>,
    body: web::Bytes,
    state: web::Data<AppState>,
) -> HttpResponse {
    let job = QueuedJob {
        queue: path.into_inner(),
        raw_payload: body.to_vec(),
    };

    if state.tx.try_send(job).is_err() {
        return HttpResponse::ServiceUnavailable().finish();
    }

    HttpResponse::Ok().finish()
}

//
// ============================
//  MAIN
// ============================
//

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok(); // load .env

    let mongo_uri = env::var("MONGO_URI").expect("MONGO_URI must be set");

    let mongo = Client::with_uri_str(&mongo_uri).await?;

    let rabbit_uri = env::var("RABBITMQ_URI").expect("RABBITMQ_URI must be set");
    let conn = Connection::connect(&rabbit_uri, ConnectionProperties::default()).await?;
    let pool_size: usize = env::var("CHANNEL_POOL_SIZE")
        .unwrap_or_else(|_| "8".to_string())
        .parse()
        .expect("CHANNEL_POOL_SIZE must be a number");
    let rabbit_pool = ChannelPool::new(conn, pool_size).await?;

    let queue_buffer: usize = env::var("QUEUE_BUFFER")
    .unwrap_or_else(|_| "1000".to_string())
    .parse()
    .expect("QUEUE_BUFFER must be a number");

    let (tx, rx) = mpsc::channel::<QueuedJob>(queue_buffer);
    let rx = Arc::new(Mutex::new(rx));

    let state = AppState {
        mongo,
        rabbit_pool,
        tx,
        declared_queues: Arc::new(RwLock::new(HashSet::new())),
    };

    let worker_count: usize = env::var("WORKER_COUNT")
        .unwrap_or_else(|_| "4".to_string())
        .parse()
        .expect("WORKER_COUNT must be a number");

    for _ in 0..worker_count {
        tokio::spawn(worker_loop(rx.clone(), state.clone()));
    }
    let bind_addr = "0.0.0.0:8080";

    println!("🚀 Server starting on http://{bind_addr}");

    let host = env::var("SERVER_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port: u16 = env::var("SERVER_PORT")
        .unwrap_or_else(|_| "8080".to_string())
        .parse()
        .expect("SERVER_PORT must be a number");

    HttpServer::new(move || {
        App::new()
            .app_data(web::Data::new(state.clone()))
            .route("/webhook/{queue}", web::post().to(webhook))
    })
    .bind((host, port))?
    .run()
    .await?;

    Ok(())
}
