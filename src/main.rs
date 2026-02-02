use actix_web::{HttpResponse, web};
use lapin::Channel;
use lapin::{BasicProperties, options::BasicPublishOptions};
use lapin::{options::*, types::FieldTable};
use mongodb::Client;
use mongodb::bson::doc;
use mongodb::error::{ErrorKind, WriteFailure};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::{Mutex, mpsc};

use std::collections::HashSet;
use tokio::sync::RwLock;
#[derive(Clone)]
pub struct AppState {
    pub mongo: Client,
    pub rabbit: Channel,
    pub tx: mpsc::Sender<QueuedJob>,
    pub declared_queues: Arc<RwLock<HashSet<String>>>,
}

#[derive(Debug)]
pub struct QueuedJob {
    pub queue: String,
    pub raw_payload: Vec<u8>,
}

fn payload_hash(payload: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(payload);
    hex::encode(hasher.finalize())
}

async fn check_and_insert_hash(
    mongo: &Client,
    collection: &str,
    hash: &str,
) -> anyhow::Result<bool> {
    let coll = mongo
        .database("webhooks")
        .collection::<mongodb::bson::Document>(collection);

    let res = coll.insert_one(doc! { "payload_hash": hash }, None).await;

    match res {
        Ok(_) => Ok(true),
        Err(e) => {
            if let ErrorKind::Write(WriteFailure::WriteError(ref w)) = *e.kind {
                if w.code == 11000 {
                    return Ok(false); // duplicate key
                }
            }
            Err(e.into())
        }
    }
}

async fn setup_queue(channel: &Channel, name: &str) -> anyhow::Result<()> {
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

    // Retry queue (TTL → back to main)
    use lapin::types::{FieldTable, LongString};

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

async fn publish(
    channel: &Channel,
    queue: &str,
    payload: &[u8],
    retries: u8,
) -> anyhow::Result<()> {
    let props = BasicProperties::default().with_headers({
        let mut h = FieldTable::default();
        h.insert("x-retries".into(), retries.into());
        h
    });

    channel
        .basic_publish("", queue, BasicPublishOptions::default(), payload, props)
        .await?
        .await?;

    Ok(())
}
async fn worker_loop(rx: Arc<Mutex<mpsc::Receiver<QueuedJob>>>, state: AppState) {
    loop {
        let job = {
            let mut guard = rx.lock().await;
            guard.recv().await
        };

        let Some(job) = job else { break };

        let hash = payload_hash(&job.raw_payload);

        match check_and_insert_hash(&state.mongo, &job.queue, &hash).await {
            Ok(true) => {
                let _ = setup_queue_once(&state, &job.queue).await;
                let _ = publish(&state.rabbit, &job.queue, &job.raw_payload, 0).await;
            }
            Ok(false) => {}
            Err(e) => eprintln!("worker error: {e:?}"),
        }
    }
}

async fn webhook(
    path: web::Path<String>,
    body: web::Bytes,
    state: web::Data<AppState>,
) -> HttpResponse {
    let job = QueuedJob {
        queue: path.into_inner(),
        raw_payload: body.to_vec(),
    };

    // Backpressure here
    if state.tx.try_send(job).is_err() {
        return HttpResponse::ServiceUnavailable().finish();
    }

    HttpResponse::Ok().finish()
}

async fn setup_queue_once(state: &AppState, queue: &str) -> anyhow::Result<()> {
    {
        // Fast path (read lock)
        let read = state.declared_queues.read().await;
        if read.contains(queue) {
            return Ok(());
        }
    }

    // Slow path (write lock)
    let mut write = state.declared_queues.write().await;
    if write.insert(queue.to_string()) {
        setup_queue(&state.rabbit, queue).await?;
    }

    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mongo = mongodb::Client::with_uri_str("mongodb://localhost:27017").await?;

    let rabbit = lapin::Connection::connect(
        "amqp://guest:guest@localhost:5672/%2f",
        lapin::ConnectionProperties::default(),
    )
    .await?
    .create_channel()
    .await?;

    let (tx, rx) = mpsc::channel::<QueuedJob>(1000);
    let rx = Arc::new(Mutex::new(rx));

    let state = AppState {
        mongo,
        rabbit,
        tx,
        declared_queues: Arc::new(RwLock::new(HashSet::new())),
    };

    // Spawn fixed workers
    for _ in 0..4 {
        tokio::spawn(worker_loop(rx.clone(), state.clone()));
    }

    actix_web::HttpServer::new(move || {
        actix_web::App::new()
            .app_data(web::Data::new(state.clone()))
            .route("/webhook/{queue}", web::post().to(webhook))
    })
    .bind(("0.0.0.0", 8080))?
    .run()
    .await?;

    Ok(())
}
