use lapin::Channel;
use mongodb::Client;
use tokio::sync::{Mutex, mpsc};
use sha2::{Digest, Sha256};
use lapin::{options::*, types::FieldTable};
use lapin::{BasicProperties, options::BasicPublishOptions};
use actix_web::{web, HttpResponse};
use std::sync::Arc;
use mongodb::error::{ErrorKind, WriteFailure};
use mongodb::{bson::doc, };

#[derive(Clone)]
pub struct AppState {
    pub mongo: Client,
    pub rabbit: Channel,
    pub tx: mpsc::Sender<QueuedJob>,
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
    .queue_declare(
        name,
        QueueDeclareOptions::default(),
        {
            let mut args = FieldTable::default();

            args.insert(
                "x-dead-letter-exchange".into(),
                LongString::from("").into(),
            );

            args.insert(
                "x-dead-letter-routing-key".into(),
                LongString::from(retry_queue.clone()).into(),
            );

            args
        },
    )
    .await?;

    // Retry queue (TTL → back to main)
   use lapin::types::{FieldTable, LongString};

channel
    .queue_declare(
        &retry_queue,
        QueueDeclareOptions::default(),
        {
            let mut args = FieldTable::default();

            args.insert("x-message-ttl".into(), 10_000.into());

            args.insert(
                "x-dead-letter-routing-key".into(),
                LongString::from(name).into(),
            );

            args
        },
    )
    .await?;

    // DLQ
    channel.queue_declare(
        &dlq,
        QueueDeclareOptions::default(),
        FieldTable::default(),
    ).await?;

    Ok(())
}

async fn publish(
    channel: &Channel,
    queue: &str,
    payload: &[u8],
    retries: u8,
) -> anyhow::Result<()> {
    let props = BasicProperties::default()
        .with_headers({
            let mut h = FieldTable::default();
            h.insert("x-retries".into(), retries.into());
            h
        });

    channel.basic_publish(
        "",
        queue,
        BasicPublishOptions::default(),
        payload,
        props,
    ).await?
    .await?;

    Ok(())
}
async fn worker_loop(
    rx: Arc<Mutex<mpsc::Receiver<QueuedJob>>>,
    state: AppState,
) {
    loop {
        let job = {
            let mut guard = rx.lock().await;
            guard.recv().await
        };

        let Some(job) = job else { break };

        let hash = payload_hash(&job.raw_payload);

        match check_and_insert_hash(&state.mongo, &job.queue, &hash).await {
            Ok(true) => {
                let _ = setup_queue(&state.rabbit, &job.queue).await;
                let _ = publish(
                    &state.rabbit,
                    &job.queue,
                    &job.raw_payload,
                    0,
                )
                .await;
            }
            Ok(false) => {
                // duplicate → ignore
            }
            Err(e) => {
                eprintln!("worker error: {e:?}");
            }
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mongo = mongodb::Client::with_uri_str("mongodb://localhost:27017").await?;

    let rabbit = lapin::Connection::connect(
        "amqp://guest:guest@localhost:5672/%2f",
        lapin::ConnectionProperties::default(),
    ).await?
     .create_channel()
     .await?;

 
let (tx, rx) = mpsc::channel::<QueuedJob>(1000);
let rx = Arc::new(Mutex::new(rx));

let state = AppState { mongo, rabbit, tx };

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
