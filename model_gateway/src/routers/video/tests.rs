use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use super::{
    offline_routes,
    pool::{self, Health},
    Api, Slot, Video,
};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde_json::{json, Value};
use smg_worker::{
    connection::client_factory::worker_client_builder,
    identity::{basic::Worker, builder::BasicWorkerBuilder},
    worker::WorkerStatus,
};
use tokio::{net::TcpListener, sync::Barrier, task::JoinSet};

fn worker(url: &str, resolution: &str, api: &str) -> Arc<dyn Worker> {
    let w = BasicWorkerBuilder::<smg_worker::connection::engine::NoConnector>::new(url)
        .api_key("worker-only")
        .labels(
            [
                ("video.resolution".into(), resolution.into()),
                ("video.api".into(), api.into()),
            ]
            .into(),
        )
        .build();
    w.set_status(WorkerStatus::Ready);
    Arc::new(w)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fifty_racers_four_idle_workers() {
    let slots: Vec<_> = (0..4)
        .map(|i| {
            let s = Arc::new(Slot::new(
                worker(&format!("http://localhost:{}", 3200 + i), "720p", "offline"),
                "720p".into(),
                Api::Genesis,
            ));
            s.update_probe(s.snapshot(), Health::Free);
            s
        })
        .collect();
    let slots = Arc::new(slots);
    let barrier = Arc::new(Barrier::new(50));
    let mut racers = JoinSet::new();
    for _ in 0..50 {
        let slots = slots.clone();
        let barrier = barrier.clone();
        racers.spawn(async move {
            barrier.wait().await;
            pool::acquire(&slots)
        });
    }
    let mut leases = Vec::new();
    while let Some(result) = racers.join_next().await {
        if let Some(lease) = result.unwrap() {
            leases.push(lease)
        }
    }
    assert_eq!(leases.len(), 4);
    assert_eq!(
        leases
            .iter()
            .map(|l| l.slot.worker.url())
            .collect::<HashSet<_>>()
            .len(),
        4
    );
    assert!(pool::acquire(&slots).is_none());
    drop(leases);
    assert!(pool::acquire(&slots).is_none(), "release waits for probe");
}

#[test]
fn longest_idle_and_stale_probe() {
    let s = |n| {
        Arc::new(Slot::new(
            worker(&format!("http://localhost:{n}"), "480p", "offline"),
            "480p".into(),
            Api::Genesis,
        ))
    };
    let a = s(3001);
    let b = s(3002);
    let candidates = [b.clone(), a.clone()];
    a.update_probe(a.snapshot(), Health::Free);
    let old = a.snapshot();
    b.update_probe(b.snapshot(), Health::Free);
    let lease = pool::acquire(&candidates).unwrap();
    assert!(Arc::ptr_eq(&a, &lease.slot));
    drop(lease);
    a.update_probe(old, Health::Free);
    assert!(!a.idle());
    a.update_probe(a.snapshot(), Health::Busy);
    assert!(!a.idle());
    a.update_probe(a.snapshot(), Health::Free);
    assert!(Arc::ptr_eq(&pool::acquire(&candidates).unwrap().slot, &b));
}

#[derive(Default)]
struct Mock {
    posts: AtomicUsize,
    collisions: AtomicUsize,
    busy: AtomicBool,
    failed: AtomicBool,
    omit_admission: AtomicBool,
    jobs: parking_lot::Mutex<HashSet<String>>,
    prefix: usize,
}
fn authorized(h: &HeaderMap) -> bool {
    h.get("authorization")
        .is_some_and(|x| x == "Bearer worker-only")
}

async fn health(State(s): State<Arc<Mock>>, h: HeaderMap) -> Response {
    if !authorized(&h) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let busy = s.busy.load(Ordering::SeqCst);
    if s.omit_admission.load(Ordering::SeqCst) {
        return Json(json!({"status":"ready","active_sessions":usize::from(busy)})).into_response();
    }
    Json(json!({"status":"ready","admission_busy":busy,"active_sessions":usize::from(busy)}))
        .into_response()
}

async fn submit(State(s): State<Arc<Mock>>, h: HeaderMap, Json(v): Json<Value>) -> Response {
    if !authorized(&h) || h.get("x-request-id").is_none() {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    assert_eq!(v["model"], "720p");
    if s.busy.swap(true, Ordering::SeqCst) {
        s.collisions.fetch_add(1, Ordering::SeqCst);
        return StatusCode::CONFLICT.into_response();
    }
    let n = s.posts.fetch_add(1, Ordering::SeqCst) + 1;
    let id = format!("{:016x}{:016x}", s.prefix, n);
    s.jobs.lock().insert(id.clone());
    if s.failed.load(Ordering::SeqCst) {
        return Json(json!({"invalid":true})).into_response();
    }
    (StatusCode::ACCEPTED, Json(json!({"id":id}))).into_response()
}

async fn status(State(s): State<Arc<Mock>>, Path(id): Path<String>, h: HeaderMap) -> Response {
    if !authorized(&h) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !s.jobs.lock().contains(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    Json(json!({"id":id,"state":if s.busy.load(Ordering::SeqCst){"running"}else{"completed"}}))
        .into_response()
}
async fn download(State(s): State<Arc<Mock>>, Path(id): Path<String>, h: HeaderMap) -> Response {
    if !authorized(&h) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if !s.jobs.lock().contains(&id) {
        return StatusCode::NOT_FOUND.into_response();
    }
    (
        [(http::header::CONTENT_TYPE, "video/mp4")],
        format!("{}:{id}", s.prefix),
    )
        .into_response()
}
async fn listen(router: Router) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(l, router).await.unwrap();
    });
    format!("http://{addr}")
}
async fn ready(v: &Video, count: usize) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while v.offline_slots().iter().filter(|s| s.idle()).count() != count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}
async fn mocks(count: usize) -> (Vec<Arc<dyn Worker>>, Vec<Arc<Mock>>) {
    let mut workers = Vec::new();
    let mut mocks = Vec::new();
    for i in 0..count {
        let m = Arc::new(Mock {
            prefix: i,
            ..Mock::default()
        });
        let url = listen(
            Router::new()
                .route("/health", get(health))
                .route("/v1/videos", post(submit))
                .route("/v1/jobs/{id}", get(status))
                .route("/v1/videos/{id}", get(download))
                .with_state(m.clone()),
        )
        .await;
        workers.push(worker(&url, "720p", "offline"));
        mocks.push(m);
    }
    (workers, mocks)
}
fn create(client: &reqwest::Client, url: &str) -> reqwest::RequestBuilder {
    client
        .post(format!("{url}/v1/videos"))
        .bearer_auth("public-token")
        .header("x-request-id", "test-video")
        .json(&json!({"model":"720p","prompt":"hello","image_base64":"","audio_base64":""}))
}

#[tokio::test]
async fn removed_worker_releases_after_cleanup_for_same_url_replacement() {
    let (workers, mocks) = mocks(1).await;
    let v = Video::new(Duration::from_secs(5));
    v.sync(workers.clone());
    ready(&v, 1).await;
    let lease = v.admit("720p", Api::Genesis).unwrap();
    let old = lease.slot.clone();
    workers[0].set_status(WorkerStatus::Draining);
    assert!(v.sync(vec![]));
    let replacement = worker(workers[0].url(), "720p", "offline");
    let desired = vec![replacement.clone()];
    mocks[0].busy.store(true, Ordering::SeqCst);
    drop(lease);
    assert!(v.sync(desired.clone()));
    assert!(v.admit("720p", Api::Genesis).is_err());

    mocks[0].busy.store(false, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(3), async {
        while old.held() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("removed registry entry must probe cleanup");
    v.sync(desired);
    ready(&v, 1).await;
    let new = v.admit("720p", Api::Genesis).unwrap();
    assert!(Arc::ptr_eq(&new.slot.worker, &replacement));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_affinity_background_completion_and_gateway_restart() {
    let (workers, mocks) = mocks(4).await;
    let v = Arc::new(Video::new(Duration::from_secs(5)));
    v.sync(workers.clone());
    ready(&v, 4).await;
    let gateway = listen(offline_routes().with_state(v.clone())).await;
    let client = worker_client_builder().build().unwrap();
    let mut racers = JoinSet::new();
    let gate = Arc::new(Barrier::new(50));
    for _ in 0..50 {
        let req = create(&client, &gateway);
        let gate = gate.clone();
        racers.spawn(async move {
            gate.wait().await;
            req.send().await.unwrap()
        });
    }
    let mut ids = Vec::new();
    let mut rejected = 0;
    while let Some(r) = racers.join_next().await {
        let r = r.unwrap();
        match r.status() {
            StatusCode::ACCEPTED => ids.push(
                r.json::<Value>().await.unwrap()["id"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            ),
            StatusCode::TOO_MANY_REQUESTS => {
                assert_eq!(r.headers()["retry-after"], "1");
                rejected += 1
            }
            status => panic!("unexpected {status}"),
        }
    }
    assert_eq!((ids.len(), rejected), (4, 46));
    for m in &mocks {
        assert_eq!(m.posts.load(Ordering::SeqCst), 1);
        assert_eq!(m.collisions.load(Ordering::SeqCst), 0)
    }
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let restarted = Arc::new(Video::new(Duration::from_secs(5)));
    restarted.sync(workers);
    let fresh = listen(offline_routes().with_state(restarted.clone())).await;
    for id in &ids {
        let prefix = usize::from_str_radix(&id[..16], 16).unwrap();
        for base in [&gateway, &fresh] {
            let r = client
                .get(format!("{base}/v1/videos/{id}"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.headers()["content-type"], "video/mp4");
            assert_eq!(r.text().await.unwrap(), format!("{prefix}:{id}"));
            let r = client
                .get(format!("{base}/v1/jobs/{id}"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.json::<Value>().await.unwrap()["state"], "running");
        }
    }
    assert_eq!(
        create(&client, &fresh).send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(
        client
            .post(format!("{gateway}/v1/videos?resolution=480p"))
            .json(&json!({"model":"720p","image_base64":""}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    // Abandoned jobs finish without any further client status poll.
    for m in &mocks {
        m.busy.store(false, Ordering::SeqCst)
    }
    ready(&v, 4).await;
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::ACCEPTED
    );
}

#[tokio::test]
async fn ambiguous_submission_is_not_replayed() {
    let (workers, mocks) = mocks(2).await;
    let v = Arc::new(Video::new(Duration::from_secs(5)));
    v.sync(workers);
    ready(&v, 2).await;
    for m in &mocks {
        m.failed.store(true, Ordering::SeqCst)
    }
    let gateway = listen(offline_routes().with_state(v.clone())).await;
    let client = worker_client_builder().build().unwrap();
    let r = create(&client, &gateway).send().await.unwrap();
    assert_eq!(r.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        mocks
            .iter()
            .map(|m| m.posts.load(Ordering::SeqCst))
            .sum::<usize>(),
        1
    );
    assert_eq!(v.offline_slots().iter().filter(|s| s.idle()).count(), 1);
    let _other = v.admit("720p", Api::Genesis).unwrap();
    let affected = mocks
        .iter()
        .find(|m| m.posts.load(Ordering::SeqCst) == 1)
        .unwrap();
    affected.busy.store(false, Ordering::SeqCst);
    affected.omit_admission.store(true, Ordering::SeqCst);
    // Even after cooldown, "ready" alone from an old Genesis worker is insufficient.
    tokio::time::sleep(pool::RECONCILE_COOLDOWN + 3 * pool::PROBE_INTERVAL).await;
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(affected.posts.load(Ordering::SeqCst), 1);
    affected.omit_admission.store(false, Ordering::SeqCst);
    affected.failed.store(false, Ordering::SeqCst);
    ready(&v, 1).await;
    assert_eq!(affected.posts.load(Ordering::SeqCst), 1);
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::ACCEPTED
    );
    assert_eq!(affected.posts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn openai_ambiguous_submission_reconciles_paged_jobs() {
    #[derive(Default)]
    struct Jobs {
        posts: AtomicUsize,
        running: AtomicBool,
        checked_running: AtomicBool,
    }
    async fn list_jobs(State(j): State<Arc<Jobs>>, uri: Uri, h: HeaderMap) -> Json<Value> {
        assert!(authorized(&h));
        let data = match uri.query() {
            Some("limit=100") if j.posts.load(Ordering::SeqCst) == 0 => vec![],
            Some("limit=100") => (0..100)
                .map(|i| json!({"id":format!("video_{i}"),"status":"completed"}))
                .collect(),
            Some("limit=100&after=video_99") => {
                let status = if j.running.load(Ordering::SeqCst) {
                    j.checked_running.store(true, Ordering::SeqCst);
                    "in_progress"
                } else {
                    "completed"
                };
                vec![json!({"id":"video_100","status":status})]
            }
            other => panic!("unexpected job inventory query: {other:?}"),
        };
        Json(json!({"data":data}))
    }
    async fn accept_job(State(j): State<Arc<Jobs>>) -> Response {
        if j.posts.fetch_add(1, Ordering::SeqCst) == 0 {
            j.running.store(true, Ordering::SeqCst);
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        }
        (StatusCode::ACCEPTED, Json(json!({"id":"video_new"}))).into_response()
    }

    let jobs = Arc::new(Jobs::default());
    let root = Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route("/v1/videos", get(list_jobs).post(accept_job))
        .with_state(jobs.clone());
    let worker_url = listen(root).await;
    let v = Arc::new(Video::new(Duration::from_secs(5)));
    v.sync(vec![worker(&worker_url, "720p", "openai")]);
    ready(&v, 1).await;
    let gateway = listen(offline_routes().with_state(v.clone())).await;
    let client = worker_client_builder().build().unwrap();
    let post = || {
        client
            .post(format!("{gateway}/v1/videos"))
            .json(&json!({"prompt":"hello"}))
    };
    assert_eq!(
        post().send().await.unwrap().status(),
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        post().send().await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let slot = v.offline_slots().pop().unwrap();
    tokio::time::timeout(pool::RECONCILE_COOLDOWN + Duration::from_secs(5), async {
        while !jobs.checked_running.load(Ordering::SeqCst) || !slot.busy() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("monitor must reach the second page during reconciliation");
    assert_eq!(
        post().send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(jobs.posts.load(Ordering::SeqCst), 1);
    jobs.running.store(false, Ordering::SeqCst);
    ready(&v, 1).await;
    assert_eq!(jobs.posts.load(Ordering::SeqCst), 1);
    assert_eq!(post().send().await.unwrap().status(), StatusCode::ACCEPTED);
    assert_eq!(jobs.posts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn bounded_queue_wakes_on_any_matching_worker_and_expires() {
    let (workers, mocks) = mocks(2).await;
    let video = Arc::new(Video {
        queue: Some(super::offline::WaitQueue::new(1, Duration::from_secs(3))),
        ..Video::new(Duration::from_secs(5))
    });
    video.sync(workers);
    ready(&video, 2).await;
    let gateway = listen(offline_routes().with_state(video.clone())).await;
    let client = worker_client_builder().build().unwrap();
    for _ in 0..2 {
        assert_eq!(
            create(&client, &gateway).send().await.unwrap().status(),
            StatusCode::ACCEPTED
        );
    }
    let first = tokio::spawn(create(&client, &gateway).send());
    tokio::time::timeout(Duration::from_secs(1), async {
        while video.queue.as_ref().unwrap().available() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    mocks[1].busy.store(false, Ordering::SeqCst);
    assert_eq!(first.await.unwrap().unwrap().status(), StatusCode::ACCEPTED);
    assert_eq!(mocks[1].posts.load(Ordering::SeqCst), 2);
    let start = tokio::time::Instant::now();
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert!(start.elapsed() >= Duration::from_secs(3));
    assert_eq!(video.queue.as_ref().unwrap().available(), 1);
}

#[tokio::test]
async fn openai_multipart_restart_inventory_content_delete() {
    let busy = Arc::new(AtomicBool::new(true));
    let b = busy.clone();
    let r=Router::new()
      .route("/health",get(||async{StatusCode::OK}))
      .route("/v1/videos",get(move ||{let b=b.clone();async move{
         Json(json!({"data":[{"id":"video_old","status":if b.load(Ordering::SeqCst){"processing"}else{"completed"}}]}))
      }}).post(|h:HeaderMap,body:axum::body::Bytes| async move{
         assert!(authorized(&h));assert_eq!(body,"--m\r\npayload\r\n--m--");
         (StatusCode::OK,Json(json!({"id":"video_new","status":"queued"})))
      }))
      .route("/v1/videos/{id}",get(|Path(id):Path<String>|async move{Json(json!({"id":id,"status":"completed"}))})
         .delete(||async{Json(json!({"id":"video_new","status":"deleted"}))}))
      .route("/v1/videos/{id}/content",get(||async{"openai-mp4"}));
    let up = listen(r).await;
    let v = Arc::new(Video::new(Duration::from_secs(5)));
    v.sync(vec![worker(&up, "480p", "openai")]);
    let g = listen(offline_routes().with_state(v.clone())).await;
    let c = worker_client_builder().build().unwrap();
    let submit = || {
        c.post(format!("{g}/v1/videos?resolution=480p"))
            .header("content-type", "multipart/form-data; boundary=m")
            .body("--m\r\npayload\r\n--m--")
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        while !v.offline_slots()[0].busy() {
            tokio::time::sleep(Duration::from_millis(10)).await
        }
    })
    .await
    .unwrap();
    assert_eq!(
        submit().send().await.unwrap().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    busy.store(false, Ordering::SeqCst);
    ready(&v, 1).await;
    assert_eq!(
        submit()
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["id"],
        "video_new"
    );
    assert_eq!(
        c.get(format!("{g}/v1/videos/video_new/content"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap(),
        "openai-mp4"
    );
    assert_eq!(
        c.delete(format!("{g}/v1/videos/video_new"))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["status"],
        "deleted"
    );
    ready(&v, 1).await;
}

#[tokio::test]
async fn registered_worker_admitted_through_router_and_removed_online() {
    let (mut workers, _) = mocks(1).await;
    let registry = Arc::new(crate::routers::common::snapshot::WorkerRegistry::new());
    let gateway = listen(
        super::routes(
            registry.clone(),
            0,
            Duration::from_secs(1),
            Duration::from_secs(5),
        )
        .0,
    )
    .await;
    let client = worker_client_builder().build().unwrap();
    assert_eq!(
        create(&client, &gateway).send().await.unwrap().status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    let id = registry.register(workers.pop().unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match create(&client, &gateway).send().await.unwrap().status() {
                StatusCode::ACCEPTED => break,
                StatusCode::SERVICE_UNAVAILABLE => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                other => panic!("unexpected registration response {other}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(registry.remove(&id).is_some());
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let status = create(&client, &gateway).send().await.unwrap().status();
            if status == StatusCode::SERVICE_UNAVAILABLE {
                break;
            }
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
