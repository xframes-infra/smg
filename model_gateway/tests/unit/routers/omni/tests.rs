use super::{
    pool::{health, Fault, OmniPool, Profile, Role, Slot},
    sync,
};
use axum::{
    http::HeaderMap,
    routing::{get, post},
    Json, Router,
};
use serde_json::json;
use smg_worker::{
    connection::{client_factory::worker_client_builder, engine::NoConnector},
    identity::{
        basic::{RuntimeType, Worker},
        builder::BasicWorkerBuilder,
    },
    worker::WorkerStatus,
};
use std::{sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Barrier, task::JoinSet};

fn worker(url: &str, role: Role) -> Arc<dyn Worker> {
    let w = BasicWorkerBuilder::<NoConnector>::new(url)
        .runtime_type(RuntimeType::External)
        .api_key("upstream-only")
        .labels([("omni.role".into(), role.name().into())].into())
        .build();
    w.set_status(WorkerStatus::Ready);
    Arc::new(w)
}
fn add(pool: &OmniPool, name: &str, role: Role, k: usize) -> Arc<Slot> {
    let url = format!("http://{name}");
    let s = Arc::new(Slot::new(
        worker(&url, role),
        Profile {
            role,
            model: None,
            capacity: k,
        },
        Default::default(),
        pool.changed.clone(),
    ));
    s.observe(Some(0));
    pool.slots.write().insert(url, s.clone());
    s
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_limits_and_queue_release() {
    for (role, k) in [(Role::Timeline, 1), (Role::Reply, 4)] {
        let p = Arc::new(OmniPool::new(1, Duration::from_secs(2)));
        add(&p, "one.invalid", role, k);
        let barrier = Arc::new(Barrier::new(64));
        let mut tasks = JoinSet::new();
        for _ in 0..64 {
            let p = p.clone();
            let barrier = barrier.clone();
            tasks.spawn(async move {
                barrier.wait().await;
                p.take(role, None, &[]).ok()
            });
        }
        let mut leases = Vec::new();
        while let Some(r) = tasks.join_next().await {
            if let Some(l) = r.unwrap() {
                leases.push(l)
            }
        }
        assert_eq!(leases.len(), k);
        if role == Role::Timeline {
            assert!(matches!(p.admit(role, None).await, Err(Fault::Busy)))
        } else {
            let waiting = p.admit(role, None);
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            assert!(matches!(p.admit(role, None).await, Err(Fault::Busy)));
            leases.pop();
            assert!(waiting.await.is_ok());
        }
    }
}
#[test]
fn roles_idle_age_and_fractional_load() {
    let p = OmniPool::new(0, Duration::ZERO);
    let a = add(&p, "a", Role::Reply, 2);
    let b = add(&p, "b", Role::Reply, 4);
    let take = || p.take(Role::Reply, None, &[]).unwrap();
    let first = take();
    assert!(Arc::ptr_eq(&first.0, &a));
    drop(first);
    assert!(Arc::ptr_eq(&take().0, &b));
    a.observe(Some(1));
    b.observe(Some(1));
    assert!(Arc::ptr_eq(&take().0, &b));
    a.observe(Some(0));
    assert!(Arc::ptr_eq(&take().0, &a));
    b.observe(Some(4));
    a.observe(None);
    assert!(matches!(p.take(Role::Reply, None, &[]), Err(Fault::Busy)));
    assert!(matches!(p.take(Role::Action, None, &[]), Err(Fault::Down)));
    for role in [
        Role::Action,
        Role::Brain,
        Role::Gateway,
        Role::Timeline,
        Role::Classifier,
    ] {
        assert_eq!(health(role, &json!({"ok":false})), None);
        assert_eq!(health(role, &json!({"ok":true})), Some(0));
    }
    assert_eq!(
        health(
            Role::Action,
            &json!({"ok":true,"runtime":{"workload_admission":{"inflight":2}}})
        ),
        Some(2)
    );
    assert_eq!(
        health(Role::Brain, &json!({"ok":true,"admission":{"active":1}})),
        Some(1)
    );
    assert_eq!(
        health(
            Role::Reply,
            &json!({"status":"healthy","running":true,"request_states":{"r":1}})
        ),
        Some(1)
    );
    assert_eq!(
        health(Role::Reply, &json!({"status":"healthy","running":false})),
        None
    );
}
async fn listen(app: Router) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    format!("http://{addr}")
}
#[tokio::test]
async fn live_http_sse_holds_until_eof_or_client_drop() {
    use axum::{
        body::Body,
        http::{header, StatusCode},
        response::Response,
    };
    use tokio::sync::watch;
    let (finish, _) = watch::channel(());
    let tx = finish.clone();
    let app = Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"healthy","running":true})) }),
        )
        .route(
            "/v1/chat/completions",
            post(move |headers: HeaderMap| {
                let rx = tx.subscribe();
                async move {
                    assert_eq!(headers[header::AUTHORIZATION], "Bearer upstream-only");
                    assert!(headers.contains_key("x-request-id"));
                    let events = futures::stream::unfold((0, rx), |(step, mut rx)| async move {
                        match step {
                            0 => {}
                            1 => {
                                rx.changed().await.ok()?;
                            }
                            _ => return None,
                        }
                        Some((
                            Ok::<_, std::io::Error>(if step == 0 {
                                "data: hello\n\n"
                            } else {
                                "data: [DONE]\n\n"
                            }),
                            (step + 1, rx),
                        ))
                    });
                    Response::builder()
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from_stream(events))
                        .unwrap()
                }
            }),
        );
    let url = listen(app).await;
    let p = Arc::new(OmniPool::new(0, Duration::ZERO));
    let w = BasicWorkerBuilder::<NoConnector>::new(&url)
        .runtime_type(RuntimeType::External)
        .api_key("upstream-only")
        .labels(
            [
                ("omni.role".into(), "reply".into()),
                ("omni.max_concurrency".into(), "1".into()),
            ]
            .into(),
        )
        .build();
    w.set_status(WorkerStatus::Ready);
    sync(&p, vec![Arc::new(w)]);
    let api = listen(super::routes(p.clone())).await;
    for _ in 0..100 {
        if p.take(Role::Reply, None, &[]).is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let client = worker_client_builder().build().unwrap();
    let send = || {
        client
            .post(format!("{api}/omni/v1/chat/completions"))
            .json(&json!({"stream":true}))
            .send()
    };
    for normal in [true, false] {
        let mut r = send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(
            r.chunk().await.unwrap().unwrap().as_ref(),
            b"data: hello\n\n"
        );
        assert_eq!(
            send().await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        if normal {
            finish.send_replace(());
            assert_eq!(r.text().await.unwrap(), "data: [DONE]\n\n");
        } else {
            drop(r);
        }
        tokio::time::timeout(Duration::from_secs(3), async {
            while p.take(Role::Reply, None, &[]).is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
}

#[test]
fn registration_profiles_and_brain_prefix() {
    use std::collections::HashMap;
    for (name, k) in [
        ("gateway", 8),
        ("timeline", 1),
        ("action", 2),
        ("reply", 4),
        ("classifier", 8),
        ("brain", 2),
    ] {
        let mut labels = HashMap::from([("omni.role".into(), name.into())]);
        let p = super::profile(&labels).unwrap().unwrap();
        assert_eq!((p.role.name(), p.capacity), (name, k));
        for invalid in ["0", "-1", "foo"] {
            labels.insert("omni.max_concurrency".into(), invalid.into());
            assert!(super::profile(&labels).is_err());
        }
    }
    for base in ["http://worker.invalid", "http://worker.invalid/brain/"] {
        let w = worker(base, Role::Brain);
        let s = Slot::new(
            w,
            Profile {
                role: Role::Brain,
                model: None,
                capacity: 2,
            },
            Default::default(),
            tokio::sync::watch::channel(()).0,
        );
        assert_eq!(s.url("/brain/health"), "http://worker.invalid/brain/health");
        assert_eq!(
            s.url("/brain/v1/chat/completions"),
            "http://worker.invalid/brain/v1/chat/completions"
        );
    }
}

#[tokio::test]
async fn remove_and_readd_keeps_existing_lease_charged() {
    let p = OmniPool::new(0, Duration::ZERO);
    let url = "http://127.0.0.1:9";
    sync(&p, vec![worker(url, Role::Timeline)]);
    p.slots.read()[url].observe(Some(0));
    let lease = p.take(Role::Timeline, None, &[]).unwrap();
    sync(&p, vec![]);
    assert!(matches!(
        p.take(Role::Timeline, None, &[]),
        Err(Fault::Down)
    ));
    sync(&p, vec![worker(url, Role::Timeline)]);
    p.slots.read()[url].observe(Some(0));
    assert!(matches!(
        p.take(Role::Timeline, None, &[]),
        Err(Fault::Busy)
    ));
    drop(lease);
    assert!(p.take(Role::Timeline, None, &[]).is_ok());
}
