use nest_core::{
    Controller, HttpServerOptions, Injectable, Module, NestFactory, NestFactoryOptions,
    common::contracts::guard::Guard, injector::instance_wrapper::InjectionToken,
};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};
use throttler::{
    NativeThrottler, NativeThrottlerModule, NativeThrottlerOptions, ThrottleBucket,
    VerifiedThrottlePrincipal,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Default)]
struct FixtureConfig {
    time: Arc<AtomicU64>,
    calls: AtomicUsize,
}
#[Injectable]
impl FixtureConfig {}

#[derive(Default)]
#[Module(providers = [FixtureConfig], exports = [FixtureConfig])]
struct ConfigModule;

#[derive(Default)]
struct DemoController;
#[Controller("fixture")]
impl DemoController {
    #[Get("one")]
    fn one(&self) -> String {
        "one".into()
    }
    #[Get("two")]
    fn two(&self) -> String {
        "two".into()
    }
}

fn demo_config(cfg: Arc<FixtureConfig>) -> NativeThrottlerOptions {
    cfg.calls.fetch_add(1, Ordering::SeqCst);
    let clock = cfg.time.clone();
    NativeThrottlerOptions::new(vec![
        ThrottleBucket::new("default", 2, 1000),
        ThrottleBucket::new("long", 3, 60_000),
    ])
    .with_clock(move || clock.load(Ordering::SeqCst) as u128)
}

#[derive(Default)]
#[Module(imports = [
    ConfigModule,
    NativeThrottlerModule::forRootAsync({
        imports: [ConfigModule],
        inject: [FixtureConfig],
        useFactory: async move |cfg: Arc<FixtureConfig>| demo_config(cfg),
    }),
], controllers = [DemoController])]
struct Root;

fn synthetic_auth_guard() -> Guard {
    Arc::new(|ctx| {
        Box::pin(async move {
            let req = ctx.switchToHttp().request().unwrap();
            // These literal tokens are a test authentication stub, not production credentials.
            let claims = match req.header("authorization") {
                Some("Bearer fixture-alice") => Some(("realm", "alice")),
                Some("Bearer fixture-alice-other-realm") => Some(("other", "alice")),
                Some("Bearer fixture-bob") => Some(("realm", "bob")),
                _ => None,
            };
            if let Some((realm, subject)) = claims {
                req.extensions
                    .insert(VerifiedThrottlePrincipal::new(realm, subject).unwrap());
            }
            Ok(true)
        })
    })
}

async fn request(
    addr: SocketAddr,
    route: &str,
    token: Option<&str>,
) -> (u16, HashMap<String, String>) {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let forwarded = if token == Some("invalid") {
        "203.0.113.22"
    } else {
        "203.0.113.11"
    };
    stream.write_all(format!(
        "GET /fixture/{route} HTTP/1.1\r\nHost: localhost\r\n{auth}X-Forwarded-For: {forwarded}\r\nX-Principal: alice\r\nConnection: close\r\n\r\n"
    ).as_bytes()).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .unwrap()
        .unwrap();
    let wire = String::from_utf8(response).unwrap();
    let (headers, _) = wire.split_once("\r\n\r\n").unwrap();
    let mut lines = headers.lines();
    let status = lines
        .next()
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let headers = lines
        .filter_map(|line| line.split_once(": "))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.to_string()))
        .collect();
    (status, headers)
}

#[tokio::test]
async fn native_http_rate_limits_verified_principals_ip_routes_and_buckets() {
    let app = NestFactory::createHttp(Root, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let limiter = app
        .get(&InjectionToken::of::<NativeThrottler>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<NativeThrottler>()
        .unwrap();
    let cfg = app
        .get(&InjectionToken::of::<FixtureConfig>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<FixtureConfig>()
        .unwrap();
    assert_eq!(cfg.calls.load(Ordering::SeqCst), 1);
    app.useGlobalGuards(vec![synthetic_auth_guard(), limiter.guard()]);
    let addr = app
        .listenWithOptions(0, "127.0.0.1", HttpServerOptions::default())
        .await
        .unwrap();

    let alice = Some("fixture-alice");
    let (status, headers) = request(addr, "one", alice).await;
    assert_eq!(status, 200);
    assert_eq!(headers["x-ratelimit-limit"], "2");
    assert_eq!(headers["x-ratelimit-remaining"], "1");
    assert_eq!(headers["x-ratelimit-reset"], "1");
    assert_eq!(headers["x-ratelimit-limit-long"], "3");
    assert_eq!(headers["x-ratelimit-remaining-long"], "2");
    assert_eq!(headers["x-ratelimit-reset-long"], "60");
    assert_eq!(request(addr, "one", alice).await.0, 200);
    let (status, headers) = request(addr, "one", alice).await;
    assert_eq!(status, 429);
    assert_eq!(headers["retry-after"], "1");
    assert_eq!(request(addr, "two", alice).await.0, 200);
    assert_eq!(request(addr, "one", Some("fixture-bob")).await.0, 200);
    assert_eq!(
        request(addr, "one", Some("fixture-alice-other-realm"))
            .await
            .0,
        200
    );

    // Identity headers do not put anonymous requests into Alice's (blocked) bucket.
    assert_eq!(request(addr, "one", None).await.0, 200);
    assert_eq!(request(addr, "one", Some("invalid")).await.0, 200);
    assert_eq!(request(addr, "one", None).await.0, 429);

    cfg.time.store(999, Ordering::SeqCst);
    assert_eq!(request(addr, "one", alice).await.0, 429);
    cfg.time.store(1000, Ordering::SeqCst);
    assert_eq!(request(addr, "one", alice).await.0, 200);
    let (status, headers) = request(addr, "one", alice).await;
    assert_eq!(status, 429);
    assert_eq!(headers["retry-after-long"], "60");
    cfg.time.store(61_000, Ordering::SeqCst);
    assert_eq!(request(addr, "one", alice).await.0, 200);

    app.close().await.unwrap();
}

#[derive(Default)]
#[Module(imports = [NativeThrottlerModule::forRootAsync({
    useFactory: async move || NativeThrottlerOptions::new(vec![
        ThrottleBucket::new("default", 1, 1000),
        ThrottleBucket::new("default", 2, 1000),
    ]),
})])]
struct DuplicateBucket;

#[tokio::test]
async fn invalid_async_quota_is_rejected_before_bootstrap() {
    let error = NestFactory::createHttp(DuplicateBucket, NestFactoryOptions::embedded())
        .await
        .err()
        .expect("duplicate buckets must reject bootstrap");
    assert!(error.contains("duplicate"), "{error}");
}

#[derive(Default)]
#[Module(imports = [
    ConfigModule,
    NativeThrottlerModule::forRootAsync({
        imports: [ConfigModule],
        inject: [FixtureConfig],
        useFactory: async move |cfg: Arc<FixtureConfig>| {
            let mut bucket = ThrottleBucket::new("default", 1, 1_000);
            bucket.block_duration_ms = Some(1_500);
            let mut options = NativeThrottlerOptions::new(vec![bucket])
                .with_clock(move || cfg.time.load(Ordering::SeqCst) as u128);
            options.max_keys = 1;
            options
        },
    }),
], controllers = [DemoController])]
struct CapacityRoot;

#[tokio::test]
async fn native_http_capacity_does_not_bypass_block_and_reclaims_expired_keys() {
    let app = NestFactory::createHttp(CapacityRoot, NestFactoryOptions::embedded())
        .await
        .unwrap();
    let limiter = app
        .get(&InjectionToken::of::<NativeThrottler>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<NativeThrottler>()
        .unwrap();
    let cfg = app
        .get(&InjectionToken::of::<FixtureConfig>(), None)
        .unwrap()
        .one()
        .unwrap()
        .downcast::<FixtureConfig>()
        .unwrap();
    app.useGlobalGuards(vec![limiter.guard()]);
    let addr = app
        .listenWithOptions(0, "127.0.0.1", HttpServerOptions::default())
        .await
        .unwrap();

    assert_eq!(request(addr, "one", None).await.0, 200);
    let (status, headers) = request(addr, "one", None).await;
    assert_eq!(status, 429);
    assert_eq!(headers["retry-after"], "2");
    assert_eq!(request(addr, "two", None).await.0, 503);
    cfg.time.store(1_499, Ordering::SeqCst);
    assert_eq!(request(addr, "two", None).await.0, 503);
    cfg.time.store(1_500, Ordering::SeqCst);
    assert_eq!(request(addr, "two", None).await.0, 200);

    app.close().await.unwrap();
}
