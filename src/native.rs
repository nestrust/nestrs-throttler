//! Native NestRS HTTP integration for global, in-process rate limiting.
use std::{
    collections::HashSet,
    net::IpAddr,
    sync::{Arc, Mutex},
    time::Instant,
};

use nest_core::{
    Injectable,
    common::{
        HttpException, HttpResponse, HttpValue,
        contracts::{guard::Guard, native_response::RouteFailure},
    },
    injector::instance_wrapper::InjectionToken,
    interfaces::module_definition_interface::{
        AsyncModuleOptions, ModuleDefinition, ModuleMetadata, NativeInjectable,
    },
};

use crate::{ThrottlerStorageService, hash::sha256};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ThrottleBucket {
    pub name: String,
    pub limit: u64,
    pub ttl_ms: u64,
    pub block_duration_ms: Option<u64>,
}

impl ThrottleBucket {
    pub fn new(name: impl Into<String>, limit: u64, ttl_ms: u64) -> Self {
        Self {
            name: name.into(),
            limit,
            ttl_ms,
            block_duration_ms: None,
        }
    }
}

#[derive(Clone)]
pub struct NativeThrottlerOptions {
    pub buckets: Vec<ThrottleBucket>,
    pub max_keys: usize,
    clock: Arc<dyn Fn() -> u128 + Send + Sync>,
}

impl NativeThrottlerOptions {
    pub fn new(buckets: Vec<ThrottleBucket>) -> Self {
        let start = Instant::now();
        Self {
            buckets,
            max_keys: 16_384,
            clock: Arc::new(move || start.elapsed().as_millis()),
        }
    }

    /// The clock must use nondecreasing milliseconds. Useful for explicit time-based tests.
    pub fn with_clock(mut self, clock: impl Fn() -> u128 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    fn validate(&self) -> Result<(), String> {
        if self.buckets.is_empty() || self.max_keys < self.buckets.len() {
            return Err(
                "native throttler requires buckets and max_keys at least the bucket count".into(),
            );
        }
        let mut names = HashSet::new();
        for bucket in &self.buckets {
            if bucket.name.is_empty()
                || !bucket
                    .name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
                || !names.insert(&bucket.name)
                || bucket.limit == 0
                || bucket.ttl_ms == 0
                || bucket.block_duration_ms == Some(0)
            {
                return Err("invalid or duplicate native throttler bucket".into());
            }
        }
        Ok(())
    }
}

/// Set by trusted authentication code after verification, never from a raw HTTP header.
#[derive(Clone, Debug)]
pub struct VerifiedThrottlePrincipal {
    realm: String,
    subject: String,
}

impl VerifiedThrottlePrincipal {
    pub fn new(realm: impl Into<String>, subject: impl Into<String>) -> Option<Self> {
        let (realm, subject) = (realm.into(), subject.into());
        (!realm.trim().is_empty() && !subject.trim().is_empty()).then_some(Self { realm, subject })
    }
}

pub struct NativeThrottler {
    options: NativeThrottlerOptions,
    storage: Arc<Mutex<ThrottlerStorageService>>,
}

#[Injectable]
impl NativeThrottler {
    fn new(options: Arc<NativeThrottlerOptions>) -> Self {
        let mut options = (*options).clone();
        options.buckets.sort_by_key(|bucket| bucket.ttl_ms);
        Self {
            options,
            storage: Arc::new(Mutex::new(ThrottlerStorageService::new())),
        }
    }
}

impl NativeThrottler {
    /// Install after the application's authentication guard when using per-user limits.
    pub fn guard(&self) -> Guard {
        let options = Arc::new(self.options.clone());
        let storage = self.storage.clone();
        Arc::new(move |ctx| {
            let options = options.clone();
            let storage = storage.clone();
            Box::pin(async move {
                if ctx.getType() != "http" {
                    return Ok(true);
                }
                let http = ctx.switchToHttp();
                let req = http
                    .request()
                    .ok_or("native throttler requires HTTP request")?;
                let res = http
                    .response()
                    .ok_or("native throttler requires HTTP response")?;
                let peer = req.ip.as_deref().and_then(|ip| ip.parse::<IpAddr>().ok());
                let principal = req.extensions.get::<VerifiedThrottlePrincipal>();
                let tracker = if let Some(claims) = principal {
                    format!("principal:{:?}:{:?}", claims.realm, claims.subject)
                } else {
                    format!("peer:{peer:?}")
                };
                let now = (options.clock)();
                let mut storage = storage
                    .lock()
                    .map_err(|_| "native throttler storage unavailable")?;
                let mut res = res
                    .lock()
                    .map_err(|_| "native throttler response unavailable")?;
                for bucket in &options.buckets {
                    let key = sha256(format!(
                        "{:?}:{:?}:{:?}:{}",
                        ctx.getClass(),
                        ctx.getHandler(),
                        bucket.name,
                        tracker
                    ));
                    if storage.storage.len() >= options.max_keys
                        && !storage.storage.contains_key(&key)
                    {
                        storage.storage.retain(|_, state| {
                            state.hitExpirations.iter().any(|(_, t)| *t > now)
                                || (state.isBlocked && state.blockExpiresAt > now)
                        });
                        if storage.storage.len() >= options.max_keys {
                            req.extensions.insert(RouteFailure(
                                HttpException::new(
                                    HttpValue::from("Rate limit capacity unavailable"),
                                    503u16,
                                )
                                .into(),
                            ));
                            return Ok(false);
                        }
                    }
                    let state = storage.increment_at(
                        &key,
                        bucket.ttl_ms,
                        bucket.limit,
                        bucket.block_duration_ms.unwrap_or(bucket.ttl_ms),
                        &bucket.name,
                        now,
                    );
                    let suffix = if bucket.name == "default" {
                        String::new()
                    } else {
                        format!("-{}", bucket.name)
                    };
                    if state.isBlocked {
                        header(
                            &mut res,
                            format!("Retry-After{suffix}"),
                            state.timeToBlockExpire,
                        );
                        req.extensions.insert(RouteFailure(
                            HttpException::new(HttpValue::from(crate::throttlerMessage), 429u16)
                                .into(),
                        ));
                        return Ok(false);
                    }
                    header(&mut res, format!("X-RateLimit-Limit{suffix}"), bucket.limit);
                    header(
                        &mut res,
                        format!("X-RateLimit-Remaining{suffix}"),
                        bucket.limit.saturating_sub(state.totalHits),
                    );
                    header(
                        &mut res,
                        format!("X-RateLimit-Reset{suffix}"),
                        state.timeToExpire,
                    );
                }
                Ok(true)
            })
        })
    }
}

fn header(response: &mut HttpResponse, name: String, value: impl ToString) {
    response
        .headers
        .insert(name.to_ascii_lowercase(), vec![value.to_string()]);
}

#[derive(Default)]
pub struct NativeThrottlerModule;

impl NativeThrottlerModule {
    pub fn for_root_async(
        mut options: AsyncModuleOptions<NativeThrottlerOptions>,
    ) -> ModuleDefinition {
        let factory = options.useFactory;
        options.useFactory = Arc::new(move |args| {
            let pending = factory(args);
            Box::pin(async move {
                let options = pending.await?;
                options.validate()?;
                Ok(options)
            })
        });
        let mut module = ModuleMetadata::new::<Self>("NativeThrottlerModule");
        module.global = true;
        module.providers.push(NativeThrottler::provider());
        module.exports.push(InjectionToken::of::<NativeThrottler>());
        module.registerAsync(InjectionToken::of::<NativeThrottlerOptions>(), options)
    }

    pub fn forRootAsync(options: AsyncModuleOptions<NativeThrottlerOptions>) -> ModuleDefinition {
        Self::for_root_async(options)
    }
}
