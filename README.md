# nestrs-throttler

Rust port of `@nestjs/throttler` 6.5.1.

The crate maps the upstream TypeScript files one-to-one into Rust modules while
using Rust-native explicit metadata instead of decorators and reflection.

## Native NestRS HTTP integration

Import `NativeThrottlerModule::forRootAsync` with Core's async module
descriptor. The factory must provide a nonempty set of unique, positive
`ThrottleBucket` quotas. TTL and optional block duration are in milliseconds;
a missing block duration uses the bucket TTL. As in NestJS Throttler 6.4.0,
the first request over a limit is rejected with HTTP 429 and the matching
`Retry-After` header (seconds, rounded up). Successful requests send limit,
remaining and reset headers; named buckets add a suffix.

```rust,ignore
use nest_core::{Module, NestFactory, NestFactoryOptions, injector::instance_wrapper::InjectionToken};
use throttler::{NativeThrottler, NativeThrottlerModule, NativeThrottlerOptions, ThrottleBucket};

#[derive(Default)]
#[Module(imports = [NativeThrottlerModule::forRootAsync({
    useFactory: async move || NativeThrottlerOptions::new(vec![
        ThrottleBucket::new("default", 10, 1_000),
        ThrottleBucket::new("long", 100, 60_000),
    ]),
})])]
struct Root;

let app = NestFactory::createHttp(Root, NestFactoryOptions::default()).await?;
let throttler = app.get(&InjectionToken::of::<NativeThrottler>(), None)?
    .one()?.downcast::<NativeThrottler>().map_err(|_| "invalid throttler provider")?;
app.useGlobalGuards(vec![throttler.guard()]);
```

To rate-limit authenticated requests by realm and subject, register the
throttler after the authentication guard and have that guard insert a
`VerifiedThrottlePrincipal` into the request extensions **only after**
verification. Never build that extension directly from a client header.
Without the extension, the guard uses the adapter peer IP; it does not
trust forwarded-address headers. Authenticated and anonymous requests use
the same quotas but separate identity buckets.

Buckets are partitioned by controller, handler, name, and identity. Storage
is per process, not distributed. At the configured live-key capacity
(`max_keys`), new keys first trigger removal of expired entries and can
then return HTTP 503 instead of evicting active limits. The native adapter
does not consume the legacy `Throttle`/`SkipThrottle` macro metadata or
implement distributed storage. Those legacy APIs are unchanged.
