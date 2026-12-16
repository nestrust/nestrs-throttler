//! Rust port of `@nestjs/throttler`.
//!
//! Source baseline: `throttler-upstream` package `@nestjs/throttler` 6.5.1.

#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

extern crate self as throttler;

pub mod hash;
pub mod interfaces;
pub mod native;
pub mod throttler_constants;
pub mod throttler_decorator;
pub mod throttler_exception;
pub mod throttler_guard;
pub mod throttler_module;
pub mod throttler_providers;
pub mod throttler_service;
pub mod utilities;

pub use hash::sha256;
pub use interfaces::{
    ThrottlerLimitDetail, ThrottlerModuleObjectOptions, ThrottlerModuleOptions, ThrottlerOptions,
    ThrottlerRequest, ThrottlerStorage, ThrottlerStorageOptions, ThrottlerStorageRecord,
};
pub use native::{
    NativeThrottler, NativeThrottlerModule, NativeThrottlerOptions, ThrottleBucket,
    VerifiedThrottlePrincipal,
};
pub use throttler_decorator::{
    InjectThrottlerOptions, InjectThrottlerStorage, SkipThrottle, Throttle, ThrottlerMetadata,
    ThrottlerMethodOrControllerOptions,
};
pub use throttler_exception::{ThrottlerError, ThrottlerException, throttlerMessage};
pub use throttler_guard::{
    ExecutionContext, HttpRequest, HttpResponse, ThrottlerGuard, ThrottlerGuardError,
};
pub use throttler_macros::Throttled;
pub use throttler_module::{DynamicModule, Provider, ProviderKind, ThrottlerModule};
pub use throttler_providers::{ThrottlerStorageProvider, getOptionsToken, getStorageToken};
pub use throttler_service::ThrottlerStorageService;
