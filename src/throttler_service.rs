//! Port map for upstream `src/throttler.service.ts`.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::interfaces::{ThrottlerStorage, ThrottlerStorageOptions, ThrottlerStorageRecord};

#[derive(Debug, Clone, Default)]
pub struct ThrottlerStorageService {
    pub storage: HashMap<String, ThrottlerStorageOptions>,
}

impl ThrottlerStorageService {
    pub fn new() -> Self {
        Self::default()
    }

    fn now_millis() -> u128 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis())
            .unwrap_or(0)
    }

    fn ceil_seconds(until: u128, now: u128) -> i64 {
        if until <= now {
            return 0;
        }
        ((until - now) as f64 / 1000.0).ceil() as i64
    }

    fn expire_hits(record: &mut ThrottlerStorageOptions, now: u128) {
        let mut remaining = Vec::with_capacity(record.hitExpirations.len());
        for (name, expires_at) in record.hitExpirations.drain(..) {
            if expires_at <= now {
                if let Some(total) = record.totalHits.get_mut(&name) {
                    *total = total.saturating_sub(1);
                }
            } else {
                remaining.push((name, expires_at));
            }
        }
        record.hitExpirations = remaining;
    }

    fn clearExpirationTimes(record: &mut ThrottlerStorageOptions) {
        record.hitExpirations.clear();
    }

    fn resetBlockedRequest(record: &mut ThrottlerStorageOptions, throttlerName: &str) {
        record.isBlocked = false;
        record.totalHits.insert(throttlerName.to_string(), 0);
        Self::clearExpirationTimes(record);
    }

    fn fireHitCount(
        record: &mut ThrottlerStorageOptions,
        throttlerName: &str,
        ttl: u64,
        now: u128,
    ) {
        *record
            .totalHits
            .entry(throttlerName.to_string())
            .or_insert(0) += 1;
        record
            .hitExpirations
            .push((throttlerName.to_string(), now.saturating_add(ttl as u128)));
    }
}

impl ThrottlerStorage for ThrottlerStorageService {
    fn increment(
        &mut self,
        key: &str,
        ttl: u64,
        limit: u64,
        blockDuration: u64,
        throttlerName: &str,
    ) -> ThrottlerStorageRecord {
        self.increment_at(
            key,
            ttl,
            limit,
            blockDuration,
            throttlerName,
            Self::now_millis(),
        )
    }
}

impl ThrottlerStorageService {
    pub(crate) fn increment_at(
        &mut self,
        key: &str,
        ttl: u64,
        limit: u64,
        blockDuration: u64,
        throttlerName: &str,
        now: u128,
    ) -> ThrottlerStorageRecord {
        let record =
            self.storage
                .entry(key.to_string())
                .or_insert_with(|| ThrottlerStorageOptions {
                    totalHits: HashMap::from([(throttlerName.to_string(), 0)]),
                    expiresAt: now.saturating_add(ttl as u128),
                    blockExpiresAt: 0,
                    isBlocked: false,
                    hitExpirations: Vec::new(),
                });

        record
            .totalHits
            .entry(throttlerName.to_string())
            .or_insert(0);
        Self::expire_hits(record, now);

        let mut timeToExpire = Self::ceil_seconds(record.expiresAt, now);
        if timeToExpire <= 0 {
            record.expiresAt = now.saturating_add(ttl as u128);
            timeToExpire = Self::ceil_seconds(record.expiresAt, now);
        }

        if !record.isBlocked {
            Self::fireHitCount(record, throttlerName, ttl, now);
        }

        if record.totalHits.get(throttlerName).copied().unwrap_or(0) > limit && !record.isBlocked {
            record.isBlocked = true;
            record.blockExpiresAt = now.saturating_add(blockDuration as u128);
        }

        let mut timeToBlockExpire = Self::ceil_seconds(record.blockExpiresAt, now);
        if timeToBlockExpire <= 0 && record.isBlocked {
            Self::resetBlockedRequest(record, throttlerName);
            Self::fireHitCount(record, throttlerName, ttl, now);
            timeToBlockExpire = Self::ceil_seconds(record.blockExpiresAt, now);
        }

        ThrottlerStorageRecord {
            totalHits: record.totalHits.get(throttlerName).copied().unwrap_or(0),
            timeToExpire,
            isBlocked: record.isBlocked,
            timeToBlockExpire,
        }
    }
}
