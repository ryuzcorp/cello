// Copyright 2026 Ryuz Corp. Apache-2.0 license.

//! `git::ObjectStore` adapter over Cello's fleet `Bucket`.
//!
//! The WAL needs conditional writes, a cheap versioned read/head path, range
//! reads, and prefix listings. Cello's bucket already provides each primitive
//! (including the ETag/generation CAS dialect), so Artifacts uses the same
//! fleet storage and credentials as the rest of the node.

use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use futures_util::StreamExt as _;
use git::store::{
    BoxStream, ByteStream, GetOptions, GetResult, ObjectMeta, ObjectStore, PutBody, PutMode,
    PutOptions, StoreError, Version,
};

use crate::bucket::Bucket;

#[derive(Clone)]
pub struct BucketStore {
    bucket: Bucket,
}

impl BucketStore {
    pub fn new(bucket: Bucket) -> Self {
        Self { bucket }
    }
}

fn store_error(context: &str, error: anyhow::Error) -> StoreError {
    StoreError::Other(anyhow::anyhow!("{context}: {error:#}"))
}

#[async_trait]
impl ObjectStore for BucketStore {
    fn backend(&self) -> &'static str {
        "cello-bucket"
    }

    async fn get(&self, key: &str, opts: GetOptions) -> Result<GetResult, StoreError> {
        // One GET instead of HEAD+GET: the bucket's GET already carries the
        // body and the same version token that HEAD returns.
        let (bytes, current) = self
            .bucket
            .get(key)
            .await
            .map_err(|error| store_error("artifacts get", error))?
            .ok_or_else(|| StoreError::not_found(key))?;
        if let Some(known) = &opts.if_none_match {
            if known.as_str() == current {
                return Ok(GetResult::NotModified {
                    version: Version::new(current),
                });
            }
        }
        if let Some(expected) = &opts.if_match {
            if expected.as_str() != current {
                return Err(StoreError::precondition(key, Some(current)));
            }
        }
        let size = u64::try_from(bytes.len()).unwrap_or_default();
        let body = match opts.range {
            Some(range) => slice_range(bytes, range, key)?,
            None => bytes,
        };
        let meta = ObjectMeta {
            key: key.to_string(),
            size,
            version: Version::new(current),
            checksum: None,
        };
        Ok(GetResult::Object {
            meta,
            body: Box::pin(stream::once(async move { Ok(body) })),
        })
    }

    async fn head(&self, key: &str) -> Result<Option<ObjectMeta>, StoreError> {
        let Some((size, token)) = self
            .bucket
            .head(key)
            .await
            .map_err(|error| store_error("artifacts head", error))?
        else {
            return Ok(None);
        };
        Ok(Some(ObjectMeta {
            key: key.to_string(),
            size,
            version: Version::new(token),
            checksum: None,
        }))
    }

    async fn put(
        &self,
        key: &str,
        body: PutBody,
        opts: PutOptions,
    ) -> Result<ObjectMeta, StoreError> {
        let bytes = match body {
            PutBody::Bytes(bytes) => bytes,
            PutBody::Stream { mut stream, .. } => {
                let mut out = Vec::new();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk?;
                    out.extend_from_slice(&chunk);
                }
                Bytes::from(out)
            }
            PutBody::File(path) => {
                let path_for_read = path.clone();
                let bytes =
                    crate::asyncrt::blocking(move || crate::asyncrt::fs().read(&path_for_read))
                        .await
                        .map_err(|error| {
                            StoreError::Other(anyhow::anyhow!(
                                "read task {}: {error}",
                                path.display()
                            ))
                        })?
                        .map_err(|error| {
                            StoreError::Other(anyhow::anyhow!("read {}: {error}", path.display()))
                        })?;
                Bytes::from(bytes)
            }
        };
        let size = u64::try_from(bytes.len()).unwrap_or_default();
        let token = match opts.mode {
            PutMode::Overwrite => {
                // The bucket's unconditional PUT does not return a version;
                // a post-put HEAD can race another overwriter. Loop on CAS so
                // the returned version is the one this write produced.
                let mut written = None;
                for _ in 0..16 {
                    let current = self
                        .bucket
                        .head(key)
                        .await
                        .map_err(|error| store_error("artifacts put head", error))?
                        .map(|(_, token)| token);
                    let expected = current.as_deref();
                    match self
                        .bucket
                        .put_cas(key, bytes.clone(), expected)
                        .await
                        .map_err(|error| store_error("artifacts put", error))?
                    {
                        Some(token) => {
                            written = Some(token);
                            break;
                        }
                        None => continue,
                    }
                }
                written.ok_or_else(|| {
                    StoreError::Other(anyhow::anyhow!(
                        "artifacts overwrite contended repeatedly for {key}"
                    ))
                })?
            }
            PutMode::Create => match self
                .bucket
                .put_cas(key, bytes, None)
                .await
                .map_err(|error| store_error("artifacts create", error))?
            {
                Some(token) => token,
                None => {
                    let current = self
                        .bucket
                        .head(key)
                        .await
                        .ok()
                        .flatten()
                        .map(|(_, token)| token);
                    return Err(StoreError::precondition(key, current));
                }
            },
            PutMode::Update(version) => match self
                .bucket
                .put_cas(key, bytes, Some(version.as_str()))
                .await
                .map_err(|error| store_error("artifacts update", error))?
            {
                Some(token) => token,
                None => {
                    let current = self
                        .bucket
                        .head(key)
                        .await
                        .ok()
                        .flatten()
                        .map(|(_, token)| token);
                    return Err(StoreError::precondition(key, current));
                }
            },
        };
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            version: Version::new(token),
            checksum: None,
        })
    }

    async fn delete(&self, key: &str, if_version: Option<Version>) -> Result<(), StoreError> {
        if let Some(expected) = if_version {
            // object_store has no conditional delete. Fence the expected
            // version with a CAS tombstone first so an update holding the old
            // version cannot land before the delete, then remove the key; a
            // crash between the two leaves an invalid record for readers.
            match self
                .bucket
                .put_cas(
                    key,
                    Bytes::from_static(br#"{"cello":"deleted"}"#),
                    Some(expected.as_str()),
                )
                .await
                .map_err(|error| store_error("artifacts delete fence", error))?
            {
                Some(_) => {
                    self.bucket
                        .delete(key)
                        .await
                        .map_err(|error| store_error("artifacts delete", error))?;
                    return Ok(());
                }
                None => {
                    let current = self
                        .bucket
                        .head(key)
                        .await
                        .map_err(|error| store_error("artifacts delete head", error))?
                        .map(|(_, token)| token);
                    return match current {
                        Some(current) => Err(StoreError::precondition(key, Some(current))),
                        None => Err(StoreError::not_found(key)),
                    };
                }
            }
        }
        self.bucket
            .delete(key)
            .await
            .map_err(|error| store_error("artifacts delete", error))
    }

    fn list(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ObjectMeta, StoreError>> {
        let bucket = self.bucket.clone();
        let prefix = prefix.to_string();
        let start_after = start_after.map(str::to_string);
        let stream = stream::once(async move {
            let objects = bucket
                .list(&prefix)
                .await
                .map_err(|error| store_error("artifacts list", error))?;
            let mut out = Vec::new();
            for object in objects {
                let key = object.location.as_ref().to_string();
                if start_after
                    .as_deref()
                    .is_some_and(|start| key.as_str() <= start)
                {
                    continue;
                }
                let version = bucket
                    .backend
                    .token(object.e_tag.clone(), object.version.clone())
                    .unwrap_or_else(|_| "listed".to_string());
                out.push(Ok(ObjectMeta {
                    key,
                    size: object.size,
                    version: Version::new(version),
                    checksum: None,
                }));
            }
            Ok::<Vec<Result<ObjectMeta, StoreError>>, StoreError>(out)
        });
        Box::pin(stream.flat_map(|result| match result {
            Ok(items) => stream::iter(items),
            Err(error) => stream::iter(vec![Err(error)]),
        }))
    }

    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        self.bucket
            .common_prefixes(prefix)
            .await
            .map_err(|error| store_error("artifacts list prefixes", error))
    }
}

fn slice_range(bytes: Bytes, range: Range<u64>, key: &str) -> Result<Bytes, StoreError> {
    let start = usize::try_from(range.start)
        .map_err(|_| StoreError::InvalidArgument(format!("range start does not fit: {key}")))?;
    let end = usize::try_from(range.end)
        .map_err(|_| StoreError::InvalidArgument(format!("range end does not fit: {key}")))?;
    if start > end || end > bytes.len() {
        return Err(StoreError::InvalidArgument(format!(
            "range {start}..{end} is outside {key} ({} bytes)",
            bytes.len()
        )));
    }
    Ok(bytes.slice(start..end))
}

// Keep the ByteStream alias referenced for the documentation above; the
// contract suite uses it in tests.
#[allow(dead_code)]
type _ByteStream = ByteStream;
