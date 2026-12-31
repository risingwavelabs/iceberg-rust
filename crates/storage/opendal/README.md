<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# iceberg-storage-opendal

OpenDAL-based storage backend implementations for [Apache Iceberg Rust](https://rust.iceberg.apache.org/).

## Supported Storage Backends

| Storage Backend      | Feature Flag     | Status          | Description                                   |
| -------------------- | ---------------- | --------------- | --------------------------------------------- |
| Memory               | `opendal-memory` | ✅ Stable       | In-memory storage for testing and development |
| Local Filesystem     | `opendal-fs`     | ✅ Stable       | Local filesystem storage                      |
| Amazon S3            | `opendal-s3`     | ✅ Stable       | Amazon S3 storage                             |
| Google Cloud Storage | `opendal-gcs`    | ✅ Stable       | Google Cloud Storage                          |
| Hugging Face         | `opendal-hf`     | ✅ Stable       | Hugging Face buckets and repositories         |
| Alibaba Cloud OSS    | `opendal-oss`    | 🧪 Experimental | Alibaba Cloud Object Storage Service          |
| Azure Datalake       | `opendal-azdls`  | 🧪 Experimental | Azure Datalake Storage v2                     |
| Azure Blob Storage   | `opendal-azblob` | 🧪 Experimental | Azure Blob Storage                            |

You can enable all stable storage backends at once using the `opendal-all` feature flag.

> Note that `opendal-oss`, `opendal-azdls`, and `opendal-azblob` are currently experimental.

## Usage

Add the crate to your `Cargo.toml` with the feature flags for the backends you need:

```toml
[dependencies]
iceberg = { version = "x.y.z" }
iceberg-storage-opendal = { version = "x.y.z", features = ["opendal-s3"] }
iceberg-catalog-rest = { version = "x.y.z" }
```

Then pass an `OpenDalStorageFactory` to your catalog builder:

```rust
use std::collections::HashMap;
use std::sync::Arc;

use iceberg::{Catalog, CatalogBuilder, TableIdent};
use iceberg_catalog_rest::{RestCatalogBuilder, REST_CATALOG_PROP_URI};
use iceberg_storage_opendal::OpenDalStorageFactory;

#[tokio::main]
async fn main() -> iceberg::Result<()> {
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::s3()))
        .load(
            "my_catalog",
            HashMap::from([
                (REST_CATALOG_PROP_URI.to_string(), "http://localhost:8181".to_string()),
            ]),
        )
        .await?;

    let table = catalog
        .load_table(&TableIdent::from_strs(["my_namespace", "my_table"])?)
        .await?;

    let scan = table.scan().select_all().build()?;
    let stream = scan.to_arrow().await?;

    Ok(())
}
```

## TLS and request signing

| Feature Flag                 | Default | Description                                                  |
| ---------------------------- | ------- | ------------------------------------------------------------ |
| `opendal-reqwest-rustls`     | ✅      | HTTP transport on reqwest with Rustls                        |
| `opendal-reqwest-native-tls` |         | HTTP transport on reqwest with the platform TLS library      |
| `opendal-reqsign-rustcrypto` | ✅      | Signs S3, GCS and Azure requests with the RustCrypto provider |

Features are additive. Enabling `opendal-reqwest-native-tls` alone keeps Rustls
in the build; to remove Rustls or RustCrypto, set `default-features = false`
and list the features you need:

```toml
iceberg-storage-opendal = { version = "x.y.z", default-features = false, features = [
    "opendal-s3",
    "opendal-reqwest-native-tls",
] }
```

Without `opendal-reqsign-rustcrypto`, install a reqsign `CryptoProvider` for the
process before building a `FileIO`. Otherwise signed requests fail with
`ConfigInvalid`:

```rust,ignore
opendal::reqsign_core::crypto::install_default(my_crypto_provider)
    .expect("crypto provider installed once");
```

## Runtime credentials

S3, ADLS and GCS use the same `iceberg::io::StorageCredentialProvider` interface.
Attach the provider to `FileIOBuilder`, not the storage factory:

```rust
use std::sync::Arc;
use iceberg::io::{FileIO, FileIOBuilder, StorageCredentialProvider};
use iceberg_storage_opendal::OpenDalStorageFactory;

fn file_io(provider: impl StorageCredentialProvider + 'static) -> FileIO {
    FileIOBuilder::new(Arc::new(OpenDalStorageFactory::s3()))
        .with_prop("s3.region", "us-east-1")
        .with_credential_provider(Arc::new(provider))
        .build()
}
```

With a credential provider attached, storage errors are redacted: they keep the
OpenDAL error kind, HTTP status, operation and an allowlisted service error
code, but not URIs, headers, bodies or service messages. Set
`io.credentialed-errors.service-detail=true`
(`IO_CREDENTIALED_ERROR_SERVICE_DETAIL`) to also keep any service error code
and, except for signing and credential errors, a truncated service error
message, so callers can tell apart failures such as a suspended account from
other `AccessDenied` responses.
