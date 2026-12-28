use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::ExitStatus;
use std::sync::Arc;

use async_trait::async_trait;
use azure_core::credentials::Secret;
use azure_core::hmac::hmac_sha256;
use azure_core::http::headers::{AUTHORIZATION, MS_DATE};
use azure_core::http::policies::{Policy, PolicyResult};
use azure_core::http::{ClientOptions, Context, Request, RequestContent, Url};
use azure_core::time::{OffsetDateTime, to_rfc7231};
use azure_storage_blob::clients::{
    BlobContainerClient, BlobServiceClient, BlobServiceClientOptions,
};
use chrono::Utc;
use deltalake_azure::register_handlers;
use deltalake_test::utils::*;
use rand::prelude::*;
use tokio::runtime::Handle;

/// Well-known Azurite account name and key, the same values the emulator ships with.
const EMULATOR_ACCOUNT: &str = "devstoreaccount1";
const EMULATOR_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const EMULATOR_BLOB_ENDPOINT: &str = "http://127.0.0.1:10000/devstoreaccount1";
/// Newest Blob service version accepted by Azurite 3.35; the SDK default is too new for it.
const EMULATOR_API_VERSION: &str = "2025-11-05";

/// Kinds of storage integration
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum MsftIntegration {
    Azure(String),
    Onelake,
    OnelakeAbfs,
}

impl Default for MsftIntegration {
    fn default() -> Self {
        register_handlers(None);
        let task_id = format!("{}", rand::rng().next_u64());
        Self::Azure(format!("delta-table-{}-{task_id}", Utc::now().timestamp()))
    }
}

/// Signs requests with the Storage SharedKey scheme so the emulator accepts them.
///
/// `azure_storage_blob` only authenticates with Entra ID bearer tokens, while Azurite
/// accepts the account key. The string-to-sign mirrors the crate's internal signer.
/// This policy is test-only.
#[derive(Debug)]
struct SharedKeyPolicy {
    account: String,
    key: Secret,
}

#[async_trait]
impl Policy for SharedKeyPolicy {
    async fn send(
        &self,
        ctx: &Context,
        request: &mut Request,
        next: &[Arc<dyn Policy>],
    ) -> PolicyResult {
        // x-ms-date participates in the string-to-sign, so it must be set first.
        request.insert_header(MS_DATE, to_rfc7231(&OffsetDateTime::now_utc()));
        let signature = hmac_sha256(&string_to_sign(request, &self.account), &self.key)?;
        request.insert_header(
            AUTHORIZATION,
            format!("SharedKey {}:{signature}", self.account),
        );
        next[0].send(ctx, request, &next[1..]).await
    }
}

/// Builds the SharedKey string-to-sign for a Blob service request.
fn string_to_sign(request: &Request, account: &str) -> String {
    let headers = request.headers();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(n, _)| n.as_str().eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str().to_string())
            .unwrap_or_default()
    };
    // Content-Length is signed as an empty string when zero or absent.
    let content_length = match header("content-length").as_str() {
        "0" => String::new(),
        value => value.to_string(),
    };

    let mut signed = [
        request.method().as_str().to_string(),
        header("content-encoding"),
        header("content-language"),
        content_length,
        header("content-md5"),
        header("content-type"),
        // Date is empty because x-ms-date is signed as part of the canonical headers.
        String::new(),
        header("if-modified-since"),
        header("if-match"),
        header("if-none-match"),
        header("if-unmodified-since"),
        header("range"),
    ]
    .join("\n");
    signed.push('\n');

    let mut ms_headers: Vec<(String, String)> = headers
        .iter()
        .map(|(n, v)| (n.as_str().to_ascii_lowercase(), v.as_str().to_string()))
        .filter(|(n, _)| n.starts_with("x-ms-"))
        .collect();
    ms_headers.sort();
    for (name, value) in ms_headers {
        signed.push_str(&format!("{name}:{value}\n"));
    }

    signed.push('/');
    signed.push_str(account);
    signed.push_str(request.url().path());
    let mut params: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (name, value) in request.url().query_pairs() {
        params
            .entry(name.to_ascii_lowercase())
            .or_default()
            .push(value.into_owned());
    }
    for (name, mut values) in params {
        values.sort();
        signed.push_str(&format!("\n{name}:{}", values.join(",")));
    }
    signed
}

/// Blob service client for the local Azurite emulator, authenticated with the account key.
fn emulator_service_client() -> BlobServiceClient {
    let mut client_options = ClientOptions::default();
    client_options
        .per_try_policies
        .push(Arc::new(SharedKeyPolicy {
            account: EMULATOR_ACCOUNT.to_string(),
            key: Secret::new(EMULATOR_KEY),
        }));
    let options = BlobServiceClientOptions {
        client_options,
        // The SDK default targets a service version newer than Azurite supports.
        version: EMULATOR_API_VERSION.to_string(),
        ..Default::default()
    };
    BlobServiceClient::new(
        Url::parse(EMULATOR_BLOB_ENDPOINT).expect("valid emulator endpoint"),
        None,
        Some(options),
    )
    .expect("Failed to build emulator blob service client")
}

fn emulator_container_client(name: &str) -> BlobContainerClient {
    emulator_service_client().blob_container_client(name)
}

impl StorageIntegration for MsftIntegration {
    fn prepare_env(&self) {
        set_env_if_not_set("AZURE_STORAGE_USE_EMULATOR", "1");
        set_env_if_not_set("AZURE_STORAGE_ACCOUNT_NAME", EMULATOR_ACCOUNT);
        set_env_if_not_set("AZURE_STORAGE_ACCOUNT_KEY", EMULATOR_KEY);
        set_env_if_not_set(
            "AZURE_STORAGE_CONNECTION_STRING",
            "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey=Eby8vd...Gw==;BlobEndpoint=http://localhost:10000/devstoreaccount1;",
        );
    }

    fn create_bucket(&self) -> std::io::Result<ExitStatus> {
        let name = self.bucket_name();
        let container_client = emulator_container_client(&name);

        let handle = Handle::current();
        tokio::task::block_in_place(move || {
            handle.block_on(async {
                if !container_client.exists().await.unwrap() {
                    container_client
                        .create(None)
                        .await
                        .expect("Failed to make the container");
                } else {
                    println!("Container {name} already exists at start of test!");
                }
            })
        });
        Ok(ExitStatus::default())
    }

    fn bucket_name(&self) -> String {
        match self {
            Self::Azure(name) => name.clone(),
            Self::Onelake => {
                let account_name =
                    std::env::var("AZURE_STORAGE_ACCOUNT_NAME").unwrap_or(String::from("onelake"));
                let container_name = std::env::var("AZURE_STORAGE_CONTAINER_NAME")
                    .unwrap_or(String::from("delta-rs"));
                format!("{account_name}.dfs.fabric.microsoft.com/{container_name}")
            }
            Self::OnelakeAbfs => {
                let account_name =
                    std::env::var("AZURE_STORAGE_ACCOUNT_NAME").unwrap_or(String::from("onelake"));
                let container_name = std::env::var("AZURE_STORAGE_CONTAINER_NAME")
                    .unwrap_or(String::from("delta-rs"));
                format!("{container_name}@{account_name}.dfs.fabric.microsoft.com")
            }
        }
    }

    fn root_uri(&self) -> String {
        format!("abfs://{}", self.bucket_name())
    }

    fn copy_directory(&self, source: &str, destination: &str) -> std::io::Result<ExitStatus> {
        let name = self.bucket_name();
        println!("copy from {source} to {name}/{destination}");
        let container_client = emulator_container_client(&name);

        async fn upload_folder(
            source: PathBuf,
            to: &str,
            client: &BlobContainerClient,
        ) -> std::io::Result<()> {
            for entry in std::fs::read_dir(source).expect("Failed to read dir") {
                let entry = entry?;
                let file_type = entry.file_type()?;
                let destination = format!(
                    "{to}/{}",
                    entry
                        .file_name()
                        .into_string()
                        .expect("Failed to turn file_name into a string")
                );

                if file_type.is_dir() {
                    println!("uploading folder {destination}");
                    Box::pin(upload_folder(entry.path(), &destination, client))
                        .await
                        .expect("Failed to upload directory");
                } else if file_type.is_file() {
                    let blob_client = client.blob_client(&destination);
                    println!("putting entry: {:?} into {destination}", entry.file_name());
                    let body = std::fs::read(entry.path()).expect("Failed to read file");
                    blob_client
                        .upload(RequestContent::from(body), None)
                        .await
                        .expect("Failed to upload file");
                }
            }
            Ok(())
        }

        let handle = Handle::current();
        tokio::task::block_in_place(move || {
            handle.block_on(async {
                upload_folder(source.into(), destination, &container_client)
                    .await
                    .expect("Failed to upload root");
            })
        });
        Ok(ExitStatus::default())
    }
}

impl Drop for MsftIntegration {
    fn drop(&mut self) {
        let name = self.bucket_name();
        let container_client = emulator_container_client(&name);

        let handle = Handle::current();
        tokio::task::block_in_place(move || {
            handle.block_on(async {
                if container_client.exists().await.unwrap() {
                    container_client
                        .delete(None)
                        .await
                        .expect("Failed to delete the container");
                } else {
                    println!("Container named {name} doesn't exist, so nothing to delete");
                }
            })
        });
    }
}
