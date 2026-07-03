use std::str::FromStr;

use napi_derive::napi;
use napi::{JsFunction, Result, Error, Status};
use napi::bindgen_prelude::Buffer;
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};

use google_cloud_spanner::google::spanner::v1::PartialResultSet;
use google_cloud_spanner::client::Spanner;
use google_cloud_gax::options::internal::RequestOptionsExt;

// ==========================================
//          SPANNER gRPC CLIENT PROXY
// ==========================================

#[napi]
pub struct NativeGrpcProxy {
    spanner_client: Spanner,
    _rt: tokio::runtime::Runtime,
}

#[napi]
impl NativeGrpcProxy {
    #[napi(constructor)]
    pub fn new(endpoint: String) -> Result<Self> {
        let rt = tokio::runtime::Runtime::new()
            .map_err(|e| Error::new(Status::GenericFailure, format!("Failed to create runtime: {}", e)))?;
        
        let spanner_client = {
            let _guard = rt.enter();
            rt.block_on(async {
                Spanner::builder()
                    .with_endpoint(endpoint)
                    .build()
                    .await
            })
            .map_err(|e| Error::new(Status::GenericFailure, format!("Failed to build Spanner client: {}", e)))?
        };

        Ok(Self {
            spanner_client,
            _rt: rt,
        })
    }

    #[napi]
    pub async fn make_unary_call(
        &self,
        method_path: String,
        request_bytes: Buffer,
        headers: Vec<String>,
        channel_hint: u32,
    ) -> Result<Buffer> {
        let spanner_client = self.spanner_client.clone();
        
        let response_res = tokio::task::spawn(async move {
            let mut options = google_cloud_gax::options::RequestOptions::default();
            
            let mut metadata = http::HeaderMap::new();
            for chunk in headers.chunks_exact(2) {
                let key = &chunk[0];
                let val = &chunk[1];
                let key_lower = key.to_lowercase();
                if key_lower.starts_with(':')
                    || key_lower == "host"
                    || key_lower == "content-length"
                    || key_lower == "connection"
                    || key_lower == "transfer-encoding"
                    || key_lower == "content-type"
                    || key_lower == "te"
                {
                    continue;
                }
                if let Ok(m_key) = http::header::HeaderName::from_str(key) {
                    if let Ok(m_val) = http::header::HeaderValue::from_str(val) {
                        metadata.insert(m_key, m_val);
                    }
                }
            }
            options = options.insert_extension(metadata);
            
            spanner_client.make_unary_call(
                &method_path,
                request_bytes.to_vec(),
                options,
                channel_hint as usize,
            )
            .await
        }).await.map_err(|e| Error::new(Status::GenericFailure, format!("Task join error: {}", e)))?;

        match response_res {
            Ok(bytes) => Ok(Buffer::from(bytes)),
            Err(e) => Err(Error::new(Status::GenericFailure, format!("gRPC Call Error: {}", e))),
        }
    }

    #[napi]
    pub fn make_streaming_call(
        &self,
        method_path: String,
        request_bytes: Buffer,
        headers: Vec<String>,
        channel_hint: u32,
        #[napi(ts_arg_type = "(err: Error | null, chunk: Buffer | null) => void")]
        callback: JsFunction,
    ) -> Result<()> {
        let spanner_client = self.spanner_client.clone();
        let tsfn: ThreadsafeFunction<Vec<u8>, napi::threadsafe_function::ErrorStrategy::CalleeHandled> =
            callback.create_threadsafe_function(0, |ctx: napi::threadsafe_function::ThreadSafeCallContext<Vec<u8>>| {
                let bytes = ctx.value;
                let js_buffer = ctx.env.create_buffer_with_data(bytes)?;
                Ok(vec![js_buffer.into_raw().into_unknown()])
            })?;

        self._rt.spawn(async move {
            let mut options = google_cloud_gax::options::RequestOptions::default();
            
            let mut metadata = http::HeaderMap::new();
            for chunk in headers.chunks_exact(2) {
                let key = &chunk[0];
                let val = &chunk[1];
                let key_lower = key.to_lowercase();
                if key_lower.starts_with(':')
                    || key_lower == "host"
                    || key_lower == "content-length"
                    || key_lower == "connection"
                    || key_lower == "transfer-encoding"
                    || key_lower == "content-type"
                    || key_lower == "te"
                {
                    continue;
                }
                if let Ok(m_key) = http::header::HeaderName::from_str(key) {
                    if let Ok(m_val) = http::header::HeaderValue::from_str(val) {
                        metadata.insert(m_key, m_val);
                    }
                }
            }
            options = options.insert_extension(metadata);

            if method_path == "/google.spanner.v1.Spanner/ExecuteStreamingSql" {
                use google_cloud_spanner::arrow::ArrowStreamChunk;
                use futures::StreamExt;

                let result_set = match spanner_client.execute_sql_bytes(request_bytes.to_vec(), Some(options), channel_hint as usize).await {
                    Ok(rs) => rs,
                    Err(e) => {
                        let _ = tsfn.call(Err(Error::new(Status::Unknown, format!("Spanner Query Error: {}", e))), ThreadsafeFunctionCallMode::NonBlocking);
                        return;
                    }
                };

                let mut arrow_stream = result_set.into_arrow_stream();

                while let Some(chunk_res) = arrow_stream.next().await {
                    match chunk_res {
                        Ok(ArrowStreamChunk::Metadata(meta)) => {
                            let prs = PartialResultSet {
                                metadata: Some(meta),
                                ..Default::default()
                            };
                            let prs_bytes = prost::Message::encode_to_vec(&prs);
                            let mut payload = vec![0]; // type flag 0
                            payload.extend(prs_bytes);
                            let _ = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::NonBlocking);
                        }
                        Ok(ArrowStreamChunk::Stats(stats)) => {
                            let prs = PartialResultSet {
                                stats: Some(stats),
                                ..Default::default()
                            };
                            let prs_bytes = prost::Message::encode_to_vec(&prs);
                            let mut payload = vec![0]; // type flag 0
                            payload.extend(prs_bytes);
                            let _ = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::NonBlocking);
                        }
                        Ok(ArrowStreamChunk::Data(bytes)) => {
                            let mut payload = vec![1]; // type flag 1
                            payload.extend(bytes);
                            let _ = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::NonBlocking);
                        }
                        Err(e) => {
                            let _ = tsfn.call(Err(Error::new(Status::Unknown, format!("Arrow Stream Error: {}", e))), ThreadsafeFunctionCallMode::NonBlocking);
                            return;
                        }
                    }
                }

                // Send empty EOF chunk with flag 0 to end the stream cleanly
                let mut payload = vec![0];
                let eof_prs = PartialResultSet {
                    last: true,
                    ..Default::default()
                };
                payload.extend(prost::Message::encode_to_vec(&eof_prs));
                let status = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::NonBlocking);
                if status != napi::Status::Ok {
                    eprintln!("[Rust Proxy] Failed to send EOF metadata chunk: {:?}", status);
                }
                let status = tsfn.call(Ok(vec![]), ThreadsafeFunctionCallMode::NonBlocking);
                if status != napi::Status::Ok {
                    eprintln!("[Rust Proxy] Failed to send EOF signal: {:?}", status);
                }
                return;
            }

            let response_res = spanner_client.make_streaming_call(
                &method_path,
                request_bytes.to_vec(),
                options,
                channel_hint as usize,
            )
            .await;
            match response_res {
                Ok(mut stream) => {
                    while let Ok(Some(chunk)) = stream.message().await {
                        let mut payload = vec![0]; // type flag 0 for generic raw passthrough
                        payload.extend(chunk.0);
                        let _ = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::Blocking);
                    }
                    let mut payload = vec![0];
                    let eof_prs = PartialResultSet {
                        last: true,
                        ..Default::default()
                    };
                    payload.extend(prost::Message::encode_to_vec(&eof_prs));
                    let _ = tsfn.call(Ok(payload), ThreadsafeFunctionCallMode::Blocking);
                    let _ = tsfn.call(Ok(vec![]), ThreadsafeFunctionCallMode::Blocking);
                }
                Err(e) => {
                    let _ = tsfn.call(Err(Error::new(Status::Unknown, format!("gRPC Streaming Error: {}", e))), ThreadsafeFunctionCallMode::Blocking);
                }
            }
        });

        Ok(())
    }
}


