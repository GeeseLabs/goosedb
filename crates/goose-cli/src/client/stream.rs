// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Streaming Arrow IPC result fetching, async-to-blocking body bridge, and job rendering.

use std::io;
use std::io::Write;

use serde_json::Value;

use crate::client::JobRef;
use crate::client::Remote;
use crate::client::http::COORDINATOR_HEADER;
use crate::client::http::check_affinity;
use crate::client::http::parse_http_error;
use crate::client::http::read_bounded_body;
use crate::error::CliError;
use crate::repl;

const MAX_RESULT_ERROR_BODY_BYTES: usize = 64 * 1024;

fn sum_profile_io_bytes(node: &goose_control::ProfileNodeDto) -> u64 {
    node.metrics.bytes_scanned + node.children.iter().map(sum_profile_io_bytes).sum::<u64>()
}

impl Remote {
    /// Waits for a job and reads its whole retained result, refusing streams over `max_bytes`.
    pub(crate) async fn download(
        &self,
        reference: &JobRef,
        max_bytes: u64,
    ) -> exn::Result<(Value, goose_ir::Schema, Vec<goose_vector::RowVector>), CliError> {
        let record = self.wait(reference, false).await?;
        let coordinator = reference
            .coordinator
            .as_deref()
            .or_else(|| record["state_id"].as_str().filter(|s| !s.is_empty()))
            .or_else(|| record["coordinator_id"].as_str().filter(|s| !s.is_empty()));
        let mut response = self.fetch_results(reference, None, coordinator).await?;
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?
        {
            if body.len() as u64 + chunk.len() as u64 > max_bytes {
                exn::bail!(CliError::invalid_arg(format!(
                    "Job result exceeds the local cache budget of {max_bytes} bytes. Aggregate or add LIMIT on the coordinator, or raise --cache-disk."
                )));
            }
            body.extend_from_slice(&chunk);
        }
        // The body is already bounded by the cache budget; decode it in place.
        let (schema, batches) =
            goose_io::arrow_ipc::decode_batches_from_arrow_ipc(io::Cursor::new(body))
                .map_err(CliError::from_io)?;
        Ok((record, schema, batches))
    }

    pub(crate) async fn render_waited_job(
        &self,
        reference: &JobRef,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        let mut confirmed_terminal = false;
        self.render_waited_job_tracked(
            reference,
            submitted_sql,
            settings,
            out,
            &mut confirmed_terminal,
        )
        .await
    }

    pub(crate) async fn render_waited_job_tracked(
        &self,
        reference: &JobRef,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        confirmed_terminal: &mut bool,
    ) -> exn::Result<Option<f64>, CliError> {
        self.render_job_results_tracked(
            reference,
            None,
            submitted_sql,
            settings,
            out,
            confirmed_terminal,
        )
        .await
    }

    pub(crate) async fn render_preview(
        &self,
        reference: &JobRef,
        offset: usize,
        limit: usize,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        let mut confirmed_terminal = false;
        self.render_job_results_tracked(
            reference,
            Some((offset, limit)),
            None,
            settings,
            out,
            &mut confirmed_terminal,
        )
        .await
    }

    pub async fn fetch_results(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        coordinator: Option<&str>,
    ) -> exn::Result<reqwest::Response, CliError> {
        let url = match page {
            Some((offset, limit)) => format!(
                "{}/api/v1/jobs/{}/results?offset={offset}&limit={limit}",
                self.base, reference.id
            ),
            None => format!("{}/api/v1/jobs/{}/results", self.base, reference.id),
        };
        let mut request = self
            .http
            .get(url)
            .header("Accept", "application/vnd.apache.arrow.stream");
        if let Some(id) = coordinator {
            request = request.header(COORDINATOR_HEADER, id);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let mut response = request
            .send()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?;
        if response.status() != reqwest::StatusCode::OK {
            check_affinity(&response, coordinator)?;
        }
        if !response.status().is_success() {
            let status = response.status();
            let err_body = read_bounded_body(&mut response, MAX_RESULT_ERROR_BODY_BYTES, true)
                .await
                .unwrap_or_default();
            let fallback = if status == reqwest::StatusCode::GONE {
                "Job results expired"
            } else {
                "Cannot fetch job results"
            };
            let mut err = parse_http_error(status, &err_body, Some(fallback));
            if status == reqwest::StatusCode::GONE && !err.message.contains("Job results expired") {
                err.message = format!("Job results expired ({})", err.message);
            }
            return Err(err.into());
        }
        Ok(response)
    }

    pub(crate) async fn decode_arrow_response(
        mut response: reqwest::Response,
    ) -> exn::Result<(goose_ir::Schema, Vec<goose_vector::RowVector>), CliError> {
        // Bridge the asynchronous HTTP body to the blocking Arrow reader with bounded backpressure.
        let bridge = std::sync::Arc::new(BodyBridge::new(2));
        let reader_bridge = std::sync::Arc::clone(&bridge);
        struct CloseOnDrop(std::sync::Arc<BodyBridge>);
        impl Drop for CloseOnDrop {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        let producer = CloseOnDrop(bridge.clone());
        let decode = tokio::task::spawn_blocking(move || {
            let _guard = CloseOnDrop(std::sync::Arc::clone(&reader_bridge));
            goose_io::arrow_ipc::decode_batches_from_arrow_ipc(BodyReader {
                bridge: reader_bridge,
                chunk: std::io::Cursor::new(Vec::new()),
            })
        });
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?
        {
            if !bridge.push(chunk.to_vec()).await {
                break;
            }
        }
        drop(producer);
        decode
            .await
            .map_err(|e| CliError::internal(e.to_string()))?
            .map_err(CliError::from_io)
    }

    pub(crate) async fn decode_job_output(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        waited: Value,
    ) -> exn::Result<(crate::output::QueryOutput, usize, String, String), CliError> {
        let waited_state = waited["state_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut job: goose_control::JobRecord = serde_json::from_value(waited)
            .map_err(|e| CliError::transport(format!("Invalid job metadata: {e}")))?;
        let coordinator = reference
            .coordinator
            .as_deref()
            .or(waited_state.as_deref())
            .or_else(|| (!job.coordinator_id.is_empty()).then_some(job.coordinator_id.as_str()));
        let response = self.fetch_results(reference, page, coordinator).await?;
        let (schema, batches) = Self::decode_arrow_response(response).await?;
        let total_job_rows = job.total_rows;
        let job_coordinator = job.coordinator_id.clone();
        let stored_sql = std::mem::take(&mut job.sql);
        let io_bytes = Some(job.progress.completed_scan_bytes)
            .filter(|&n| n > 0)
            .or_else(|| {
                job.profile
                    .as_ref()
                    .map(sum_profile_io_bytes)
                    .filter(|&n| n > 0)
            });
        let placement = crate::output::Placement::Remote {
            name: self.display_name(),
            distributed: job.routing_mode == Some(goose_control::RoutingMode::DistributedCluster),
            workers: job.needed_workers,
        };
        let mut result = crate::output::QueryOutput::from(job.into_query_response(schema, batches));
        result.placement = placement;
        result.io_bytes = io_bytes;
        Ok((result, total_job_rows, job_coordinator, stored_sql))
    }

    async fn render_job_results_tracked(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        confirmed_terminal: &mut bool,
    ) -> exn::Result<Option<f64>, CliError> {
        let waited = self
            .wait_tracked(reference, settings.editor.color, confirmed_terminal)
            .await?;
        let (result, total_job_rows, job_coordinator, stored_sql) =
            self.decode_job_output(reference, page, waited).await?;
        if let Some((offset, limit)) = page
            && settings.render.format == crate::cli::OutputFormat::Json
        {
            let (cols, rows, returned_rows, _) =
                goose_control::batches_to_json_rows(&result.schema, &result.batches, usize::MAX);
            let has_more = offset.saturating_add(returned_rows) < total_job_rows;
            let payload = serde_json::json!({
                "job_id": reference.id,
                "coordinator_id": job_coordinator,
                "offset": offset,
                "limit": limit,
                "returned_rows": returned_rows,
                "total_rows": returned_rows,
                "total_job_rows": total_job_rows,
                "has_more": has_more,
                "wall_ms": result.wall_ms,
                "columns": cols,
                "rows": rows,
            });
            writeln!(
                out,
                "{}",
                serde_json::to_string_pretty(&payload)
                    .map_err(|e| CliError::internal(e.to_string()))?
            )
            .map_err(repl::output_error)?;
            return Ok(Some(result.wall_ms));
        }
        settings
            .render
            .render_and_export(
                &result,
                submitted_sql.unwrap_or(&stored_sql),
                settings.profile,
                Some((out, settings.explain)),
            )
            .map_err(repl::output_error)?;
        Ok(Some(result.wall_ms))
    }
}

type BodyQueue = (
    std::collections::VecDeque<(Vec<u8>, asyncband::semaphore::OwnedSemaphorePermit)>,
    bool,
);

struct BodyBridge {
    slots: std::sync::Arc<asyncband::semaphore::Semaphore>,
    closed: asyncband::event::ManualResetEvent,
    queue: parking_lot::Mutex<BodyQueue>,
    ready: parking_lot::Condvar,
}

impl BodyBridge {
    fn new(capacity: usize) -> Self {
        Self {
            slots: std::sync::Arc::new(asyncband::semaphore::Semaphore::new(capacity)),
            closed: asyncband::event::ManualResetEvent::new(),
            queue: parking_lot::Mutex::new((std::collections::VecDeque::new(), false)),
            ready: parking_lot::Condvar::new(),
        }
    }

    async fn push(&self, chunk: Vec<u8>) -> bool {
        let permit = tokio::select! {
            biased;
            () = self.closed.wait() => return false,
            p = std::sync::Arc::clone(&self.slots).acquire_owned(1) => p,
        };
        let mut guard = self.queue.lock();
        if guard.1 {
            return false;
        }
        guard.0.push_back((chunk, permit));
        drop(guard);
        self.ready.notify_one();
        true
    }

    fn close(&self) {
        self.queue.lock().1 = true;
        self.closed.set();
        self.ready.notify_all();
    }

    fn pop_blocking(&self) -> Option<Vec<u8>> {
        let mut guard = self.queue.lock();
        loop {
            if let Some((chunk, permit)) = guard.0.pop_front() {
                drop(guard);
                drop(permit);
                return Some(chunk);
            }
            if guard.1 {
                return None;
            }
            self.ready.wait(&mut guard);
        }
    }
}

struct BodyReader {
    bridge: std::sync::Arc<BodyBridge>,
    chunk: std::io::Cursor<Vec<u8>>,
}

impl io::Read for BodyReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.chunk.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            let Some(chunk) = self.bridge.pop_blocking() else {
                return Ok(0);
            };
            self.chunk = std::io::Cursor::new(chunk);
        }
    }
}
