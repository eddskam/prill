//! Background expansion: turns a recorded run into one task per sample per
//! model, a page of samples at a time.
//!
//! Each page's tasks and the progress marker (samples done, next cursor) are
//! written in one transaction, so a crash loses at most the page in flight
//! and expansion resumes from the saved cursor on restart.

use std::sync::Arc;
use std::time::Duration;

use prill_common::id;
use prill_common::telemetry::{self, TracedChannel};
use prill_evalkit::template::{self, SampleFields};
use prill_proto::catalog::v1 as cat;
use prill_proto::catalog::v1::catalog_service_client::CatalogServiceClient;
use serde_json::{Map, Value};
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::Code;
use tracing::Instrument as _;

use crate::error::{OrchError, Result};
use crate::model::{Caller, Role};
use crate::repo::{self, NewTask, RunRow};

pub struct Expander {
    pub pool: PgPool,
    pub catalog: CatalogServiceClient<TracedChannel>,
    pub page_size: u32,
    pub poll_interval: Duration,
    /// Rung by CreateRun.
    pub wakeup: Arc<Notify>,
    /// Rung after each saved page, so the relay publishes without delay.
    pub relay_wakeup: Arc<Notify>,
    /// Stop after this many pages and leave the run half-expanded, as a
    /// crash would. Only tests set it; `None` in production.
    pub max_pages: Option<usize>,
}

impl Expander {
    pub async fn run(self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            match repo::claim_run_to_expand(&self.pool).await {
                Ok(Some(run)) => {
                    let run_id = run.id;
                    let span = tracing::info_span!(
                        "expand run",
                        prill.run_id = %run_id,
                        trace_id = tracing::field::Empty,
                    );
                    if let Some(tp) = &run.trace_parent {
                        telemetry::set_parent(&span, tp);
                    }
                    if let Err(e) = self.expand(run, &shutdown).instrument(span).await {
                        tracing::warn!(%run_id, error = %e, "expansion interrupted; will resume");
                        pause(&shutdown, Duration::from_secs(1)).await;
                    }
                }
                Ok(None) => {
                    tokio::select! {
                        () = shutdown.cancelled() => {}
                        () = self.wakeup.notified() => {}
                        () = tokio::time::sleep(self.poll_interval) => {}
                    }
                }
                Err(e) => {
                    tracing::error!(error = %e, "could not claim a run to expand");
                    pause(&shutdown, Duration::from_secs(1)).await;
                }
            }
        }
    }

    /// Expands one run from wherever it stopped. `Err` means "try again
    /// later" (database or Catalog unavailable); runs that can never expand
    /// are marked failed instead.
    pub async fn expand(&self, run: RunRow, shutdown: &CancellationToken) -> Result<()> {
        // The last page was saved but the run wasn't marked as expanded yet.
        if run.expanded_samples > 0 && run.expansion_cursor.is_none() {
            repo::finish_expansion(&self.pool, run.id).await?;
            return Ok(());
        }
        let caller =
            Caller { user_id: run.owner_id, role: Role::parse(&run.owner_role), expires_at: run.expires_at }
                .to_proto();
        let models = repo::run_models(&self.pool, run.id).await?;
        let mut cursor = run.expansion_cursor.clone().unwrap_or_default();
        let mut done = run.expanded_samples;
        let mut pages = 0;

        while !shutdown.is_cancelled() {
            let page = match self
                .catalog
                .clone()
                .list_samples(cat::ListSamplesRequest {
                    caller: Some(caller.clone()),
                    dataset_version_id: run.dataset_version_id.to_string(),
                    page: Some(cat::PageRequest { limit: self.page_size, cursor: cursor.clone() }),
                })
                .await
            {
                Ok(page) => page.into_inner(),
                Err(s)
                    if matches!(
                        s.code(),
                        Code::NotFound | Code::PermissionDenied | Code::InvalidArgument
                    ) =>
                {
                    let reason = format!("dataset can no longer be read: {}", s.message());
                    tracing::warn!(run_id = %run.id, %reason, "run failed");
                    repo::fail_run(&self.pool, run.id, &reason).await?;
                    return Ok(());
                }
                Err(s) => return Err(OrchError::Catalog(s)),
            };

            let mut tasks = Vec::with_capacity(page.samples.len() * models.len());
            for s in &page.samples {
                let sample_id = id::parse_id("sample.id", &s.id)?;
                let metadata: Map<String, Value> = match serde_json::from_str(&s.metadata_json) {
                    Ok(Value::Object(m)) => m,
                    _ => Map::new(),
                };
                let prompt = template::render(
                    &run.prompt_template,
                    &SampleFields { input: &s.input, expected: s.expected.as_deref(), metadata: &metadata },
                );
                for m in &models {
                    tasks.push(NewTask {
                        id: id::new_id(),
                        provider_model_id: m.provider_model_id,
                        sample_id,
                        sample_ordinal: i32::try_from(s.ordinal).unwrap_or(i32::MAX),
                        prompt: prompt.clone(),
                        expected: s.expected.clone(),
                    });
                }
            }

            let page_len = i32::try_from(page.samples.len()).unwrap_or(i32::MAX);
            let next = (!page.next_cursor.is_empty()).then_some(page.next_cursor);
            let saved = repo::append_expansion_page(
                &self.pool,
                run.id,
                done,
                done + page_len,
                next.as_deref(),
                &tasks,
            )
            .await?;
            if !saved {
                tracing::info!(run_id = %run.id, "run is no longer ours to expand (cancelled, or expanded elsewhere); leaving it");
                pause(shutdown, self.poll_interval).await;
                return Ok(());
            }
            self.relay_wakeup.notify_one();
            done += page_len;
            pages += 1;
            match next {
                Some(_) if self.max_pages.is_some_and(|max| pages >= max) => return Ok(()),
                Some(c) => cursor = c,
                None => {
                    repo::finish_expansion(&self.pool, run.id).await?;
                    tracing::info!(run_id = %run.id, samples = done, tasks = done * run.model_count, "run expanded");
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

async fn pause(shutdown: &CancellationToken, d: Duration) {
    tokio::select! {
        () = shutdown.cancelled() => {}
        () = tokio::time::sleep(d) => {}
    }
}
