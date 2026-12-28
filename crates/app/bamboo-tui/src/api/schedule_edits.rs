//! Dedicated, non-retrying PATCH routes. Each edit still checks its own
//! receipt: list defaults can hide fields whose presence a mutation must prove.
use super::{
    schedule_edit_body, schedule_response_code, schedule_time_receipt, types::*,
    validate_schedule_id, BambooClient,
};
use anyhow::{Context, Result};
use reqwest::{Client, Response, StatusCode};
use std::time::Duration;

const INVALID_PERIOD: &str = "Schedule interval must be a positive representable number of seconds";
const INVALID_CRON: &str = "Enter a valid Cron expression";
const INVALID_ONCE: &str = "Enter a future RFC3339 timestamp for Once time";
const INVALID_PROMPT: &str = "Enter a task prompt";

#[derive(Clone, Copy)]
enum Edit {
    Interval,
    Clock(ScheduleClockKind),
    Cron,
    Once,
    Prompt,
}

impl Edit {
    fn route(self) -> (&'static str, &'static str) {
        match self {
            Self::Interval => ("interval", "invalid_schedule_interval"),
            Self::Clock(ScheduleClockKind::Daily) => ("daily-time", "invalid_schedule_daily_time"),
            Self::Clock(ScheduleClockKind::Weekly) => {
                ("weekly-time", "invalid_schedule_weekly_time")
            }
            Self::Clock(ScheduleClockKind::Monthly) => {
                ("monthly-time", "invalid_schedule_monthly_time")
            }
            Self::Cron => ("cron-expression", "invalid_schedule_cron"),
            Self::Once => ("once-at", "invalid_schedule_once_at"),
            Self::Prompt => ("prompt", "invalid_schedule_prompt"),
        }
    }

    fn invalid(self) -> String {
        match self {
            Self::Interval => INVALID_PERIOD.into(),
            Self::Clock(kind) => {
                format!("Enter a {} time in HH:MM or HH:MM:SS format", kind.label())
            }
            Self::Cron => INVALID_CRON.into(),
            Self::Once => INVALID_ONCE.into(),
            Self::Prompt => INVALID_PROMPT.into(),
        }
    }

    async fn send(
        self,
        client: &BambooClient,
        id: &str,
        body: &impl serde::Serialize,
    ) -> Result<Response> {
        let (route, invalid_code) = self.route();
        let url = client.schedule_url(id, &[route])?;
        let subject = match self {
            Self::Interval => "the schedule interval".to_owned(),
            Self::Clock(kind) => format!("{} time", kind.label()),
            Self::Cron => "the Cron expression".to_owned(),
            Self::Once => "Once time".to_owned(),
            Self::Prompt => "the task prompt".to_owned(),
        };
        let unavailable = || anyhow::anyhow!("Could not contact the Host to update {subject}");
        let response = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| unavailable())?
            .patch(url)
            .timeout(Duration::from_secs(30))
            .json(body)
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    anyhow::anyhow!("Timed out contacting the Host to update {subject}")
                } else {
                    unavailable()
                }
            })?;
        let status = response.status();
        let code = match status {
            StatusCode::OK => return Ok(response),
            StatusCode::BAD_REQUEST | StatusCode::CONFLICT | StatusCode::NOT_FOUND => {
                schedule_response_code(response).await
            }
            _ => None,
        };
        match (status, code.as_deref()) {
            (StatusCode::BAD_REQUEST, Some(code)) if code == invalid_code => {
                anyhow::bail!("{}", self.invalid())
            }
            (StatusCode::NOT_FOUND, Some("schedule_not_found")) => {
                anyhow::bail!("Schedule no longer exists")
            }
            (StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED, _) => {
                let edit_label = match self {
                    Self::Interval => "the interval",
                    Self::Cron => "a Cron expression",
                    _ => &subject,
                };
                anyhow::bail!("Editing {edit_label} requires a newer Host");
            }
            (StatusCode::CONFLICT, Some("schedule_trigger_changed")) => match self {
                Self::Interval => anyhow::bail!("Schedule is no longer an Interval schedule"),
                Self::Clock(kind) => {
                    anyhow::bail!("Schedule is no longer a {} schedule", kind.label())
                }
                Self::Once => anyhow::bail!("Schedule is no longer a Once schedule"),
                Self::Cron => anyhow::bail!("Schedule is no longer an editable Cron Task schedule"),
                Self::Prompt => {}
            },
            (StatusCode::CONFLICT, Some("schedule_no_future_occurrence"))
                if !matches!(self, Self::Prompt) =>
            {
                anyhow::bail!("Schedule has no future occurrence")
            }
            (StatusCode::CONFLICT, Some("schedule_prompt_changed"))
                if matches!(self, Self::Prompt) =>
            {
                anyhow::bail!("Schedule task prompt can no longer be edited")
            }
            (StatusCode::CONFLICT, Some("schedule_once_not_pending"))
                if matches!(self, Self::Once) =>
            {
                anyhow::bail!("Once schedule no longer has a pending occurrence")
            }
            _ => {}
        }
        let field = match self {
            Self::Interval => "schedule interval",
            Self::Prompt => "task prompt",
            _ => &subject,
        };
        anyhow::bail!("Could not update {field} (HTTP {})", status.as_u16())
    }
}

impl BambooClient {
    pub(crate) async fn update_schedule_interval(
        &self,
        schedule_id: &str,
        every_seconds: u64,
    ) -> Result<Schedule> {
        validate_schedule_id(schedule_id)?;
        anyhow::ensure!(
            is_valid_schedule_interval(every_seconds),
            "{INVALID_PERIOD}"
        );
        let response = Edit::Interval
            .send(
                self,
                schedule_id,
                &serde_json::json!({ "every_seconds": every_seconds }),
            )
            .await?;
        let body = schedule_edit_body(response, "Schedule interval", "schedule interval").await?;
        let view: ScheduleView = serde_json::from_slice(&body)
            .map_err(|_| anyhow::anyhow!("Invalid schedule interval response"))?;
        let schedule = Schedule::from_view(view);
        anyhow::ensure!(
            schedule.id == schedule_id && schedule.interval_seconds == Some(every_seconds),
            "Schedule interval response does not match the request"
        );
        Ok(schedule)
    }

    pub(crate) async fn update_schedule_clock_time(
        &self,
        schedule_id: &str,
        kind: ScheduleClockKind,
        time: ScheduleClockTime,
    ) -> Result<Schedule> {
        let label = kind.label();
        validate_schedule_id(schedule_id)?;
        anyhow::ensure!(
            ScheduleClockTime::new(time.hour, time.minute, time.second).is_some(),
            "{}",
            Edit::Clock(kind).invalid()
        );
        let response = Edit::Clock(kind).send(self, schedule_id, &time).await?;
        let view = schedule_time_receipt(response, label).await?;
        // Canonical mutation replies include seconds. Older list rows may omit them.
        let exact_time = <ScheduleClockTime as serde::Deserialize>::deserialize(&view.trigger).ok()
            == Some(time);
        let schedule = Schedule::from_view(view);
        anyhow::ensure!(
            schedule.id == schedule_id && schedule.clock_time(kind) == Some(time) && exact_time,
            "{label} time response does not match the request"
        );
        Ok(schedule)
    }

    pub(crate) async fn update_schedule_cron_expression(
        &self,
        schedule_id: &str,
        expression: &str,
    ) -> Result<Schedule> {
        #[derive(serde::Deserialize)]
        struct CronExpressionReceipt {
            trigger: ScheduleTriggerReq,
            #[serde(flatten)]
            view: ScheduleView,
        }

        validate_schedule_id(schedule_id)?;
        let expression = expression.trim();
        anyhow::ensure!(!expression.is_empty(), "{INVALID_CRON}");
        let response = Edit::Cron
            .send(
                self,
                schedule_id,
                &serde_json::json!({ "expr": expression }),
            )
            .await?;
        let body = schedule_edit_body(response, "Cron expression", "Cron expression").await?;
        let shape: serde_json::Value = serde_json::from_slice(&body)
            .map_err(|_| anyhow::anyhow!("Invalid Cron expression response"))?;
        // Keep list-row defaults separate from a receipt that will replace the
        // row. An exhausted no-op can omit the next timestamp.
        anyhow::ensure!(
            shape.get("name").is_some_and(serde_json::Value::is_string)
                && shape
                    .get("enabled")
                    .is_some_and(serde_json::Value::is_boolean)
                && shape.get("state").is_some_and(serde_json::Value::is_object)
                && shape
                    .get("run_config")
                    .is_some_and(serde_json::Value::is_object),
            "Invalid Cron expression response"
        );
        // Decode the original bytes with a typed trigger so conflicting
        // known keys cannot be collapsed by the object shape check.
        let CronExpressionReceipt { trigger, mut view } = serde_json::from_slice(&body)
            .map_err(|_| anyhow::anyhow!("Invalid Cron expression response"))?;
        let ScheduleTriggerReq::Cron { expr } = trigger else {
            anyhow::bail!("Cron expression response does not match the request");
        };
        anyhow::ensure!(
            view.id == schedule_id
                && view.run_config.workflow_target.is_none()
                && expr.trim() == expression,
            "Cron expression response does not match the request"
        );
        view.trigger = serde_json::json!({ "type": "cron", "expr": expr });
        Ok(Schedule::from_view(view))
    }

    pub(crate) async fn update_schedule_once_at(
        &self,
        schedule_id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) -> Result<Schedule> {
        validate_schedule_id(schedule_id)?;
        let timestamp = format_schedule_once_at(at).context(INVALID_ONCE)?;
        let response = Edit::Once
            .send(self, schedule_id, &serde_json::json!({ "at": timestamp }))
            .await?;
        let view = schedule_time_receipt(response, "Once").await?;
        let schedule = Schedule::from_view(view);
        anyhow::ensure!(
            schedule.id == schedule_id
                && schedule.once_at == Some(at)
                && schedule.next_run == Some(at),
            "Once time response does not match the request"
        );
        Ok(schedule)
    }

    pub(crate) async fn set_schedule_prompt(
        &self,
        schedule_id: &str,
        task_message: &str,
    ) -> Result<String> {
        #[derive(serde::Deserialize)]
        struct PromptReply {
            id: String,
            run_config: PromptRunConfig,
        }

        #[derive(serde::Deserialize)]
        struct PromptRunConfig {
            task_message: String,
        }

        validate_schedule_id(schedule_id)?;
        anyhow::ensure!(!task_message.trim().is_empty(), "{INVALID_PROMPT}");
        let response = Edit::Prompt
            .send(
                self,
                schedule_id,
                &serde_json::json!({ "task_message": task_message }),
            )
            .await?;
        let reply: PromptReply = response.json().await.map_err(|error| {
            if error.is_timeout() {
                anyhow::anyhow!("Timed out waiting for the task prompt response")
            } else {
                anyhow::anyhow!("Invalid schedule task prompt response")
            }
        })?;
        anyhow::ensure!(
            reply.id == schedule_id && reply.run_config.task_message == task_message,
            "Schedule task prompt response does not match the request"
        );
        Ok(reply.run_config.task_message)
    }
}
