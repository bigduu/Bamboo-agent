//! Run history and related sessions share the session opening lifecycle.
use super::*;

pub(crate) type ScheduleRunsContent = ScheduleRows<ScheduleRunView>;
pub(crate) type ScheduleSessionsContent = ScheduleRows<SessionSummary>;

pub(crate) enum ScheduleRows<T> {
    Loading,
    Loaded(Vec<T>),
    Failed(String),
}

impl<T> ScheduleRows<T> {
    fn get(&self, index: usize) -> Option<&T> {
        match self {
            Self::Loaded(rows) => rows.get(index),
            _ => None,
        }
    }

    fn navigate(&self, action: Option<ActionId>, page: usize, selected: &mut usize) -> bool {
        let Some(distance) = navigation_delta(action, page as isize) else {
            return false;
        };
        let Self::Loaded(rows) = self else {
            return false;
        };
        let next = selected
            .saturating_add_signed(distance)
            .min(rows.len().saturating_sub(1));
        let changed = next != *selected;
        *selected = next;
        changed
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ScheduleRunCancelState {
    Sending,
    Requested,
    Failed(String),
}

pub(crate) struct ScheduleRunsPane {
    pub(super) schedule_id: String,
    pub(super) request_id: u64,
    pub name: String,
    pub selected: usize,
    pub rows_per_page: Cell<usize>,
    pub content: ScheduleRunsContent,
    pub session_open_error: Option<&'static str>,
    pub(crate) cancellations: HashMap<String, ScheduleRunCancelState>,
    pub(crate) refreshing: bool,
    pub(crate) refresh_error: Option<String>,
}

impl ScheduleRunsPane {
    pub(crate) fn new(schedule_id: String, name: String, request_id: u64) -> Self {
        Self {
            schedule_id,
            request_id,
            name,
            selected: 0,
            rows_per_page: Cell::new(1),
            content: ScheduleRunsContent::Loading,
            session_open_error: None,
            cancellations: HashMap::new(),
            refreshing: false,
            refresh_error: None,
        }
    }

    pub(super) fn selected_run(&self) -> Option<&ScheduleRunView> {
        self.content.get(self.selected)
    }

    pub(crate) fn selected_session_id(&self) -> Option<&str> {
        self.selected_run()?
            .session_id
            .as_deref()
            .filter(|id| !id.trim().is_empty())
    }

    pub(crate) fn selected_run_can_request_cancel(&self) -> bool {
        self.selected_run().is_some_and(|run| {
            run.status == "running"
                && run.workflow_run_id.is_none()
                && self.selected_session_id().is_some()
                && !matches!(
                    self.cancellations.get(&run.run_id),
                    Some(ScheduleRunCancelState::Sending | ScheduleRunCancelState::Requested)
                )
        })
    }

    pub(crate) fn selected_cancel_state(&self) -> Option<&ScheduleRunCancelState> {
        self.cancellations.get(&self.selected_run()?.run_id)
    }

    pub(super) fn install_refreshed_runs(&mut self, mut runs: Vec<ScheduleRunView>) {
        let selected = self
            .selected_run()
            .map(|run| (run.run_id.as_str(), run.session_id.as_deref()));
        if let ScheduleRunsContent::Loaded(previous) = &self.content {
            // A History GET sampled before cancellation can finish after the
            // exact POST receipt. Keep any terminal outcome already observed.
            let terminal: HashMap<_, _> = previous
                .iter()
                .filter(|run| run.is_terminal())
                .map(|run| (run.run_id.as_str(), run))
                .collect();
            for run in &mut runs {
                if let Some(previous) = terminal
                    .get(run.run_id.as_str())
                    .copied()
                    .filter(|_| !run.is_terminal())
                {
                    *run = previous.clone();
                }
            }
        }
        let selection = selected
            .and_then(|(run_id, _)| runs.iter().position(|run| run.run_id == run_id))
            .unwrap_or_else(|| self.selected.min(runs.len().saturating_sub(1)));
        let new_selected = runs
            .get(selection)
            .map(|run| (run.run_id.as_str(), run.session_id.as_deref()));
        if new_selected != selected {
            self.session_open_error = None;
        }
        self.selected = selection;
        self.cancellations.retain(|run_id, _| {
            runs.iter()
                .any(|run| &run.run_id == run_id && !run.is_terminal())
        });
        self.content = ScheduleRunsContent::Loaded(runs);
    }

    pub(super) fn finish_cancellation(
        &mut self,
        run_id: String,
        result: Result<CancelScheduleRunOutcome, String>,
    ) {
        if self.cancellations.get(&run_id) != Some(&ScheduleRunCancelState::Sending) {
            return;
        }
        let next = match result {
            Ok(CancelScheduleRunOutcome::Requested) => ScheduleRunCancelState::Requested,
            Ok(CancelScheduleRunOutcome::Terminal(run))
                if run.run_id == run_id && run.is_terminal() =>
            {
                if let ScheduleRunsContent::Loaded(runs) = &mut self.content {
                    if let Some(current) = runs
                        .iter_mut()
                        .find(|item| item.run_id == run_id && !item.is_terminal())
                    {
                        *current = run;
                    }
                }
                self.cancellations.remove(&run_id);
                return;
            }
            Ok(CancelScheduleRunOutcome::Terminal(_)) => {
                ScheduleRunCancelState::Failed("Invalid schedule cancellation response".into())
            }
            Err(error) => ScheduleRunCancelState::Failed(error),
        };
        self.cancellations.insert(run_id, next);
    }
}

pub(crate) struct ScheduleSessionsPane {
    pub(super) schedule_id: String,
    pub(super) request_id: u64,
    pub(crate) name: String,
    pub(crate) selected: usize,
    pub(crate) rows_per_page: Cell<usize>,
    pub(crate) content: ScheduleSessionsContent,
    pub(crate) session_open_error: Option<&'static str>,
}

impl ScheduleSessionsPane {
    pub(crate) fn new(schedule_id: String, name: String, request_id: u64) -> Self {
        Self {
            schedule_id,
            request_id,
            name,
            selected: 0,
            rows_per_page: Cell::new(1),
            content: ScheduleSessionsContent::Loading,
            session_open_error: None,
        }
    }

    pub(crate) fn selected_session(&self) -> Option<&SessionSummary> {
        self.content.get(self.selected)
    }
}

pub(super) enum ScheduleSessionOpenOrigin {
    Run { request_id: u64, run_id: String },
    SessionList { request_id: u64 },
}

impl App {
    pub(super) fn open_schedule_runs(&mut self) {
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let schedule_id = schedule.id.clone();
        let name = schedule.name.as_deref().unwrap_or("(unnamed)").to_owned();
        self.close_schedule_sessions();
        self.schedule_runs_request_id = self.schedule_runs_request_id.wrapping_add(1);
        let request_id = self.schedule_runs_request_id;
        self.cancel_schedule_run_session_open();
        self.schedule_runs = Some(ScheduleRunsPane::new(schedule_id.clone(), name, request_id));
        Self::load_schedule_runs(self.client.clone(), tx, schedule_id, request_id);
    }

    fn load_schedule_runs(
        client: BambooClient,
        tx: mpsc::UnboundedSender<AppEvent>,
        schedule_id: String,
        request_id: u64,
    ) {
        tokio::spawn(async move {
            let result = client
                .list_schedule_runs(&schedule_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleRunsLoaded {
                request_id,
                schedule_id,
                result,
            });
        });
    }

    fn refresh_schedule_runs(&mut self) {
        let (Some(pane), Some(tx)) = (self.schedule_runs.as_mut(), self.event_tx.clone()) else {
            return;
        };
        // Initial load and refresh share one history request in this pane.
        if pane.refreshing || matches!(pane.content, ScheduleRunsContent::Loading) {
            return;
        }
        pane.refreshing = true;
        pane.refresh_error = None;
        Self::load_schedule_runs(
            self.client.clone(),
            tx,
            pane.schedule_id.clone(),
            pane.request_id,
        );
    }

    fn request_schedule_run_cancel(&mut self) {
        let (Some(pane), Some(tx)) = (self.schedule_runs.as_mut(), self.event_tx.clone()) else {
            return;
        };
        let Some(run) = pane
            .selected_run()
            .filter(|_| pane.selected_run_can_request_cancel())
        else {
            return;
        };
        let run_id = run.run_id.clone();
        let schedule_id = pane.schedule_id.clone();
        let request_id = pane.request_id;
        pane.cancellations
            .insert(run_id.clone(), ScheduleRunCancelState::Sending);
        let client = self.client.clone();
        tokio::spawn(async move {
            let result = client
                .cancel_schedule_run(&schedule_id, &run_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleRunCancellationFinished {
                request_id,
                schedule_id,
                run_id,
                result,
            });
        });
    }

    pub(super) fn schedule_session_open_is_current(
        &self,
        origin: &ScheduleSessionOpenOrigin,
        session_id: &str,
    ) -> bool {
        match origin {
            ScheduleSessionOpenOrigin::Run { request_id, run_id } => {
                self.schedule_runs.as_ref().is_some_and(|pane| {
                    pane.request_id == *request_id
                        && pane.selected_run().is_some_and(|run| run.run_id == *run_id)
                        && pane.selected_session_id() == Some(session_id)
                })
            }
            ScheduleSessionOpenOrigin::SessionList { request_id } => {
                self.schedule_sessions.as_ref().is_some_and(|pane| {
                    pane.request_id == *request_id
                        && pane
                            .selected_session()
                            .is_some_and(|session| session.id == session_id)
                })
            }
        }
    }

    fn active_schedule_session_open(&self) -> Option<&ScheduleSessionOpenOrigin> {
        self.opening_schedule_session
            .as_ref()
            .zip(self.opening_session_id.as_deref())
            .filter(|(origin, id)| self.schedule_session_open_is_current(origin, id))
            .map(|(origin, _)| origin)
    }

    pub(crate) fn schedule_run_session_is_opening(&self) -> bool {
        matches!(
            self.active_schedule_session_open(),
            Some(ScheduleSessionOpenOrigin::Run { .. })
        )
    }

    pub(super) fn cancel_schedule_run_session_open(&mut self) {
        if matches!(
            self.opening_schedule_session,
            Some(ScheduleSessionOpenOrigin::Run { .. })
        ) {
            self.cancel_opening_session();
        }
    }

    fn open_schedule_run_session(&mut self) {
        if self.schedule_run_session_is_opening() {
            return;
        }
        let Some(pane) = self.schedule_runs.as_mut() else {
            return;
        };
        let Some((run, session_id)) = pane.selected_run().zip(pane.selected_session_id()) else {
            return;
        };
        let origin = ScheduleSessionOpenOrigin::Run {
            request_id: pane.request_id,
            run_id: run.run_id.clone(),
        };
        let session_id = session_id.to_owned();
        pane.session_open_error = None;
        self.resume_session_from(session_id, Some(origin));
    }

    pub(super) fn handle_schedule_runs_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleRuns, key);
        let Some(pane) = self.schedule_runs.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => {
                self.cancel_schedule_run_session_open();
                self.schedule_runs = None;
            }
            Some(ActionId::Activate) => self.open_schedule_run_session(),
            Some(ActionId::CancelScheduledRun) => self.request_schedule_run_cancel(),
            Some(ActionId::Refresh) => self.refresh_schedule_runs(),
            _ => {
                if pane
                    .content
                    .navigate(action, pane.rows_per_page.get(), &mut pane.selected)
                {
                    pane.session_open_error = None;
                    self.cancel_schedule_run_session_open();
                }
            }
        }
    }

    pub(super) fn open_schedule_sessions(&mut self) {
        let (Some(schedule), Some(tx)) = (
            self.schedules.schedules.get(self.schedules.selected),
            self.event_tx.clone(),
        ) else {
            return;
        };
        let schedule_id = schedule.id.clone();
        let name = schedule.name.as_deref().unwrap_or("(unnamed)").to_owned();
        self.cancel_schedule_run_session_open();
        self.schedule_runs = None;
        self.close_schedule_sessions();
        self.schedule_sessions_request_id = self.schedule_sessions_request_id.wrapping_add(1);
        let request_id = self.schedule_sessions_request_id;
        self.schedule_sessions = Some(ScheduleSessionsPane::new(
            schedule_id.clone(),
            name,
            request_id,
        ));

        let client = self.client.clone();
        self.schedule_sessions_task = Some(tokio::spawn(async move {
            let result = client
                .list_schedule_sessions(&schedule_id)
                .await
                .map_err(|error| error.to_string());
            let _ = tx.send(AppEvent::ScheduleSessionsLoaded {
                request_id,
                schedule_id,
                result,
            });
        }));
    }

    pub(crate) fn schedule_session_is_opening(&self) -> bool {
        matches!(
            self.active_schedule_session_open(),
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        )
    }

    fn cancel_schedule_session_list_open(&mut self) {
        if matches!(
            self.opening_schedule_session,
            Some(ScheduleSessionOpenOrigin::SessionList { .. })
        ) {
            self.cancel_opening_session();
        }
    }

    pub(super) fn close_schedule_sessions(&mut self) {
        self.cancel_schedule_session_list_open();
        if let Some(task) = self.schedule_sessions_task.take() {
            task.abort();
        }
        self.schedule_sessions = None;
    }

    fn open_selected_schedule_session(&mut self) {
        if self.schedule_session_is_opening() {
            return;
        }
        let Some(pane) = self.schedule_sessions.as_mut() else {
            return;
        };
        let Some(session) = pane.selected_session() else {
            return;
        };
        let session_id = session.id.clone();
        let origin = ScheduleSessionOpenOrigin::SessionList {
            request_id: pane.request_id,
        };
        pane.session_open_error = None;
        self.resume_session_from(session_id, Some(origin));
    }

    pub(super) fn handle_schedule_sessions_key(&mut self, key: KeyEvent) {
        let action = self.resolve_context_action(ActionContext::ScheduleSessions, key);
        let Some(pane) = self.schedule_sessions.as_mut() else {
            return;
        };
        match action {
            Some(ActionId::Cancel) => self.close_schedule_sessions(),
            Some(ActionId::Activate) => self.open_selected_schedule_session(),

            _ => {
                if pane
                    .content
                    .navigate(action, pane.rows_per_page.get(), &mut pane.selected)
                {
                    pane.session_open_error = None;
                    self.cancel_schedule_session_list_open();
                }
            }
        }
    }
}
