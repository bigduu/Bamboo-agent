use bamboo_tickets::*;
use std::collections::BTreeSet;

pub(super) fn binding() -> ScopeBinding {
    ScopeBinding {
        scope_id: "scope-a".into(),
        supervisor_session_id: "supervisor".into(),
        binding_revision: 7,
    }
}
pub(super) fn authority(principal: Principal) -> Authority {
    Authority::from_verified_host(binding(), principal)
}
pub(super) fn supervisor() -> Authority {
    authority(Principal::Supervisor {
        session_id: "supervisor".into(),
    })
}
pub(super) fn contract(title: &str) -> Contract {
    Contract {
        title: title.into(),
        objective: format!("Deliver {title}"),
        constraints: vec!["Keep the scope".into()],
        acceptance: vec!["Explicit evidence".into()],
        user_acceptance_required: true,
        allowed_tools: BTreeSet::from(["Task".into()]),
    }
}
pub(super) fn command(service: &TicketService, id: &str, operations: Vec<Operation>) -> Command {
    let snapshot = service.published().unwrap().1;
    Command {
        operation_id: id.into(),
        binding: binding(),
        expected_seq: snapshot.seq,
        expected_epoch: snapshot.authority_epoch,
        source: None,
        operations,
    }
}
pub(super) fn execute(
    service: &TicketService,
    authority: &Authority,
    id: &str,
    operations: Vec<Operation>,
) -> OperationReceipt {
    service
        .execute(authority, &command(service, id, operations))
        .unwrap()
}
pub(super) fn create(
    service: &TicketService,
    title: &str,
    dependencies: BTreeSet<String>,
) -> String {
    execute(
        service,
        &supervisor(),
        &format!("create-{title}"),
        vec![
            Operation::Create {
                temp_id: "work".into(),
                kind: TicketKind::Work,
                parent: None,
                contract: contract(title),
                depends_on: dependencies,
            },
            Operation::Ready {
                work_id: "work".into(),
            },
        ],
    )
    .ids["work"]
        .clone()
}
