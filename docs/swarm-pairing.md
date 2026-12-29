# Pair a LAN worker

Pairing connects running Bamboo instances. Settings → Clusters also keeps the
existing SSH deployment flow for managed machines. Pairing does not register
an SSH node or change a node's deployment credentials.

## Before joining

Use a trusted private IPv4 network. The two machines need direct TCP access
to the selected Host address on two dynamically allocated ports for enrollment
and the scoped broker. Discovery additionally uses mDNS on the selected
interface. No public directory or account is required for pairing. A model
provider may still need internet access.

Start Bamboo on both machines. Open each machine's own settings locally.
If access protection is enabled, authenticate first. On the Worker, configure
its local SubAgent model or a default chat model and prepare a dedicated,
clean Git checkout. For work to run, the Host and Worker must have the same
commit, workspace-relative path and file contents. Use a full checkout without
local edits. Bamboo checks the environment again for every assignment.

**Only pair with a Host you trust.** The Worker runs under your OS account.
The working directory and Bamboo tool permissions do not provide an OS sandbox.
The Host receives task output and handles interactive approvals. Worker model
calls use the Worker's own provider account. Joining does not send that
account's credentials or the checkout path to the Host.

## Invite and approve one Worker

1. In Host settings, choose the private interface and a cluster name. Create
   an invitation. One Host instance has one active paired cluster at a time.
2. On the Worker, either paste the complete invitation link, including its
   fragment, or discover the Host on the LAN. For discovery, enable
   advertising when creating the invitation and copy the displayed fingerprint
   from the Host separately. Discovery returns only addresses and ports.
3. Choose a unique label, the dedicated checkout and the exact permitted mode.
   Start with Plan for read-only work. Bypass requires separate consent on the
   Worker. A broader mode is never selected automatically to fill an idle slot.
4. Read the six digits from the Worker. On the Host, confirm the expected
   request, label and mode, then enter those digits including leading zeros.
   A wrong code consumes the invitation. A link expires after five minutes.
5. Wait for the Worker to report connected and the Host to show it online.
   Generate a new invitation for each additional Worker. A Host may also run
   a local Worker in a separate checkout.

The link is a Bamboo invitation for the Join field. It is not a web URL.
The link authenticates the ephemeral pairing certificate. Each side derives
the same confirmation code from its TLS connection. Only a local Host owner
can issue a scoped grant. The scoped broker uses WSS and a separate certificate.

## Verify dispatch and stop

In a non-project chat at the matching checkout, ask the Host to assign
independent tasks simultaneously to `swarm-01` and `swarm-02`. For example,
ask each role to run the repository's existing read-only tests and report the
test count. Select a session permission mode matching the Workers. Inspect the
placement decision, the two Child runs and their returned results. A connected
Worker may still be ineligible because of its permissions or workspace.
The cluster offers four role names through `swarm-04`, one slot per Worker and
up to 16 enrollments over a Host session. The Host's normal concurrency limits
still apply. Roles already bound in persistent configuration cannot be replaced.

Cancel closes an invitation. Revoke removes one enrolled Worker. Leave on the
Worker stops its local executor. Stop on the Host ends the whole paired
cluster. Lost connections require a new invitation. Revoke offline members
before reusing their labels. Temporary credentials expire after 24 hours or
when the Host exits. Reopening Bamboo requires pairing again. Previously
paired roles stay reserved until process restart so that missing Workers
cannot silently redirect remote work to the Host.

If discovery returns no results, check multicast support and use the direct
link. If a Worker cannot join, verify that both installations support pairing,
the selected interface is reachable, the local provider is configured and
the checkout is clean. A subnet boundary or client isolation may block direct
traffic even when an invitation was copied successfully.
