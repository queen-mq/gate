# Gate release notes

## Unreleased

Gate adds an OpenAI/Gemini configuration assistant, guided target setup and traffic
insights to help configure rules, observe demand before choosing limits, and
investigate delivery delays.

### Console and target setup

- **AI configuration agent.** Open the chat from the navbar without leaving the
  current page. Closing the panel preserves your conversation and draft.
  Describe a new target in a conversation with
  OpenAI or Gemini, clarify missing requirements, and refine a draft with visible
  assumptions. Gate validates proposed configurations and offers one repair
  attempt. Review the result in the existing form or JSON editor before saving;
  the agent cannot change running configurations.
- **Adaptive configuration prompt.** Complete simple requests produce a minimal
  draft; complex topologies receive focused questions about queues, scopes, cost
  units, shared limits, smoothing and priorities. Four validated examples include
  an Airbnb-like flow with three inputs, shared IP ceilings and an audit copy.
  Example quotas are fictional. Refinements preserve existing choices, and repairs
  must ask before changing requirements to satisfy validation.
- **Guided rule editor.** Switch between a form and JSON while keeping the same
  draft. Configure queues, budgets, costs and paths with field validation.
- **New target wizard.** Create a target through identity, queue configuration,
  limits or observation settings, and a final review. Start from a global,
  per-account, per-operation or shared-budget template. Example allowances are
  marked as assumptions and remain editable.
- **Cloning.** Copy a graph's rules and paths into a new draft. The clone starts
  with a new identity and Watch timer, uses its own ingress queues, and requires
  outgoing queue names. Shared budget keys are preserved for review.
- **Integration guide.** After creation, see the resolved queue names and worker
  consumer group, with JavaScript producer and consumer examples and an HTTP
  example when HTTP push is enabled. The guide remains available on the target.

### Admission deadlines

- **A caller that gave up spends no budget.** A push may carry `deadline` (body
  field on the HTTP door) or `_gate.deadline` (payload, own ingress queue): an
  integer, epoch milliseconds, when the caller stops waiting. More than 2 s past
  it, the relay acks the item without charging any budget or forwarding it, and
  counts it as `expired` beside `admitted`. Checked at claim time and after
  every park; carried across hops. No deadline: unchanged. The HTTP door refuses
  a deadline already past (422). See `DESIGN_GATE_V2.md` §6.9.

### Watch and traffic insights

- **Watch mode.** Relay traffic without applying rate limits or ingress load
  shedding while observing demand for two minutes to 30 days. The observation
  timer survives redeclarations and restarts. Its deadline marks the target ready
  for review; limits become active only after an explicit configuration change.
- **Far fewer connections in Watch.** An idle worker holds one connection to
  Queen. A Watch stage used to start one per partition, often 64. It now starts
  at most 4 per replica, and Queen chooses how many partitions each claim takes.
  A claim still moves in one transaction, and each partition keeps its name and
  order. If Queen refuses a claim, Gate separates the partition responsible so
  the others are not held up. The new `splits` stage counter shows how often.
  Graphs with limits are unchanged.
- **Limit simulation.** Replay Watch samples against a candidate global allowance
  and estimate delayed items, peak and remaining backlog, and drain time without
  new arrivals. Previewing a limit leaves the running configuration unchanged.
  This first version supports one path with a full share and a fixed item cost;
  scoped, operation-specific, shared and multiple-path policies are outside the
  simulation's scope.
- **Traffic diagnostics.** Identify broker availability problems, stopped relays,
  repeated cursor failures, active provider backoff, budget refusals and work
  waiting for consumers. Findings include a suggested next check and a link to
  the relevant node or outgoing queue in the topology. Duration is measured from
  first detection on the responding replica.
- **Traffic history.** View incoming estimates, relayed items, relay and worker
  backlog, and the age of the oldest pending message over 15 minutes, 1 hour,
  6 hours or 24 hours. Configuration changes appear as chart annotations.
  Unavailable measurements remain gaps instead of appearing as zero traffic.
- **Recording improvements.** Persisted Watch samples combine contributions from
  multiple replicas without double-counting retries. Minute history records idle
  periods explicitly, and counter checkpoints distinguish restarted relays.

### Upgrade notes

- Select `GATE_AI_PROVIDER=openai` (default) or `gemini`. OpenAI uses
  `GATE_OPENAI_API_KEY` or `OPENAI_API_KEY`; Gemini uses `GATE_GEMINI_API_KEY`,
  `GEMINI_API_KEY` or `GOOGLE_API_KEY`. `GATE_AI_MODEL` defaults to `gpt-5.6-luna`
  for OpenAI and `gemini-3.8-flash` for Gemini; `gemini-3.6-flash` is also
  selectable. Without the selected provider's key, the UI shows setup guidance.
  Public chat access is restricted to administrators. Both adapters have bounded
  retries, redact provider errors and validate drafts before review. OpenAI uses
  Responses with `store: false`; Gemini uses native `generateContent` requests.
- Gate-owned ingress and interior queues now enable 2-day retention for messages
  already passed by every consumer group. Pending work has no age limit. The
  policy is applied during graph provisioning and restoration. An existing egress
  queue with retention switched off gets the same 2-day bound and no other change;
  an egress retention the application configured is kept, and application-owned
  ingress queues are never configured.
- **History moved from PostgreSQL to the broker's kv.** Gate now needs only its
  broker: roll-ups, refusals, Watch samples, queue samples and configuration
  markers are keys under `hist:` in `GATE_KV_NAMESPACE`, and history is on
  without any setting (`GATE_HISTORY=off` switches it off). `PG_HOST`,
  `PG_PORT`, `PG_DATABASE`, `PG_USER` and `PG_PASSWORD` are no longer read;
  remove them, and the chart's `pg` values, when convenient. What schema `gate`
  holds is not carried over and can be dropped: the console starts with an
  empty history, and a Watch that is running loses the minutes recorded before
  the upgrade.
- History is kept for less time, each key expiring on its own: roll-ups, queue
  samples and configuration markers for 25 hours (the console reads one day
  back), roll-ups of a target in Watch for 45 days, Watch samples and refusals
  for 7 days. Refusals are the newest 250 per replica. A queue sample whose
  per-partition positions pass 4 KiB is kept without them, and that node's
  incoming estimate is shown as unknown.
- A Watch stage runs at most 4 workers per replica unless its node sets
  `concurrency` or the deployment sets `GATE_STAGE_CONCURRENCY`. To use more
  workers, set `concurrency` on the node: this needs no higher graph version.
- On Kubernetes, with a ClusterIP Service in front of Queen, set
  `GATE_QUEEN_RESOLVE_ONCE=on`. Gate then looks up Queen's name once, at
  startup, instead of for every new connection. Otherwise, if DNS is slow
  during a burst, Gate can send thousands of lookups and open over a thousand
  connections just after it. Gate checks the name again every minute. If Queen
  no longer answers at the saved address and is healthy at a new one, Gate
  exits so that Kubernetes starts it again with the new address. The setting is
  off by default, because something has to start Gate again. Leave it off where
  Queen's address often changes, such as with Docker Compose or a headless
  Service.
- Gate uses the Queen Rust client 2.12.0 (it used 2.7.0). If a stage's handler
  panics, the client now fails only that batch's messages and the stage goes on.
  Before, the panic left the batch's lease renewed every few seconds until Gate
  restarted, so its partition stayed claimed and nothing in it moved. Message
  headers are still not carried across a relay, as before.
- Queue history requires counters, enabled automatically by Watch and wizard
  templates.
- Upgrade every Gate replica before declaring Watch targets. Older builds reject
  the new `watch` field. Changing between Watch and enforcement requires a higher
  graph version; the guided editor handles that increment. Unchanged routing
  retains the same queues and consumer groups.
- Simulations use samples recorded every second and cover up to the last 24 hours
  of an observation. They start with an empty queue and cannot reconstruct bursts
  within a second, delays already present during Watch, or older minute-only
  history. Samples are flushed every ten seconds; a crash can lose unflushed
  data, and known recording gaps are shown in the preview.
- Incoming traffic is estimated from consumer positions for nodes with a single
  ingress path. Retention and cursor changes can affect it. Message age is shown
  only when the relevant broker timestamps are available.
- Fine Watch samples, queue snapshots and configuration annotations are retained
  for 31 days. Minute rollups retain their existing 90-day history.

### Validation

- 336 Rust tests passed, including 70 integration tests against Queen 2.11.0.
- Watch claims over several partitions are tested against Queen for exactly-once
  delivery, order within each partition, fan-out, an item that can never pass, a
  duplicate and a lost reply. Unit tests cover when a refused claim is split.
- Queen integration tests verify the 2-day retention settings on creation and
  redeclaration, the bound on an egress without retention, and that every other
  application-owned queue setting is preserved.
- The AI addition passes 98 server library tests, including 15 AI tests with
  mock OpenAI and Gemini servers covering provider selection, credentials,
  conversation mapping, validation, repair, error handling and write isolation.
  Both adapters preserve complex graphs with multiple paths, fan-out, shared
  budgets, operation-scoped limits and payload-based costs.
  The prompt's four reference documents also pass Gate validation, with checks on
  effective windows, weighted units, capacity shares and routing. These checks
  validate examples and adapters, not a live model's interpretation of requirements.
- 32 UI tests passed, along with frontend and backend builds and Clippy checks.
- Browser checks covered creation from a template, cloning, integration examples,
  simulation, diagnosis links, history charts and the mobile layout.
- AI browser checks use simulated provider responses; a live provider request
  requires a configured server API key.

See the [README](README.md#target-setup-and-operations) for setup instructions and
the read-only diagnostics, timeline and simulation endpoints.
