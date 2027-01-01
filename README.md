# noderunner

The workflow engine for nodestore-based flows — deploys, runs, and
stops workflows, entirely over `nodestore` interfaces.


## Core types

- `WorkflowEngine` (`NewWorkflowEngine()`) — owns the node registry,
  per-workflow run state, node state, the durable inbox, and the run
  journal. Deploy with `DeployWorkflow` / `DeployWorkflowPartial`, stop
  with `StopWorkflow`, fire nodes with `InjectMessage` /
  `FireInjectNode`.
- `NodeExecutor` — the contract every node implements: `ID()`,
  `Type()`, `Execute(ctx, msg)`, `Validate()`. Executors embed
  `nodestore.NodeInterface` so identity/type/Data live on the node
  entity.
- `PortRouter` — optional executor interface: choose which output ports
  a message continues on (switch-node semantics).
- `MessageExpander` — optional executor interface: turn one output into
  a sequence (split-node semantics).
- `Stopper`, `Activator` — lifecycle hooks for nodes holding live
  resources or needing activation on deploy.
- `RegisterNodeType(typeID, NodeFactory)` — uniform registration for
  built-ins and node packs; duplicate typeID is an error. Registration
  carries the editor descriptor served to the admin palette.

## Execution model

- Bounded-inbox model: each node has an incremental queue; traversal
  runs per-message on its own goroutine — nothing preserves order
  between separate injects/emits. FIFO consumers use `deliverSync`.
- Durable by default: every hop persists to the shared store, so any
  runner attached to the same database can claim undelivered work;
  deployed workflows re-activate on restart and drain durable inboxes.
- Request-scoped (ephemeral) traversals: request-style triggers
  (httpTrigger today; the mechanism is trigger-agnostic) stamp their
  payload via `nodebase.StampEphemeralTraversal`. The engine latches
  the scope per traversal — on the traversal context AND re-stamped on
  every offered clone — so it survives nodes that rebuild their output
  message. Inside an ephemeral traversal only durable-default node
  types (queue, checkpoint, delay, wait, db, exec, file, fsOut,
  mailOut, mqttOut, notify, tcpOut, udpOut, websocketOut — see
  `nodebase.TypeDurableDefault`) still persist their inbox hop; every
  other hop stays memory-only. A paused workflow rejects ephemeral
  deliveries fast (the HTTP client is gone) instead of queueing them.
- Per-node durability override: node `data.durability` accepts
  `inherit` (default), `durable`, `ephemeral` — resolved by
  `nodebase.NodeInboxDurable`, surfaced in the editor modal through
  the shared schema injection (`nodebase.WithDurabilitySchema`). An
  explicit `ephemeral` on a durable-default type logs a warning.
- Pending HTTP responses are tracked by message ID
  (`ResolveResponse` / `DiscardPending`); fire-and-forget injects must
  discard, and event-node messages must preserve the original msgId.

## Relationship to nodes

The built-in node executors live in the separate `nodebase` package —
they are engine-agnostic, written against the `NodeHost` contract
they define. `WorkflowEngine` implements `NodeHost`: it passes itself
to node factories and hosts any pack built on the same contract.
Dependency direction: `noderunner → nodebase → nodestore`.

## Contents

- Engine core, leases, deploy diffing/observation
- Inbox, durable queues, run journal (execution log)
- Node-type registry (`RegisterNodeType`) and the `NodeHost`
  implementation backing executor runtime seams
- Component/child-flow composition, context and credential persistence
- Filesystem abstractions (local/ftp/sftp) and inbound HTTP routing

## Filesystem access policy

Local filesystem nodes fail closed by default. `FileRoot` confines them to a directory; `FileAccess = nodebase.FileAccessUnrestricted` is the explicit dangerous opt-in to legacy Node-RED-style unrestricted access.

## Rules

- Executors never resolve engine state inside `Stop()` (deadlock —
  `StopWorkflow` holds the run mutex); resolve eagerly in `Execute` and
  cache the state pointer on the executor shell.
- Imports `nodestore` only — never `nodeadmin`.
