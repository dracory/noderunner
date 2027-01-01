package noderunner

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dracory/nodebase"
)

// ephemeralTestFlow builds inj -> mid -> dbg where mid carries the
// given node data (durability overrides under test).
func ephemeralTestFlow(id string, midType string, midData map[string]interface{}) *Workflow {
	return &Workflow{
		ID:   id,
		Name: id,
		Nodes: []Node{
			{ID: "inj", Type: "junction", Data: map[string]interface{}{}},
			{ID: "mid", Type: midType, Data: midData},
			{ID: "dbg", Type: "debug", Data: map[string]interface{}{}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "inj", Target: "mid"},
			{ID: "e2", Source: "mid", Target: "dbg"},
		},
	}
}

func deployEphemeral(t *testing.T, engine *Engine, workflow *Workflow) {
	t.Helper()
	if _, err := engine.ExecuteWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.ID) })
}

func injectStamped(t *testing.T, engine *Engine, workflowID string, payload interface{}) {
	t.Helper()
	msg := &Message{Payload: payload, Metadata: map[string]interface{}{}}
	nodebase.StampEphemeralTraversal(msg)
	msgID, _, err := engine.InjectMessage(workflowID, "inj", msg)
	if err != nil {
		t.Fatalf("inject failed: %v", err)
	}
	engine.DiscardPending(msgID)
}

// TestEphemeralTraversalWritesNoDurableRows is the core acceptance
// criterion: a request-scoped traversal over pure compute/routing
// nodes performs zero durable inbox writes.
func TestEphemeralTraversalWritesNoDurableRows(t *testing.T) {
	store := NewFakeDurableStore()
	workflow := ephemeralTestFlow("wf-eph-pure", "junction", map[string]interface{}{})

	engine := NewEngine()
	engine.DurableInboxStore = store
	deployEphemeral(t, engine, workflow)

	injectStamped(t, engine, workflow.ID, "hello")

	got := waitForDebugValues(engine, workflow.ID, 1, 3*time.Second)
	if len(got) != 1 {
		t.Fatalf("expected delivery, got %v", got)
	}
	if store.saves != 0 {
		t.Fatalf("ephemeral traversal must not write durable rows, saves=%d", store.saves)
	}
	if n := store.RowCount(workflow.ID); n != 0 {
		t.Fatalf("expected zero durable rows, got %d", n)
	}
}

// TestEphemeralTraversalFunctionRebuild stays ephemeral even when a
// node rebuilds its output message and drops the metadata hint — the
// traversal scope is latched engine-side, never read back from node
// output.
func TestEphemeralTraversalFunctionRebuild(t *testing.T) {
	store := NewFakeDurableStore()
	workflow := ephemeralTestFlow("wf-eph-rebuild", "function", map[string]interface{}{
		"func": "return {payload: 'rebuilt'};",
	})

	engine := NewEngine()
	engine.DurableInboxStore = store
	deployEphemeral(t, engine, workflow)

	injectStamped(t, engine, workflow.ID, "hello")

	got := waitForDebugValues(engine, workflow.ID, 1, 3*time.Second)
	if len(got) != 1 {
		t.Fatalf("expected delivery, got %v", got)
	}
	if store.saves != 0 {
		t.Fatalf("message rebuild must not re-durable the traversal, saves=%d", store.saves)
	}
}

// TestEphemeralTraversalDurableTypePersists covers the mixed webhook
// case: inside an ephemeral traversal a durable-default node type
// (fsOut — terminal external write) still persists its inbox hop while
// the compute hops stay memory-only.
func TestEphemeralTraversalDurableTypePersists(t *testing.T) {
	store := NewFakeDurableStore()
	dir := t.TempDir()
	workflow := &Workflow{
		ID:   "wf-eph-mixed",
		Name: "wf-eph-mixed",
		Nodes: []Node{
			{ID: "inj", Type: "junction", Data: map[string]interface{}{}},
			{ID: "jn", Type: "junction", Data: map[string]interface{}{}},
			{ID: "fo", Type: "fsOut", Data: map[string]interface{}{
				"location": dir, "filename": "out.txt", "createDir": true,
			}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "inj", Target: "jn"},
			{ID: "e2", Source: "jn", Target: "fo"},
		},
	}

	engine := NewEngine()
	engine.DurableInboxStore = store
	engine.FileRoot = dir
	deployEphemeral(t, engine, workflow)

	injectStamped(t, engine, workflow.ID, "side-effect")

	out := filepath.Join(dir, "out.txt")
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(out); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fsOut file was not written: %s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Exactly one durable write: the fsOut hop. The junction hop stayed
	// memory-only.
	if store.saves != 1 {
		t.Fatalf("expected exactly the durable-type hop to persist, saves=%d", store.saves)
	}
	deadline = time.Now().Add(3 * time.Second)
	for store.RowCount(workflow.ID) != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("durable row was not acked, %d left", store.RowCount(workflow.ID))
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestDurableOverrideForcesPersist verifies the per-node "durable"
// override wins inside an ephemeral traversal.
func TestDurableOverrideForcesPersist(t *testing.T) {
	store := NewFakeDurableStore()
	workflow := ephemeralTestFlow("wf-eph-durable-override", "junction", map[string]interface{}{
		"durability": "durable",
	})

	engine := NewEngine()
	engine.DurableInboxStore = store
	deployEphemeral(t, engine, workflow)

	injectStamped(t, engine, workflow.ID, "hi")

	got := waitForDebugValues(engine, workflow.ID, 1, 3*time.Second)
	if len(got) != 1 {
		t.Fatalf("expected delivery, got %v", got)
	}
	// Only the overridden mid hop persists; dbg inherits ephemeral.
	if store.saves != 1 {
		t.Fatalf("durable override must persist exactly one hop, saves=%d", store.saves)
	}
}

// TestEphemeralOverrideInDurableTraversal verifies the per-node
// "ephemeral" override wins inside a normal durable traversal: the
// fsOut hop is memory-only even though its type defaults durable.
func TestEphemeralOverrideInDurableTraversal(t *testing.T) {
	store := NewFakeDurableStore()
	dir := t.TempDir()
	workflow := &Workflow{
		ID:   "wf-durable-eph-override",
		Name: "wf-durable-eph-override",
		Nodes: []Node{
			{ID: "inj", Type: "junction", Data: map[string]interface{}{}},
			{ID: "fo", Type: "fsOut", Data: map[string]interface{}{
				"location": dir, "filename": "out.txt", "createDir": true,
				"durability": "ephemeral",
			}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "inj", Target: "fo"},
		},
	}

	engine := NewEngine()
	engine.DurableInboxStore = store
	engine.FileRoot = dir
	deployEphemeral(t, engine, workflow)

	msgID, _, err := engine.InjectMessage(workflow.ID, "inj", &Message{Payload: "hi", Metadata: map[string]interface{}{}})
	if err != nil {
		t.Fatalf("inject failed: %v", err)
	}
	engine.DiscardPending(msgID)

	out := filepath.Join(dir, "out.txt")
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(out); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fsOut file was not written: %s", out)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if store.saves != 0 {
		t.Fatalf("ephemeral override must suppress the durable hop, saves=%d", store.saves)
	}
}

// TestEphemeralTraversalAPIProxyStaysEphemeral covers the API-proxy
// acceptance case end-to-end: an httpRequest node in the response
// chain inherits the ephemeral scope — no durable rows for its hop or
// the downstream debug hop.
func TestEphemeralTraversalAPIProxyStaysEphemeral(t *testing.T) {
	store := NewFakeDurableStore()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer backend.Close()

	workflow := &Workflow{
		ID:   "wf-eph-apiproxy",
		Name: "wf-eph-apiproxy",
		Nodes: []Node{
			{ID: "inj", Type: "junction", Data: map[string]interface{}{}},
			{ID: "hr", Type: "httpRequest", Data: map[string]interface{}{
				"url": backend.URL + "/api", "method": "GET",
			}},
			{ID: "dbg", Type: "debug", Data: map[string]interface{}{}},
		},
		Edges: []Edge{
			{ID: "e1", Source: "inj", Target: "hr"},
			{ID: "e2", Source: "hr", Target: "dbg"},
		},
	}

	engine := NewEngine()
	engine.DurableInboxStore = store
	deployEphemeral(t, engine, workflow)

	injectStamped(t, engine, workflow.ID, "proxy-me")

	got := waitForDebugValues(engine, workflow.ID, 1, 5*time.Second)
	if len(got) != 1 {
		t.Fatalf("expected proxied delivery, got %v", got)
	}
	if store.saves != 0 {
		t.Fatalf("API-proxy ephemeral traversal must not persist, saves=%d", store.saves)
	}
}

// TestPauseFailsFastForEphemeral covers the pause-gate amendment: a
// request-scoped traversal into a paused workflow is rejected
// immediately instead of entering the paused backlog — the HTTP
// client is gone, so queued rows could never answer.
func TestPauseFailsFastForEphemeral(t *testing.T) {
	store := NewFakeDurableStore()
	workflow := ephemeralTestFlow("wf-eph-paused", "junction", map[string]interface{}{})

	engine := NewEngine()
	engine.DurableInboxStore = store
	deployEphemeral(t, engine, workflow)

	if err := engine.PauseWorkflow(workflow.ID); err != nil {
		t.Fatalf("pause failed: %v", err)
	}

	msg := &Message{Payload: "hi", Metadata: map[string]interface{}{}}
	nodebase.StampEphemeralTraversal(msg)
	_, _, err := engine.InjectMessage(workflow.ID, "inj", msg)
	if err == nil || !strings.Contains(err.Error(), "paused") {
		t.Fatalf("expected paused fail-fast error, got %v", err)
	}
	if store.saves != 0 {
		t.Fatalf("rejected ephemeral delivery must not persist, saves=%d", store.saves)
	}

	// A durable (unstamped) delivery is still admitted to the backlog.
	msgID, _, err := engine.InjectMessage(workflow.ID, "inj", &Message{Payload: "queued", Metadata: map[string]interface{}{}})
	if err != nil {
		t.Fatalf("durable delivery must still be admitted while paused, got %v", err)
	}
	engine.DiscardPending(msgID)

	if err := engine.ResumeWorkflow(workflow.ID); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	got := waitForDebugValues(engine, workflow.ID, 1, 3*time.Second)
	if len(got) != 1 {
		t.Fatalf("expected paused durable delivery to drain, got %v", got)
	}
}
