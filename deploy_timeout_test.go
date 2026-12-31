package noderunner

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	nodestore "github.com/dracory/nodestore"
)

type blockingActivationNode struct {
	*BaseNode
	started              chan struct{}
	release              chan struct{}
	activated            atomic.Bool
	stoppedAfterActivate atomic.Bool
}

func (n *blockingActivationNode) Execute(ctx context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	close(n.started)
	<-n.release
	n.activated.Store(true)
	return input, nil
}

func (n *blockingActivationNode) Stop() error {
	if n.activated.Load() {
		n.stoppedAfterActivate.Store(true)
	}
	return nil
}

func TestDeployTimeoutRollsBackLateActivation(t *testing.T) {
	oldDeployTimeout := deployTimeout
	deployTimeout = 50 * time.Millisecond
	defer func() { deployTimeout = oldDeployTimeout }()

	node := &blockingActivationNode{
		BaseNode: NewBaseNode("slow", "blocking-activation-test"),
		started:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	engine := NewEngine()
	if err := engine.RegisterNodeType("blocking-activation-test", func(Node, *Engine) (NodeExecutor, error) {
		return node, nil
	}); err != nil {
		t.Fatal(err)
	}
	workflow := &Workflow{
		ID:   "wf-deploy-timeout-rollback",
		Name: "deploy timeout rollback",
		Nodes: []Node{
			{ID: "slow", Type: "blocking-activation-test", Data: map[string]interface{}{}},
		},
	}

	type deployResult struct {
		err error
	}
	result := make(chan deployResult, 1)
	go func() {
		_, err := engine.DeployWorkflow(context.Background(), workflow, NewMessage().SetTimestamp(time.Now()))
		result <- deployResult{err: err}
	}()
	<-node.started

	var deployErr error
	select {
	case got := <-result:
		deployErr = got.err
	case <-time.After(2 * time.Second):
		t.Fatal("deploy did not time out")
	}
	if deployErr == nil || !strings.Contains(deployErr.Error(), "activation timed out") {
		t.Fatalf("deploy error = %v, want activation timeout", deployErr)
	}
	if status, _ := engine.GetWorkflowStatus(workflow.ID); status != "stopped" {
		t.Fatalf("workflow status after timeout rollback = %q, want stopped", status)
	}

	close(node.release)
	waitFor(t, "late activation cleanup", func() bool {
		return node.stoppedAfterActivate.Load()
	})
	if status, _ := engine.GetWorkflowStatus(workflow.ID); status != "stopped" {
		t.Fatalf("workflow status after late activation = %q, want stopped", status)
	}
}
