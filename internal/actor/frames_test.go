package actor

import (
	"os"
	"path/filepath"
	"testing"

	omprpc "github.com/can1357/oh-my-pi/sdk/go/omp-rpc"

	"github.com/west-david/minion/internal/domain"
)

// The event log is history, not a transport trace: streaming deltas must not
// become events, or one assistant message buries the log the UI renders.
func TestStreamingFramesAreNotPersisted(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "identity")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"actor-name": "ag-a", "atespace": "minion", "actor-uid": "u"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sup, err := New(Config{Root: root, IdentityDir: dir, Control: &fakeControl{}, ControlURL: "http://x"})
	if err != nil {
		t.Fatal(err)
	}
	sup.run = &domain.RunSpec{AgentID: "ag-a", IntentID: "in", Role: domain.RoleCoder}
	before := sup.outbox.Count()
	id := "m1"
	sup.recordFrame(omprpc.RpcServerFrame{Value: omprpc.MessageStartEvent{MessageID: &id}})
	for i := 0; i < 50; i++ {
		sup.recordFrame(omprpc.RpcServerFrame{Value: omprpc.MessageUpdateEvent{MessageID: &id}})
	}
	if got := sup.outbox.Count(); got != before {
		t.Fatalf("streaming frames were persisted: outbox %d -> %d", before, got)
	}
	sup.recordFrame(omprpc.RpcServerFrame{Value: omprpc.MessageEndEvent{MessageID: &id}})
	if got := sup.outbox.Count(); got != before+1 {
		t.Fatalf("the finished message must be one event: outbox %d -> %d", before, got)
	}
}
