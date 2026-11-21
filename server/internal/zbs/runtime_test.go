package zbs

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

type fakeZaloInbox struct {
	runs    atomic.Int32
	failFor int32
}

func (f *fakeZaloInbox) Run(ctx context.Context, _ channel.InboundHandler) error {
	if f.runs.Add(1) <= f.failFor {
		return errors.New("database unavailable")
	}
	<-ctx.Done()
	return nil
}

func TestRunZaloInboxRetriesUntilContextEnds(t *testing.T) {
	inbox := &fakeZaloInbox{failFor: 2}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		runZaloInbox(ctx, inbox, func(context.Context, channel.InboundMessage) error { return nil }, time.Millisecond)
		close(done)
	}()

	deadline := time.After(5 * time.Second)
	for inbox.runs.Load() < 3 {
		select {
		case <-deadline:
			t.Fatalf("inbox worker ran %d times, want a restart after each failure", inbox.runs.Load())
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("inbox worker loop did not stop after context cancellation")
	}
	if got := inbox.runs.Load(); got != 3 {
		t.Fatalf("inbox worker ran %d times, want 3", got)
	}
}

func TestStartAndJoinZaloWithoutServicesAreNoops(t *testing.T) {
	h := &handler.Handler{}
	StartZalo(context.Background(), h)
	JoinZalo(h, time.Millisecond)
}
