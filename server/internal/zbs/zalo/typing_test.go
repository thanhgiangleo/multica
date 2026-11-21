package zalo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestTypingUsesDocumentedAction(t *testing.T) {
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if !strings.HasSuffix(r.URL.Path, "/sendChatAction") {
			t.Errorf("wrong method")
		}
		var params map[string]string
		if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
			t.Error(err)
		}
		if params["chat_id"] != "chat" || params["action"] != "typing" {
			t.Errorf("params=%v", params)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	n := NewTypingNotifier(nil, srv.URL, srv.Client(), nil)
	inst := engine.ResolvedInstallation{Platform: db.ChannelInstallation{Config: []byte(`{"app_id":"bot","bot_token_encrypted":"dGVzdC10b2tlbg=="}`)}}
	n.OnIngested(context.Background(), inst, channel.InboundMessage{Source: channel.Source{ChatID: "chat"}}, testUUID(), testUUID())
	if calls != 1 {
		t.Fatalf("calls=%d", calls)
	}
}
