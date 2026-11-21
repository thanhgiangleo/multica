package zalo

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
)

var testPNG = []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR")

type fakeImageStore struct {
	uploads int
	key     string
	data    []byte
	mime    string
	name    string
}

func (s *fakeImageStore) Upload(_ context.Context, key string, data []byte, mime, name string) (string, error) {
	s.uploads++
	s.key, s.data, s.mime, s.name = key, append([]byte(nil), data...), mime, name
	return s.ObjectURL(key), nil
}
func (s *fakeImageStore) ObjectURL(key string) string { return "https://storage.invalid/" + key }

type fakeImageLedger struct {
	calls int
	owned bool
	err   error
	last  engine.RecordPendingMediaObjectParams
}

func (l *fakeImageLedger) RecordPendingMediaObject(_ context.Context, p engine.RecordPendingMediaObjectParams) (bool, error) {
	l.calls++
	l.last = p
	return l.owned, l.err
}

func mediaTestUUID(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }

func testImageMessage(rawURL string) channel.InboundMessage {
	raw, _ := json.Marshal(zaloRawEvent{BotID: "bot", EventType: "message.image.received", PhotoURL: rawURL})
	return channel.InboundMessage{MessageID: "chat:msg", Type: channel.MsgTypeImage, Text: "[Image]", Raw: raw}
}

func testImageResolver(t *testing.T, handler http.HandlerFunc, addrs []netip.Addr) (*mediaResolver, *fakeImageStore, *fakeImageLedger, *bytes.Buffer, *int) {
	t.Helper()
	srv := httptest.NewTLSServer(handler)
	t.Cleanup(srv.Close)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	dials := 0
	guard := imageDialGuard{
		resolve: func(context.Context, string) ([]netip.Addr, error) { return addrs, nil },
		dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
			dials++
			return (&net.Dialer{}).DialContext(ctx, network, srv.Listener.Addr().String())
		},
	}
	store := &fakeImageStore{}
	ledger := &fakeImageLedger{owned: true}
	var logs bytes.Buffer
	r := NewMediaResolver(store, ledger, slog.New(slog.NewTextHandler(&logs, nil))).(*mediaResolver)
	r.client = newImageClient(guard, roots)
	return r, store, ledger, &logs, &dials
}

func TestZaloInboundImageCarriesOfficialPhotoAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name, photo, photoURL, caption, wantURL, wantText, wantCommand string
	}{
		{"official photo", `"https://example.com/official"`, "https://example.com/fallback", "@Helper inspect", "https://example.com/official", "[Image]\ninspect", "inspect"},
		{"photo url fallback", "", "https://example.com/fallback", "@Helper", "https://example.com/fallback", "[Image]", ""},
		{"command caption", `"https://example.com/cmd"`, "", "@Helper /new", "https://example.com/cmd", "[Image]", "/new"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := Update{EventName: "message.image.received", Message: Message{MessageID: "msg", From: Sender{ID: "user"}, Chat: Chat{ID: "chat", ChatType: "GROUP"}, Photo: json.RawMessage(tc.photo), PhotoURL: tc.photoURL, Caption: tc.caption}}
			msg, ok := inboundFromUpdateGen(u, "bot", "Helper", "generation")
			if !ok || msg.Text != tc.wantText || msg.CommandText != tc.wantCommand || !msg.AddressedToBot {
				t.Fatalf("ok=%t msg=%+v", ok, msg)
			}
			raw, err := decodeZaloRaw(msg)
			if err != nil || raw.PhotoURL != tc.wantURL || raw.Generation != "generation" {
				t.Fatalf("raw=%+v err=%v", raw, err)
			}
		})
	}
}

func TestZaloMediaResolverStoresSniffedImage(t *testing.T) {
	r, store, ledger, logs, _ := testImageResolver(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write(testPNG)
	}, []netip.Addr{netip.MustParseAddr("8.8.8.8")})
	msg := testImageMessage("https://example.com/image?signature=test-secret")
	if !r.HasMedia(msg) {
		t.Fatal("image must be advertised")
	}
	got := r.ResolveMedia(context.Background(), engine.ResolvedInstallation{ID: mediaTestUUID(1), WorkspaceID: mediaTestUUID(2)}, engine.ResolvedIdentity{}, pgtype.UUID{}, mediaTestUUID(3), msg)
	if len(got.MediaRefs) != 1 || store.uploads != 1 || ledger.calls != 1 {
		t.Fatalf("refs=%+v uploads=%d ledger=%d logs=%s", got.MediaRefs, store.uploads, ledger.calls, logs)
	}
	ref := got.MediaRefs[0]
	if ref.Type != channel.MsgTypeImage || ref.MimeType != "image/png" || ref.Filename != "zalo-image.png" || ref.InlinePlaceholder != "[Image]" || ref.InlineIndex != 0 {
		t.Fatalf("ref=%+v", ref)
	}
	if !strings.Contains(ref.StorageKey, "/zalo/") || ledger.last.StorageKey != ref.StorageKey || !bytes.Equal(store.data, testPNG) {
		t.Fatalf("ref=%+v ledger=%+v", ref, ledger.last)
	}
}

func TestZaloMediaResolverRejectsUnsafeFetches(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rawURL    string
		addrs     []netip.Addr
		handler   http.HandlerFunc
		wantDials int
	}{
		{"http", "http://example.com/image", []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil, 0},
		{"userinfo", "https://user:test-secret@example.com/image", []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil, 0},
		{"private DNS", "https://example.com/image?signature=test-secret", []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("100.64.0.1")}, nil, 0},
		{"redirect", "https://example.com/image?signature=test-secret", []netip.Addr{netip.MustParseAddr("8.8.8.8")}, func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://example.com/next", http.StatusFound)
		}, 1},
		{"not image", "https://example.com/image?signature=test-secret", []netip.Addr{netip.MustParseAddr("8.8.8.8")}, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("plain text"))
		}, 1},
		{"oversize", "https://example.com/image?signature=test-secret", []netip.Addr{netip.MustParseAddr("8.8.8.8")}, func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(testPNG)
			_, _ = w.Write(bytes.Repeat([]byte{0}, int(maxImageBytes)))
		}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := tc.handler
			if handler == nil {
				handler = func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(testPNG) }
			}
			r, store, ledger, logs, dials := testImageResolver(t, handler, tc.addrs)
			got := r.ResolveMedia(context.Background(), engine.ResolvedInstallation{ID: mediaTestUUID(1), WorkspaceID: mediaTestUUID(2)}, engine.ResolvedIdentity{}, pgtype.UUID{}, mediaTestUUID(3), testImageMessage(tc.rawURL))
			if len(got.MediaRefs) != 0 || store.uploads != 0 || *dials != tc.wantDials {
				t.Fatalf("refs=%+v uploads=%d dials=%d", got.MediaRefs, store.uploads, *dials)
			}
			if strings.Contains(logs.String(), "test-secret") || strings.Contains(logs.String(), "example.com") {
				t.Fatalf("log leaked URL: %s", logs)
			}
			if tc.wantDials == 0 && tc.name != "private DNS" && ledger.calls != 0 {
				t.Fatalf("invalid URL recorded media intent")
			}
		})
	}
}

func TestZaloMediaResolverRequiresStorageAndOwnedIntent(t *testing.T) {
	msg := testImageMessage("https://example.com/image")
	if NewMediaResolver(nil, &fakeImageLedger{}, nil).HasMedia(msg) || NewMediaResolver(&fakeImageStore{}, nil, nil).HasMedia(msg) {
		t.Fatal("resolver without storage or ledger must not claim media")
	}
	for _, ledger := range []*fakeImageLedger{{owned: false}, {err: errors.New("test failure")}} {
		r, store, _, _, dials := testImageResolver(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(testPNG) }, []netip.Addr{netip.MustParseAddr("8.8.8.8")})
		r.ledger = ledger
		got := r.ResolveMedia(context.Background(), engine.ResolvedInstallation{}, engine.ResolvedIdentity{}, pgtype.UUID{}, mediaTestUUID(3), msg)
		if len(got.MediaRefs) != 0 || store.uploads != 0 || *dials != 0 {
			t.Fatalf("refs=%+v uploads=%d dials=%d", got.MediaRefs, store.uploads, *dials)
		}
	}
}

func TestPublicImageAddrBlocksTranslatedAndReservedRanges(t *testing.T) {
	for _, raw := range []string{"::ffff:127.0.0.1", "169.254.169.254", "198.18.0.1", "64:ff9b::a9fe:a9fe", "2002:7f00:1::1"} {
		if publicImageAddr(netip.MustParseAddr(raw)) {
			t.Errorf("%s allowed", raw)
		}
	}
	if !publicImageAddr(netip.MustParseAddr("8.8.8.8")) {
		t.Fatal("public address refused")
	}
}
