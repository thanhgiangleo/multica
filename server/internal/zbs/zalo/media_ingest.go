package zalo

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/util"
)

const maxImageBytes int64 = 20 << 20

// imageStore is the storage slice required for inbound Zalo images.
type imageStore interface {
	Upload(context.Context, string, []byte, string, string) (string, error)
	ObjectURL(string) string
}

type mediaResolver struct {
	storage imageStore
	ledger  engine.MediaIntentLedger
	client  *http.Client
	logger  *slog.Logger
	guest   guestActivity
}

var _ engine.MediaResolver = (*mediaResolver)(nil)

// NewMediaResolver creates the inbound Zalo image resolver. Without storage or
// a ledger no image is advertised as available to the agent.
func NewMediaResolver(storage imageStore, ledger engine.MediaIntentLedger, logger *slog.Logger, guests ...*GuestService) engine.MediaResolver {
	if logger == nil {
		logger = slog.Default()
	}
	r := &mediaResolver{storage: storage, ledger: ledger, client: newImageClient(imageDialGuard{}, nil), logger: logger}
	if len(guests) > 0 && guests[0] != nil {
		r.guest = guests[0]
	}
	return r
}

func (r *mediaResolver) HasMedia(msg channel.InboundMessage) bool {
	if r.storage == nil || r.ledger == nil || msg.Type != channel.MsgTypeImage {
		return false
	}
	var raw zaloRawEvent
	return json.Unmarshal(msg.Raw, &raw) == nil && raw.PhotoURL != "" && raw.EventType == "message.image.received"
}

func (r *mediaResolver) ResolveMedia(ctx context.Context, inst engine.ResolvedInstallation, identity engine.ResolvedIdentity, _ pgtype.UUID, chatMessageID pgtype.UUID, msg channel.InboundMessage) channel.InboundMessage {
	if !r.HasMedia(msg) || !r.guestActive(ctx, inst, identity) {
		return msg
	}
	var raw zaloRawEvent
	if err := json.Unmarshal(msg.Raw, &raw); err != nil {
		return msg
	}
	if err := validateImageURL(raw.PhotoURL); err != nil {
		r.logger.WarnContext(ctx, "zalo media resolve skipped", "reason", "invalid image URL")
		return msg
	}
	keyHash := sha256.Sum256([]byte(util.UUIDToString(chatMessageID) + "\x00" + msg.MessageID))
	key := path.Join("workspaces", util.UUIDToString(inst.WorkspaceID), "zalo", util.UUIDToString(inst.ID), hex.EncodeToString(keyHash[:]))
	link := r.storage.ObjectURL(key)
	owned, err := r.ledger.RecordPendingMediaObject(ctx, engine.RecordPendingMediaObjectParams{
		StorageKey: key, WorkspaceID: inst.WorkspaceID, ChatMessageID: chatMessageID,
		StorageURL: link, InstallationID: inst.ID,
	})
	if err != nil || !owned {
		r.logger.WarnContext(ctx, "zalo media resolve skipped", "reason", "media intent unavailable")
		return msg
	}
	data, contentType, err := r.download(ctx, raw.PhotoURL)
	if err != nil {
		r.logger.WarnContext(ctx, "zalo media resolve skipped", "reason", "image download failed")
		return msg
	}
	filename := "zalo-image" + imageExtension(contentType)
	if !r.guestActive(ctx, inst, identity) {
		return msg
	}
	if _, err = r.storage.Upload(ctx, key, data, contentType, filename); err != nil {
		r.logger.WarnContext(ctx, "zalo media resolve skipped", "reason", "image upload failed")
		return msg
	}
	msg.MediaRefs = append(msg.MediaRefs, channel.MediaRef{
		Type: channel.MsgTypeImage, StorageKey: key, StorageURL: link,
		Filename: filename, MimeType: contentType, SizeBytes: int64(len(data)),
		InlinePlaceholder: "[Image]", InlineIndex: 0,
	})
	return msg
}

func (r *mediaResolver) guestActive(ctx context.Context, inst engine.ResolvedInstallation, identity engine.ResolvedIdentity) bool {
	if identity.Kind != engine.SenderGuest {
		return true
	}
	if r.guest == nil || identity.GrantGeneration <= 0 {
		return false
	}
	active, err := r.guest.Active(ctx, inst.ID, identity.UserID, identity.GrantGeneration)
	return err == nil && active
}

func validateImageURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" {
		return errors.New("invalid image URL")
	}
	return nil
}

func (r *mediaResolver) download(ctx context.Context, rawURL string) ([]byte, string, error) {
	if err := validateImageURL(rawURL); err != nil {
		return nil, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, "", errors.New("invalid image URL")
	}
	resp, err := r.client.Do(req)
	if err != nil {
		// Do not wrap url.Error: it contains the signed source URL.
		return nil, "", errors.New("image download failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength > maxImageBytes {
		return nil, "", errors.New("image download rejected")
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxImageBytes+1))
	if err != nil || len(data) == 0 || int64(len(data)) > maxImageBytes {
		return nil, "", errors.New("image download rejected")
	}
	contentType := http.DetectContentType(data[:min(len(data), 512)])
	if imageExtension(contentType) == "" {
		return nil, "", errors.New("unsupported image type")
	}
	return data, contentType, nil
}

func imageExtension(contentType string) string {
	switch contentType {
	case "image/jpeg":
		return ".jpg"
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	default:
		return ""
	}
}

// imageDialGuard checks the resolved address immediately before dialing its
// literal IP. Tests inject both DNS and a local dial target; production uses
// the system resolver and the checked public address.
type imageDialGuard struct {
	resolve func(context.Context, string) ([]netip.Addr, error)
	dial    func(context.Context, string, string) (net.Conn, error)
}

var blockedImagePrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"), netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"), netip.MustParsePrefix("100::/64"),
	netip.MustParsePrefix("100:0:0:1::/64"), netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"), netip.MustParsePrefix("3fff::/20"),
	netip.MustParsePrefix("5f00::/16"), netip.MustParsePrefix("fec0::/10"),
	netip.MustParsePrefix("64:ff9b::/96"), netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("2002::/16"),
}

func publicImageAddr(addr netip.Addr) bool {
	addr = addr.Unmap()
	if !addr.IsValid() || addr.IsLoopback() || addr.IsPrivate() || addr.IsUnspecified() ||
		addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsInterfaceLocalMulticast() || addr.IsMulticast() {
		return false
	}
	for _, prefix := range blockedImagePrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}

func (g imageDialGuard) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, errors.New("image address refused")
	}
	resolve := g.resolve
	if resolve == nil {
		resolve = func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		}
	}
	addresses, err := resolve(ctx, host)
	if err != nil {
		return nil, errors.New("image address refused")
	}
	dial := g.dial
	if dial == nil {
		dialer := &net.Dialer{Timeout: 10 * time.Second}
		dial = dialer.DialContext
	}
	for _, addr := range addresses {
		if !publicImageAddr(addr) {
			continue
		}
		conn, err := dial(ctx, network, net.JoinHostPort(addr.String(), port))
		if err == nil {
			return conn, nil
		}
	}
	return nil, errors.New("image address refused")
}

func newImageClient(guard imageDialGuard, roots *x509.CertPool) *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = guard.dialContext
	transport.MaxResponseHeaderBytes = 16 << 10
	transport.ResponseHeaderTimeout = 10 * time.Second
	transport.TLSHandshakeTimeout = 10 * time.Second
	if roots != nil {
		transport.TLSClientConfig = &tls.Config{RootCAs: roots}
	}
	return &http.Client{Timeout: 30 * time.Second, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("image redirect refused") }}
}
