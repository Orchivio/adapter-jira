package adapter

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type jiraWebhook struct {
	Event string `json:"webhookEvent"`
	Issue struct {
		Key, Self string
	}
	User      user
	Changelog change
	Comment   comment
}

// HandleWebhook verifies a Jira webhook with the connection's secret and turns
// it into the events polling emits, built by the same functions and so with
// the same external ids; the orchestrator dedups. Payloads of another site,
// outside the connection's JQL or polling would not report give no events.
func (s *Server) HandleWebhook(ctx context.Context, req *pb.HandleWebhookRequest) (*pb.TrackerWebhookResponse, error) {
	if !validWebhook(req) {
		return nil, status.Error(codes.Unauthenticated, "invalid webhook signature")
	}
	c, err := s.connection(req.GetCredential())
	if err != nil {
		return nil, err
	}
	var msg jiraWebhook
	if json.Unmarshal(req.GetBody(), &msg) != nil {
		return nil, status.Error(codes.InvalidArgument, "webhook body is not JSON")
	}
	resp := &pb.TrackerWebhookResponse{}
	if c.cloud {
		// The orchestrator ignores it for per-connection hooks; the DC serverId
		// would cost a call per delivery, so DC leaves it empty.
		resp.ExternalId = c.base.Host
		if c.cred.CloudID != "" { // OAuth connections are named by cloudId
			resp.ExternalId = c.cred.CloudID
		}
	}
	key, err := ticketKey(msg.Issue.Key)
	if err != nil || !c.ownSite(msg.Issue.Self) {
		return resp, nil
	}
	var event *pb.TrackerEvent
	switch msg.Event {
	case "jira:issue_updated":
		msg.Changelog.Author = msg.User // webhook changelogs carry the actor beside them
		event = c.assignment(key, msg.Changelog)
	case "comment_created":
		event = c.commented(key, msg.Comment)
	}
	if event == nil {
		return resp, nil
	}
	if matches, err := c.matchesJQL(ctx, key); err != nil || !matches {
		return resp, err
	}
	resp.Events = []*pb.TrackerEvent{event}
	return resp, nil
}

// validWebhook checks X-Hub-Signature (HMAC-SHA256 of the body) or, without
// that header, the URL's token; both in constant time, an empty secret never matches.
func validWebhook(req *pb.HandleWebhookRequest) bool {
	secret := req.GetSecret()
	if secret == "" {
		return false
	}
	header, signed := req.GetHeaders()["x-hub-signature"]
	if !signed {
		got, want := sha256.Sum256([]byte(req.GetQueryToken())), sha256.Sum256([]byte(secret))
		return subtle.ConstantTimeCompare(got[:], want[:]) == 1
	}
	raw, ok := strings.CutPrefix(header, "sha256=")
	got, err := hex.DecodeString(raw)
	if !ok || err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(req.GetBody())
	return hmac.Equal(got, mac.Sum(nil))
}

// ownSite rejects Cloud payloads whose issue lives on another site than the
// connection's. ponytail: Data Center is one instance per process and its
// self links may use a public URL other than JIRA_URL, so it is not compared.
func (c conn) ownSite(self string) bool {
	if !c.cloud {
		return true
	}
	u, err := url.Parse(self)
	return err == nil && strings.EqualFold(u.Host, c.base.Host)
}

// matchesJQL re-reads the issue with the tenant's credential when the
// connection has its own JQL, as polling only reports issues inside it. A
// deleted issue does not match.
func (c conn) matchesJQL(ctx context.Context, key string) (bool, error) {
	if c.cred.JQL == "" {
		return true, nil
	}
	path := "/search"
	if c.cloud {
		path += "/jql"
	}
	query := url.Values{"jql": {`issuekey = "` + key + `" AND (` + c.cred.JQL + `)`}, "maxResults": {"1"}, "fields": {"key"}}
	var page struct{ Issues []issue }
	err := c.request(ctx, http.MethodGet, path, query, nil, &page)
	if errors.Is(err, apiError(http.StatusBadRequest)) || errors.Is(err, apiError(http.StatusNotFound)) {
		// Jira rejects a JQL naming a deleted issue; a broken JQL looks the same.
		slog.Warn("Jira webhook JQL check rejected, no event", "site", c.base.Host, "error", err)
		return false, nil
	}
	if err != nil {
		return false, grpcError(err)
	}
	return len(page.Issues) != 0, nil
}
