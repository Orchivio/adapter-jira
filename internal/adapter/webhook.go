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
	"regexp"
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
	Comment   struct {
		comment
		Self string
	}
}

// site is the Cloud site host the payload's self links name, or "" when they
// name none, another host than <name>.atlassian.net, or two different sites.
func (msg jiraWebhook) site() string {
	site := ""
	for _, self := range []string{msg.Issue.Self, msg.Comment.Self} {
		if self == "" {
			continue
		}
		u, err := url.Parse(self)
		host, ok := "", false
		if err == nil && u.Scheme == "https" {
			host, ok = normalizeCloudSite("https://" + u.Host)
		}
		if !ok || (site != "" && site != host) {
			return ""
		}
		site = host
	}
	return strings.TrimPrefix(site, "https://")
}

// HandleWebhook verifies a Jira webhook and turns it into the events polling
// emits, built by the same functions and so with the same external ids; the
// orchestrator dedups. Payloads of another site, outside the connection's JQL
// or polling would not report give no events.
//
// With a secret it is the per-connection way (X-Hub-Signature or URL token).
// Without, it is a Cloud OAuth app's dynamic webhook, verified by its Bearer
// JWT: step 1 (no credential) only names the site from the payload's self
// links so the orchestrator can pick the connection; step 2 builds the events
// with that connection's credential and still drops payloads of another site.
func (s *Server) HandleWebhook(ctx context.Context, req *pb.HandleWebhookRequest) (*pb.TrackerWebhookResponse, error) {
	if !s.validDelivery(req) {
		return nil, status.Error(codes.Unauthenticated, "invalid webhook signature")
	}
	var msg jiraWebhook
	appStep1 := req.GetSecret() == "" && len(req.GetCredential().GetData()) == 0
	if appStep1 {
		if json.Unmarshal(req.GetBody(), &msg) != nil {
			return nil, status.Error(codes.InvalidArgument, "webhook body is not JSON")
		}
		site := msg.site()
		return &pb.TrackerWebhookResponse{ExternalId: site, NeedsCredential: site != ""}, nil
	}
	c, err := s.connection(req.GetCredential())
	if err != nil {
		return nil, err
	}
	if json.Unmarshal(req.GetBody(), &msg) != nil {
		return nil, status.Error(codes.InvalidArgument, "webhook body is not JSON")
	}
	resp := &pb.TrackerWebhookResponse{}
	if c.cloud {
		// The orchestrator ignores it for per-connection hooks; the DC serverId
		// would cost a call per delivery, so DC leaves it empty.
		resp.ExternalId = c.base.Host // form and OAuth alike
	}
	key, err := ticketKey(msg.Issue.Key)
	if err != nil || !c.ownSite(msg.Issue.Self) {
		return resp, nil
	}
	if req.GetSecret() == "" { // app-wide: the JWT does not cover the body
		if found, err := c.reread(ctx, key, &msg); err != nil || !found {
			return resp, err
		}
	}
	var event *pb.TrackerEvent
	switch msg.Event {
	case "jira:issue_updated":
		msg.Changelog.Author = msg.User // webhook changelogs carry the actor beside them
		event = c.assignment(key, msg.Changelog)
	case "comment_created":
		event = c.commented(key, msg.Comment.comment)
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

var numericID = regexp.MustCompile(`^[0-9]+$`)

// reread replaces the payload's changelog entry or comment with what Jira
// returns for its id, read the way polling reads it. An app-wide delivery's
// JWT authenticates the sender, not the body, so only the issue key and the
// ids may come from the payload. An id Jira does not know gives found false.
func (c conn) reread(ctx context.Context, key string, msg *jiraWebhook) (bool, error) {
	switch msg.Event {
	case "jira:issue_updated":
		id := msg.Changelog.ID
		msg.Changelog, msg.User = change{}, user{}
		if id == "" {
			return false, nil
		}
		err := readPages(ctx, c, "/issue/"+key+"/changelog", "values", func(ch change) {
			if ch.ID == id {
				msg.Changelog, msg.User = ch, ch.Author
			}
		})
		return msg.Changelog.ID != "", rereadError(err)
	case "comment_created":
		id := msg.Comment.ID
		msg.Comment.comment = comment{}
		if !numericID.MatchString(id) {
			return false, nil
		}
		err := c.request(ctx, http.MethodGet, "/issue/"+key+"/comment/"+id, nil, nil, &msg.Comment.comment)
		return err == nil && msg.Comment.ID == id, rereadError(err)
	}
	return false, nil
}

// rereadError drops a deleted issue or comment (no event, no error).
func rereadError(err error) error {
	if err == nil || errors.Is(err, apiError(http.StatusNotFound)) {
		return nil
	}
	return grpcError(err)
}

// validDelivery picks the way: a connection secret means per connection,
// none means app-wide, which only Cloud with an OAuth app offers.
func (s *Server) validDelivery(req *pb.HandleWebhookRequest) bool {
	if req.GetSecret() != "" {
		return validWebhook(req)
	}
	header := req.GetHeaders()["authorization"]
	scheme, token, _ := strings.Cut(header, " ")
	return s.cloud && s.oauthEnabled() && strings.EqualFold(scheme, "Bearer") &&
		verifyJWT(token, s.clientSecret, s.now()) == nil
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
