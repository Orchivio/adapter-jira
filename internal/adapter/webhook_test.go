package adapter

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const webhookSecret = "webhook-secret-123"

func sign(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// webhookFake is a Data Center fake whose ABC-2 holds assignment 7 and comment 8.
func webhookFake(t *testing.T, fresh string) *httptest.Server {
	t.Helper()
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rest/api/2/serverInfo":
			t.Error("webhook called serverInfo")
		case "/rest/api/2/search":
			fmt.Fprint(w, `{"issues":[{"key":"ABC-2"}],"total":1}`)
		case "/rest/api/2/issue/ABC-2":
			fmt.Fprintf(w, `{"key":"ABC-2","changelog":{"total":1,"histories":[
				{"id":"7","created":%q,"author":{"key":"JIRAUSER9","name":"jdoe","displayName":"J. Doe"},"items":[{"field":"assignee","to":"JIRAUSER1"}]}]}}`, fresh)
		case "/rest/api/2/issue/ABC-2/comment":
			fmt.Fprintf(w, `{"total":1,"comments":[{"id":"8","created":%q,"author":{"key":"JIRAUSER9","name":"jdoe","displayName":"J. Doe"},"body":"[~orchivio-bot] fix it"}]}`, fresh)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.Close)
	return fake
}

const (
	assignBody  = `{"webhookEvent":"jira:issue_updated","issue":{"key":"ABC-2"},"user":{"key":"JIRAUSER9","name":"jdoe","displayName":"J. Doe"},"changelog":{"id":"7","items":[{"field":"assignee","to":"JIRAUSER1"}]}}`
	commentBody = `{"webhookEvent":"comment_created","issue":{"key":"ABC-2"},"comment":{"id":"8","author":{"key":"JIRAUSER9","name":"jdoe","displayName":"J. Doe"},"body":"[~orchivio-bot] fix it"}}`
)

func TestJiraUnassignFromChangelog(t *testing.T) {
	start := time.Date(2026, 11, 24, 10, 15, 0, 0, time.UTC)
	fresh := start.Add(time.Second).Format(time.RFC3339)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rest/api/2/search":
			fmt.Fprint(w, `{"issues":[{"key":"ABC-2"}],"total":1}`)
		case "/rest/api/2/issue/ABC-2":
			fmt.Fprintf(w, `{"key":"ABC-2","changelog":{"total":3,"histories":[
				{"id":"11","created":%[1]q,"author":{"key":"JIRAUSER9","name":"jdoe"},"items":[{"field":"assignee","from":"JIRAUSER1","to":"JIRAUSER9"}]},
				{"id":"12","created":%[1]q,"author":{"key":"JIRAUSER1","name":"orchivio-bot"},"items":[{"field":"assignee","from":"JIRAUSER1","to":""}]},
				{"id":"13","created":%[1]q,"author":{"key":"JIRAUSER9","name":"jdoe"},"items":[{"field":"assignee","from":"JIRAUSER9","to":""}]}]}}`, fresh)
		case "/rest/api/2/issue/ABC-2/comment":
			fmt.Fprint(w, `{"total":0,"comments":[]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.Close)
	s := newDataCenter(t, fake.URL)
	c, err := s.connection(dcCredential(t))
	if err != nil {
		t.Fatal(err)
	}
	var events []*pb.TrackerEvent

	err = s.poll(t.Context(), c, []string{"ABC"}, start, func(e *pb.TrackerEvent) error {
		events = append(events, e)
		return nil
	})

	if err != nil || len(events) != 1 {
		t.Fatalf("poll = %v, events %v; want only unassign:11", err, events)
	}
	if e := events[0]; e.GetExternalId() != "unassign:11" || e.GetKind() != pb.TrackerEvent_UNASSIGNED || e.GetTicketRef() != "ABC-2" ||
		e.GetProjectKey() != "ABC" || e.GetActor().GetId() != "JIRAUSER9" {
		t.Fatalf("unassign = %v", e)
	}
}

func TestJiraWebhookHMAC(t *testing.T) {
	s := newDataCenter(t, webhookFake(t, time.Now().Format(time.RFC3339)).URL)
	body := []byte(commentBody)
	req := func(secret, signature string) *pb.HandleWebhookRequest {
		return &pb.HandleWebhookRequest{Credential: dcCredential(t), Body: body, Secret: secret, QueryToken: webhookSecret,
			Headers: map[string]string{"x-hub-signature": signature}}
	}

	resp, err := s.HandleWebhook(t.Context(), req(webhookSecret, sign(webhookSecret, body)))
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetExternalId() != "comment:8" || resp.GetExternalId() != "" {
		t.Fatalf("valid HMAC = %v, %v", resp, err)
	}
	for name, r := range map[string]*pb.HandleWebhookRequest{
		"wrong signature (query token ignored)": req(webhookSecret, sign("other", body)),
		"no sha256 prefix":                      req(webhookSecret, strings.TrimPrefix(sign(webhookSecret, body), "sha256=")),
		"empty secret":                          req("", sign("", body)),
	} {
		_, err := s.HandleWebhook(t.Context(), r)
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), webhookSecret) {
			t.Errorf("%s: %v; want Unauthenticated without secret", name, err)
		}
	}
}

func TestJiraWebhookQueryTokenFallback(t *testing.T) {
	s := newDataCenter(t, webhookFake(t, time.Now().Format(time.RFC3339)).URL)
	req := func(secret, token string) *pb.HandleWebhookRequest {
		return &pb.HandleWebhookRequest{Credential: dcCredential(t), Body: []byte(assignBody), Secret: secret, QueryToken: token}
	}

	resp, err := s.HandleWebhook(t.Context(), req(webhookSecret, webhookSecret))
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetExternalId() != "assign:7" {
		t.Fatalf("valid token = %v, %v", resp, err)
	}
	for name, r := range map[string]*pb.HandleWebhookRequest{
		"wrong token":  req(webhookSecret, webhookSecret+"x"),
		"no token":     req(webhookSecret, ""),
		"empty secret": req("", ""),
	} {
		_, err := s.HandleWebhook(t.Context(), r)
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), webhookSecret) {
			t.Errorf("%s: %v; want Unauthenticated without secret", name, err)
		}
	}
}

func TestJiraWebhookSameExternalIDAsPoll(t *testing.T) {
	start := time.Date(2026, 11, 24, 10, 15, 0, 0, time.UTC)
	s := newDataCenter(t, webhookFake(t, start.Add(time.Second).Format(time.RFC3339)).URL)
	c, err := s.connection(dcCredential(t))
	if err != nil {
		t.Fatal(err)
	}
	var polled []*pb.TrackerEvent
	if err := s.poll(t.Context(), c, []string{"ABC"}, start, func(e *pb.TrackerEvent) error {
		polled = append(polled, e)
		return nil
	}); err != nil || len(polled) != 2 {
		t.Fatalf("poll = %v, %v", err, polled)
	}

	for i, body := range []string{assignBody, commentBody} {
		resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: dcCredential(t), Body: []byte(body), Secret: webhookSecret, QueryToken: webhookSecret})
		if err != nil || len(resp.GetEvents()) != 1 || !proto.Equal(resp.GetEvents()[0], polled[i]) {
			t.Errorf("webhook %d = %v, %v; want %v", i, resp, err, polled[i])
		}
	}
}

func TestJiraWebhookIgnoresBotOtherSiteAndJQL(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rest/api/2/search/jql" {
			fmt.Fprint(w, `{"issues":[],"isLast":true}`)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(fake.Close)
	s, _ := newCloud(t, fake)
	cred := credentialOf(t, credential{Site: "https://acme.atlassian.net", Email: "bot@acme.test", Token: fakeToken, BotID: "bot-1", BotName: "bot-1"})
	filtered := credentialOf(t, credential{Site: "https://acme.atlassian.net", Email: "bot@acme.test", Token: fakeToken, BotID: "bot-1", BotName: "bot-1", JQL: "labels = bot"})
	issue := `"issue":{"key":"ABC-2","self":"https://%s.atlassian.net/rest/api/2/issue/10002"}`
	unassignByBot := `{"webhookEvent":"jira:issue_updated",` + fmt.Sprintf(issue, "acme") + `,"user":{"accountId":"bot-1"},"changelog":{"id":"9","items":[{"field":"assignee","from":"bot-1","to":""}]}}`
	unassignByHuman := `{"webhookEvent":"jira:issue_updated",` + fmt.Sprintf(issue, "%s") + `,"user":{"accountId":"human-1"},"changelog":{"id":"9","items":[{"field":"assignee","from":"bot-1","to":""}]}}`

	for name, tc := range map[string]struct {
		cred *pb.Credential
		body string
	}{
		"unassign by bot": {cred, unassignByBot},
		"other site":      {cred, fmt.Sprintf(unassignByHuman, "evil")},
		"outside JQL":     {filtered, fmt.Sprintf(unassignByHuman, "acme")},
	} {
		resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: tc.cred, Body: []byte(tc.body), Secret: webhookSecret, QueryToken: webhookSecret})
		if err != nil || len(resp.GetEvents()) != 0 || resp.GetExternalId() != "acme.atlassian.net" {
			t.Errorf("%s = %v, %v; want no events", name, resp, err)
		}
	}
	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: cred, Body: []byte(fmt.Sprintf(unassignByHuman, "acme")), Secret: webhookSecret, QueryToken: webhookSecret})
	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetKind() != pb.TrackerEvent_UNASSIGNED || resp.GetEvents()[0].GetExternalId() != "unassign:9" {
		t.Fatalf("unassign by human = %v, %v", resp, err)
	}
}

func TestPollIntervalOverride(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"issues":[],"total":0}`)
	}))
	t.Cleanup(fake.Close)
	s := newDataCenter(t, fake.URL)
	waits := make(chan time.Duration, 1)
	s.after = func(d time.Duration) <-chan time.Time {
		waits <- d
		return make(chan time.Time)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() {
		done <- s.StreamEvents(&pb.StreamEventsRequest{ProjectKeys: []string{"ABC"}, Credential: dcCredential(t), PollIntervalSeconds: 300}, &fakeStream{ctx: ctx})
	}()
	got := <-waits
	cancel()

	if err := <-done; err != nil || got != 300*time.Second {
		t.Fatalf("StreamEvents = %v, wait %v; want 5m", err, got)
	}
}

func TestJiraWebhookJQLCheckFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		want   codes.Code
	}{
		"server error":   {http.StatusBadGateway, codes.Unavailable},
		"token rejected": {http.StatusUnauthorized, codes.Unauthenticated},
	} {
		t.Run(name, func(t *testing.T) {
			fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(fake.Close)
			s := newDataCenter(t, fake.URL)
			cred := credentialOf(t, credential{Token: fakeToken, BotID: "JIRAUSER1", BotName: "orchivio-bot", JQL: "labels = bot"})

			_, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: cred, Body: []byte(assignBody), Secret: webhookSecret, QueryToken: webhookSecret})

			if status.Code(err) != tc.want || strings.Contains(err.Error(), "labels") || strings.Contains(err.Error(), fakeToken) {
				t.Fatalf("HandleWebhook = %v; want %v without JQL or token", err, tc.want)
			}
		})
	}
}

func TestJiraWebhookAcceptsCredentialsField(t *testing.T) {
	s := newDataCenter(t, webhookFake(t, time.Now().Format(time.RFC3339)).URL)

	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: dcCredential(t), Credentials: []*pb.Credential{dcCredential(t)},
		Body: []byte(commentBody), Secret: webhookSecret, QueryToken: webhookSecret})

	if err != nil || len(resp.GetEvents()) != 1 {
		t.Fatalf("HandleWebhook = %v, %v", resp, err)
	}
}
