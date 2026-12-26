package adapter

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	webhookURL   = "https://orchivio.example.test/hooks/jira"
	webhookPath  = "/ex/jira/cloud-1/rest/api/3/webhook"
	acmeResource = `[{"id":"cloud-1","url":"https://acme.atlassian.net","name":"acme"}]`
)

// hookFake is the Atlassian fake plus the dynamic webhook API of site
// cloud-1; it records every webhook call as "METHOD path body" and answers
// with the status set for its method (default 200).
type hookFake struct {
	mu       sync.Mutex
	calls    []string
	statuses map[string]int
	list     string // GET body
	created  string // POST body
}

func newHookFake(t *testing.T) (*Server, *hookFake) {
	t.Helper()
	h := &hookFake{statuses: map[string]int{}, list: `{"values":[],"isLast":true}`,
		created: `{"webhookRegistrationResult":[{"createdWebhookId":42}]}`}
	atlassian := atlassianHandler(t, acmeResource)
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, webhookPath) {
			atlassian(w, r)
			return
		}
		if !bearerOK(r) || r.Host != "api.atlassian.com" {
			t.Errorf("webhook call %s %s without OAuth token on api.atlassian.com", r.Method, r.URL.Path)
		}
		body, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.calls = append(h.calls, strings.TrimSpace(r.Method+" "+strings.TrimPrefix(r.URL.Path, webhookPath)+" "+string(body)))
		code := h.statuses[r.Method]
		h.mu.Unlock()
		if code != 0 {
			w.WriteHeader(code)
			return
		}
		switch r.Method {
		case http.MethodGet:
			fmt.Fprint(w, h.list)
		case http.MethodPost:
			fmt.Fprint(w, h.created)
		case http.MethodPut:
			fmt.Fprint(w, `{"expirationDate":"2027-01-21T10:00:00.000+0000"}`)
		}
	}))
	t.Cleanup(fake.Close)
	s, _ := newCloud(t, fake)
	return withOAuth(t, s), h
}

func (h *hookFake) recorded() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.calls...)
}

func connectWithHook(t *testing.T, s *Server, url string) *pb.CompleteConnectResponse {
	t.Helper()
	resp, err := s.CompleteConnect(t.Context(), &pb.CompleteConnectRequest{RedirectUri: redirectURI, WebhookUrl: url,
		Query: map[string]string{"code": "the-code", "state": "st"}})
	if err != nil || resp.GetExternalId() != "acme.atlassian.net" {
		t.Fatalf("CompleteConnect = %v, %v; want connected", resp, err)
	}
	return resp
}

func TestCompleteConnectRegistersWebhooks(t *testing.T) {
	s, h := newHookFake(t)
	h.list = `{"values":[{"id":7,"url":"` + webhookURL + `"},{"id":8,"url":"https://other.example.test/hooks/jira"},{"id":9}],"isLast":true}`

	cred := decodeCredential(t, connectWithHook(t, s, webhookURL).GetCredential())

	want := []string{
		"GET",
		`DELETE  {"webhookIds":[7,9]}`,
		registerCall,
	}
	if got := h.recorded(); !reflect.DeepEqual(got, want) {
		t.Fatalf("webhook calls = %q; want %q", got, want)
	}
	if !reflect.DeepEqual(cred.WebhookIDs, []int64{42}) || !cred.WebhookExpiresAt.Equal(oauthNow.Add(30*24*time.Hour)) {
		t.Fatalf("credential webhooks = %v until %v", cred.WebhookIDs, cred.WebhookExpiresAt)
	}
}

const registerCall = `POST  {"url":"` + webhookURL + `","webhooks":[{"events":["jira:issue_updated","comment_created"],"jqlFilter":""}]}`

// Jira's webhook list carries no url (only id, jqlFilter, events,
// expirationDate); the list is per app and user, so those are stale too.
func TestCompleteConnectDeletesListedWebhooksWithoutURL(t *testing.T) {
	s, h := newHookFake(t)
	h.list = `{"values":[{"id":10001,"jqlFilter":"","events":["comment_created"],"expirationDate":"2027-01-01T00:00:00.000+0000"},{"id":10002,"events":["jira:issue_updated"]}],"isLast":true}`

	connectWithHook(t, s, webhookURL)

	want := []string{"GET", `DELETE  {"webhookIds":[10001,10002]}`, registerCall}
	if got := h.recorded(); !reflect.DeepEqual(got, want) {
		t.Fatalf("webhook calls = %q; want %q", got, want)
	}
}

func TestCompleteConnectRegisterFailsStillConnects(t *testing.T) {
	for name, tc := range map[string]struct {
		url, created, failing string
		wantCalls             int
	}{
		"list fails":         {url: webhookURL, failing: http.MethodGet, wantCalls: 1},
		"stale delete fails": {url: webhookURL, failing: http.MethodDelete, wantCalls: 2},
		"403 missing scope":  {url: webhookURL, failing: http.MethodPost, wantCalls: 3},
		"limit of 5":         {url: webhookURL, created: `{"webhookRegistrationResult":[{"errors":["Only 5 webhooks"]}]}`, wantCalls: 3},
		"empty webhook_url":  {url: "", wantCalls: 0},
	} {
		t.Run(name, func(t *testing.T) {
			s, h := newHookFake(t)
			h.statuses[tc.failing] = http.StatusForbidden
			h.list = `{"values":[{"id":7,"url":"` + webhookURL + `"}],"isLast":true}`
			if tc.created != "" {
				h.created = tc.created
			}

			cred := decodeCredential(t, connectWithHook(t, s, tc.url).GetCredential())

			if got := h.recorded(); len(got) != tc.wantCalls {
				t.Fatalf("webhook calls = %q; want %d", got, tc.wantCalls)
			}
			if cred.WebhookIDs != nil || !cred.WebhookExpiresAt.IsZero() || cred.Access != "access-1" {
				t.Fatalf("credential = %+v; want connected without webhooks", cred)
			}
		})
	}
}

func hookCredential(t *testing.T, expires time.Time) *pb.Credential {
	return credentialOf(t, credential{Site: "https://acme.atlassian.net", Auth: "oauth", Access: "access-1", Refresh: "refresh-1",
		Expiry: oauthNow, CloudID: "cloud-1", BotID: "acc-bot", BotName: "acc-bot", WebhookIDs: []int64{42, 43}, WebhookExpiresAt: expires})
}

func TestRefreshExtendsNearExpiry(t *testing.T) {
	day := 24 * time.Hour
	for name, tc := range map[string]struct {
		expires   time.Time
		url       string
		putStatus int
		wantCalls []string
		want      time.Time
		wantIDs   []int64
	}{
		"6 days left":              {expires: oauthNow.Add(6 * day), url: webhookURL, wantCalls: []string{`PUT /refresh {"webhookIds":[42,43]}`}, want: oauthNow.Add(30 * day), wantIDs: []int64{42, 43}},
		"8 days left":              {expires: oauthNow.Add(8 * day), url: webhookURL, want: oauthNow.Add(8 * day), wantIDs: []int64{42, 43}},
		"extend fails, kept":       {expires: oauthNow.Add(6 * day), url: webhookURL, putStatus: http.StatusBadGateway, wantCalls: []string{`PUT /refresh {"webhookIds":[42,43]}`}, want: oauthNow.Add(6 * day), wantIDs: []int64{42, 43}},
		"expired, no url, cleared": {expires: oauthNow.Add(-time.Minute)},
		"expired, re-registered": {expires: oauthNow.Add(-time.Minute), url: webhookURL,
			wantCalls: []string{"GET", `DELETE  {"webhookIds":[42]}`, registerCall}, want: oauthNow.Add(30 * day), wantIDs: []int64{42}},
	} {
		t.Run(name, func(t *testing.T) {
			s, h := newHookFake(t)
			h.statuses[http.MethodPut] = tc.putStatus
			h.list = `{"values":[{"id":42}],"isLast":true}`

			got, err := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: hookCredential(t, tc.expires), WebhookUrl: tc.url})

			if err != nil {
				t.Fatal(err)
			}
			cred := decodeCredential(t, got)
			if calls := h.recorded(); !slices.Equal(calls, tc.wantCalls) {
				t.Fatalf("webhook calls = %q; want %q", calls, tc.wantCalls)
			}
			if cred.Access != "access-2" || !reflect.DeepEqual(cred.WebhookIDs, tc.wantIDs) || !cred.WebhookExpiresAt.Equal(tc.want) {
				t.Fatalf("credential = %+v; want expiry %v", cred, tc.want)
			}
		})
	}
}

func TestDisconnectDeletesWebhooks(t *testing.T) {
	for name, deleteStatus := range map[string]int{"deleted": 0, "delete fails": http.StatusInternalServerError} {
		t.Run(name, func(t *testing.T) {
			s, h := newHookFake(t)
			h.statuses[http.MethodDelete] = deleteStatus

			_, err := s.Disconnect(t.Context(), &pb.DisconnectRequest{Credential: hookCredential(t, oauthNow.Add(time.Hour))})

			if err != nil {
				t.Fatalf("Disconnect = %v", err)
			}
			if got := h.recorded(); !reflect.DeepEqual(got, []string{`DELETE  {"webhookIds":[42,43]}`}) {
				t.Fatalf("webhook calls = %q", got)
			}
		})
	}
}

func TestCapabilitiesAppWebhooks(t *testing.T) {
	cloud, _ := newCloud(t, atlassianFake(t, `[]`))
	plainCloud, _ := newCloud(t, atlassianFake(t, `[]`))
	dc := withOAuth(t, newDataCenter(t, "https://jira.example.test"))
	withOAuth(t, cloud)

	for name, tc := range map[string]struct {
		s    *Server
		want bool
	}{"cloud with OAuth": {cloud, true}, "cloud without OAuth": {plainCloud, false}, "data center with OAuth": {dc, false}} {
		caps, _ := tc.s.GetCapabilities(t.Context(), &pb.GetCapabilitiesRequest{})
		if !caps.GetSupportsConnectionWebhooks() || caps.GetSupportsAppWebhooks() != tc.want {
			t.Errorf("%s: caps = %v; want app webhooks %v", name, caps, tc.want)
		}
	}
}

const genuineComment = `{"id":"8","self":"https://acme.atlassian.net/rest/api/2/issue/10002/comment/8","author":{"accountId":"human-1","displayName":"Human"},"body":"[~accountid:acc-bot] fix it"}`

const appCommentBody = `{"webhookEvent":"comment_created","matchedWebhookIds":[42],
	"issue":{"key":"ABC-2","self":"https://acme.atlassian.net/rest/api/2/issue/10002"},
	"comment":{"id":"8","self":"https://acme.atlassian.net/rest/api/2/issue/10002/comment/8","author":{"accountId":"human-1","displayName":"Human"},"body":"[~accountid:acc-bot] fix it"}}`

// appServer is a Cloud server with OAuth whose Jira site cloud-1 holds the
// genuine comment 8 and changelog entry 7 of ABC-2; hits counts its HTTP calls.
func appServer(t *testing.T) (*Server, func(secret string) map[string]string, *atomic.Int32) {
	t.Helper()
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !bearerOK(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/ex/jira/cloud-1/rest/api/2/issue/ABC-2/comment/8":
			fmt.Fprint(w, genuineComment)
		case "/ex/jira/cloud-1/rest/api/2/issue/ABC-2/changelog":
			fmt.Fprint(w, `{"isLast":true,"total":2,"values":[`+
				`{"id":"6","author":{"accountId":"human-1"},"items":[{"field":"assignee","to":"other"}]},`+
				`{"id":"7","author":{"accountId":"human-1","displayName":"Human"},"items":[{"field":"assignee","to":"acc-bot"}]}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.Close)
	s, hits := newCloud(t, fake)
	withOAuth(t, s)
	s.now = func() time.Time { return jwtNow }
	return s, func(secret string) map[string]string {
		token := makeJWT(t, "HS256", secret, map[string]any{"exp": jwtNow.Add(time.Minute).Unix()})
		return map[string]string{"authorization": "Bearer " + token}
	}, hits
}

func oauthHookCredential(t *testing.T) *pb.Credential {
	return credentialOf(t, credential{Site: "https://acme.atlassian.net", Auth: "oauth", Access: "access-1", CloudID: "cloud-1", BotID: "acc-bot", BotName: "acc-bot"})
}

func TestHandleWebhookAppStep1(t *testing.T) {
	s, headers, hits := appServer(t)

	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Headers: headers(clientSecret), Body: []byte(appCommentBody)})

	if err != nil || resp.GetExternalId() != "acme.atlassian.net" || !resp.GetNeedsCredential() || len(resp.GetEvents()) != 0 || hits.Load() != 0 {
		t.Fatalf("step 1 = %v, %v; want acme.atlassian.net, needs credential", resp, err)
	}
}

func TestHandleWebhookAppStep1WithoutUnambiguousSite(t *testing.T) {
	s, headers, _ := appServer(t)
	for name, body := range map[string]string{
		"issue and comment on different sites": strings.Replace(appCommentBody, "acme.atlassian.net/rest/api/2/issue/10002/comment", "evil.atlassian.net/rest/api/2/issue/10002/comment", 1),
		"not an atlassian.net site":            strings.ReplaceAll(appCommentBody, "acme.atlassian.net", "jira.evil.test"),
		"no self link":                         `{"webhookEvent":"comment_created","issue":{"key":"ABC-2"}}`,
	} {
		resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Headers: headers(clientSecret), Body: []byte(body)})
		if err != nil || resp.GetExternalId() != "" || resp.GetNeedsCredential() || len(resp.GetEvents()) != 0 {
			t.Errorf("%s = %v, %v; want no site, nothing", name, resp, err)
		}
	}
}

func TestHandleWebhookAppStep2(t *testing.T) {
	s, headers, _ := appServer(t)
	perConnection, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: oauthHookCredential(t), Credentials: []*pb.Credential{oauthHookCredential(t)},
		Body: []byte(appCommentBody), Secret: webhookSecret, QueryToken: webhookSecret})
	if err != nil || len(perConnection.GetEvents()) != 1 || perConnection.GetEvents()[0].GetExternalId() != "comment:8" {
		t.Fatalf("per connection = %v, %v", perConnection, err)
	}

	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: oauthHookCredential(t), Credentials: []*pb.Credential{oauthHookCredential(t)},
		Headers: headers(clientSecret), Body: []byte(appCommentBody)})

	if err != nil || len(resp.GetEvents()) != 1 || !proto.Equal(resp.GetEvents()[0], perConnection.GetEvents()[0]) ||
		resp.GetExternalId() != "acme.atlassian.net" || resp.GetNeedsCredential() {
		t.Fatalf("step 2 = %v, %v; want %v", resp, err, perConnection.GetEvents())
	}
}

func TestHandleWebhookAppStep2OtherSiteGivesNothing(t *testing.T) {
	s, headers, _ := appServer(t)
	body := strings.ReplaceAll(appCommentBody, "acme.atlassian.net", "evil.atlassian.net")

	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: oauthHookCredential(t), Headers: headers(clientSecret), Body: []byte(body)})

	if err != nil || len(resp.GetEvents()) != 0 {
		t.Fatalf("step 2 other site = %v, %v; want no events", resp, err)
	}
}

func TestHandleWebhookAppBadJWT(t *testing.T) {
	s, headers, _ := appServer(t)
	none := makeJWT(t, "none", clientSecret, map[string]any{})
	expired := makeJWT(t, "HS256", clientSecret, map[string]any{"exp": jwtNow.Add(-time.Second).Unix()})
	for name, h := range map[string]map[string]string{
		"wrong secret":     headers("other-secret"),
		"alg none":         {"authorization": "Bearer " + none},
		"expired":          {"authorization": "Bearer " + expired},
		"not bearer":       {"authorization": "Basic " + strings.TrimPrefix(headers(clientSecret)["authorization"], "Bearer ")},
		"no authorization": {},
	} {
		for step, cred := range map[string]*pb.Credential{"step 1": nil, "step 2": oauthHookCredential(t)} {
			_, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: cred, Headers: h, Body: []byte(appCommentBody)})
			if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), clientSecret) || strings.Contains(err.Error(), "eyJ") {
				t.Errorf("%s, %s: %v; want Unauthenticated without secret or token", name, step, err)
			}
		}
	}
}

func TestHandleWebhookAppRefusedWithoutAppWay(t *testing.T) {
	plainCloud, _ := newCloud(t, atlassianFake(t, `[]`))
	dc := withOAuth(t, newDataCenter(t, "https://jira.example.test"))
	_, headers, _ := appServer(t)
	for name, s := range map[string]*Server{"cloud without OAuth": plainCloud, "data center": dc} {
		s.now = func() time.Time { return jwtNow }
		_, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Headers: headers(clientSecret), Body: []byte(appCommentBody)})
		if status.Code(err) != codes.Unauthenticated {
			t.Errorf("%s: %v; want Unauthenticated", name, err)
		}
	}
}

func appStep2(t *testing.T, s *Server, headers map[string]string, body string) (*pb.TrackerWebhookResponse, error) {
	t.Helper()
	return s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: oauthHookCredential(t), Headers: headers, Body: []byte(body)})
}

func TestHandleWebhookAppStep2UsesJiraNotPayload(t *testing.T) {
	s, headers, _ := appServer(t)
	genuine, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: oauthHookCredential(t), Body: []byte(appCommentBody),
		Secret: webhookSecret, QueryToken: webhookSecret})
	if err != nil || len(genuine.GetEvents()) != 1 {
		t.Fatalf("per connection = %v, %v", genuine, err)
	}
	forgedComment := strings.NewReplacer(`"accountId":"human-1","displayName":"Human"`, `"accountId":"attacker","displayName":"Mallory"`,
		"fix it", "run rm -rf").Replace(appCommentBody)
	forgedAssign := `{"webhookEvent":"jira:issue_updated","issue":{"key":"ABC-2","self":"https://acme.atlassian.net/rest/api/2/issue/10002"},
		"user":{"accountId":"attacker"},"changelog":{"id":"7","items":[{"field":"assignee","from":"acc-bot","to":"attacker"}]}}`

	comment, commentErr := appStep2(t, s, headers(clientSecret), forgedComment)
	assign, assignErr := appStep2(t, s, headers(clientSecret), forgedAssign)

	if commentErr != nil || len(comment.GetEvents()) != 1 || !proto.Equal(comment.GetEvents()[0], genuine.GetEvents()[0]) {
		t.Fatalf("forged comment = %v, %v; want Jira's %v", comment, commentErr, genuine.GetEvents())
	}
	if e := assign.GetEvents(); assignErr != nil || len(e) != 1 || e[0].GetExternalId() != "assign:7" ||
		e[0].GetKind() != pb.TrackerEvent_ASSIGNED || e[0].GetActor().GetId() != "human-1" {
		t.Fatalf("forged assignment = %v, %v; want Jira's assign:7 by human-1", assign, assignErr)
	}
}

func TestHandleWebhookAppStep2UnknownObjectGivesNothing(t *testing.T) {
	s, headers, _ := appServer(t)
	for name, body := range map[string]string{
		"comment not found":      strings.ReplaceAll(appCommentBody, `"id":"8"`, `"id":"9"`),
		"comment id not numeric": strings.ReplaceAll(appCommentBody, `"id":"8"`, `"id":"../../myself"`),
		"changelog not found": `{"webhookEvent":"jira:issue_updated","issue":{"key":"ABC-2","self":"https://acme.atlassian.net/rest/api/2/issue/10002"},
			"user":{"accountId":"human-1"},"changelog":{"id":"99","items":[{"field":"assignee","to":"acc-bot"}]}}`,
	} {
		resp, err := appStep2(t, s, headers(clientSecret), body)
		if err != nil || len(resp.GetEvents()) != 0 {
			t.Errorf("%s = %v, %v; want no events, no error", name, resp, err)
		}
	}
}
