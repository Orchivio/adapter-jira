package adapter

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	clientID     = "app-id"
	clientSecret = "app-secret-value"
	redirectURI  = "https://orchivio.example.test/oauth/callback/jira"
)

var oauthNow = time.Date(2026, 11, 26, 10, 0, 0, 0, time.UTC)

func withOAuth(t *testing.T, s *Server) *Server {
	t.Helper()
	s.clientID, s.clientSecret = clientID, clientSecret
	s.now = func() time.Time { return oauthNow }
	return s
}

// tokenEndpoint trades "the-code" for access-1/refresh-1 and refresh-1 for
// access-2/refresh-2 (rotated); anything else is invalid_grant, with the
// grant echoed in the description as some servers do. It reports whether it
// handled the request.
func tokenEndpoint(t *testing.T, w http.ResponseWriter, r *http.Request, path string, wantRefreshRedirect bool) bool {
	if r.URL.Path != path {
		return false
	}
	_ = r.ParseForm()
	form := r.PostForm
	if form.Get("client_id") != clientID || form.Get("client_secret") != clientSecret {
		w.WriteHeader(http.StatusUnauthorized)
		return true
	}
	switch {
	case form.Get("grant_type") == "authorization_code" && form.Get("code") == "the-code" && form.Get("redirect_uri") == redirectURI:
		fmt.Fprint(w, `{"access_token":"access-1","refresh_token":"refresh-1","expires_in":3600}`)
	case form.Get("grant_type") == "refresh_token" && form.Get("refresh_token") == "refresh-1":
		if got := form.Get("redirect_uri"); (got == redirectURI) != wantRefreshRedirect {
			t.Errorf("refresh redirect_uri = %q", got)
		}
		fmt.Fprint(w, `{"access_token":"access-2","refresh_token":"refresh-2","expires_in":3600}`)
	default:
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `{"error":"invalid_grant","error_description":"bad `+form.Get("code")+form.Get("refresh_token")+`"}`)
	}
	return true
}

func bearerOK(r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	return auth == "Bearer access-1" || auth == "Bearer access-2"
}

// atlassianFake answers for auth.atlassian.com and api.atlassian.com (all
// hosts land here); resources is the accessible-resources body.
func atlassianFake(t *testing.T, resources string) *httptest.Server {
	t.Helper()
	fake := httptest.NewServer(atlassianHandler(t, resources))
	t.Cleanup(fake.Close)
	return fake
}

func atlassianHandler(t *testing.T, resources string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if tokenEndpoint(t, w, r, "/oauth/token", false) {
			if r.Host != "auth.atlassian.com" {
				t.Errorf("token host = %s", r.Host)
			}
			return
		}
		if !bearerOK(r) || r.Host != "api.atlassian.com" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/oauth/token/accessible-resources":
			fmt.Fprint(w, resources)
		case "/ex/jira/cloud-1/rest/api/2/myself":
			fmt.Fprint(w, `{"accountId":"acc-bot","displayName":"Orchivio Bot"}`)
		case "/ex/jira/cloud-1/rest/api/2/issue/ABC-1":
			fmt.Fprint(w, `{"key":"ABC-1","fields":{"summary":"Via OAuth"}}`)
		default:
			http.NotFound(w, r)
		}
	}
}

func completeOAuth(t *testing.T, s *Server, code string) (*pb.CompleteConnectResponse, error) {
	t.Helper()
	return s.CompleteConnect(t.Context(), &pb.CompleteConnectRequest{RedirectUri: redirectURI, Query: map[string]string{"code": code, "state": "st"}})
}

func decodeCredential(t *testing.T, c *pb.Credential) credential {
	t.Helper()
	var got credential
	if err := json.Unmarshal(c.GetData(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestJiraCloudOAuthBeginURL(t *testing.T) {
	s, _ := newCloud(t, atlassianFake(t, `[]`))
	withOAuth(t, s)

	resp, err := s.BeginConnect(t.Context(), &pb.BeginConnectRequest{Tenant: "acme", RedirectUri: redirectURI, State: "st-1"})

	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(resp.GetUrl())
	q := u.Query()
	if u.Host != "auth.atlassian.com" || u.Path != "/authorize" || q.Get("audience") != "api.atlassian.com" ||
		q.Get("client_id") != clientID || q.Get("scope") != "read:jira-work write:jira-work read:jira-user manage:jira-webhook offline_access" ||
		q.Get("redirect_uri") != redirectURI || q.Get("state") != "st-1" || q.Get("response_type") != "code" ||
		strings.Contains(resp.GetUrl(), clientSecret) {
		t.Fatalf("authorize URL = %s", resp.GetUrl())
	}
}

func TestJiraCloudOAuthComplete(t *testing.T) {
	s, _ := newCloud(t, atlassianFake(t, `[{"id":"cloud-1","url":"https://acme.atlassian.net","name":"acme"}]`))
	withOAuth(t, s)
	caps, _ := s.GetCapabilities(t.Context(), &pb.GetCapabilitiesRequest{})

	resp, err := completeOAuth(t, s, "the-code")
	if err != nil {
		t.Fatal(err)
	}
	ticket, ticketErr := s.GetTicket(t.Context(), &pb.GetTicketRequest{TicketRef: "ABC-1", Credential: resp.GetCredential()})
	refreshed, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: resp.GetCredential()})

	expiry := oauthNow.Add(time.Hour)
	want := credential{Site: "https://acme.atlassian.net", Auth: "oauth", Access: "access-1", Refresh: "refresh-1", Expiry: expiry,
		CloudID: "cloud-1", BotID: "acc-bot", BotName: "acc-bot"}
	if !caps.GetSupportsOauthConnect() || resp.GetExternalId() != "acme.atlassian.net" || resp.GetLabel() != "acme.atlassian.net (Orchivio Bot)" ||
		!reflect.DeepEqual(decodeCredential(t, resp.GetCredential()), want) || !resp.GetCredential().GetRefreshAfter().AsTime().Equal(expiry.Add(-10*time.Minute)) {
		t.Fatalf("CompleteConnect = %v; credential %+v", resp, decodeCredential(t, resp.GetCredential()))
	}
	if ticketErr != nil || ticket.GetTitle() != "Via OAuth" || ticket.GetUrl() != "https://acme.atlassian.net/browse/ABC-1" {
		t.Fatalf("GetTicket = %v, %v", ticket, ticketErr)
	}
	want.Access, want.Refresh = "access-2", "refresh-2"
	if refreshErr != nil || !reflect.DeepEqual(decodeCredential(t, refreshed), want) {
		t.Fatalf("RefreshCredential = %v, %v", refreshed, refreshErr)
	}
}

func TestJiraCloudOAuthMultipleSitesRejected(t *testing.T) {
	s, _ := newCloud(t, atlassianFake(t, `[{"id":"cloud-1","url":"https://acme.atlassian.net"},{"id":"cloud-2","url":"https://other.atlassian.net"}]`))
	withOAuth(t, s)

	_, err := completeOAuth(t, s, "the-code")

	if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "mehrere Jira-Sites; bitte per Formular verbinden" {
		t.Fatalf("CompleteConnect = %v", err)
	}
}

func dataCenterOAuthFake(t *testing.T) *httptest.Server {
	t.Helper()
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tokenEndpoint(t, w, r, "/jira/rest/oauth2/latest/token", true) {
			return
		}
		if !bearerOK(r) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/jira/rest/api/2/myself":
			fmt.Fprint(w, `{"key":"JIRAUSER1","name":"orchivio-bot","displayName":"Orchivio Bot"}`)
		case "/jira/rest/api/2/serverInfo":
			fmt.Fprint(w, `{"serverId":"SRV-1"}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(fake.Close)
	return fake
}

func TestJiraDCOAuthComplete(t *testing.T) {
	fake := dataCenterOAuthFake(t)
	s := withOAuth(t, newDataCenter(t, fake.URL+"/jira"))

	begin, beginErr := s.BeginConnect(t.Context(), &pb.BeginConnectRequest{RedirectUri: redirectURI, State: "st-1"})
	resp, err := completeOAuth(t, s, "the-code")
	if beginErr != nil || err != nil {
		t.Fatal(beginErr, err)
	}
	refreshed, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: resp.GetCredential()})

	u, _ := url.Parse(begin.GetUrl())
	if u.Path != "/jira/rest/oauth2/latest/authorize" || u.Query().Get("scope") != "WRITE" || u.Query().Get("state") != "st-1" ||
		u.Query().Get("client_id") != clientID || u.Query().Get("redirect_uri") != redirectURI {
		t.Fatalf("authorize URL = %s", begin.GetUrl())
	}
	got := decodeCredential(t, resp.GetCredential())
	if resp.GetExternalId() != "SRV-1" || got.Auth != "oauth" || got.Access != "access-1" || got.BotID != "JIRAUSER1" || got.BotName != "orchivio-bot" {
		t.Fatalf("CompleteConnect = %v; credential %+v", resp, got)
	}
	if refreshErr != nil || decodeCredential(t, refreshed).Access != "access-2" {
		t.Fatalf("RefreshCredential = %v, %v", refreshed, refreshErr)
	}
}

func TestJiraOAuthInvalidGrantIsUnauthenticated(t *testing.T) {
	s := withOAuth(t, newDataCenter(t, dataCenterOAuthFake(t).URL+"/jira"))
	stale := credentialOf(t, credential{Auth: "oauth", Access: "access-0", Refresh: "refresh-revoked", BotID: "JIRAUSER1", BotName: "orchivio-bot"})

	_, completeErr := completeOAuth(t, s, "used-code")
	_, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: stale})

	for _, err := range []error{completeErr, refreshErr} {
		if status.Code(err) != codes.Unauthenticated || strings.Contains(err.Error(), "used-code") ||
			strings.Contains(err.Error(), "refresh-revoked") || strings.Contains(err.Error(), clientSecret) {
			t.Errorf("err = %v; want Unauthenticated without secrets", err)
		}
	}
}

func TestJiraOAuthNotOfferedWithoutClientID(t *testing.T) {
	s := newDataCenter(t, "https://jira.example.test")
	s.clientSecret = clientSecret // a secret alone does not enable OAuth

	caps, _ := s.GetCapabilities(t.Context(), &pb.GetCapabilitiesRequest{})
	_, beginErr := s.BeginConnect(t.Context(), &pb.BeginConnectRequest{RedirectUri: redirectURI, State: "st"})
	_, completeErr := completeOAuth(t, s, "the-code")

	if caps.GetSupportsOauthConnect() || status.Code(beginErr) != codes.FailedPrecondition || status.Code(completeErr) != codes.FailedPrecondition {
		t.Fatalf("oauth offered %v; BeginConnect %v; CompleteConnect %v", caps.GetSupportsOauthConnect(), beginErr, completeErr)
	}
}

func TestJiraFormCredentialStillUsesToken(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fakeToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `{"key":"ABC-1","fields":{"summary":"Form"}}`)
	}))
	t.Cleanup(fake.Close)
	s := withOAuth(t, newDataCenter(t, fake.URL))
	cred := dcCredential(t)

	ticket, err := s.GetTicket(t.Context(), &pb.GetTicketRequest{TicketRef: "ABC-1", Credential: cred})
	refreshed, refreshErr := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if err != nil || ticket.GetTitle() != "Form" {
		t.Errorf("GetTicket = %v, %v", ticket, err)
	}
	if refreshErr != nil || string(refreshed.GetData()) != string(cred.GetData()) || refreshed.GetRefreshAfter() != nil {
		t.Errorf("RefreshCredential = %v, %v", refreshed, refreshErr)
	}
}

func TestJiraCloudOAuthWebhookNamesSiteHost(t *testing.T) {
	s, _ := newCloud(t, atlassianFake(t, `[]`))
	cred := credentialOf(t, credential{Site: "https://acme.atlassian.net", Auth: "oauth", Access: "access-1", CloudID: "cloud-1", BotID: "acc-bot", BotName: "acc-bot"})
	body := `{"webhookEvent":"comment_created","issue":{"key":"ABC-2","self":"https://other.atlassian.net/rest/api/2/issue/1"}}`

	resp, err := s.HandleWebhook(t.Context(), &pb.HandleWebhookRequest{Credential: cred, Body: []byte(body), Secret: webhookSecret, QueryToken: webhookSecret})

	if err != nil || resp.GetExternalId() != "acme.atlassian.net" {
		t.Fatalf("HandleWebhook = %v, %v", resp, err)
	}
}

func TestJiraOAuthRefreshWithoutConfigIsUnavailable(t *testing.T) {
	s := newDataCenter(t, dataCenterOAuthFake(t).URL+"/jira") // restarted without JIRA_CLIENT_ID
	cred := credentialOf(t, credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", BotID: "JIRAUSER1", BotName: "orchivio-bot"})

	_, err := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if status.Code(err) != codes.Unavailable {
		t.Fatalf("RefreshCredential = %v; want Unavailable", err)
	}
}

func TestJiraOAuthCompleteRequiresState(t *testing.T) {
	s := withOAuth(t, newDataCenter(t, dataCenterOAuthFake(t).URL+"/jira"))

	_, err := s.CompleteConnect(t.Context(), &pb.CompleteConnectRequest{RedirectUri: redirectURI, Query: map[string]string{"code": "the-code"}})

	if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "state") {
		t.Fatalf("CompleteConnect = %v; want InvalidArgument state", err)
	}
}

func TestJiraOAuthMissingExpiresInDefaultsToAnHour(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"access_token":"access-2","refresh_token":"refresh-2"}`)
	}))
	t.Cleanup(fake.Close)
	s := withOAuth(t, newDataCenter(t, fake.URL))
	cred := credentialOf(t, credential{Auth: "oauth", Access: "access-1", Refresh: "refresh-1", BotID: "JIRAUSER1", BotName: "orchivio-bot"})

	got, err := s.RefreshCredential(t.Context(), &pb.RefreshCredentialRequest{Credential: cred})

	if err != nil || !got.GetRefreshAfter().AsTime().Equal(oauthNow.Add(50*time.Minute)) {
		t.Fatalf("RefreshCredential = %v, %v", got, err)
	}
}

func TestJiraExplicitTokenAuthEqualsMissing(t *testing.T) {
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+fakeToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		fmt.Fprint(w, `{"key":"ABC-1","fields":{"summary":"Form"}}`)
	}))
	t.Cleanup(fake.Close)
	s := newDataCenter(t, fake.URL)
	cred := credentialOf(t, credential{Auth: "token", Token: fakeToken, BotID: "JIRAUSER1", BotName: "orchivio-bot"})

	ticket, err := s.GetTicket(t.Context(), &pb.GetTicketRequest{TicketRef: "ABC-1", Credential: cred})

	if err != nil || ticket.GetTitle() != "Form" {
		t.Fatalf("GetTicket = %v, %v", ticket, err)
	}
	other := credentialOf(t, credential{Auth: "basic", Token: fakeToken, BotID: "JIRAUSER1", BotName: "orchivio-bot"})
	if _, err := s.GetTicket(t.Context(), &pb.GetTicketRequest{TicketRef: "ABC-1", Credential: other}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown auth = %v; want InvalidArgument", err)
	}
}
