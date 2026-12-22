package adapter

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	authOAuth        = "oauth"
	authToken        = "token" // same as a missing auth, per spec
	atlassianAuthURL = "https://auth.atlassian.com"
	atlassianAPIURL  = "https://api.atlassian.com"
	cloudScopes      = "read:jira-work write:jira-work read:jira-user manage:jira-webhook offline_access"
	dataCenterScope  = "WRITE"
	// refreshMargin renews the access token well before it expires.
	refreshMargin = 10 * time.Minute
	// defaultTokenLife applies when the token response omits expires_in
	// (Atlassian access tokens live 1 h), so refresh_after is always set.
	defaultTokenLife = time.Hour
)

var cloudIDPattern = regexp.MustCompile(`^[A-Za-z0-9-]+$`)

// cloudAPI is the API base for an OAuth connection to the Cloud site cloudID.
func cloudAPI(cloudID string) *url.URL {
	u, _ := url.Parse(atlassianAPIURL + "/ex/jira/" + cloudID) // pattern-checked id: cannot fail
	return u
}

func (s *Server) oauthEnabled() bool { return s.clientID != "" && s.clientSecret != "" }

func (s *Server) oauthDisabled() error {
	return status.Error(codes.FailedPrecondition, "Jira OAuth is not configured; connect by form")
}

// BeginConnect returns the consent page: Atlassian 3LO on Cloud, the
// server's own OAuth 2.0 provider (incoming link) on Data Center. The
// consenting user becomes the bot, so consent with a technical user.
func (s *Server) BeginConnect(_ context.Context, req *pb.BeginConnectRequest) (*pb.BeginConnectResponse, error) {
	if !s.oauthEnabled() {
		return nil, s.oauthDisabled()
	}
	if req.GetRedirectUri() == "" || req.GetState() == "" {
		return nil, status.Error(codes.InvalidArgument, "redirect_uri and state are required")
	}
	q := url.Values{"client_id": {s.clientID}, "redirect_uri": {req.GetRedirectUri()}, "response_type": {"code"}, "state": {req.GetState()}}
	if s.cloud {
		q.Set("audience", "api.atlassian.com")
		q.Set("scope", cloudScopes)
		q.Set("prompt", "consent")
		return &pb.BeginConnectResponse{Url: atlassianAuthURL + "/authorize?" + q.Encode()}, nil
	}
	q.Set("scope", dataCenterScope)
	return &pb.BeginConnectResponse{Url: strings.TrimRight(s.base.String(), "/") + "/rest/oauth2/latest/authorize?" + q.Encode()}, nil
}

func (s *Server) tokenURL() string {
	if s.cloud {
		return atlassianAuthURL + "/oauth/token"
	}
	return strings.TrimRight(s.base.String(), "/") + "/rest/oauth2/latest/token"
}

// completeOAuth trades the callback's code for tokens and identifies the
// connection like the form does: Cloud by the granted site's host (cloudId
// only picks the API base), Data Center by serverId.
func (s *Server) completeOAuth(ctx context.Context, req *pb.CompleteConnectRequest) (*pb.CompleteConnectResponse, error) {
	if !s.oauthEnabled() {
		return nil, s.oauthDisabled()
	}
	code := req.GetQuery()["code"]
	if code == "" {
		return nil, status.Error(codes.InvalidArgument, "authorization code missing (consent denied?)")
	}
	if req.GetQuery()["state"] == "" { // the orchestrator checked it; refuse a callback without one anyway
		return nil, status.Error(codes.InvalidArgument, "state missing")
	}
	cred, err := s.token(ctx, url.Values{"grant_type": {"authorization_code"}, "code": {code}, "redirect_uri": {req.GetRedirectUri()}})
	if err != nil {
		return nil, err
	}
	c := conn{http: s.http, markup: s.markup, base: s.base, cloud: s.cloud, cred: cred}
	if s.cloud {
		if err := c.grantedSite(ctx); err != nil {
			return nil, err
		}
	} else {
		c.cred.Site, c.cred.RedirectURI = s.base.String(), req.GetRedirectUri()
	}
	var me user
	if err := c.request(ctx, http.MethodGet, "/myself", nil, nil, &me); err != nil {
		return nil, grpcError(err)
	}
	c.cred.BotID, c.cred.BotName = c.userID(me), c.username(me)
	if c.cred.BotID == "" || c.cred.BotName == "" {
		return nil, status.Error(codes.Unavailable, "Jira did not return the consenting user's identity")
	}
	externalID := c.base.Host
	if !s.cloud {
		var info struct{ ServerID string }
		if err := c.request(ctx, http.MethodGet, "/serverInfo", nil, nil, &info); err != nil {
			return nil, grpcError(err)
		}
		if info.ServerID == "" {
			return nil, status.Error(codes.Unavailable, "Jira did not return a server id")
		}
		externalID = info.ServerID
	} else {
		s.connectWebhooks(ctx, &c, req.GetWebhookUrl())
	}
	return &pb.CompleteConnectResponse{Credential: oauthCredential(c.cred), Label: c.base.Host + " (" + me.DisplayName + ")", ExternalId: externalID}, nil
}

// grantedSite reads the one Jira Cloud site the grant covers. Several sites
// would need a picker; the form connects one site explicitly instead.
func (c *conn) grantedSite(ctx context.Context) error {
	var resources []struct{ ID, URL string }
	api, _ := url.Parse(atlassianAPIURL)
	err := request(ctx, c.http, api, "/oauth/token/accessible-resources", http.MethodGet, nil, func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+c.cred.Access)
	}, nil, &resources)
	switch {
	case err != nil:
		return grpcError(err)
	case len(resources) == 0:
		return status.Error(codes.FailedPrecondition, "keine Jira-Site freigegeben")
	case len(resources) > 1:
		return status.Error(codes.FailedPrecondition, "mehrere Jira-Sites; bitte per Formular verbinden")
	}
	site, ok := normalizeCloudSite(resources[0].URL)
	if !ok || !cloudIDPattern.MatchString(resources[0].ID) {
		return status.Error(codes.Unavailable, "Atlassian returned an unexpected Jira site")
	}
	c.cred.Site, c.cred.CloudID = site, resources[0].ID
	c.base, _ = url.Parse(site)
	c.api = cloudAPI(c.cred.CloudID)
	return nil
}

func oauthCredential(cred credential) *pb.Credential {
	data, _ := json.Marshal(cred) // plain struct: cannot fail
	out := &pb.Credential{Data: data}
	if !cred.Expiry.IsZero() {
		out.RefreshAfter = timestamppb.New(cred.Expiry.Add(-refreshMargin))
	}
	return out
}

// RefreshCredential renews an OAuth grant (Cloud rotates the refresh token);
// a form credential's static token comes back unchanged and a revoked one
// shows up as UNAUTHENTICATED on the next call.
func (s *Server) RefreshCredential(ctx context.Context, req *pb.RefreshCredentialRequest) (*pb.Credential, error) {
	c, err := s.connection(req.GetCredential())
	if err != nil {
		return nil, err
	}
	if c.cred.Auth != authOAuth {
		return req.GetCredential(), nil
	}
	if c.cred.Refresh == "" {
		return nil, status.Error(codes.Unauthenticated, "Jira OAuth credential has no refresh token")
	}
	if !s.oauthEnabled() { // operator config lost: retry later, do not force re-consent
		return nil, status.Error(codes.Unavailable, "Jira OAuth is not configured; cannot refresh")
	}
	form := url.Values{"grant_type": {"refresh_token"}, "refresh_token": {c.cred.Refresh}}
	if c.cred.RedirectURI != "" {
		form.Set("redirect_uri", c.cred.RedirectURI)
	}
	fresh, err := s.token(ctx, form)
	if err != nil {
		return nil, err
	}
	c.cred.Access, c.cred.Expiry = fresh.Access, fresh.Expiry
	if fresh.Refresh != "" {
		c.cred.Refresh = fresh.Refresh
	}
	s.renewWebhooks(ctx, &c, req.GetWebhookUrl())
	return oauthCredential(c.cred), nil
}

// Disconnect revokes nothing: neither Atlassian 3LO nor the Data Center
// provider has a token revocation endpoint for apps. The user removes the
// grant in their Atlassian or Jira profile; a form token belongs to the tenant.
// It deletes the connection's dynamic webhooks; a failure is only logged, as
// Jira drops them after 30 days anyway.
func (s *Server) Disconnect(ctx context.Context, req *pb.DisconnectRequest) (*pb.DisconnectResponse, error) {
	c, err := s.connection(req.GetCredential())
	if err == nil && c.cred.Auth == authOAuth && len(c.cred.WebhookIDs) != 0 {
		if err := s.deleteWebhooks(ctx, c, c.cred.WebhookIDs); err != nil {
			slog.Warn("Jira webhook deletion failed; Jira drops them on expiry", "site", c.base.Host, "error", err)
		}
	}
	return &pb.DisconnectResponse{}, nil
}

// token calls the token endpoint with the app's client credentials. Errors
// carry the HTTP status and OAuth error code only: the body may echo the grant.
func (s *Server) token(ctx context.Context, form url.Values) (credential, error) {
	form.Set("client_id", s.clientID)
	form.Set("client_secret", s.clientSecret)
	issued := s.now()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.tokenURL(), strings.NewReader(form.Encode()))
	if err != nil {
		return credential{}, status.Error(codes.Internal, "build token request")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return credential{}, grpcError(err)
	}
	defer resp.Body.Close()
	var body struct {
		AccessToken  string `json:"access_token"`
		RefreshToken string `json:"refresh_token"`
		ExpiresIn    int64  `json:"expires_in"`
		Error        string `json:"error"`
	}
	decodeErr := json.NewDecoder(resp.Body).Decode(&body)
	switch {
	case body.Error == "invalid_grant":
		return credential{}, status.Error(codes.Unauthenticated, "Jira rejected the OAuth grant (invalid_grant)")
	case resp.StatusCode != http.StatusOK:
		return credential{}, status.Error(codes.Unavailable, "Jira token endpoint returned HTTP "+strconv.Itoa(resp.StatusCode)+" "+oauthCode(body.Error))
	case decodeErr != nil || body.AccessToken == "":
		return credential{}, status.Error(codes.Unavailable, "Jira token response without access_token")
	}
	life := defaultTokenLife
	if body.ExpiresIn > 0 {
		life = time.Duration(body.ExpiresIn) * time.Second
	}
	return credential{Auth: authOAuth, Access: body.AccessToken, Refresh: body.RefreshToken, Expiry: issued.Add(life)}, nil
}

// oauthCode keeps only a well-formed OAuth error code (RFC 6749: [a-z_]).
func oauthCode(code string) string {
	if strings.Trim(code, "abcdefghijklmnopqrstuvwxyz_") != "" {
		return ""
	}
	return code
}
