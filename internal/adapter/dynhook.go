package adapter

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"
)

const (
	webhookAPI = "/rest/api/3/webhook"
	// webhookLife is how long Jira Cloud keeps a dynamic webhook unless extended.
	webhookLife = 30 * 24 * time.Hour
	// webhookExtendMargin: RefreshCredential extends webhooks expiring sooner.
	webhookExtendMargin = 7 * 24 * time.Hour
)

// webhookEvents are the two events polling reports: assignments come from
// issue changelogs, mentions from new comments.
var webhookEvents = []string{"jira:issue_updated", "comment_created"}

type webhookIDs struct {
	WebhookIDs []int64 `json:"webhookIds"`
}

// registerWebhooks registers one dynamic webhook for both events at url in
// the connection's site. It first deletes the app's listed webhooks with the
// same url or none (Jira's list usually omits it), so reconnecting does not
// run into Jira's limit of 5 per app, user and site (the list is per app and
// user, one connection per site, so these are only its own). The expiry is
// taken from the local clock; Jira's own is at most a request's duration later.
// ponytail: one list page; Jira allows only 5 such webhooks anyway.
func (s *Server) registerWebhooks(ctx context.Context, c conn, url string) ([]int64, time.Time, error) {
	var page struct {
		Values []struct {
			ID  int64
			URL string
		}
	}
	if err := c.call(ctx, http.MethodGet, webhookAPI, nil, nil, &page); err != nil {
		return nil, time.Time{}, err
	}
	var stale []int64
	for _, hook := range page.Values {
		if hook.URL == url || hook.URL == "" {
			stale = append(stale, hook.ID)
		}
	}
	if len(stale) != 0 {
		if err := s.deleteWebhooks(ctx, c, stale); err != nil {
			return nil, time.Time{}, err
		}
	}
	type registration struct {
		Events    []string `json:"events"`
		JQLFilter string   `json:"jqlFilter"`
	}
	body := struct {
		URL      string         `json:"url"`
		Webhooks []registration `json:"webhooks"`
	}{url, []registration{{Events: webhookEvents}}}
	var result struct {
		WebhookRegistrationResult []struct{ CreatedWebhookID int64 }
	}
	expires := s.now().Add(webhookLife)
	if err := c.call(ctx, http.MethodPost, webhookAPI, nil, body, &result); err != nil {
		return nil, time.Time{}, err
	}
	var ids []int64
	for _, r := range result.WebhookRegistrationResult {
		if r.CreatedWebhookID != 0 {
			ids = append(ids, r.CreatedWebhookID)
		}
	}
	if len(ids) == 0 { // per-webhook errors, e.g. the limit of 5
		return nil, time.Time{}, errors.New("Jira registered no webhook")
	}
	return ids, expires, nil
}

// extendWebhooks pushes the expiry of ids another 30 days out.
func (s *Server) extendWebhooks(ctx context.Context, c conn, ids []int64) (time.Time, error) {
	expires := s.now().Add(webhookLife)
	if err := c.call(ctx, http.MethodPut, webhookAPI+"/refresh", nil, webhookIDs{ids}, nil); err != nil {
		return time.Time{}, err
	}
	return expires, nil
}

func (s *Server) deleteWebhooks(ctx context.Context, c conn, ids []int64) error {
	return c.call(ctx, http.MethodDelete, webhookAPI, nil, webhookIDs{ids}, nil)
}

// connectWebhooks registers the dynamic webhooks for a new Cloud OAuth
// connection. Any failure (missing scope, the limit of 5, no public URL)
// leaves the connection without webhooks; polling covers it.
func (s *Server) connectWebhooks(ctx context.Context, c *conn, url string) {
	if url == "" {
		s.noPublicURL.Do(func() {
			slog.Info("no public webhook URL; Jira Cloud connections rely on polling")
		})
		return
	}
	ids, expires, err := s.registerWebhooks(ctx, *c, url)
	if err != nil {
		slog.Warn("Jira webhook registration failed, polling only", "site", c.base.Host, "error", err)
		return
	}
	c.cred.WebhookIDs, c.cred.WebhookExpiresAt = ids, expires
}

// renewWebhooks extends the connection's webhooks when they expire within 7
// days; a failure keeps the old expiry, so the next refresh tries again.
// Expired ones (Jira deleted them) are registered anew at url, if set.
func (s *Server) renewWebhooks(ctx context.Context, c *conn, url string) {
	if len(c.cred.WebhookIDs) == 0 || c.cred.WebhookExpiresAt.Sub(s.now()) >= webhookExtendMargin {
		return
	}
	if !c.cred.WebhookExpiresAt.After(s.now()) { // Jira deleted them already
		c.cred.WebhookIDs, c.cred.WebhookExpiresAt = nil, time.Time{}
		s.connectWebhooks(ctx, c, url)
		return
	}
	expires, err := s.extendWebhooks(ctx, *c, c.cred.WebhookIDs)
	if err != nil {
		slog.Warn("Jira webhook extension failed", "site", c.base.Host, "error", err)
		return
	}
	c.cred.WebhookExpiresAt = expires
}
