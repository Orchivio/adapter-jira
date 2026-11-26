//go:build conformance

// Package conformancefake stands in for the Jira Data Center REST API with
// exactly what orchivio-conformance needs: one ticket, one status, one valid
// token and, on request, one comment. It is built only with -tags conformance.
package conformancefake

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"
)

const (
	Token         = "conformance-token"
	Ticket        = "ORC-1"
	Status        = "Done"
	WebhookSecret = "conformance-webhook-secret"
	commentID     = "10001"
	transitionID  = "31"
)

// Fake is the running stand-in; URL is the Jira base URL.
type Fake struct {
	*httptest.Server
	mu        sync.Mutex
	state     string
	commentAt time.Time // zero until the first comment read creates the one event
}

// Start serves the fake on a local port until Close.
func Start() *Fake {
	f := &Fake{state: "To Do"}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /rest/api/2/search", f.search)
	mux.HandleFunc("GET /rest/api/2/issue/{key}", f.issue)
	mux.HandleFunc("GET /rest/api/2/issue/{key}/comment", f.comments)
	mux.HandleFunc("GET /rest/api/2/issue/{key}/transitions", f.transitions)
	mux.HandleFunc("POST /rest/api/2/issue/{key}/transitions", f.transition)
	f.Server = httptest.NewServer(f.auth(mux))
	return f
}

// Credential is the stored Data Center credential for Token.
func (f *Fake) Credential() []byte {
	data, _ := json.Marshal(map[string]string{"site": f.URL, "token": Token, "botId": "orchivio-bot", "botName": "orchivio"})
	return data
}

// Webhook returns a comment_created webhook for the one comment, signed with WebhookSecret.
func (f *Fake) Webhook() (secret string, body []byte, headers map[string]string) {
	body, _ = json.Marshal(map[string]any{"webhookEvent": "comment_created",
		"issue": map[string]string{"key": Ticket, "self": f.URL + "/rest/api/2/issue/" + Ticket}, "comment": comment(time.Now())})
	mac := hmac.New(sha256.New, []byte(WebhookSecret))
	mac.Write(body)
	return WebhookSecret, body, map[string]string{"x-hub-signature": "sha256=" + hex.EncodeToString(mac.Sum(nil))}
}

func (f *Fake) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+Token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		next.ServeHTTP(w, r)
	})
}

// comment is the one event. It is created at the first read, a second ahead,
// so it is newer than any cursor the adapter set before asking.
func (f *Fake) comment() map[string]any {
	if f.commentAt.IsZero() {
		f.commentAt = time.Now().Add(time.Second)
	}
	return comment(f.commentAt)
}

func comment(created time.Time) map[string]any {
	return map[string]any{"id": commentID, "body": "conformance comment", "created": created,
		"author": map[string]string{"key": "conformance-human", "name": "human", "displayName": "Human"}}
}

func reply(w http.ResponseWriter, v any) { _ = json.NewEncoder(w).Encode(v) }

func known(w http.ResponseWriter, r *http.Request) bool {
	if r.PathValue("key") != Ticket {
		w.WriteHeader(http.StatusNotFound)
		return false
	}
	return true
}

func (f *Fake) search(w http.ResponseWriter, _ *http.Request) {
	reply(w, map[string]any{"issues": []map[string]string{{"key": Ticket}}, "total": 1})
}

// issue answers GetTicket, the status read and the Data Center changelog read alike.
func (f *Fake) issue(w http.ResponseWriter, r *http.Request) {
	if known(w, r) {
		reply(w, map[string]any{"key": Ticket, "names": map[string]string{"summary": "Summary"},
			"fields":    map[string]any{"summary": "Conformance ticket", "status": map[string]string{"name": f.state}},
			"changelog": map[string]any{"histories": []any{}, "total": 0}})
	}
}

func (f *Fake) comments(w http.ResponseWriter, r *http.Request) {
	if known(w, r) {
		reply(w, map[string]any{"comments": []any{f.comment()}, "total": 1})
	}
}

func (f *Fake) transitions(w http.ResponseWriter, r *http.Request) {
	if known(w, r) {
		reply(w, map[string]any{"transitions": []any{map[string]any{"id": transitionID, "to": map[string]string{"name": Status}}}})
	}
}

func (f *Fake) transition(w http.ResponseWriter, r *http.Request) {
	if known(w, r) {
		f.state = Status
		w.WriteHeader(http.StatusNoContent)
	}
}
