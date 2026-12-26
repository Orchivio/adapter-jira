# Orchivio Jira adapter

A `plugin.v1` tracker adapter for Jira Data Center 11 and Jira Cloud. Tenants connect their own technical user by form or, when configured, by OAuth; the adapter keeps no tenant access itself, every call carries the connection's credential.

- **Data Center:** one process per instance (`JIRA_URL`), personal access token as Bearer.
- **Cloud:** one process for all sites; the site comes from the connection and must be `https://<name>.atlassian.net`. API token plus e-mail as Basic auth.

Register each process under its own name in the orchestrator's `ORCHIVIO_ADAPTERS` (for example `jira-cloud=…,jira-acme-dc=…`).

## Configuration (operator)

| Variable | Value |
| --- | --- |
| `JIRA_DEPLOYMENT` | `datacenter` or `cloud` (required) |
| `JIRA_URL` | Data Center base URL including any context path; required for `datacenter`, must be empty for `cloud` |
| `JIRA_POLL_INTERVAL` | Go duration, default `30s` |
| `ORCHIVIO_GRPC_ADDR` | gRPC listen address, default `127.0.0.1:7301` |
| `JIRA_CLIENT_ID` | Optional. OAuth client id (Cloud: Atlassian 3LO app; Data Center: incoming application link). Enables OAuth connect |
| `JIRA_CLIENT_SECRET_REF` | The client secret as a secret reference (`env://NAME` or `file:///path`); required when `JIRA_CLIENT_ID` is set |

## Connection form (tenant)

| Field | Cloud | Data Center |
| --- | --- | --- |
| `siteUrl` | required, `https://<name>.atlassian.net` | – |
| `email` | required | – |
| `token` | required, secret (API token) | required, secret (PAT) |
| `jql` | optional | optional |

Connecting calls `GET /rest/api/2/myself` (a rejected token fails with `token rejected`, the value is never echoed), lets Jira parse a custom `jql` (`search` with `maxResults=1` and `fields=key`, since Cloud `/search/jql` may reject `maxResults=0`; a rejection fails with `field jql: rejected by Jira`) and calls `GET /rest/api/2/serverInfo`. The connection's `external_id` is the Data Center `serverId` or the Cloud site host; its label is `<host> (<technical user>)`. A token rejected later (HTTP 401) makes every call fail with `UNAUTHENTICATED`, and the orchestrator marks the connection `needs_reauth`.

## OAuth (optional)

With `JIRA_CLIENT_ID` and a resolvable `JIRA_CLIENT_SECRET_REF`, `GetCapabilities` reports `supports_oauth_connect`; otherwise `BeginConnect` and an OAuth callback are `FAILED_PRECONDITION`. The form stays available. Register the redirect URI `<orchestrator>/oauth/callback/<adapter name>`.

- **Cloud:** Atlassian 3LO (`auth.atlassian.com/authorize`, `audience=api.atlassian.com`, scopes `read:jira-work write:jira-work read:jira-user offline_access`). After the code exchange the adapter reads `api.atlassian.com/oauth/token/accessible-resources`; exactly one site is accepted, several fail with `mehrere Jira-Sites; bitte per Formular verbinden`. `external_id` is the site host, as with the form, so OAuth and form for one site are the same connection and reconnecting switches the kind. The `cloudId` stays in the credential only: API calls go to `https://api.atlassian.com/ex/jira/{cloudId}`. Refresh tokens rotate.
- **Data Center:** the server's OAuth 2.0 provider (`/rest/oauth2/latest/authorize` and `/token`, scope `WRITE`). `external_id` is the `serverId` from `/rest/api/2/serverInfo`, as with the form.

The credential is `{"auth":"oauth","access","refresh","expiry",...}` with `refresh_after` ten minutes before expiry; form credentials have no `auth` field and keep their token. `RefreshCredential` renews the grant; `invalid_grant` (or a credential without refresh token) is `UNAUTHENTICATED`, so the orchestrator marks the connection `needs_reauth`; a refresh while OAuth is not configured (lost client id or secret) is `UNAVAILABLE` and retried. Without `expires_in` the token is assumed to live 1 h. The callback must carry `state`. `Disconnect` is a no-op (neither side offers app token revocation); remove the grant in the user's profile.

With OAuth Orchivio acts as the consenting user: that user is the bot, and its own comments and changes are ignored. Consent with a technical user, not a person.

Changing the orchestrator's public URL (and so the redirect URI) means re-consenting: Data Center sends the stored `redirect_uri` on every refresh.

## Events

Each `StreamEvents` call polls its project keys with `project in (<keys>) [AND (<jql>)] AND updated >= <cursor> ORDER BY updated ASC`. The cursor is epoch milliseconds; every poll rereads a two-minute overlap for Jira's minute-resolution dates and delayed indexing, and events are deduplicated by `external_id`. Read state is kept in memory per connection and project key and starts at the first subscription (no replay).

- `ASSIGNED`: a changelog entry assigns the issue to the technical user.
- `UNASSIGNED`: a changelog entry takes the issue away from the technical user (`unassign:<changelog id>`).
- `COMMENTED`: every comment not written by the technical user, so answers to agent questions and follow-ups arrive without a mention. `mentions_bot` is set when it mentions the technical user (`[~username]` on Data Center, `[~accountid:…]` on Cloud).
- The technical user's own comments and changes never produce events.
- An issue that fails to load (other than HTTP 401) is logged and skipped for that poll; its events in that window are lost.

The orchestrator passes `poll_interval_seconds` (slower polling while webhooks arrive); 0 keeps `JIRA_POLL_INTERVAL`.

## Webhooks (optional)

Create a webhook secret for the connection in the orchestrator (`POST …/connections/{id}/webhook` returns URL and secret), then register a Jira webhook for the events *Issue updated* and *Comment created* pointing at that URL:

- **Data Center** (System → WebHooks): enter the secret, Jira signs with `X-Hub-Signature: sha256=…`.
- **Cloud** (admin webhook): enter the secret in the optional *Secret* field, Jira signs with `X-Hub-Signature` as on Data Center. Recommended over the fallback of appending `?token=<secret>` to the URL, which puts the secret into URLs and possibly access logs.

A present `X-Hub-Signature` is always checked; only without it is the query token compared. Both in constant time; a mismatch is `UNAUTHENTICATED`. Webhook events are built like polled ones (same `external_id`, bot filter, `mentions_bot`), so the orchestrator dedups them. Cloud payloads from another site (compared with the connection's `https://<name>.atlassian.net` host, so a Cloud custom domain in issue links fails this check and yields no events) and, with a custom `jql`, issues outside it (one `search` with the connection's token) yield no events. Polling continues as the fallback.

Actors carry `id` (DC user key or Cloud accountId), `username` (DC username or Cloud accountId), `name` and, when Jira returns it, `email`.

`SetStatus` runs the transition whose target status matches the requested name (case-insensitive); with none available it fails with `FAILED_PRECONDITION`.

## Network

Outbound HTTP honours `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY`. `SSL_CERT_FILE` adds a CA bundle to the system roots on every platform; `SSL_CERT_DIR` works on Linux through the Go standard library.

## Build and test

`go.mod` requires the published contract; until `contract/v0.4.0` is tagged, build inside the parent workspace whose `go.work` uses `./orchestrator/contract`:

```sh
go vet ./... && go test -race ./...
```
