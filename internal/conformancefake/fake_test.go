//go:build conformance

package conformancefake

import (
	"context"
	"testing"
	"time"

	pb "github.com/orchivio/orchestrator/contract/gen/orchivio/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/orchivio/adapter-jira/internal/adapter"
)

func newAdapter(t *testing.T, fake *Fake) *adapter.Server {
	t.Helper()
	srv, err := adapter.New(adapter.Config{Deployment: "datacenter", URL: fake.URL, PollInterval: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	return srv
}

func TestConformanceFakeServesTicket(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)

	ticket, err := newAdapter(t, fake).GetTicket(context.Background(), &pb.GetTicketRequest{TicketRef: Ticket, Credential: &pb.Credential{Data: fake.Credential()}})

	if err != nil || ticket.GetTicketRef() != Ticket {
		t.Fatalf("GetTicket(%s) = %v, %v", Ticket, ticket, err)
	}
}

func TestConformanceFakeRejectsOtherToken(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)
	cred := []byte(`{"token":"other","botId":"orchivio-bot","botName":"orchivio"}`)

	_, err := newAdapter(t, fake).GetTicket(context.Background(), &pb.GetTicketRequest{TicketRef: Ticket, Credential: &pb.Credential{Data: cred}})

	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("err = %v, want Unauthenticated", err)
	}
}

func TestConformanceFakeSignsWebhook(t *testing.T) {
	fake := Start()
	t.Cleanup(fake.Close)
	secret, body, headers := fake.Webhook()

	resp, err := newAdapter(t, fake).HandleWebhook(context.Background(), &pb.HandleWebhookRequest{
		Credential: &pb.Credential{Data: fake.Credential()}, Secret: secret, Body: body, Headers: headers})

	if err != nil || len(resp.GetEvents()) != 1 || resp.GetEvents()[0].GetExternalId() != "comment:"+commentID {
		t.Fatalf("HandleWebhook = %v, %v", resp, err)
	}
}
