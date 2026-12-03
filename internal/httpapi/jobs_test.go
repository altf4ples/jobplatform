package httpapi

import (
	"strings"
	"testing"
)

func TestDecodeCreateJob(t *testing.T) {
	req, err := decodeCreateJob(strings.NewReader(`{"type":" email.send ","payload":{"to":"a@example.com"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if req.Type != "email.send" {
		t.Fatalf("type not normalized: %q", req.Type)
	}
	if string(req.Payload) != `{"to":"a@example.com"}` {
		t.Fatalf("unexpected payload: %s", req.Payload)
	}
}

func TestDecodeCreateJobDefaultsPayload(t *testing.T) {
	req, err := decodeCreateJob(strings.NewReader(`{"type":"email.send"}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(req.Payload) != `{}` {
		t.Fatalf("expected empty object, got %s", req.Payload)
	}
}

func TestDecodeCreateJobRejectsInvalidRequests(t *testing.T) {
	cases := []string{`{`, `{"type":"  "}`, `{"type":"x"} {"type":"y"}`, `{"type":"x","payload":null} trailing`}
	for _, input := range cases {
		if _, err := decodeCreateJob(strings.NewReader(input)); err == nil {
			t.Errorf("expected error for %q", input)
		}
	}
}
