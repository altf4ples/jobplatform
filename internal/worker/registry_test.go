package worker

import (
	"context"
	"encoding/json"
	"testing"
)

func TestRegistryRegisterAndGet(t *testing.T) {
	r := NewRegistry()
	want := Handler(func(context.Context, json.RawMessage) error { return nil })
	r.Register("email.send", want)
	got, err := r.Get("email.send")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("handler is nil")
	}
}

func TestRegistryUnknownType(t *testing.T) {
	r := NewRegistry()
	if _, err := r.Get("missing"); err == nil {
		t.Fatal("expected unknown handler error")
	}
}
