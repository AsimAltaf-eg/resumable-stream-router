package router

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestResumeAndRetention(t *testing.T) {
	hub := NewHub(3)
	for i := 1; i <= 5; i++ {
		if _, err := hub.Publish("orders", "test", json.RawMessage(`{"ok":true}`)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, retained, _, err := hub.Subscribe("orders", 1); !errors.Is(err, ErrResumeExpired) || retained != 3 {
		t.Fatalf("expected expired resume from 3, got %d %v", retained, err)
	}
	history, _, retained, cancel, err := hub.Subscribe("orders", 3)
	defer cancel()
	if err != nil || retained != 3 || len(history) != 2 || history[0].Sequence != 4 {
		t.Fatalf("unexpected replay: %#v %d %v", history, retained, err)
	}
}

func TestLiveDelivery(t *testing.T) {
	hub := NewHub(4)
	_, events, _, cancel, err := hub.Subscribe("alerts", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	published, err := hub.Publish("alerts", "sensor", json.RawMessage(`{"level":"high"}`))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case received := <-events:
		if received.Sequence != published.Sequence {
			t.Fatalf("wrong event: %#v", received)
		}
	case <-time.After(time.Second):
		t.Fatal("event not delivered")
	}
}

func TestValidation(t *testing.T) {
	hub := NewHub(3)
	if _, err := hub.Publish("", "client", json.RawMessage(`{}`)); err == nil {
		t.Fatal("empty topic accepted")
	}
	if _, err := hub.Publish("topic", "client", json.RawMessage(`broken`)); err == nil {
		t.Fatal("invalid JSON accepted")
	}
}

# Log: router_test.go loaded
