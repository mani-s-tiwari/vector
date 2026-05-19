package pubsub

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/mani-s-tiwari/vector/internal/types"
)

func TestMemoryManagerFanoutAndPerSubscriptionUnsubscribe(t *testing.T) {
	manager, err := NewMemoryManager(testLogger())
	if err != nil {
		t.Fatalf("NewMemoryManager() error = %v", err)
	}
	defer manager.Close()

	ctx := context.Background()
	first := make(chan string, 2)
	second := make(chan string, 2)

	sub1, err := manager.Subscribe(ctx, "room:test", func(msg *types.Message) error {
		first <- msg.ID
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe() first error = %v", err)
	}

	_, err = manager.Subscribe(ctx, "room:test", func(msg *types.Message) error {
		second <- msg.ID
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe() second error = %v", err)
	}

	msg := types.NewMessage("event", "user-1", "test", map[string]interface{}{"n": 1})
	if err := manager.Publish(ctx, "room:test", msg); err != nil {
		t.Fatalf("Publish() error = %v", err)
	}

	expectMessage(t, first, msg.ID)
	expectMessage(t, second, msg.ID)

	if err := sub1.Unsubscribe(ctx); err != nil {
		t.Fatalf("Unsubscribe() error = %v", err)
	}

	msg = types.NewMessage("event", "user-1", "test", map[string]interface{}{"n": 2})
	if err := manager.Publish(ctx, "room:test", msg); err != nil {
		t.Fatalf("Publish() after unsubscribe error = %v", err)
	}

	expectNoMessage(t, first)
	expectMessage(t, second, msg.ID)
}

func expectMessage(t *testing.T, ch <-chan string, want string) {
	t.Helper()

	select {
	case got := <-ch:
		if got != want {
			t.Fatalf("message ID = %q, want %q", got, want)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for message %q", want)
	}
}

func expectNoMessage(t *testing.T, ch <-chan string) {
	t.Helper()

	select {
	case got := <-ch:
		t.Fatalf("unexpected message %q", got)
	case <-time.After(50 * time.Millisecond):
	}
}

func testLogger() *logrus.Logger {
	logger := logrus.New()
	logger.SetOutput(io.Discard)
	return logger
}
