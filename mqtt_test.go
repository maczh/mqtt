package mqtt

import (
	"testing"

	paho "github.com/eclipse/paho.mqtt.golang"
)

type legacyMginPlugin interface {
	Init([]byte)
	Close()
	Check() error
}

var _ legacyMginPlugin = MQTT

func TestTrackSubscriptionPreservesHandler(t *testing.T) {
	conn := &connection{}
	handler := func(client paho.Client, msg paho.Message) {}

	conn.trackSubscription("test/topic", 1, handler)

	if len(conn.Topics) != 1 {
		t.Fatalf("expected 1 tracked subscription, got %d", len(conn.Topics))
	}
	if conn.Topics[0].Topic != "test/topic" {
		t.Fatalf("expected topic to be recorded, got %s", conn.Topics[0].Topic)
	}
	if conn.Topics[0].HandlerFunc == nil {
		t.Fatal("expected handler to be stored for future resubscription")
	}
}

func TestTrackSubscriptionUpdatesAndRemoves(t *testing.T) {
	conn := &connection{}
	h1 := func(paho.Client, paho.Message) {}
	h2 := func(paho.Client, paho.Message) {}
	conn.trackSubscription("a", 0, h1)
	conn.trackSubscription("a", 1, h2)
	if len(conn.Topics) != 1 || conn.Topics[0].Qos != 1 {
		t.Fatalf("subscription was not updated: %#v", conn.Topics)
	}
	conn.removeSubscriptions("a")
	if len(conn.Topics) != 0 {
		t.Fatalf("subscription was not removed: %#v", conn.Topics)
	}
}

func TestSafeHandlerRecoversNonStringPanic(t *testing.T) {
	handler := safeHandler(func(paho.Client, paho.Message) { panic(123) })
	// A nil message is sufficient because the handler panics before it reads it.
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("safeHandler leaked panic: %v", r)
		}
	}()
	handler(nil, nil)
}

func TestGetConnectionBeforeInitReturnsError(t *testing.T) {
	m := &mqtt{}
	if _, err := m.GetConnection(); err == nil {
		t.Fatal("expected an initialization error")
	}
}

func TestCloseUninitializedIsSafe(t *testing.T) { (&mqtt{}).Close() }
