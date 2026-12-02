package events

import (
	"encoding/json"
	"time"
	"fmt"

	"github.com/google/uuid"
)

const (
	EventTypeMarketTick      = "market.tick"
	EventTypeOrderIntent     = "order.intent"
	EventTypeOrderCreated    = "order.created"
	EventTypeOrderSubmitted  = "order.submitted"
	EventTypeOrderFilled     = "order.filled"
	EventTypePositionUpdated = "position.updated"

	// EventTypeBarrier is a risk-internal control message: the dead-letter
	// and deferred-release gates round-trip one through the lifecycle queue
	// to prove it quiescent before releasing a reservation.
	EventTypeBarrier = "lifecycle.barrier"
)


type Envelope struct {
	EventID   string          `json:"event_id"`
	EventType string          `json:"event_type"`
	Time      int64           `json:"time"`
	TraceID   string          `json:"trace_id"`
	Data      json.RawMessage `json:"data"`
}

// Wrap serializes data inside an Envelope with tracing metadata
func Wrap(eventType, traceID string, payload any) ([]byte, error) {
	dataBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	if traceID == "" {
		traceID = uuid.NewString()
	}
	env := Envelope{
		EventID:   uuid.NewString(),
		EventType: eventType,
		Time:      time.Now().UnixMilli(),
		TraceID:   traceID,
		Data:      dataBytes,
	}
	return json.Marshal(env)
}

// Unwrap parses incoming message bytes into an Envelope
func Unwrap(body []byte) (*Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("unmarshal envelope: %w", err)
	}
	return &env, nil
}


// Unpack decodes the raw payload inside an envelope into target
func (e *Envelope) Unpack(target any) error {
	return json.Unmarshal(e.Data, target)
}
