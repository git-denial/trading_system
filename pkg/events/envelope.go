package events

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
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

// Unpack decodes the raw payload inside an envelope into target
func (e *Envelope) Unpack(target any) error {
	return json.Unmarshal(e.Data, target)
}
