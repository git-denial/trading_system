package events

type Envelope struct {
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Time      int64  `json:"time"`
	TraceID   string `json:"trace_id"`
	Data      any    `json:"data"`
}
