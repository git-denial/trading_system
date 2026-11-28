package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

type sseEvent struct {
	Event string
	Data  string
}

type sseHub struct {
	mu      sync.RWMutex
	clients map[chan sseEvent]struct{}
}

func newSSEHub() *sseHub {
	return &sseHub{
		clients: make(map[chan sseEvent]struct{}),
	}
}

func (h *sseHub) subscribe() chan sseEvent {
	ch := make(chan sseEvent, 32)
	h.mu.Lock()
	h.clients[ch] = struct{}{}
	h.mu.Unlock()
	return ch
}

func (h *sseHub) unsubscribe(ch chan sseEvent) {
	h.mu.Lock()
	delete(h.clients, ch)
	h.mu.Unlock()
}

// Broadcast sends an event to all subscribers without blocking on slow tabs.
func (h *sseHub) Broadcast(ev sseEvent) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for ch := range h.clients {
		select {
		case ch <- ev:
		default:
		}
	}
}

func prepareSSE(w http.ResponseWriter) (http.Flusher, bool) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return nil, false
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	return flusher, true
}

// writeSSE formats a single SSE frame, splitting multi-line payloads so every
// line carries a `data: ` prefix per the EventSource specification.
func writeSSE(w io.Writer, flusher http.Flusher, ev sseEvent) error {
	if ev.Event != "" {
		if _, err := fmt.Fprintf(w, "event: %s\n", ev.Event); err != nil {
			return err
		}
	}
	normalized := strings.ReplaceAll(ev.Data, "\r\n", "\n")
	normalized = strings.TrimRight(normalized, "\n")
	for _, line := range strings.Split(normalized, "\n") {
		if _, err := fmt.Fprintf(w, "data: %s\n", line); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, "\n"); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func handleIndex(store *dashboardStore, tmpl *dashboardTemplates) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmpl.renderPage(w, store.pageData()); err != nil {
			http.Error(w, "render error: "+err.Error(), http.StatusInternalServerError)
		}
	}
}

func handleHTMLEvents(
	appCtx context.Context,
	store *dashboardStore,
	tmpl *dashboardTemplates,
	hub *sseHub,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := prepareSSE(w)
		if !ok {
			return
		}

		ch := hub.subscribe()
		defer hub.unsubscribe(ch)

		// Send immediate initial fragments on connect.
		initial := []struct {
			name string
			data any
		}{
			{"summary", store.summaryView()},
			{"positions", store.positionsView()},
			{"in-flight-orders", store.inFlightView()},
		}
		for _, item := range initial {
			html, err := tmpl.renderFragment(item.name, item.data)
			if err != nil {
				continue
			}
			if err := writeSSE(w, flusher, sseEvent{Event: item.name, Data: html}); err != nil {
				return
			}
		}

		serveSSELoop(appCtx, r, w, flusher, ch)
	}
}

func handleChartEvents(
	appCtx context.Context,
	store *dashboardStore,
	hub *sseHub,
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := prepareSSE(w)
		if !ok {
			return
		}

		ch := hub.subscribe()
		defer hub.unsubscribe(ch)

		if snapJSON, err := marshalJSON(store.chartSnapshot()); err == nil {
			if err := writeSSE(w, flusher, sseEvent{Event: "snapshot", Data: snapJSON}); err != nil {
				return
			}
		}

		serveSSELoop(appCtx, r, w, flusher, ch)
	}
}

func serveSSELoop(
	appCtx context.Context,
	r *http.Request,
	w io.Writer,
	flusher http.Flusher,
	ch <-chan sseEvent,
) {
	keepalive := time.NewTicker(15 * time.Second)
	defer keepalive.Stop()

	for {
		select {
		case <-appCtx.Done():
			return
		case <-r.Context().Done():
			return
		case <-keepalive.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev := <-ch:
			if err := writeSSE(w, flusher, ev); err != nil {
				return
			}
		}
	}
}
