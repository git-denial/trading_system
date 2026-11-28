package main

import (
	"context"
	"fmt"
	"os"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/shopspring/decimal"

	"trading-system/constants"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	streamCh := make(chan tea.Msg, 256)
	go runBrokerTap(ctx, streamCh)

	inspector := newQueueInspector()
	defer inspector.close()

	maxPos := decimal.RequireFromString(constants.MaxPositionQuantity)
	m := newModel(maxPos, streamCh, inspector)

	p := tea.NewProgram(m, tea.WithAltScreen())
	if _, err := p.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "tui error: %v\n", err)
		os.Exit(1)
	}
}
