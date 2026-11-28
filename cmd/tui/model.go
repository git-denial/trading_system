package main

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/shopspring/decimal"

	"trading-system/pkg/events"
)

const (
	maxTickHistory = 24
	maxLogEntries  = 300
)

type marketSeries struct {
	Symbol    string
	LastPrice decimal.Decimal
	PrevPrice decimal.Decimal
	Volume    decimal.Decimal
	History   []float64
	TickCount int
	UpdatedAt time.Time
}

type model struct {
	width  int
	height int

	maxPos    decimal.Decimal
	streamCh  <-chan tea.Msg
	inspector *queueInspector

	brokerOK  bool
	brokerErr string

	markets map[string]*marketSeries
	db      dbSnapshotMsg
	queues  queuesMsg

	events     []pipelineEvent
	paused     bool
	showTicks  bool
	logScroll  int // 0 = pinned to latest
}

func newModel(maxPos decimal.Decimal, streamCh <-chan tea.Msg, inspector *queueInspector) model {
	return model{
		maxPos:    maxPos,
		streamCh:  streamCh,
		inspector: inspector,
		markets:   make(map[string]*marketSeries),
	}
}

func (m model) Init() tea.Cmd {
	return tea.Batch(
		waitStreamCmd(m.streamCh),
		fetchDBCmd(),
		fetchQueuesCmd(m.inspector),
	)
}

func waitStreamCmd(ch <-chan tea.Msg) tea.Cmd {
	return func() tea.Msg {
		msg, ok := <-ch
		if !ok {
			return nil
		}
		return msg
	}
}

func fetchDBCmd() tea.Cmd {
	return func() tea.Msg {
		return readDBSnapshot()
	}
}

func fetchQueuesCmd(qi *queueInspector) tea.Cmd {
	return func() tea.Msg {
		return qi.poll()
	}
}

type dbTickMsg time.Time
type queueTickMsg time.Time

func scheduleDBTick() tea.Cmd {
	return tea.Tick(500*time.Millisecond, func(t time.Time) tea.Msg {
		return dbTickMsg(t)
	})
}

func scheduleQueueTick() tea.Cmd {
	return tea.Tick(750*time.Millisecond, func(t time.Time) tea.Msg {
		return queueTickMsg(t)
	})
}

func (m model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		return m, nil

	case tea.KeyMsg:
		switch msg.String() {
		case "q", "ctrl+c":
			return m, tea.Quit
		case "p":
			m.paused = !m.paused
		case "t":
			m.showTicks = !m.showTicks
		case "c":
			m.events = nil
			m.logScroll = 0
		case "up", "k":
			if m.logScroll < len(m.events)-1 {
				m.logScroll++
			}
		case "down", "j":
			if m.logScroll > 0 {
				m.logScroll--
			}
		case "g":
			m.logScroll = 0
		}
		return m, nil

	case dbTickMsg:
		return m, fetchDBCmd()

	case queueTickMsg:
		return m, fetchQueuesCmd(m.inspector)

	case dbSnapshotMsg:
		m.db = msg
		return m, scheduleDBTick()

	case queuesMsg:
		m.queues = msg
		return m, scheduleQueueTick()

	case brokerStatusMsg, tickMsg, pipelineMsg:
		m.applyStreamMsg(msg)
		// Drain any additional buffered stream messages so bursts don't lag the UI.
		for i := 0; i < 32; i++ {
			select {
			case next, ok := <-m.streamCh:
				if !ok {
					return m, nil
				}
				m.applyStreamMsg(next)
			default:
				return m, waitStreamCmd(m.streamCh)
			}
		}
		return m, waitStreamCmd(m.streamCh)
	}

	return m, nil
}

func (m *model) applyStreamMsg(msg tea.Msg) {
	switch msg := msg.(type) {
	case brokerStatusMsg:
		m.brokerOK = msg.connected
		m.brokerErr = msg.err

	case tickMsg:
		m.recordTick(msg.tick)
		if m.showTicks && !m.paused {
			m.appendEvent(pipelineEvent{
				Time:    time.UnixMilli(msg.tick.Time),
				Kind:    "TICK",
				TraceID: "-",
				Symbol:  msg.tick.Symbol,
				Summary: fmt.Sprintf("price=%s vol=%s", msg.tick.Price.StringFixed(2), msg.tick.Volume.StringFixed(4)),
			})
		}

	case pipelineMsg:
		if !m.paused {
			m.appendEvent(msg.ev)
		}
	}
}

func (m *model) recordTick(t events.MarketTick) {
	s, ok := m.markets[t.Symbol]
	if !ok {
		s = &marketSeries{Symbol: t.Symbol}
		m.markets[t.Symbol] = s
	}
	if s.TickCount > 0 {
		s.PrevPrice = s.LastPrice
	} else {
		s.PrevPrice = t.Price
	}
	s.LastPrice = t.Price
	s.Volume = t.Volume
	s.TickCount++
	s.UpdatedAt = time.UnixMilli(t.Time)

	f, _ := t.Price.Float64()
	s.History = append(s.History, f)
	if len(s.History) > maxTickHistory {
		s.History = s.History[len(s.History)-maxTickHistory:]
	}
}

func (m *model) appendEvent(ev pipelineEvent) {
	m.events = append(m.events, ev)
	if len(m.events) > maxLogEntries {
		m.events = m.events[len(m.events)-maxLogEntries:]
	}
	if m.logScroll > 0 && m.logScroll < len(m.events)-1 {
		m.logScroll++
	}
}

// ---- styles ----------------------------------------------------------------

var (
	styleTitle   = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("39"))
	styleMuted   = lipgloss.NewStyle().Foreground(lipgloss.Color("243"))
	styleOK      = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("42"))
	styleWarn    = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("214"))
	styleErr     = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("196"))
	styleBuy     = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("42"))
	styleSell    = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("196"))
	styleInfo    = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("75"))
	styleSection = lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color("252"))
	styleBox     = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("238")).
			Padding(0, 1)
)

func (m model) View() string {
	w := m.width
	if w < 60 {
		w = 100
	}

	header := m.renderHeader(w)
	marketPanel := m.renderMarketPanel()
	queuePanel := m.renderQueuePanel()

	var topRow string
	if w >= 106 {
		half := (w - 2) / 2
		left := styleBox.Width(half).Render(marketPanel)
		right := styleBox.Width(w - half - 4).Render(queuePanel)
		topRow = lipgloss.JoinHorizontal(lipgloss.Top, left, right)
	} else {
		topRow = lipgloss.JoinVertical(lipgloss.Left,
			styleBox.Width(w-2).Render(marketPanel),
			styleBox.Width(w-2).Render(queuePanel),
		)
	}

	posPanel := styleBox.Width(w - 2).Render(m.renderPositionsPanel())

	// Allocate remaining terminal height to the live event stream.
	usedHeight := lipgloss.Height(header) + lipgloss.Height(topRow) + lipgloss.Height(posPanel) + 3
	logLines := 8
	if m.height > usedHeight+4 {
		logLines = m.height - usedHeight - 2
	}
	logPanel := styleBox.Width(w - 2).Render(m.renderLogPanel(logLines))

	footer := styleMuted.Render("  [p] pause stream  [t] toggle ticks in log  [c] clear log  [j/k] scroll  [g] latest  [q] quit")

	return lipgloss.JoinVertical(lipgloss.Left, header, topRow, posPanel, logPanel, footer)
}

func (m model) renderHeader(w int) string {
	brokerBadge := styleOK.Render("AMQP: LIVE")
	if !m.brokerOK {
		msg := "AMQP: CONNECTING"
		if m.brokerErr != "" {
			msg = "AMQP: " + truncate(m.brokerErr, 28)
		}
		brokerBadge = styleWarn.Render(msg)
	}

	dbBadge := m.reconcileBadge()

	feedBadge := styleOK.Render("STREAM: LIVE")
	if m.paused {
		feedBadge = styleWarn.Render("STREAM: PAUSED")
	}

	line := fmt.Sprintf("  %s   %s   %s   %s",
		styleTitle.Render("TRADING SYSTEM MONITOR"),
		brokerBadge,
		dbBadge,
		feedBadge,
	)
	return lipgloss.NewStyle().Width(w).Padding(0, 0, 0, 0).Render(line)
}

func (m model) reconcileBadge() string {
	switch {
	case !m.db.PosReady && !m.db.RiskReady:
		return styleMuted.Render("DB: WAITING")
	case !m.db.PosReady || !m.db.RiskReady:
		return styleWarn.Render("DB: PARTIAL")
	case m.db.OnlyPosCount > 0 || m.db.OnlyRiskCount > 0:
		return styleErr.Render(fmt.Sprintf("INBOX DIVERGED (+%d/-%d)", m.db.OnlyPosCount, m.db.OnlyRiskCount))
	default:
		return styleOK.Render(fmt.Sprintf("INBOX SYNC (%d fills)", m.db.FillsPos))
	}
}

func (m model) renderMarketPanel() string {
	var b strings.Builder
	b.WriteString(styleSection.Render("Market Feed (tick.#)") + "\n")

	if len(m.markets) == 0 {
		b.WriteString(styleMuted.Render("  waiting for ticks from market-data..."))
		return b.String()
	}

	syms := make([]string, 0, len(m.markets))
	for s := range m.markets {
		syms = append(syms, s)
	}
	sort.Strings(syms)

	for _, sym := range syms {
		s := m.markets[sym]
		diff := s.LastPrice.Sub(s.PrevPrice)
		pct := decimal.Zero
		if !s.PrevPrice.IsZero() {
			pct = diff.Div(s.PrevPrice).Mul(decimal.NewFromInt(100))
		}

		chgStr := styleMuted.Render("  0.00%")
		if diff.IsPositive() {
			chgStr = styleBuy.Render(fmt.Sprintf("+%5s%%", pct.StringFixed(2)))
		} else if diff.IsNegative() {
			chgStr = styleSell.Render(fmt.Sprintf("%6s%%", pct.StringFixed(2)))
		}

		spark := sparkline(s.History)
		b.WriteString(fmt.Sprintf("  %-7s %10s %s  vol=%-7s %s\n",
			sym,
			s.LastPrice.StringFixed(2),
			chgStr,
			s.Volume.StringFixed(2),
			styleInfo.Render(spark),
		))
	}
	return strings.TrimRight(b.String(), "\n")
}

func (m model) renderQueuePanel() string {
	var b strings.Builder
	b.WriteString(styleSection.Render("RabbitMQ Queues") + "\n")

	if m.queues.err != "" && len(m.queues.stats) == 0 {
		b.WriteString(styleWarn.Render("  broker unreachable: " + truncate(m.queues.err, 36)))
		return b.String()
	}
	if len(m.queues.stats) == 0 {
		b.WriteString(styleMuted.Render("  polling queues..."))
		return b.String()
	}

	for _, q := range m.queues.stats {
		if q.Absent {
			b.WriteString(fmt.Sprintf("  %-22s %s\n", q.Name, styleMuted.Render("absent (run setup)")))
			continue
		}
		readyStr := styleOK.Render(fmt.Sprintf("%3d ready", q.Ready))
		if q.Ready > 20 {
			readyStr = styleErr.Render(fmt.Sprintf("%3d ready", q.Ready))
		} else if q.Ready > 0 {
			readyStr = styleWarn.Render(fmt.Sprintf("%3d ready", q.Ready))
		}

		consStr := styleOK.Render(fmt.Sprintf("%d cons", q.Consumers))
		if q.Consumers == 0 {
			consStr = styleErr.Render("0 cons!")
		}
		b.WriteString(fmt.Sprintf("  %-22s %s  %s\n", q.Name, readyStr, consStr))
	}
	return strings.TrimRight(b.String(), "\n")
}

func (m model) renderPositionsPanel() string {
	var b strings.Builder
	header := fmt.Sprintf("Positions & Risk Limit (max |qty| = %s)   Realized PnL: %s   In-Flight: %s RESERVED / %s SUBMITTED",
		m.maxPos.StringFixed(2),
		formatPnL(m.db.TotalPnL),
		formatCount(m.db.TotalReserved, false),
		formatCount(m.db.TotalSubmitted, true),
	)
	b.WriteString(styleSection.Render(header) + "\n")

	if !m.db.PosReady && !m.db.RiskReady {
		b.WriteString(styleMuted.Render("  waiting for data/position.db & data/risk.db..."))
		return b.String()
	}

	if len(m.db.Symbols) == 0 {
		b.WriteString(styleMuted.Render("  no positions or reservations recorded yet"))
		return b.String()
	}

	b.WriteString(styleMuted.Render("  SYMBOL   POS_DB      RISK_DB     AVG_PX      REALIZED_PNL  IN_FLIGHT   LIMIT_USAGE") + "\n")
	for _, s := range m.db.Symbols {
		posStr := fmt.Sprintf("%9s", s.PosQty.StringFixed(4))
		riskStr := fmt.Sprintf("%9s", s.RiskQty.StringFixed(4))
		if s.HasPos && s.HasRisk && !s.PosQty.Equal(s.RiskQty) {
			posStr = styleErr.Render(posStr)
			riskStr = styleErr.Render(riskStr)
		}

		projected := s.RiskQty.Add(s.InFlightNet)
		bar := riskBar(projected, m.maxPos, 14)

		inFlight := fmt.Sprintf("%+8s", s.InFlightNet.StringFixed(4))
		if s.ReservedCount == 0 && s.SubmittedCount == 0 {
			inFlight = styleMuted.Render("   0.0000")
		}

		b.WriteString(fmt.Sprintf("  %-7s  %s  %s  %10s  %12s  %s  %s\n",
			s.Symbol,
			posStr,
			riskStr,
			s.Average.StringFixed(2),
			formatPnL(s.RealizedPnL),
			inFlight,
			bar,
		))
	}
	return strings.TrimRight(b.String(), "\n")
}

func (m model) renderLogPanel(maxLines int) string {
	var b strings.Builder
	title := fmt.Sprintf("Pipeline Event Stream (%d buffered", len(m.events))
	if m.logScroll > 0 {
		title += fmt.Sprintf(", scrolled +%d", m.logScroll)
	}
	if m.showTicks {
		title += ", +ticks"
	}
	title += ")"
	b.WriteString(styleSection.Render(title) + "\n")

	if len(m.events) == 0 {
		b.WriteString(styleMuted.Render("  waiting for order.intent / order.created / order.submitted / order.filled / position.updated..."))
		return b.String()
	}

	end := len(m.events) - m.logScroll
	if end < 0 {
		end = 0
	}
	start := end - maxLines
	if start < 0 {
		start = 0
	}

	for _, ev := range m.events[start:end] {
		kindStyle := styleInfo
		switch ev.Kind {
		case "INTENT":
			kindStyle = styleWarn
		case "CREATED", "SUBMITTED":
			kindStyle = styleInfo
		case "FILLED":
			kindStyle = styleOK
		case "POS_UPD":
			kindStyle = styleBuy
		case "TICK":
			kindStyle = styleMuted
		}
		b.WriteString(fmt.Sprintf("  %s  %-9s  %-7s  [%s]  %s\n",
			styleMuted.Render(ev.Time.Format("15:04:05.000")),
			kindStyle.Render(fmt.Sprintf("%-9s", ev.Kind)),
			ev.Symbol,
			styleMuted.Render(shortID(ev.TraceID)),
			ev.Summary,
		))
	}
	return strings.TrimRight(b.String(), "\n")
}

// ---- formatting helpers ----------------------------------------------------

var sparkBars = []rune("▁▂▃▄▅▆▇█")

func sparkline(vals []float64) string {
	if len(vals) == 0 {
		return ""
	}
	minV, maxV := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := maxV - minV
	var out strings.Builder
	for _, v := range vals {
		if span <= 0 {
			out.WriteRune(sparkBars[3])
			continue
		}
		idx := int(math.Round(((v - minV) / span) * float64(len(sparkBars)-1)))
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sparkBars) {
			idx = len(sparkBars) - 1
		}
		out.WriteRune(sparkBars[idx])
	}
	return out.String()
}

func riskBar(qty, maxPos decimal.Decimal, width int) string {
	if !maxPos.IsPositive() {
		return ""
	}
	ratio := qty.Abs().Div(maxPos)
	f, _ := ratio.Float64()
	if f < 0 {
		f = 0
	}
	capped := f
	if capped > 1 {
		capped = 1
	}
	filled := int(math.Round(capped * float64(width)))
	bar := strings.Repeat("█", filled) + strings.Repeat("░", width-filled)
	pct := fmt.Sprintf("%3.0f%%", f*100)

	switch {
	case f > 1.0:
		return styleErr.Render("["+bar+"] " + pct + " BREACH")
	case f >= 0.75:
		return styleWarn.Render("[" + bar + "] " + pct)
	default:
		return styleOK.Render("[" + bar + "] " + pct)
	}
}

func formatPnL(v decimal.Decimal) string {
	s := fmt.Sprintf("$%s", v.StringFixed(2))
	switch {
	case v.IsPositive():
		return styleOK.Render(fmt.Sprintf("%12s", "+"+s))
	case v.IsNegative():
		return styleErr.Render(fmt.Sprintf("%12s", s))
	default:
		return styleMuted.Render(fmt.Sprintf("%12s", s))
	}
}

func formatCount(n int, infoOnly bool) string {
	if n == 0 {
		return styleOK.Render("0")
	}
	if infoOnly {
		return styleInfo.Render(fmt.Sprintf("%d", n))
	}
	return styleWarn.Render(fmt.Sprintf("%d", n))
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max-1] + "…"
}
