package position

import (
	"fmt"
	"testing"

	"github.com/shopspring/decimal"
)

func dec(t *testing.T, s string) decimal.Decimal {
	t.Helper()
	v, err := decimal.NewFromString(s)
	if err != nil {
		t.Fatalf("bad decimal literal %q: %v", s, err)
	}
	return v
}

func assertEq(t *testing.T, name, got, want string) {
	t.Helper()
	if dec(t, got).Cmp(dec(t, want)) != 0 {
		t.Errorf("%s = %s, want %s", name, got, want)
	}
}

type step struct {
	side         string
	qty, price   string
	wantQty      string
	wantAvg      string
	wantStepPnL  string
	wantRealized string
}

func TestApplyFill(t *testing.T) {
	cases := []struct {
		name  string
		steps []step
	}{
		{
			name: "open and increase long with weighted average",
			steps: []step{
				{"BUY", "1", "100", "1", "100", "0", "0"},
				{"BUY", "1", "200", "2", "150", "0", "0"},
			},
		},
		{
			name: "partial close keeps average and books pnl",
			steps: []step{
				{"BUY", "2", "150", "2", "150", "0", "0"},
				{"SELL", "1", "180", "1", "150", "30", "30"},
			},
		},
		{
			name: "exact close flattens the position",
			steps: []step{
				{"BUY", "1", "150", "1", "150", "0", "0"},
				{"SELL", "1", "160", "0", "0", "10", "10"},
			},
		},
		{
			name: "flip long to short",
			steps: []step{
				{"BUY", "1", "100", "1", "100", "0", "0"},
				{"SELL", "2.5", "200", "-1.5", "200", "100", "100"},
			},
		},
		{
			name: "short lifecycle: open, add, partial cover, exact cover",
			steps: []step{
				{"SELL", "1", "100", "-1", "100", "0", "0"},
				{"SELL", "1", "120", "-2", "110", "0", "0"},
				{"BUY", "0.5", "80", "-1.5", "110", "15", "15"},
				{"BUY", "0.5", "120", "-1", "110", "-5", "10"},
				{"BUY", "1", "130", "0", "0", "-20", "-10"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var p Position
			for i, s := range tc.steps {
				pnl := p.ApplyFill(s.side, dec(t, s.qty), dec(t, s.price))
				assertEq(t, fmt.Sprintf("step %d quantity", i), p.Quantity.String(), s.wantQty)
				assertEq(t, fmt.Sprintf("step %d average", i), p.Average.String(), s.wantAvg)
				assertEq(t, fmt.Sprintf("step %d step pnl", i), pnl.String(), s.wantStepPnL)
				assertEq(t, fmt.Sprintf("step %d realized", i), p.RealizedPnL.String(), s.wantRealized)
			}
		})
	}
}

func TestApplyFillIgnoresInvalidInput(t *testing.T) {
	p := Position{Quantity: dec(t, "1"), Average: dec(t, "100")}
	before := p

	for _, c := range []struct{ side, qty, price string }{
		{"BUY", "0", "100"},
		{"BUY", "-1", "100"},
		{"BUY", "1", "0"},
		{"BUY", "1", "-5"},
	} {
		pnl := p.ApplyFill(c.side, dec(t, c.qty), dec(t, c.price))
		if !pnl.IsZero() {
			t.Errorf("ApplyFill(%q, %s, %s) pnl = %s, want 0", c.side, c.qty, c.price, pnl)
		}
	}

	if p.Quantity.Cmp(before.Quantity) != 0 ||
		p.Average.Cmp(before.Average) != 0 ||
		p.RealizedPnL.Cmp(before.RealizedPnL) != 0 {
		t.Errorf("invalid input mutated position: got %+v, want %+v", p, before)
	}
}
