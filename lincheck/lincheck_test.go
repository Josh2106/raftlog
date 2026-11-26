package lincheck

import (
	"math"
	"testing"
)

// register is a single read/write register model used to test the checker.
type regInput struct {
	write bool
	value int
}

var registerModel = Model{
	Init: func() any { return 0 },
	Step: func(state, input, output any) (bool, any) {
		in := input.(regInput)
		if in.write {
			return true, in.value
		}
		return output.(int) == state.(int), state
	},
	Key: func(state any) string { return string(rune('0' + state.(int))) },
}

func TestSequentialHistoryIsLinearizable(t *testing.T) {
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 1}, Call: 0, Return: 1},
		{ClientID: 1, Input: regInput{false, 0}, Output: 1, Call: 2, Return: 3},
	}
	if got := Check(registerModel, h, 0); got != Ok {
		t.Fatalf("got %v, want Ok", got)
	}
}

func TestStaleReadIsNotLinearizable(t *testing.T) {
	// The write completes before the read starts, yet the read returns
	// the old value.
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 1}, Call: 0, Return: 1},
		{ClientID: 1, Input: regInput{false, 0}, Output: 0, Call: 2, Return: 3},
	}
	if got := Check(registerModel, h, 0); got != Illegal {
		t.Fatalf("got %v, want Illegal", got)
	}
}

func TestConcurrentOverlapAllowsEitherOrder(t *testing.T) {
	// Write overlaps both reads; reads see 0 then 1, which is fine.
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 1}, Call: 0, Return: 10},
		{ClientID: 1, Input: regInput{false, 0}, Output: 0, Call: 1, Return: 2},
		{ClientID: 2, Input: regInput{false, 0}, Output: 1, Call: 3, Return: 4},
	}
	if got := Check(registerModel, h, 0); got != Ok {
		t.Fatalf("got %v, want Ok", got)
	}
}

func TestNonMonotonicReadsAreNotLinearizable(t *testing.T) {
	// Once a read has observed 1, a later read must not observe 0.
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 1}, Call: 0, Return: 10},
		{ClientID: 1, Input: regInput{false, 0}, Output: 1, Call: 1, Return: 2},
		{ClientID: 2, Input: regInput{false, 0}, Output: 0, Call: 3, Return: 4},
	}
	if got := Check(registerModel, h, 0); got != Illegal {
		t.Fatalf("got %v, want Illegal", got)
	}
}

func TestPendingWriteMayTakeEffect(t *testing.T) {
	// A write with unknown outcome may explain a later read...
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 7}, Call: 0, Return: math.MaxInt64},
		{ClientID: 1, Input: regInput{false, 0}, Output: 7, Call: 5, Return: 6},
	}
	if got := Check(registerModel, h, 0); got != Ok {
		t.Fatalf("got %v, want Ok", got)
	}
	// ...or never take effect.
	h[1].Output = 0
	if got := Check(registerModel, h, 0); got != Ok {
		t.Fatalf("got %v, want Ok", got)
	}
}

func TestPartitioning(t *testing.T) {
	m := registerModel
	m.Partition = func(h []Operation) [][]Operation {
		var a, b []Operation
		for _, op := range h {
			if op.ClientID%2 == 0 {
				a = append(a, op)
			} else {
				b = append(b, op)
			}
		}
		return [][]Operation{a, b}
	}
	h := []Operation{
		{ClientID: 0, Input: regInput{true, 1}, Call: 0, Return: 1},
		{ClientID: 2, Input: regInput{false, 0}, Output: 1, Call: 2, Return: 3},
		{ClientID: 1, Input: regInput{false, 0}, Output: 0, Call: 4, Return: 5},
	}
	if got := Check(m, h, 0); got != Ok {
		t.Fatalf("got %v, want Ok", got)
	}
}
