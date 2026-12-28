package channel

import (
	"errors"
	"slices"
	"testing"
)

func TestLastValue(t *testing.T) {
	ch := NewLastValue[int]()
	if _, ok := ch.Get(); ok {
		t.Fatal("expected empty channel")
	}

	changed, err := ch.Update([]any{42})
	if err != nil || !changed {
		t.Fatalf("expected changed=true, err=nil; got %v, %v", changed, err)
	}
	if v, ok := ch.Get(); !ok || v != 42 {
		t.Fatalf("expected 42, got %v (%v)", v, ok)
	}

	// Empty update preserves value without signaling change.
	changed, err = ch.Update(nil)
	if err != nil || changed {
		t.Fatalf("expected no change on empty update; got %v, %v", changed, err)
	}
	if v, ok := ch.Get(); !ok || v != 42 {
		t.Fatalf("value should persist across empty update, got %v", v)
	}

	// Multiple writes in one superstep must fail.
	if _, err := ch.Update([]any{1, 2}); !errors.Is(err, ErrInvalidUpdate) {
		t.Fatalf("expected ErrInvalidUpdate, got %v", err)
	}

	// Type mismatch must fail.
	if _, err := ch.Update([]any{"wrong"}); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch, got %v", err)
	}
}

func TestBinaryOpReducer(t *testing.T) {
	ch := NewReducer(func(cur, upd []string) []string {
		return append(append([]string(nil), cur...), upd...)
	})

	changed, err := ch.Update([]any{[]string{"a"}, []string{"b", "c"}})
	if err != nil || !changed {
		t.Fatalf("unexpected result: %v, %v", changed, err)
	}
	v, ok := ch.Get()
	if !ok || !slices.Equal(v.([]string), []string{"a", "b", "c"}) {
		t.Fatalf("unexpected value: %v", v)
	}

	// Failed update must remain atomic (not partially applied).
	if _, err := ch.Update([]any{[]string{"d"}, "bad"}); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("expected ErrTypeMismatch, got %v", err)
	}
	v, _ = ch.Get()
	if !slices.Equal(v.([]string), []string{"a", "b", "c"}) {
		t.Fatalf("state mutated on failed update: %v", v)
	}
}

func TestEphemeralValue(t *testing.T) {
	ch := NewEphemeral[string]()
	changed, err := ch.Update([]any{"ping"})
	if err != nil || !changed {
		t.Fatalf("unexpected: %v, %v", changed, err)
	}
	if v, ok := ch.Get(); !ok || v != "ping" {
		t.Fatalf("expected ping, got %v", v)
	}

	// Next superstep with no write clears the value.
	changed, err = ch.Update(nil)
	if err != nil || changed {
		t.Fatalf("unexpected: %v, %v", changed, err)
	}
	if _, ok := ch.Get(); ok {
		t.Fatal("expected ephemeral value to be cleared")
	}
}

func TestTopic(t *testing.T) {
	t.Run("non-accumulating", func(t *testing.T) {
		ch := NewTopic[int](false)
		changed, err := ch.Update([]any{1, 2})
		if err != nil || !changed {
			t.Fatalf("unexpected: %v, %v", changed, err)
		}
		v, _ := ch.Get()
		if !slices.Equal(v.([]int), []int{1, 2}) {
			t.Fatalf("got %v", v)
		}
		// Cleared on next empty step.
		_, _ = ch.Update(nil)
		if _, ok := ch.Get(); ok {
			t.Fatal("expected cleared topic")
		}
	})

	t.Run("accumulating", func(t *testing.T) {
		ch := NewTopic[int](true)
		_, _ = ch.Update([]any{1})
		_, _ = ch.Update([]any{2, 3})
		v, _ := ch.Get()
		if !slices.Equal(v.([]int), []int{1, 2, 3}) {
			t.Fatalf("got %v", v)
		}
	})
}

func TestBarrier(t *testing.T) {
	ch := NewBarrier("a", "b")

	// First arrival: not ready yet.
	changed, err := ch.Update([]any{"a"})
	if err != nil || changed {
		t.Fatalf("expected not ready; got %v, %v", changed, err)
	}
	if _, ok := ch.Get(); ok {
		t.Fatal("barrier should not be ready yet")
	}

	// Second arrival on a later superstep: fires!
	changed, err = ch.Update([]any{"b"})
	if err != nil || !changed {
		t.Fatalf("expected ready; got %v, %v", changed, err)
	}
	if _, ok := ch.Get(); !ok {
		t.Fatal("barrier should be ready")
	}

	// Next superstep: resets automatically.
	changed, err = ch.Update(nil)
	if err != nil || changed {
		t.Fatalf("expected reset; got %v, %v", changed, err)
	}
	if _, ok := ch.Get(); ok {
		t.Fatal("barrier should have reset")
	}

	// Unexpected key fails.
	if _, err := ch.Update([]any{"unknown"}); !errors.Is(err, ErrInvalidUpdate) {
		t.Fatalf("expected ErrInvalidUpdate, got %v", err)
	}
}
