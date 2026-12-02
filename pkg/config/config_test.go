package config

import (
	"testing"
	"time"
)

func TestDefaultsAndOverrides(t *testing.T) {
	if got := String("PLACAR_TEST_UNSET", "x"); got != "x" {
		t.Fatalf("String default = %q", got)
	}

	t.Setenv("PLACAR_TEST_INT", "7")
	if n, err := Int("PLACAR_TEST_INT", 1); err != nil || n != 7 {
		t.Fatalf("Int = %d, %v", n, err)
	}

	t.Setenv("PLACAR_TEST_BAD", "abc")
	if _, err := Int("PLACAR_TEST_BAD", 1); err == nil {
		t.Fatal("expected error for non-integer")
	}

	t.Setenv("PLACAR_TEST_DUR", "1500ms")
	if d, err := Duration("PLACAR_TEST_DUR", 0); err != nil || d != 1500*time.Millisecond {
		t.Fatalf("Duration = %v, %v", d, err)
	}

	t.Setenv("PLACAR_TEST_LIST", " a, b ,,c ")
	if l := List("PLACAR_TEST_LIST", nil); len(l) != 3 || l[1] != "b" {
		t.Fatalf("List = %#v", l)
	}
}
