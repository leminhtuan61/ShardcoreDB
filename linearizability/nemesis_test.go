package main

import (
	"errors"
	"testing"
)

func TestParseNemeses(t *testing.T) {
	for list, want := range map[string][]string{
		"":            nil,
		"none":        nil,
		"pause":       {"pause"},
		"kill, pause": {"kill", "pause"},
	} {
		nemeses, err := parseNemeses(list, nil)
		if err != nil {
			t.Fatalf("%q: %v", list, err)
		}
		var names []string
		for _, nemesis := range nemeses {
			names = append(names, nemesis.Name())
		}
		if len(names) != len(want) {
			t.Fatalf("%q: got %v, want %v", list, names, want)
		}
		for i := range names {
			if names[i] != want[i] {
				t.Fatalf("%q: got %v, want %v", list, names, want)
			}
		}
	}
	// The placeholders are refused before a run starts.
	for _, name := range []string{"partition", "clock-skew"} {
		if _, err := parseNemeses(name, nil); !errors.Is(err, errNotImplemented) {
			t.Fatalf("%q: got %v, want %v", name, err, errNotImplemented)
		}
	}
	if _, err := parseNemeses("flood", nil); err == nil {
		t.Fatal("an unknown nemesis was accepted")
	}
}
