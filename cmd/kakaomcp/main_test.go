package main

import (
	"slices"
	"testing"
)

func TestParseChatIDs(t *testing.T) {
	for raw, want := range map[string][]int64{
		"":                             nil,
		"  ":                           nil,
		"183920495820394812":           {183920495820394812},
		" 183920495820394812 , 200 , ": {183920495820394812, 200},
	} {
		got, err := parseChatIDs(raw)
		if err != nil || !slices.Equal(got, want) || (got == nil) != (want == nil) {
			t.Errorf("parseChatIDs(%q) = %v, %v, want %v", raw, got, err, want)
		}
	}
	// None of these may fall back to "no limit".
	for _, raw := range []string{",", " , ", "0", "-200", "가족방", "100,가족방", "100;200", "99999999999999999999"} {
		if got, err := parseChatIDs(raw); err == nil {
			t.Errorf("parseChatIDs(%q) = %v, want an error", raw, got)
		}
	}
}
