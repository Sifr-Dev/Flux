package main

import "testing"

func TestCountWords(t *testing.T) {
	if got := countWords("a b  c"); got != 3 {
		t.Fatalf("got %d", got)
	}
}
