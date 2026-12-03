package lmd

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStringContainerCompression(t *testing.T) {
	var teststring strings.Builder
	for i := range [2000]int{} {
		fmt.Fprintf(&teststring, "%d x", i)
	}
	str := teststring.String()
	cont := NewStringContainer(&str)

	assert.Empty(t, cont.stringData)

	require.NotNil(t, cont.compressedData)
	assert.Equal(t, str, cont.String())
}

func TestStringContainerStringLargeChanged(t *testing.T) {
	str := "same value"
	cont := NewStringContainer(&str)
	if cont.StringLargeChanged(str) {
		t.Fatal("same uncompressed value must not count as changed")
	}
	if !cont.StringLargeChanged("other value") {
		t.Fatal("different value must count as changed")
	}
	empty := ""
	if !NewStringContainer(&empty).StringLargeChanged("") {
		t.Fatal("empty container must count as changed")
	}
}

func TestStringContainerNoCompression(t *testing.T) {
	var teststring strings.Builder
	for i := range [100]int{} {
		fmt.Fprintf(&teststring, "%d x", i)
	}
	str := teststring.String()
	cont := NewStringContainer(&str)

	assert.Equal(t, str, cont.stringData)

	if cont.compressedData != nil {
		t.Fatalf("CompressedData should be nil")
	}
}
