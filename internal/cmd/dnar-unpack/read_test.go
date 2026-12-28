package main

import (
	"bufio"
	"bytes"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/adisbladis/deltanar/internal/dnar"
)

// NAR messages for store paths with many files exceed protodelim's default 4 MiB limit
func TestReadNARs_LargeMessage(t *testing.T) {
	path := "/" + strings.Repeat("a", 5<<20)

	var buf bytes.Buffer
	if _, err := protodelim.MarshalTo(&buf, &dnar.StreamHeader{Length: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := protodelim.MarshalTo(&buf, &dnar.NAR{Files: []*dnar.NarFile{{Path: path}}}); err != nil {
		t.Fatal(err)
	}

	nars, err := readNARs(bufio.NewReader(&buf))
	if err != nil {
		t.Fatal(err)
	}
	if got := nars[0].Files[0].Path; got != path {
		t.Errorf("file path was not read back intact, got %d bytes", len(got))
	}
}
