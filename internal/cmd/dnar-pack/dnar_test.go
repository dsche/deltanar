package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protodelim"

	"github.com/adisbladis/deltanar/internal/database"
	"github.com/adisbladis/deltanar/internal/dnar"
)

// Describes a store path as a map from relative path to contents:
//   - "dir/" creates a directory
//   - a "-> target" value creates a symlink
//   - anything else creates a regular file
type tree map[string]string

func writeTree(t *testing.T, files tree) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		var err error
		if strings.HasSuffix(name, "/") {
			err = os.MkdirAll(path, 0o755)
		} else if target, ok := strings.CutPrefix(content, "-> "); ok {
			err = os.Symlink(target, path)
		} else {
			err = os.WriteFile(path, []byte(content), 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open(SQL_DIALECT, "file:"+filepath.Join(t.TempDir(), "test.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := migrateDB(db, database.SchemaFS); err != nil {
		t.Fatal(err)
	}
	return db
}

// Packs newTree for a target that already has localTree, returning the
// resulting NAR's files by path, and the paths of the input files.
func packTrees(t *testing.T, localTree, newTree tree) (map[string]*dnar.NarFile, []string) {
	t.Helper()
	ctx := context.Background()
	localPath, newPath := writeTree(t, localTree), writeTree(t, newTree)

	db := openTestDB(t)
	if err := indexRequisites(ctx, db, []string{localPath, newPath}); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	pathInfos := map[string]*nixPathInfo{newPath: {Path: newPath}}
	if err := writeDNAR(ctx, &buf, database.New(db), []string{newPath}, []string{localPath}, pathInfos); err != nil {
		t.Fatal(err)
	}

	reader := bufio.NewReader(&buf)
	header, nar := &dnar.StreamHeader{}, &dnar.NAR{}
	if err := protodelim.UnmarshalFrom(reader, header); err != nil {
		t.Fatal(err)
	}
	if err := protodelim.UnmarshalFrom(reader, nar); err != nil {
		t.Fatal(err)
	}
	if err := protodelim.UnmarshalFrom(reader, header); err != nil {
		t.Fatal(err)
	}
	for range header.Length {
		if err := protodelim.UnmarshalFrom(reader, &dnar.CAChunk{}); err != nil {
			t.Fatal(err)
		}
	}
	trailer := &dnar.PathTrailer{}
	if err := protodelim.UnmarshalFrom(reader, trailer); err != nil {
		t.Fatal(err)
	}

	files := make(map[string]*dnar.NarFile)
	for _, file := range nar.Files {
		files[file.Path] = file
	}
	inputs := make([]string, len(trailer.Files))
	for i, file := range trailer.Files {
		inputs[i] = file.Path
	}
	return files, inputs
}

// An empty directory and an empty file have the same digest
func TestWriteDNAR_EmptyFileDoesNotMatchEmptyDirectory(t *testing.T) {
	files, inputs := packTrees(t,
		tree{"a-dir/": "", "local": "local"},
		tree{"empty": "", "new": "new"},
	)

	for _, chunk := range files["/empty"].GetRegular().Chunks {
		if fd := chunk.GetFd(); fd != nil {
			t.Errorf("empty file is read from %q, which is a directory", inputs[fd.Index])
		}
	}
}

func TestWriteDNAR_EmptyDirectoryDoesNotMatchEmptyFile(t *testing.T) {
	files, inputs := packTrees(t,
		tree{"empty": "", "local": "local"},
		tree{"a-dir/": "", "new": "new"},
	)

	if from := files["/a-dir"].GetDirectory().From; from != -1 {
		t.Errorf("empty directory is copied from %q, which is a regular file", inputs[from])
	}
}

// Matching a directory in full must only skip files inside of that directory
func TestWriteDNAR_MatchedDirectoryKeepsSiblingsWithSamePrefix(t *testing.T) {
	files, _ := packTrees(t,
		tree{"lib/a": "a"},
		tree{"lib/a": "a", "lib64/b": "b", "library": "c"},
	)

	if from := files["/lib"].GetDirectory().From; from == -1 {
		t.Fatal("expected /lib to be matched in full")
	}
	if _, ok := files["/lib/a"]; ok {
		t.Error("/lib/a should be covered by /lib")
	}
	for _, path := range []string{"/lib64", "/lib64/b", "/library"} {
		if _, ok := files[path]; !ok {
			t.Errorf("%s is missing from the NAR", path)
		}
	}
}
