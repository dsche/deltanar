package main

import (
	"context"
	"fmt"

	"github.com/adisbladis/deltanar/internal/database"
	"github.com/adisbladis/deltanar/internal/store"
)

type digest [store.DigestLen]byte

// The type is part of the key because an empty directory and an empty file have the same hash.
type localFileKey struct {
	fileType int64
	hash     digest
}

type localChunk struct {
	fileID int64
	size   int64
	offset int64
}

// localIndex exists to check whether some content already exists on the deployment target.
//
// Everything on the target is loaded into memory up front: it's looked up for
// every single file being packed, which is far too slow to do in SQL.
type localIndex struct {
	queries *database.Queries

	filesByID   map[int64]*database.Storefile
	filesByHash map[localFileKey]*database.Storefile
	chunks      map[digest]localChunk
}

type matchedChunk struct {
	size   int64
	offset int64
	hash   []byte

	matched     bool
	localFileID int64
	localSize   int64
	localOffset int64
}

func newLocalIndex(ctx context.Context, queries *database.Queries, localPaths []string) (*localIndex, error) {
	li := &localIndex{
		queries:     queries,
		filesByID:   make(map[int64]*database.Storefile),
		filesByHash: make(map[localFileKey]*database.Storefile),
		chunks:      make(map[digest]localChunk),
	}

	// The first occurrence of any given content wins
	for _, path := range localPaths {
		files, err := queries.GetStoreFiles(ctx, path)
		if err != nil {
			return nil, err
		}
		for i := range files {
			file := &files[i]
			li.filesByID[file.ID] = file

			if file.Type == store.TypeSymlink { // Always packed by target, never looked up
				continue
			}
			key := localFileKey{fileType: file.Type, hash: digest(file.Hash)}
			if _, ok := li.filesByHash[key]; !ok {
				li.filesByHash[key] = file
			}
		}

		chunks, err := queries.GetStorePathChunks(ctx, path)
		if err != nil {
			return nil, err
		}
		for _, chunk := range chunks {
			key := digest(chunk.Hash)
			if _, ok := li.chunks[key]; !ok {
				li.chunks[key] = localChunk{fileID: chunk.FileID, size: chunk.Size, offset: chunk.Offset}
			}
		}
	}

	return li, nil
}

// fileChunks returns each chunk of a file in order, along with a chunk with the
// same content on the target, if there is one.
func (li *localIndex) fileChunks(ctx context.Context, fileID int64) ([]matchedChunk, error) {
	chunks, err := li.queries.GetFileChunks(ctx, fileID)
	if err != nil {
		return nil, err
	}

	out := make([]matchedChunk, len(chunks))
	for i, chunk := range chunks {
		local, matched := li.chunks[digest(chunk.Hash)]
		out[i] = matchedChunk{
			size:        chunk.Size,
			offset:      chunk.Offset,
			hash:        chunk.Hash,
			matched:     matched,
			localFileID: local.fileID,
			localSize:   local.size,
			localOffset: local.offset,
		}
	}
	return out, nil
}

// fileByHash returns a file or directory on the target with the same type and
// content, or nil if there is none.
func (li *localIndex) fileByHash(fileType int64, hash []byte) *database.Storefile {
	return li.filesByHash[localFileKey{fileType: fileType, hash: digest(hash)}]
}

func (li *localIndex) fileByID(id int64) (*database.Storefile, error) {
	file, ok := li.filesByID[id]
	if !ok {
		return nil, fmt.Errorf("file %d is not on the target", id)
	}
	return file, nil
}
