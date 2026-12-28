-- +goose Up
-- +goose StatementBegin

-- Directory digests now cover file types, executable bits and symlink targets.
-- Drop everything indexed with the old digests, it is indexed again on next use.
DELETE FROM Chunk;
DELETE FROM StoreFile;
DELETE FROM StorePath;

-- +goose StatementEnd
-- +goose Down
-- +goose StatementBegin
DELETE FROM Chunk;
DELETE FROM StoreFile;
DELETE FROM StorePath;
-- +goose StatementEnd
