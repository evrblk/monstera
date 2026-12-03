package testcore

import (
	"io"
	"log/slog"

	"github.com/evrblk/monstera"
)

// NopCore is a trivial ApplicationCore that ignores payloads. Tests that only need
// committed Raft entries (not real application state) use it.
type NopCore struct{}

var _ monstera.ApplicationCore = NopCore{}

func (NopCore) Read(req []byte, log *slog.Logger) (*monstera.ReadResponse, error) {
	return &monstera.ReadResponse{}, nil
}

func (NopCore) Update(index uint64, req []byte, log *slog.Logger) (*monstera.UpdateResponse, error) {
	return &monstera.UpdateResponse{}, nil
}

func (NopCore) AppliedIndex() (uint64, error) { return 0, nil }

func (NopCore) Snapshot() monstera.ApplicationCoreSnapshot { return NopSnapshot{} }

func (NopCore) Restore(readers ...io.ReadCloser) error { return nil }

func (NopCore) Close() {}

type NopSnapshot struct{}

func (NopSnapshot) Write(w io.Writer) error { return nil }

func (NopSnapshot) Release() {}
