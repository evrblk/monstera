package testcore

import (
	"encoding/binary"
	"fmt"
	"io"
	"log/slog"
	"sync"

	"github.com/evrblk/monstera"
	"github.com/evrblk/monstera/cluster"
)

// PowerLossDisk models the storage under a persisted core the way an operating
// system exposes it: a write lands in a volatile cache and survives a power
// loss only once it has been synced. Writes are atomic as a unit (one
// transaction), as in a database, and a power loss brings the disk back at the
// state of its last sync — older than the state the core last saw.
type PowerLossDisk struct {
	mu       sync.Mutex
	volatile powerLossState
	durable  powerLossState
}

// powerLossState is everything the disk holds: the counter and the index of the
// update that last changed it, which always change together.
type powerLossState struct {
	counter uint64
	applied uint64
}

// Sync makes everything written so far survive a power loss.
func (d *PowerLossDisk) Sync() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.durable = d.volatile
	return nil
}

// PowerLoss drops everything that was not synced.
func (d *PowerLossDisk) PowerLoss() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.volatile = d.durable
}

// PowerLossDisks holds one disk per replica, so a restarted node finds the disk
// its replica had before.
type PowerLossDisks struct {
	mu    sync.Mutex
	disks map[string]*PowerLossDisk
}

// NewPowerLossDisks creates an empty set of disks.
func NewPowerLossDisks() *PowerLossDisks {
	return &PowerLossDisks{disks: map[string]*PowerLossDisk{}}
}

// For returns the disk of a replica, creating it on first use.
func (p *PowerLossDisks) For(replicaId string) *PowerLossDisk {
	p.mu.Lock()
	defer p.mu.Unlock()
	d, ok := p.disks[replicaId]
	if !ok {
		d = &PowerLossDisk{}
		p.disks[replicaId] = d
	}
	return d
}

// PowerLoss is a power loss on every disk.
func (p *PowerLossDisks) PowerLoss() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, d := range p.disks {
		d.PowerLoss()
	}
}

// PowerLossCounterCore is CounterCore over a PowerLossDisk: a persisted
// counter whose update adds one, whose state a power loss can send back to an
// older point. It follows the durability rules of ApplicationCore.Snapshot and
// Restore (sync before the snapshot is written and before a restore returns),
// unless skipSync is set — a core that has the applied index right but leaves
// the fsync out, to show that a power loss then loses updates for good.
type PowerLossCounterCore struct {
	disk     *PowerLossDisk
	skipSync bool
}

var _ monstera.ApplicationCore = &PowerLossCounterCore{}

// NewPowerLossCounterCore creates a core over disk.
func NewPowerLossCounterCore(disk *PowerLossDisk, skipSync bool) *PowerLossCounterCore {
	return &PowerLossCounterCore{disk: disk, skipSync: skipSync}
}

// PowerLossCounterDescriptors registers the "Core" application backed by
// PowerLossCounterCore (CoreTypePersistedExclusive) over the given disks.
func PowerLossCounterDescriptors(disks *PowerLossDisks, skipSync bool) monstera.ApplicationCoreDescriptors {
	return monstera.ApplicationCoreDescriptors{
		"Core": {
			CoreType: monstera.CoreTypePersistedExclusive,
			CoreFactoryFunc: func(shard *cluster.Shard, replica *cluster.Replica) monstera.ApplicationCore {
				return NewPowerLossCounterCore(disks.For(replica.Id), skipSync)
			},
		},
	}
}

func (c *PowerLossCounterCore) sync() error {
	if c.skipSync {
		return nil
	}
	return c.disk.Sync()
}

// Read returns the counter as 8 big-endian bytes.
func (c *PowerLossCounterCore) Read(req []byte, log *slog.Logger) (*monstera.ReadResponse, error) {
	c.disk.mu.Lock()
	defer c.disk.mu.Unlock()
	return &monstera.ReadResponse{Data: encodeIndex(c.disk.volatile.counter)}, nil
}

// Update adds one to the counter, recording index atomically with it, and
// returns the new value as 8 big-endian bytes.
func (c *PowerLossCounterCore) Update(index uint64, req []byte, log *slog.Logger) (*monstera.UpdateResponse, error) {
	c.disk.mu.Lock()
	defer c.disk.mu.Unlock()
	c.disk.volatile.counter++
	c.disk.volatile.applied = index
	return &monstera.UpdateResponse{Data: encodeIndex(c.disk.volatile.counter)}, nil
}

func (c *PowerLossCounterCore) AppliedIndex() (uint64, error) {
	c.disk.mu.Lock()
	defer c.disk.mu.Unlock()
	return c.disk.volatile.applied, nil
}

type powerLossSnapshot struct {
	value uint64
	sync  func() error
}

func (s powerLossSnapshot) Write(w io.Writer) error {
	if err := s.sync(); err != nil {
		return err
	}
	_, err := w.Write(encodeIndex(s.value))
	return err
}

func (powerLossSnapshot) Release() {}

func (c *PowerLossCounterCore) Snapshot() monstera.ApplicationCoreSnapshot {
	c.disk.mu.Lock()
	defer c.disk.mu.Unlock()
	return powerLossSnapshot{value: c.disk.volatile.counter, sync: c.sync}
}

func (c *PowerLossCounterCore) Restore(readers ...io.ReadCloser) error {
	var total uint64
	for _, r := range readers {
		b, err := io.ReadAll(r)
		_ = r.Close()
		if err != nil {
			return err
		}
		if len(b) != 8 {
			return fmt.Errorf("counter snapshot is %d bytes, want 8", len(b))
		}
		total += binary.BigEndian.Uint64(b)
	}

	c.disk.mu.Lock()
	c.disk.volatile.counter = total
	c.disk.mu.Unlock()
	return c.sync()
}

func (c *PowerLossCounterCore) Close() {}
