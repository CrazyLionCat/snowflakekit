package snowflakekit

import (
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	workerIDBits     = int64(5)
	datacenterIDBits = int64(5)
	sequenceBits     = int64(12)

	MaxWorkerID     = int64(-1) ^ (int64(-1) << workerIDBits)
	MaxDatacenterID = int64(-1) ^ (int64(-1) << datacenterIDBits)

	sequenceMask = int64(-1) ^ (int64(-1) << sequenceBits)

	workerIDShift     = sequenceBits
	datacenterIDShift = sequenceBits + workerIDBits
	timestampShift    = sequenceBits + workerIDBits + datacenterIDBits

	DefaultEpochMS       = int64(1288834974657)
	DefaultMaxBackwardMS = int64(5)
)

type Config struct {
	AutoNode      bool
	Node          int64
	DatacenterID  int64
	EpochMS       int64
	MaxBackwardMS int64
}

type Generator struct {
	mu            sync.Mutex
	workerID      int64
	datacenterID  int64
	epochMS       int64
	maxBackwardMS int64
	sequence      int64
	lastTimestamp int64
	now           func() int64
	sleep         func(time.Duration)
}

var (
	globalMu  sync.RWMutex
	globalGen *Generator
)

func DefaultConfig() Config {
	return Config{
		AutoNode:      true,
		Node:          0,
		DatacenterID:  0,
		EpochMS:       DefaultEpochMS,
		MaxBackwardMS: DefaultMaxBackwardMS,
	}
}

func InitWithConfig(cfg Config) error {
	gen, err := NewGenerator(cfg)
	if err != nil {
		return err
	}
	globalMu.Lock()
	globalGen = gen
	globalMu.Unlock()
	return nil
}

func NewGenerator(cfg Config) (*Generator, error) {
	cfg = normalizeConfig(cfg)
	workerID := cfg.Node
	datacenterID := cfg.DatacenterID

	if cfg.AutoNode {
		autoDatacenterID, err := resolveDatacenterID()
		if err != nil {
			return nil, err
		}
		if datacenterID == 0 {
			datacenterID = autoDatacenterID
		}
		if workerID == 0 {
			workerID = resolveWorkerID(datacenterID)
		}
	}

	if workerID < 0 || workerID > MaxWorkerID {
		return nil, fmt.Errorf("snowflake worker id must be between 0 and %d", MaxWorkerID)
	}
	if datacenterID < 0 || datacenterID > MaxDatacenterID {
		return nil, fmt.Errorf("snowflake datacenter id must be between 0 and %d", MaxDatacenterID)
	}

	return &Generator{
		workerID:      workerID,
		datacenterID:  datacenterID,
		epochMS:       cfg.EpochMS,
		maxBackwardMS: cfg.MaxBackwardMS,
		now:           func() int64 { return time.Now().UnixMilli() },
		sleep:         time.Sleep,
	}, nil
}

func Next() int64 {
	gen, err := currentGenerator()
	if err != nil {
		panic(fmt.Sprintf("initialize snowflake generator: %v", err))
	}
	id, err := gen.Next()
	if err != nil {
		panic(fmt.Sprintf("generate snowflake id: %v", err))
	}
	return id
}

func (g *Generator) Next() (int64, error) {
	if g == nil {
		return 0, errors.New("snowflake generator is nil")
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	currentTimestamp := g.now()
	if currentTimestamp < g.lastTimestamp {
		offset := g.lastTimestamp - currentTimestamp
		if offset <= g.maxBackwardMS {
			g.sleep(time.Duration(offset) * time.Millisecond)
			currentTimestamp = g.now()
		}
		if currentTimestamp < g.lastTimestamp {
			currentTimestamp = g.lastTimestamp
		}
	}

	if currentTimestamp == g.lastTimestamp {
		g.sequence = (g.sequence + 1) & sequenceMask
		if g.sequence == 0 {
			currentTimestamp = g.waitNextMillis(g.lastTimestamp)
		}
	} else {
		g.sequence = 0
	}

	g.lastTimestamp = currentTimestamp
	return ((currentTimestamp - g.epochMS) << timestampShift) |
		(g.datacenterID << datacenterIDShift) |
		(g.workerID << workerIDShift) |
		g.sequence, nil
}

func (g *Generator) WorkerID() int64 {
	if g == nil {
		return 0
	}
	return g.workerID
}

func (g *Generator) DatacenterID() int64 {
	if g == nil {
		return 0
	}
	return g.datacenterID
}

func WorkerID() int64 {
	globalMu.RLock()
	gen := globalGen
	globalMu.RUnlock()
	if gen == nil {
		return 0
	}
	return gen.WorkerID()
}

func DatacenterID() int64 {
	globalMu.RLock()
	gen := globalGen
	globalMu.RUnlock()
	if gen == nil {
		return 0
	}
	return gen.DatacenterID()
}

func currentGenerator() (*Generator, error) {
	globalMu.RLock()
	gen := globalGen
	globalMu.RUnlock()
	if gen != nil {
		return gen, nil
	}
	if err := InitWithConfig(DefaultConfig()); err != nil {
		return nil, err
	}
	globalMu.RLock()
	gen = globalGen
	globalMu.RUnlock()
	return gen, nil
}

func normalizeConfig(cfg Config) Config {
	defaults := DefaultConfig()
	if cfg.EpochMS <= 0 {
		cfg.EpochMS = defaults.EpochMS
	}
	if cfg.MaxBackwardMS <= 0 {
		cfg.MaxBackwardMS = defaults.MaxBackwardMS
	}
	return cfg
}

func (g *Generator) waitNextMillis(lastTimestamp int64) int64 {
	currentTimestamp := g.now()
	for currentTimestamp <= lastTimestamp {
		g.sleep(time.Millisecond)
		currentTimestamp = g.now()
	}
	g.sequence = 0
	return currentTimestamp
}

func resolveDatacenterID() (int64, error) {
	macAddresses, err := collectMACAddresses()
	if err != nil {
		return 0, err
	}
	if len(macAddresses) == 0 {
		return 1, nil
	}

	mac := macAddresses[0]
	if len(mac) < 2 {
		return 1, nil
	}
	value := ((int64(mac[len(mac)-2]) & 0xFF) | ((int64(mac[len(mac)-1]) & 0xFF) << 8)) >> 6
	return value % (MaxDatacenterID + 1), nil
}

func collectMACAddresses() ([][]byte, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}

	macAddresses := make([][]byte, 0)
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		if len(iface.HardwareAddr) == 0 {
			continue
		}
		copied := make([]byte, len(iface.HardwareAddr))
		copy(copied, iface.HardwareAddr)
		macAddresses = append(macAddresses, copied)
	}

	sort.Slice(macAddresses, func(left, right int) bool {
		return strings.Compare(fmt.Sprintf("%x", macAddresses[left]), fmt.Sprintf("%x", macAddresses[right])) < 0
	})
	return macAddresses, nil
}

func resolveWorkerID(datacenterID int64) int64 {
	hostName, err := os.Hostname()
	if err != nil {
		hostName = "unknown-host"
	}

	hasher := fnv.New32a()
	_, _ = hasher.Write([]byte(fmt.Sprintf("%d-%s-%d", datacenterID, hostName, os.Getpid())))
	return int64(hasher.Sum32()&0xFFFF) % (MaxWorkerID + 1)
}
