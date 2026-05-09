package snowflakekit

import (
	"sync"
	"testing"
	"time"
)

func TestNewGeneratorManualNode(t *testing.T) {
	gen, err := NewGenerator(Config{
		AutoNode:      false,
		Node:          3,
		DatacenterID:  7,
		EpochMS:       DefaultEpochMS,
		MaxBackwardMS: 5,
	})
	if err != nil {
		t.Fatalf("new generator: %v", err)
	}

	id, err := gen.Next()
	if err != nil {
		t.Fatalf("generate id: %v", err)
	}
	if parseWorkerID(id) != 3 {
		t.Fatalf("unexpected worker id: %d", parseWorkerID(id))
	}
	if parseDatacenterID(id) != 7 {
		t.Fatalf("unexpected datacenter id: %d", parseDatacenterID(id))
	}
}

func TestGeneratorSequentialMonotonic(t *testing.T) {
	currentTimestamp := int64(1000)
	gen := fixedTimeGenerator(currentTimestamp)

	first, err := gen.Next()
	if err != nil {
		t.Fatalf("generate first id: %v", err)
	}
	second, err := gen.Next()
	if err != nil {
		t.Fatalf("generate second id: %v", err)
	}
	if second <= first {
		t.Fatalf("id should increase in the same millisecond: first=%d second=%d", first, second)
	}

	currentTimestamp = 1001
	gen.now = func() int64 { return currentTimestamp }
	third, err := gen.Next()
	if err != nil {
		t.Fatalf("generate third id: %v", err)
	}
	if third <= second {
		t.Fatalf("id should increase across milliseconds: second=%d third=%d", second, third)
	}
}

func TestGeneratorConcurrentUnique(t *testing.T) {
	gen, err := NewGenerator(Config{
		AutoNode:      false,
		Node:          1,
		DatacenterID:  1,
		EpochMS:       DefaultEpochMS,
		MaxBackwardMS: 5,
	})
	if err != nil {
		t.Fatalf("new generator: %v", err)
	}

	const total = 4000
	results := sync.Map{}
	var wg sync.WaitGroup

	for index := 0; index < total; index++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id, err := gen.Next()
			if err != nil {
				t.Errorf("generate id: %v", err)
				return
			}
			if _, exists := results.LoadOrStore(id, struct{}{}); exists {
				t.Errorf("duplicate id detected: %d", id)
			}
		}()
	}
	wg.Wait()
}

func TestGeneratorHandlesSmallClockRollback(t *testing.T) {
	currentTimestamp := int64(1000)
	gen := fixedTimeGenerator(currentTimestamp)

	first, err := gen.Next()
	if err != nil {
		t.Fatalf("generate first id: %v", err)
	}

	currentTimestamp = 998
	gen.now = func() int64 { return currentTimestamp }
	gen.sleep = func(duration time.Duration) {
		currentTimestamp += int64(duration / time.Millisecond)
	}

	second, err := gen.Next()
	if err != nil {
		t.Fatalf("generate id after rollback: %v", err)
	}
	if second <= first {
		t.Fatalf("id should keep increasing after small rollback: first=%d second=%d", first, second)
	}
}

func TestGeneratorHandlesLargeClockRollback(t *testing.T) {
	currentTimestamp := int64(2000)
	gen := fixedTimeGenerator(currentTimestamp)

	first, err := gen.Next()
	if err != nil {
		t.Fatalf("generate first id: %v", err)
	}

	currentTimestamp = 1900
	gen.now = func() int64 { return currentTimestamp }
	gen.sleep = func(time.Duration) {}

	second, err := gen.Next()
	if err != nil {
		t.Fatalf("generate id after rollback: %v", err)
	}
	if parseTimestamp(second) < parseTimestamp(first) {
		t.Fatalf("timestamp should not go backwards: first=%d second=%d", parseTimestamp(first), parseTimestamp(second))
	}
	if second <= first {
		t.Fatalf("id should keep increasing after large rollback: first=%d second=%d", first, second)
	}
}

func TestResolveWorkerIDInRange(t *testing.T) {
	workerID := resolveWorkerID(3)
	if workerID < 0 || workerID > MaxWorkerID {
		t.Fatalf("worker id out of range: %d", workerID)
	}
}

func fixedTimeGenerator(currentTimestamp int64) *Generator {
	return &Generator{
		workerID:      1,
		datacenterID:  1,
		epochMS:       0,
		maxBackwardMS: 5,
		now:           func() int64 { return currentTimestamp },
		sleep:         func(time.Duration) {},
	}
}

func parseWorkerID(id int64) int64 {
	return (id >> workerIDShift) & MaxWorkerID
}

func parseDatacenterID(id int64) int64 {
	return (id >> datacenterIDShift) & MaxDatacenterID
}

func parseTimestamp(id int64) int64 {
	return id >> timestampShift
}
