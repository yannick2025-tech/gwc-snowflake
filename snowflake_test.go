package snowflake

import (
	"sync"
	"testing"
	"time"
)

// TestNewSnowflakeIDGenerator tests the creation of a new Snowflake ID generator
func TestNewSnowflakeIDGenerator(t *testing.T) {
	tests := []struct {
		name      string
		workerID  int64
		wantError bool
	}{
		{
			name:      "valid worker ID 0",
			workerID:  0,
			wantError: false,
		},
		{
			name:      "valid worker ID max",
			workerID:  MaxWorkerID,
			wantError: false,
		},
		{
			name:      "valid worker ID middle",
			workerID:  512,
			wantError: false,
		},
		{
			name:      "invalid worker ID negative",
			workerID:  -1,
			wantError: true,
		},
		{
			name:      "invalid worker ID too large",
			workerID:  MaxWorkerID + 1,
			wantError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gen, err := NewSnowflakeIDGenerator(tt.workerID)
			if tt.wantError {
				if err == nil {
					t.Errorf("NewSnowflakeIDGenerator() expected error but got none")
				}
			} else {
				if err != nil {
					t.Errorf("NewSnowflakeIDGenerator() unexpected error: %v", err)
				}
				if gen == nil {
					t.Errorf("NewSnowflakeIDGenerator() returned nil generator")
				}
				if gen.workerID != tt.workerID {
					t.Errorf("workerID = %d, want %d", gen.workerID, tt.workerID)
				}
			}
		})
	}
}

// TestNextID tests basic ID generation functionality
func TestNextID(t *testing.T) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		t.Fatalf("Failed to create generator: %v", err)
	}

	// Generate first ID
	id1, err := gen.NextID()
	if err != nil {
		t.Fatalf("Failed to generate ID: %v", err)
	}

	if id1 <= 0 {
		t.Errorf("Generated ID should be positive, got %d", id1)
	}

	// Generate second ID
	id2, err := gen.NextID()
	if err != nil {
		t.Fatalf("Failed to generate second ID: %v", err)
	}

	if id2 <= id1 {
		t.Errorf("Second ID (%d) should be greater than first ID (%d)", id2, id1)
	}
}

// TestIDUniqueness tests that generated IDs are unique
func TestIDUniqueness(t *testing.T) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		t.Fatalf("Failed to create generator: %v", err)
	}

	count := 10000
	ids := make(map[int64]bool, count)

	for i := 0; i < count; i++ {
		id, err := gen.NextID()
		if err != nil {
			t.Fatalf("Failed to generate ID at iteration %d: %v", i, err)
		}

		if ids[id] {
			t.Fatalf("Duplicate ID generated: %d", id)
		}
		ids[id] = true
	}

	if len(ids) != count {
		t.Errorf("Expected %d unique IDs, got %d", count, len(ids))
	}
}

// TestConcurrentIDGeneration tests ID generation under concurrent load
func TestConcurrentIDGeneration(t *testing.T) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		t.Fatalf("Failed to create generator: %v", err)
	}

	goroutines := 100
	idsPerGoroutine := 1000
	totalIDs := goroutines * idsPerGoroutine

	ids := make(chan int64, totalIDs)
	var wg sync.WaitGroup

	// Launch multiple goroutines to generate IDs concurrently
	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < idsPerGoroutine; j++ {
				id, err := gen.NextID()
				if err != nil {
					t.Errorf("Failed to generate ID: %v", err)
					return
				}
				ids <- id
			}
		}()
	}

	wg.Wait()
	close(ids)

	// Check for uniqueness
	uniqueIDs := make(map[int64]bool, totalIDs)
	for id := range ids {
		if uniqueIDs[id] {
			t.Errorf("Duplicate ID found in concurrent generation: %d", id)
		}
		uniqueIDs[id] = true
	}

	if len(uniqueIDs) != totalIDs {
		t.Errorf("Expected %d unique IDs, got %d", totalIDs, len(uniqueIDs))
	}
}

// TestParseID tests ID parsing functionality
func TestParseID(t *testing.T) {
	gen, err := NewSnowflakeIDGenerator(42)
	if err != nil {
		t.Fatalf("Failed to create generator: %v", err)
	}

	id, err := gen.NextID()
	if err != nil {
		t.Fatalf("Failed to generate ID: %v", err)
	}

	timestamp, workerID, sequence := ParseID(id)

	// Check worker ID matches
	if workerID != 42 {
		t.Errorf("ParseID() workerID = %d, want 42", workerID)
	}

	// Check timestamp is reasonable (should be recent)
	now := time.Now().UnixNano() / 1e6
	if timestamp < Epoch || timestamp > now+1000 {
		t.Errorf("ParseID() timestamp = %d, expected between %d and %d", timestamp, Epoch, now)
	}

	// Check sequence is within valid range
	if sequence < 0 || sequence > MaxSequence {
		t.Errorf("ParseID() sequence = %d, expected between 0 and %d", sequence, MaxSequence)
	}
}

// TestSequenceOverflow tests that the generator waits when sequence overflows
func TestSequenceOverflow(t *testing.T) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		t.Fatalf("Failed to create generator: %v", err)
	}

	// Generate enough IDs to potentially cause sequence overflow
	// In the same millisecond, we can generate MaxSequence+1 IDs
	count := MaxSequence + 10
	prevID := int64(0)

	for i := 0; i < count; i++ {
		id, err := gen.NextID()
		if err != nil {
			t.Fatalf("Failed to generate ID at iteration %d: %v", i, err)
		}

		if id <= prevID {
			t.Errorf("ID not increasing: prev=%d, current=%d", prevID, id)
		}
		prevID = id
	}
}

// TestGlobalIDGenerator tests the global ID generator initialization and usage
func TestGlobalIDGenerator(t *testing.T) {
	// Initialize global generator
	err := InitIDGenerator(10)
	if err != nil {
		t.Fatalf("Failed to initialize global generator: %v", err)
	}

	// Generate IDs using global generator
	id1, err := NextID()
	if err != nil {
		t.Fatalf("Failed to generate ID from global generator: %v", err)
	}

	id2, err := NextID()
	if err != nil {
		t.Fatalf("Failed to generate second ID from global generator: %v", err)
	}

	if id2 <= id1 {
		t.Errorf("Global generator IDs not increasing: %d, %d", id1, id2)
	}

	// Verify worker ID is correct
	_, workerID, _ := ParseID(id1)
	if workerID != 10 {
		t.Errorf("Global generator workerID = %d, want 10", workerID)
	}
}

// TestMultipleWorkers tests ID generation from multiple workers
func TestMultipleWorkers(t *testing.T) {
	workers := 5
	idsPerWorker := 1000

	type result struct {
		workerID int64
		ids      []int64
	}

	results := make(chan result, workers)
	var wg sync.WaitGroup

	// Create multiple workers
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int64) {
			defer wg.Done()

			gen, err := NewSnowflakeIDGenerator(workerID)
			if err != nil {
				t.Errorf("Failed to create generator for worker %d: %v", workerID, err)
				return
			}

			ids := make([]int64, idsPerWorker)
			for i := 0; i < idsPerWorker; i++ {
				id, err := gen.NextID()
				if err != nil {
					t.Errorf("Worker %d failed to generate ID: %v", workerID, err)
					return
				}
				ids[i] = id
			}

			results <- result{workerID: workerID, ids: ids}
		}(int64(w))
	}

	wg.Wait()
	close(results)

	// Collect all IDs and check for global uniqueness
	allIDs := make(map[int64]bool)
	for res := range results {
		for _, id := range res.ids {
			if allIDs[id] {
				t.Errorf("Duplicate ID %d found across workers", id)
			}
			allIDs[id] = true

			// Verify worker ID is correctly encoded
			_, workerID, _ := ParseID(id)
			if workerID != res.workerID {
				t.Errorf("ID %d has wrong workerID: got %d, want %d", id, workerID, res.workerID)
			}
		}
	}

	expectedTotal := workers * idsPerWorker
	if len(allIDs) != expectedTotal {
		t.Errorf("Expected %d unique IDs across all workers, got %d", expectedTotal, len(allIDs))
	}
}
