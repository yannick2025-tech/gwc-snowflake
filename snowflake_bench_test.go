package snowflake

import "testing"

// BenchmarkNextID benchmarks single-threaded ID generation
func BenchmarkNextID(b *testing.B) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		b.Fatalf("Failed to create generator: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := gen.NextID()
		if err != nil {
			b.Fatalf("Failed to generate ID: %v", err)
		}
	}
}

// BenchmarkNextIDParallel benchmarks parallel ID generation
func BenchmarkNextIDParallel(b *testing.B) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		b.Fatalf("Failed to create generator: %v", err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := gen.NextID()
			if err != nil {
				b.Errorf("Failed to generate ID: %v", err)
			}
		}
	})
}

// BenchmarkParseID benchmarks ID parsing
func BenchmarkParseID(b *testing.B) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		b.Fatalf("Failed to create generator: %v", err)
	}

	id, err := gen.NextID()
	if err != nil {
		b.Fatalf("Failed to generate ID: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ParseID(id)
	}
}

// BenchmarkGlobalNextID benchmarks the global ID generator
func BenchmarkGlobalNextID(b *testing.B) {
	err := InitIDGenerator(1)
	if err != nil {
		b.Fatalf("Failed to initialize global generator: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := NextID()
		if err != nil {
			b.Fatalf("Failed to generate ID: %v", err)
		}
	}
}

// BenchmarkMultipleWorkers benchmarks ID generation with multiple workers
func BenchmarkMultipleWorkers(b *testing.B) {
	workers := 10
	generators := make([]*SnowflakeIDGenerator, workers)

	for i := 0; i < workers; i++ {
		gen, err := NewSnowflakeIDGenerator(int64(i))
		if err != nil {
			b.Fatalf("Failed to create generator %d: %v", i, err)
		}
		generators[i] = gen
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		workerIdx := 0
		for pb.Next() {
			gen := generators[workerIdx%workers]
			_, err := gen.NextID()
			if err != nil {
				b.Errorf("Failed to generate ID: %v", err)
			}
			workerIdx++
		}
	})
}

// BenchmarkConcurrentSingleGenerator benchmarks concurrent access to a single generator
func BenchmarkConcurrentSingleGenerator(b *testing.B) {
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		b.Fatalf("Failed to create generator: %v", err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, err := gen.NextID()
			if err != nil {
				b.Errorf("Failed to generate ID: %v", err)
			}
		}
	})
}

// ExampleSnowflakeIDGenerator demonstrates basic usage of the Snowflake ID generator
func ExampleSnowflakeIDGenerator() {
	// Create a new generator with worker ID 1
	gen, err := NewSnowflakeIDGenerator(1)
	if err != nil {
		panic(err)
	}

	// Generate a new ID
	id, err := gen.NextID()
	if err != nil {
		panic(err)
	}

	// Parse the ID to extract components
	timestamp, workerID, sequence := ParseID(id)

	println("Generated ID:", id)
	println("Timestamp:", timestamp)
	println("Worker ID:", workerID)
	println("Sequence:", sequence)
}

// ExampleInitIDGenerator demonstrates usage of the global ID generator
func ExampleInitIDGenerator() {
	// Initialize the global ID generator once at application startup
	err := InitIDGenerator(1)
	if err != nil {
		panic(err)
	}

	// Generate IDs using the global generator
	id1, _ := NextID()
	id2, _ := NextID()

	println("ID 1:", id1)
	println("ID 2:", id2)
}
