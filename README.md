# gwc-snowflake

`gwc-snowflake` is a Go module that provides a distributed unique ID generator based on the Snowflake algorithm.

## Features

- Generates unique 64-bit IDs.
- Configurable worker ID.
- Provides functions to parse generated IDs back into their timestamp, worker ID, and sequence number components.

## Installation

```bash
go get github.com/yannick2025-tech/gwc-snowflake
```

## Usage

```go
package main

import (
	"fmt"
	"github.com/yannick2025-tech/gwc-snowflake"
)

func main() {
	// Initialize the ID generator with a worker ID (e.g., 1).
	// The worker ID should be unique across all instances of your application.
	err := snowflake.InitIDGenerator(1)
	if err != nil {
		fmt.Printf("Error initializing snowflake ID generator: %v\n", err)
		return
	}

	// Generate a new ID
	id, err := snowflake.NextID()
	if err != nil {
		fmt.Printf("Error generating ID: %v\n", err)
		return
	}
	fmt.Printf("Generated ID: %d\n", id)

	// Parse the ID back into its components
	timestamp, workerID, sequence := snowflake.ParseID(id)
	fmt.Printf("Parsed ID - Timestamp: %d, Worker ID: %d, Sequence: %d\n", timestamp, workerID, sequence)
}
```

## License

This project is licensed under the Apache 2.0 License. See the [LICENSE](LICENSE) file for details.

```