// Flux prototype entry point (the Kafka-protocol broker).
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "--version" {
		fmt.Println("Flux 0.1.0-proto")
		return
	}
	fmt.Println("Flux: prototype ready")
}
