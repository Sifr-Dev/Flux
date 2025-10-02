// Flux prototype entry point (the Kafka-protocol broker).
// prototype entry point for Flux
package main

import (
	"fmt"
	"os"
	"strings"
)

func main() {
	args := os.Args[1:]
	if len(args) == 0 {