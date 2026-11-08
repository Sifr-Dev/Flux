package main

import (
	"os"

	"github.com/Sifr-Dev/Flux/internal/cli"
)

func main() {
	os.Exit(cli.Run(os.Args, os.Stdout, os.Stderr))
}
