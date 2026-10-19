//go:build !windows

package download

import "os"

func readRaises(path string) ([]byte, error) { return os.ReadFile(path) }
