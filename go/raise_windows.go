package download

import (
	"io"

	"github.com/openabstractions/abstraction-identity/go/recordfile"
)

func readRaises(path string) ([]byte, error) {
	file, err := recordfile.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(file)
}
