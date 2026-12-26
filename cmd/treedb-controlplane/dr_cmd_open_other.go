//go:build !unix

package main

import "os"

func openDRConfigFile(path string) (*os.File, error) {
	return os.Open(path)
}
