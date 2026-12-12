package command

import (
	"bytes"

	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func argString(args [][]byte, i int) string {
	return protocol.BytesToString(args[i])
}

func argStringCopy(args [][]byte, i int) string {
	return protocol.BytesToStringCopy(args[i])
}

func equalsIgnoreCase(a []byte, b []byte) bool {
	return bytes.EqualFold(a, b)
}

func byteArgsToStrings(args [][]byte) []string {
	out := make([]string, len(args))
	for i := range args {
		out[i] = argString(args, i)
	}
	return out
}
