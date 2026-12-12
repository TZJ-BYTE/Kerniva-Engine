package command

import (
	"errors"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

// serverManagedCommand provides a directory entry for a command that the server dispatches.
type serverManagedCommand string

func (c serverManagedCommand) Execute(_ *database.Database, _ [][]byte) *protocol.Response {
	if c == "SELECT" {
		return protocol.MakeError(errors.New("ERR unknown command 'SELECT'"))
	}
	return protocol.MakeError(errors.New("ERR " + string(c) + " is managed by the server connection state"))
}
