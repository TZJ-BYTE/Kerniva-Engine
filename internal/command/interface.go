package command

import (
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

// Command 命令接口
type Command interface {
	Execute(db *database.Database, args [][]byte) *protocol.Response
}
