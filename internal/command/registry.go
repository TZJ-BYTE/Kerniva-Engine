package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
	"github.com/TZJ-BYTE/Kerniva/internal/writetrace"
)

// CommandRegistry 命令注册表
type CommandRegistry struct {
	mu       sync.RWMutex
	commands map[string]Command
}

// NewCommandRegistry 创建命令注册表
func NewCommandRegistry() *CommandRegistry {
	return &CommandRegistry{
		commands: make(map[string]Command),
	}
}

// Register 注册命令
func (r *CommandRegistry) Register(name string, cmd Command) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.commands = maps.Clone(r.commands)
	r.commands[strings.ToUpper(name)] = cmd
}

// Snapshot fixes the handlers for a compound operation without holding a
// registry lock across I/O. Registration is infrequent and copies on write.
func (r *CommandRegistry) Snapshot() *CommandRegistry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return &CommandRegistry{commands: r.commands}
}

// Get 获取命令
func (r *CommandRegistry) Get(name string) (Command, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cmd, exists := r.commands[name]
	return cmd, exists
}

func (r *CommandRegistry) Commands() map[string]Command {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.commands)
}

// Execute 执行命令
func (r *CommandRegistry) Execute(db *database.Database, cmdName string, args [][]byte) *protocol.Response {
	return r.ExecuteContext(context.Background(), db, cmdName, args)
}

func (r *CommandRegistry) ExecuteContext(ctx context.Context, db *database.Database, cmdName string, args [][]byte) *protocol.Response {
	return r.ExecuteContextTraced(ctx, db, cmdName, args, nil)
}

// ExecuteContextTraced keeps dispatch and validation identical for traced commands.
func (r *CommandRegistry) ExecuteContextTraced(ctx context.Context, db *database.Database, cmdName string, args [][]byte, row *writetrace.Request) *protocol.Response {
	if ctx.Err() != nil {
		return protocol.MakeError(ctx.Err())
	}
	cmd, exists := r.Get(cmdName)
	if !exists {
		return protocol.MakeError(errors.New("ERR unknown command '" + cmdName + "'"))
	}
	// SELECT only executes through the connection dispatcher. Keep its direct
	// registry rejection ahead of argument validation.
	if managed, ok := cmd.(serverManagedCommand); ok && managed == "SELECT" {
		return managed.Execute(db, args)
	}
	if invalid := r.Validate(cmdName, args); invalid != nil {
		return invalid
	}
	if row != nil {
		if traced, ok := cmd.(interface {
			executeTraced(*database.Database, [][]byte, *writetrace.Request) *protocol.Response
		}); ok {
			return traced.executeTraced(db, args, row)
		}
	}
	if contextual, ok := cmd.(interface {
		ExecuteContext(context.Context, *database.Database, [][]byte) *protocol.Response
	}); ok {
		return contextual.ExecuteContext(ctx, db, args)
	}

	return cmd.Execute(db, args)
}

func (r *CommandRegistry) Validate(name string, args [][]byte) *protocol.Response {
	spec, ok := commandSpecs[name]
	if !ok {
		return nil
	}
	if !spec.validArity(len(args)) {
		return protocol.MakeError(fmt.Errorf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
	}
	return nil
}

func (s commandSpec) validArity(n int) bool {
	return n >= s.minArgs && (s.maxArgs < 0 || n <= s.maxArgs) &&
		(s.argStep == 0 || (n-s.minArgs)%s.argStep == 0)
}

// DefaultRegistry 默认命令注册表
var DefaultRegistry = NewCommandRegistry()

// InitDefaultCommands 初始化默认命令
func InitDefaultCommands() {
	DefaultRegistry.mu.Lock()
	defer DefaultRegistry.mu.Unlock()
	DefaultRegistry.commands = maps.Clone(DefaultRegistry.commands)
	for name, spec := range commandSpecs {
		cmd := spec.command
		if spec.serverManaged {
			cmd = serverManagedCommand(name)
		}
		DefaultRegistry.commands[name] = cmd
	}
}
