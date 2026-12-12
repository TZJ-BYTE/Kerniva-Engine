package command

import (
	"errors"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

type SAddCommand struct{}

func (c *SAddCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'sadd' command"))
	}
	members := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		members = append(members, argString(args, i))
	}
	n, err := db.SAdd(argString(args, 0), members)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type SRemCommand struct{}

func (c *SRemCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'srem' command"))
	}
	members := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		members = append(members, argString(args, i))
	}
	n, err := db.SRem(argString(args, 0), members)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type SMembersCommand struct{}

func (c *SMembersCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'smembers' command"))
	}
	members, err := db.SMembers(argString(args, 0))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeArray(members)
}

type SIsMemberCommand struct{}

func (c *SIsMemberCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'sismember' command"))
	}
	ok, err := db.SIsMember(argString(args, 0), argString(args, 1))
	if err != nil {
		return protocol.MakeError(err)
	}
	if ok {
		return protocol.MakeInteger(1)
	}
	return protocol.MakeInteger(0)
}

type SCardCommand struct{}

func (c *SCardCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'scard' command"))
	}
	n, err := db.SCard(argString(args, 0))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type SPopCommand struct{}

func (c *SPopCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'spop' command"))
	}
	member, ok, err := db.SPop(argString(args, 0))
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(member)
}

type SRandMemberCommand struct{}

func (c *SRandMemberCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'srandmember' command"))
	}
	member, ok, err := db.SRandMember(argString(args, 0))
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(member)
}

type SMoveCommand struct{}

func (c *SMoveCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'smove' command"))
	}
	moved, err := db.SMove(argString(args, 0), argString(args, 1), argString(args, 2))
	if err != nil {
		return protocol.MakeError(err)
	}
	if moved {
		return protocol.MakeInteger(1)
	}
	return protocol.MakeInteger(0)
}

type SScanCommand struct{}

func (c *SScanCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'sscan' command"))
	}
	cursor, pattern, count, err := parseScanArgs(args[1:])
	if err != nil {
		return protocol.MakeError(err)
	}
	nextCursor, values, err := db.SScan(argString(args, 0), cursor, pattern, count)
	if err != nil {
		if err.Error() == "syntax error in pattern" {
			return protocol.MakeError(errors.New("ERR invalid pattern"))
		}
		return protocol.MakeError(err)
	}
	return scanResponse(nextCursor, values)
}

type SInterCommand struct{}

func (c *SInterCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetOperation(args, "sinter", db.SInter)
}

type SInterStoreCommand struct{}

func (c *SInterStoreCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetStore(args, "sinterstore", db.SInterStore)
}

type SInterCardCommand struct{}

func (c *SInterCardCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'sintercard' command"))
	}

	numKeys, err := protocol.ParseInt(args[0])
	if err != nil || numKeys < 1 {
		return protocol.MakeError(errors.New("ERR numkeys should be greater than 0"))
	}
	if numKeys > len(args)-1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'sintercard' command"))
	}

	keysEnd := numKeys + 1
	options := args[keysEnd:]
	var limit int64
	if len(options) != 0 {
		if len(options) != 2 || !equalsIgnoreCase(options[0], []byte("LIMIT")) {
			return protocol.MakeError(errors.New("ERR syntax error"))
		}
		parsedLimit, err := protocol.ParseInt(options[1])
		if err != nil || parsedLimit < 0 {
			return protocol.MakeError(errors.New("ERR limit is out of range"))
		}
		limit = int64(parsedLimit)
	}

	n, err := db.SInterCard(byteArgsToStrings(args[1:keysEnd]), limit)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type SUnionCommand struct{}

func (c *SUnionCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetOperation(args, "sunion", db.SUnion)
}

type SUnionStoreCommand struct{}

func (c *SUnionStoreCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetStore(args, "sunionstore", db.SUnionStore)
}

type SDiffCommand struct{}

func (c *SDiffCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetOperation(args, "sdiff", db.SDiff)
}

type SDiffStoreCommand struct{}

func (c *SDiffStoreCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeSetStore(args, "sdiffstore", db.SDiffStore)
}

func executeSetOperation(args [][]byte, name string, operation func([]string) ([]string, error)) *protocol.Response {
	if len(args) < 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for '" + name + "' command"))
	}
	values, err := operation(byteArgsToStrings(args))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeArray(values)
}

func executeSetStore(args [][]byte, name string, store func(string, []string) (int64, error)) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for '" + name + "' command"))
	}
	n, err := store(argString(args, 0), byteArgsToStrings(args[1:]))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type SMIsMemberCommand struct{}

func (c *SMIsMemberCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'smismember' command"))
	}
	members := make([]string, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		members = append(members, argString(args, i))
	}
	results, err := db.SMIsMember(argString(args, 0), members)
	if err != nil {
		return protocol.MakeError(err)
	}
	items := make([]*protocol.Response, 0, len(results))
	for _, result := range results {
		items = append(items, protocol.MakeInteger(result))
	}
	return protocol.MakeArrayResponses(items)
}
