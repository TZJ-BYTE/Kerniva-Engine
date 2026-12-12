package command

import (
	"errors"
	"strings"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

// LPushCommand LPUSH 命令
type LPushCommand struct{}

func (c *LPushCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPush(args, "lpush", db.LPush)
}

// LPushXCommand LPUSHX 命令
type LPushXCommand struct{}

func (c *LPushXCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPush(args, "lpushx", db.LPushX)
}

// RPushCommand RPUSH 命令
type RPushCommand struct{}

func (c *RPushCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPush(args, "rpush", db.RPush)
}

// RPushXCommand RPUSHX 命令
type RPushXCommand struct{}

func (c *RPushXCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPush(args, "rpushx", db.RPushX)
}

func executeListPush(args [][]byte, name string, push func(string, []string) (int, error)) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for '" + name + "' command"))
	}
	n, err := push(argString(args, 0), byteArgsToStrings(args[1:]))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(int64(n))
}

// LPopCommand LPOP 命令
type LPopCommand struct{}

func (c *LPopCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPop(args, "lpop", db.LPop, db.LPopCount)
}

// RPopCommand RPOP 命令
type RPopCommand struct{}

func (c *RPopCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeListPop(args, "rpop", db.RPop, db.RPopCount)
}

func executeListPop(args [][]byte, name string, pop func(string) (string, bool, error), popCount func(string, int) ([]string, bool, error)) *protocol.Response {
	if len(args) != 1 && len(args) != 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for '" + name + "' command"))
	}

	key := argString(args, 0)
	if len(args) == 2 {
		count, err := parseStrictIntArg(args[1])
		if err != nil {
			return protocol.MakeError(err)
		}
		if count < 0 {
			return protocol.MakeError(errors.New("ERR value is out of range, must be positive"))
		}
		values, ok, err := popCount(key, count)
		if err != nil {
			return protocol.MakeError(err)
		}
		if !ok {
			return protocol.MakeNull()
		}
		return protocol.MakeArray(values)
	}

	val, ok, err := pop(key)
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(val)
}

// LLenCommand LLEN 命令
type LLenCommand struct{}

func (c *LLenCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'llen' command"))
	}

	key := argString(args, 0)
	n, err := db.LLen(key)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(int64(n))
}

// LRangeCommand LRANGE 命令
type LRangeCommand struct{}

func (c *LRangeCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lrange' command"))
	}

	key := argString(args, 0)
	start, stop, err := parseListRange(args[1], args[2])
	if err != nil {
		return protocol.MakeError(err)
	}
	result, err := db.LRange(key, start, stop)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeArray(result)
}

// LIndexCommand LINDEX 命令
type LIndexCommand struct{}

func (c *LIndexCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lindex' command"))
	}
	idx, err := parseStrictIntArg(args[1])
	if err != nil {
		return protocol.MakeError(err)
	}
	value, ok, err := db.LIndex(argString(args, 0), idx)
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(value)
}

// LSetCommand LSET 命令
type LSetCommand struct{}

func (c *LSetCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lset' command"))
	}
	idx, err := parseStrictIntArg(args[1])
	if err != nil {
		return protocol.MakeError(err)
	}
	if err := db.LSet(argString(args, 0), idx, argString(args, 2)); err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeSimpleString("OK")
}

// LTrimCommand LTRIM 命令
type LTrimCommand struct{}

func (c *LTrimCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'ltrim' command"))
	}
	start, stop, err := parseListRange(args[1], args[2])
	if err != nil {
		return protocol.MakeError(err)
	}
	if err := db.LTrim(argString(args, 0), start, stop); err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeSimpleString("OK")
}

// RPopLPushCommand RPOPLPUSH 命令
type RPopLPushCommand struct{}

func (c *RPopLPushCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'rpoplpush' command"))
	}
	value, ok, err := db.RPopLPush(argString(args, 0), argString(args, 1))
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(value)
}

// LMoveCommand LMOVE 命令
type LMoveCommand struct{}

func (c *LMoveCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 4 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lmove' command"))
	}

	fromLeft, err := ParseListSide(args[2])
	if err != nil {
		return protocol.MakeError(err)
	}
	toLeft, err := ParseListSide(args[3])
	if err != nil {
		return protocol.MakeError(err)
	}

	value, ok, err := db.LMove(argString(args, 0), argString(args, 1), fromLeft, toLeft)
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(value)
}

// LMPopCommand LMPOP 命令
type LMPopCommand struct{}

func (c *LMPopCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	keys, fromLeft, count, err := parseListMPopArgs("lmpop", args, protocol.BytesToString)
	if err != nil {
		return protocol.MakeError(err)
	}

	key, values, ok, err := db.LMPop(keys, fromLeft, count)
	if err != nil {
		return protocol.MakeError(err)
	}
	if !ok {
		return protocol.MakeNull()
	}
	return MakeListKeyArrayResponse(key, values)
}

// LPosCommand LPOS 命令
type LPosCommand struct{}

func (c *LPosCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lpos' command"))
	}

	rank := 1
	count := -1
	maxLen := 0
	countSpecified := false

	for i := 2; i < len(args); i++ {
		switch strings.ToUpper(argString(args, i)) {
		case "RANK":
			if i+1 >= len(args) {
				return protocol.MakeError(errors.New("ERR syntax error"))
			}
			n, err := parseStrictIntArg(args[i+1])
			if err != nil {
				return protocol.MakeError(err)
			}
			if n == 0 {
				return protocol.MakeError(errors.New("ERR RANK can't be zero"))
			}
			rank = n
			i++
		case "COUNT":
			if i+1 >= len(args) {
				return protocol.MakeError(errors.New("ERR syntax error"))
			}
			n, err := parseStrictIntArg(args[i+1])
			if err != nil {
				return protocol.MakeError(err)
			}
			if n < 0 {
				return protocol.MakeError(errors.New("ERR COUNT can't be negative"))
			}
			count = n
			countSpecified = true
			i++
		case "MAXLEN":
			if i+1 >= len(args) {
				return protocol.MakeError(errors.New("ERR syntax error"))
			}
			n, err := parseStrictIntArg(args[i+1])
			if err != nil {
				return protocol.MakeError(err)
			}
			if n < 0 {
				return protocol.MakeError(errors.New("ERR MAXLEN can't be negative"))
			}
			maxLen = n
			i++
		default:
			return protocol.MakeError(errors.New("ERR syntax error"))
		}
	}

	positions, err := db.LPos(argString(args, 0), argString(args, 1), rank, count, maxLen)
	if err != nil {
		return protocol.MakeError(err)
	}

	if countSpecified {
		items := make([]*protocol.Response, 0, len(positions))
		for _, pos := range positions {
			items = append(items, protocol.MakeInteger(int64(pos)))
		}
		return protocol.MakeArrayResponses(items)
	}
	if len(positions) == 0 {
		return protocol.MakeNull()
	}
	return protocol.MakeInteger(int64(positions[0]))
}

// LRemCommand LREM 命令
type LRemCommand struct{}

func (c *LRemCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'lrem' command"))
	}

	count, err := parseStrictIntArg(args[1])
	if err != nil {
		return protocol.MakeError(err)
	}
	removed, err := db.LRem(argString(args, 0), count, argString(args, 2))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(int64(removed))
}

// ParseListSide interprets LEFT and RIGHT for list movement and popping.
func ParseListSide(b []byte) (bool, error) {
	switch strings.ToUpper(protocol.BytesToString(b)) {
	case "LEFT":
		return true, nil
	case "RIGHT":
		return false, nil
	default:
		return false, errors.New("ERR syntax error")
	}
}

func parseStrictIntArg(b []byte) (int, error) {
	n, err := protocol.ParseInt(b)
	if err != nil {
		return 0, errors.New("ERR value is not an integer or out of range")
	}
	return n, nil
}

func parseListRange(startArg, stopArg []byte) (int, int, error) {
	start, err := parseStrictIntArg(startArg)
	if err != nil {
		return 0, 0, err
	}
	stop, err := parseStrictIntArg(stopArg)
	return start, stop, err
}

// ParseBlockingListMPopArgs parses the arguments after the timeout and owns the keys.
func ParseBlockingListMPopArgs(args [][]byte) ([]string, bool, int, error) {
	return parseListMPopArgs("blmpop", args, protocol.BytesToStringCopy)
}

func parseListMPopArgs(commandName string, args [][]byte, readString func([]byte) string) ([]string, bool, int, error) {
	if len(args) < 3 {
		return nil, false, 0, errors.New("ERR wrong number of arguments for '" + commandName + "' command")
	}

	numKeys, err := parseStrictIntArg(args[0])
	if err != nil {
		return nil, false, 0, err
	}
	if numKeys <= 0 {
		return nil, false, 0, errors.New("ERR numkeys should be greater than 0")
	}
	if numKeys > len(args)-2 {
		return nil, false, 0, errors.New("ERR wrong number of arguments for '" + commandName + "' command")
	}

	keys := make([]string, 0, numKeys)
	for i := 0; i < numKeys; i++ {
		keys = append(keys, readString(args[i+1]))
	}

	fromLeft, err := ParseListSide(args[numKeys+1])
	if err != nil {
		return nil, false, 0, err
	}

	options := args[numKeys+2:]
	if len(options) == 0 {
		return keys, fromLeft, 1, nil
	}
	if len(options) != 2 || !equalsIgnoreCase(options[0], []byte("COUNT")) {
		return nil, false, 0, errors.New("ERR syntax error")
	}

	count, err := parseStrictIntArg(options[1])
	if err != nil {
		return nil, false, 0, err
	}
	if count <= 0 {
		return nil, false, 0, errors.New("ERR count should be greater than 0")
	}
	return keys, fromLeft, count, nil
}

// MakeListKeyArrayResponse encodes the key and values returned by a list pop.
func MakeListKeyArrayResponse(key string, values []string) *protocol.Response {
	return protocol.MakeArrayResponses([]*protocol.Response{
		protocol.MakeBulkString(key),
		protocol.MakeArray(values),
	})
}
