package command

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/datastruct"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

type XAddCommand struct{}

func (c *XAddCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 4 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xadd' command"))
	}

	key := argString(args, 0)
	noMkStream := false
	maxLen := -1
	i := 1
	for i < len(args)-1 {
		switch strings.ToUpper(argString(args, i)) {
		case "NOMKSTREAM":
			noMkStream = true
			i++
		case "MAXLEN":
			if i+1 >= len(args)-1 {
				return protocol.MakeError(errors.New("ERR syntax error"))
			}
			i++
			if i < len(args)-1 && (equalsIgnoreCase(args[i], []byte("=")) || equalsIgnoreCase(args[i], []byte("~"))) {
				i++
			}
			if i >= len(args)-1 {
				return protocol.MakeError(errors.New("ERR syntax error"))
			}
			n, err := parseStrictIntArg(args[i])
			if err != nil || n < 0 {
				return protocol.MakeError(errors.New("ERR value is not an integer or out of range"))
			}
			maxLen = n
			i++
		default:
			goto parsedOptions
		}
	}

parsedOptions:
	if i >= len(args) {
		return protocol.MakeError(errors.New("ERR syntax error"))
	}
	if len(args)-i < 3 || (len(args)-i-1)%2 != 0 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xadd' command"))
	}

	id, err := db.XAdd(key, argString(args, i), byteArgsToStrings(args[i+1:]), maxLen, noMkStream)
	if err != nil {
		return protocol.MakeError(err)
	}
	if id == "" {
		return protocol.MakeNull()
	}
	return protocol.MakeBulkString(id)
}

type XLenCommand struct{}

func (c *XLenCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) != 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xlen' command"))
	}
	n, err := db.XLen(argString(args, 0))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type XRangeCommand struct{}

func (c *XRangeCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeXRange(db, args, false)
}

type XRevRangeCommand struct{}

func (c *XRevRangeCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeXRange(db, args, true)
}

func executeXRange(db *database.Database, args [][]byte, reverse bool) *protocol.Response {
	name := "xrange"
	if reverse {
		name = "xrevrange"
	}
	if len(args) != 3 && len(args) != 5 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for '" + name + "' command"))
	}

	count := 0
	if len(args) == 5 {
		if !equalsIgnoreCase(args[3], []byte("COUNT")) {
			return protocol.MakeError(errors.New("ERR syntax error"))
		}
		n, err := parseStrictIntArg(args[4])
		if err != nil || n < 0 {
			return protocol.MakeError(errors.New("ERR value is not an integer or out of range"))
		}
		count = n
	}

	start := argString(args, 1)
	end := argString(args, 2)
	entries, err := db.XRange(argString(args, 0), start, end, count, reverse)
	if err != nil {
		return protocol.MakeError(err)
	}
	return makeStreamEntriesResponse(entries)
}

type XDelCommand struct{}

func (c *XDelCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xdel' command"))
	}
	n, err := db.XDel(argString(args, 0), byteArgsToStrings(args[1:]))
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

type XTrimCommand struct{}

func (c *XTrimCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 3 || len(args) > 4 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xtrim' command"))
	}
	if !equalsIgnoreCase(args[1], []byte("MAXLEN")) {
		return protocol.MakeError(errors.New("ERR syntax error"))
	}
	index := 2
	if len(args) == 4 {
		if !equalsIgnoreCase(args[2], []byte("=")) && !equalsIgnoreCase(args[2], []byte("~")) {
			return protocol.MakeError(errors.New("ERR syntax error"))
		}
		index = 3
	}
	n, err := parseStrictIntArg(args[index])
	if err != nil || n < 0 {
		return protocol.MakeError(errors.New("ERR value is not an integer or out of range"))
	}
	removed, err := db.XTrim(argString(args, 0), n)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(removed)
}

func makeStreamEntriesResponse(entries []datastruct.StreamEntry) *protocol.Response {
	items := make([]*protocol.Response, 0, len(entries))
	for i := range entries {
		entry := entries[i]
		items = append(items, protocol.MakeArrayResponses([]*protocol.Response{
			protocol.MakeBulkString(entry.ID),
			protocol.MakeArray(entry.Fields),
		}))
	}
	return protocol.MakeArrayResponses(items)
}

// XReadCommand XREAD 命令
type XReadCommand struct{}

func (c *XReadCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeStreamRead(db, args, false)
}

// StreamReadRequest holds the parsed arguments for one immediate stream read.
type StreamReadRequest struct {
	Keys, IDs       []string
	BlockMillis     int64 // -1 when omitted, 0 for an unlimited wait
	count           int
	group, consumer string
	grouped, noAck  bool
}

// ParseBlockingStreamRead owns the arguments and bounds BLOCK for conversion to time.Duration.
func ParseBlockingStreamRead(args [][]byte, grouped bool) (StreamReadRequest, error) {
	return parseStreamRead(args, grouped, math.MaxInt64/int64(time.Millisecond), protocol.BytesToStringCopy)
}

func parseStreamRead(args [][]byte, grouped bool, maxBlockMillis int64, readString func([]byte) string) (StreamReadRequest, error) {
	req := StreamReadRequest{count: -1, BlockMillis: -1, grouped: grouped}
	if grouped {
		if len(args) < 5 {
			return StreamReadRequest{}, errors.New("ERR wrong number of arguments for 'xreadgroup' command")
		}
		if !equalsIgnoreCase(args[0], []byte("GROUP")) {
			return StreamReadRequest{}, errors.New("ERR syntax error")
		}
		req.group, req.consumer = readString(args[1]), readString(args[2])
		args = args[3:]
	}
	for len(args) > 0 {
		switch strings.ToUpper(protocol.BytesToString(args[0])) {
		case "COUNT":
			if len(args) < 2 {
				return StreamReadRequest{}, errors.New("ERR syntax error")
			}
			n, err := strconv.Atoi(protocol.BytesToString(args[1]))
			if err != nil || n <= 0 {
				return StreamReadRequest{}, errors.New("ERR value is not an integer or out of range")
			}
			req.count = n
			args = args[2:]
		case "BLOCK":
			if len(args) < 2 {
				return StreamReadRequest{}, errors.New("ERR syntax error")
			}
			n, err := strconv.ParseInt(protocol.BytesToString(args[1]), 10, 64)
			if err != nil || n < 0 || n > maxBlockMillis {
				return StreamReadRequest{}, errors.New("ERR timeout is not a float or out of range")
			}
			req.BlockMillis = n
			args = args[2:]
		case "NOACK":
			if !grouped {
				return StreamReadRequest{}, errors.New("ERR syntax error")
			}
			req.noAck = true
			args = args[1:]
		case "STREAMS":
			args = args[1:]
			if grouped && len(args) != 2 {
				return StreamReadRequest{}, errors.New("ERR Unbalanced XREADGROUP list of streams: for each stream key an ID or '>' must be specified")
			}
			if len(args) == 0 || len(args)%2 != 0 {
				return StreamReadRequest{}, errors.New("ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified")
			}
			n := len(args) / 2
			req.Keys, req.IDs = make([]string, n), make([]string, n)
			for i := range req.Keys {
				req.Keys[i], req.IDs[i] = readString(args[i]), readString(args[n+i])
			}
			return req, nil
		default:
			return StreamReadRequest{}, errors.New("ERR syntax error")
		}
	}
	return StreamReadRequest{}, errors.New("ERR syntax error")
}

func executeStreamRead(db *database.Database, args [][]byte, grouped bool) *protocol.Response {
	req, err := parseStreamRead(args, grouped, math.MaxInt64, protocol.BytesToString)
	if err != nil {
		return protocol.MakeError(err)
	}
	// Registry callers use an immediate read, with "$" starting at the beginning.
	if !grouped {
		for i, id := range req.IDs {
			if id == "$" {
				req.IDs[i] = "0-0"
			}
		}
	}
	resp, err := req.Read(db, false)
	if err != nil {
		return protocol.MakeError(err)
	}
	if resp == nil {
		return protocol.MakeNull()
	}
	return resp
}

// Read attempts the operation once. A nil response means no entries are available.
func (req StreamReadRequest) Read(db *database.Database, retry bool) (*protocol.Response, error) {
	if req.grouped {
		key := req.Keys[0]
		entries, err := db.XReadGroupAttempt(req.group, req.consumer, key, req.IDs[0], req.count, req.noAck, retry)
		if err != nil || len(entries) == 0 {
			return nil, err
		}
		return makeStreamReadResponse([]database.XReadResult{{Key: key, Entries: entries}}, true), nil
	}
	results, err := db.XRead(req.Keys, req.IDs, req.count)
	if err != nil || len(results) == 0 {
		return nil, err
	}
	return makeStreamReadResponse(results, false), nil
}

func makeStreamReadResponse(results []database.XReadResult, grouped bool) *protocol.Response {
	items := make([]*protocol.Response, 0, len(results))
	for _, result := range results {
		entries := make([]*protocol.Response, 0, len(result.Entries))
		for _, entry := range result.Entries {
			var fields *protocol.Response
			if grouped && entry.Fields == nil {
				fields = protocol.MakeNullArray()
			} else {
				values := make([]*protocol.Response, 0, len(entry.Fields))
				for _, field := range entry.Fields {
					values = append(values, protocol.MakeBulkString(field))
				}
				fields = protocol.MakeArrayResponses(values)
			}
			entries = append(entries, protocol.MakeArrayResponses([]*protocol.Response{
				protocol.MakeBulkString(entry.ID),
				fields,
			}))
		}
		items = append(items, protocol.MakeArrayResponses([]*protocol.Response{
			protocol.MakeBulkString(result.Key),
			protocol.MakeArrayResponses(entries),
		}))
	}
	return protocol.MakeArrayResponses(items)
}

// XGroupCommand XGROUP 命令
type XGroupCommand struct{}

func (c *XGroupCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 1 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xgroup' command"))
	}

	sub := strings.ToUpper(argString(args, 0))
	switch sub {
	case "CREATE":
		if len(args) < 4 || len(args) > 6 {
			return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xgroup|create' command"))
		}
		key := argString(args, 1)
		groupName := argString(args, 2)
		startID := argString(args, 3)
		mkStream := false
		for i := 4; i < len(args); i++ {
			switch strings.ToUpper(argString(args, i)) {
			case "MKSTREAM":
				mkStream = true
			default:
				// Ignore ENTRIESREAD for now
			}
		}
		if err := db.XGroupCreate(key, groupName, startID, mkStream); err != nil {
			return protocol.MakeError(err)
		}
		return protocol.MakeSimpleString("OK")

	case "DESTROY":
		if len(args) != 3 {
			return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xgroup|destroy' command"))
		}
		key := argString(args, 1)
		groupName := argString(args, 2)
		n, err := db.XGroupDestroy(key, groupName)
		if err != nil {
			return protocol.MakeError(err)
		}
		return protocol.MakeInteger(n)

	case "SETID":
		if len(args) != 4 {
			return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xgroup|setid' command"))
		}
		key := argString(args, 1)
		groupName := argString(args, 2)
		lastID := argString(args, 3)
		if err := db.XGroupSetID(key, groupName, lastID); err != nil {
			return protocol.MakeError(err)
		}
		return protocol.MakeSimpleString("OK")

	default:
		return protocol.MakeError(errors.New("ERR unknown subcommand '" + sub + "'. Try XGROUP HELP."))
	}
}

// XReadGroupCommand XREADGROUP 命令
type XReadGroupCommand struct{}

func (c *XReadGroupCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	return executeStreamRead(db, args, true)
}

// XAckCommand XACK 命令
type XAckCommand struct{}

func (c *XAckCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 3 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xack' command"))
	}
	key := argString(args, 0)
	groupName := argString(args, 1)
	ids := make([]string, 0, len(args)-2)
	for i := 2; i < len(args); i++ {
		ids = append(ids, argString(args, i))
	}
	n, err := db.XAck(key, groupName, ids)
	if err != nil {
		return protocol.MakeError(err)
	}
	return protocol.MakeInteger(n)
}

// XPendingCommand XPENDING 命令
type XPendingCommand struct{}

func (c *XPendingCommand) Execute(db *database.Database, args [][]byte) *protocol.Response {
	if len(args) < 2 {
		return protocol.MakeError(errors.New("ERR wrong number of arguments for 'xpending' command"))
	}
	key := argString(args, 0)
	groupName := argString(args, 1)

	result, err := db.XPending(key, groupName, "", "", 0, "")
	if err != nil {
		return protocol.MakeError(err)
	}
	if result == nil {
		return protocol.MakeNull()
	}

	switch v := result.(type) {
	case database.XPendingSummary:
		consumerItems := make([]*protocol.Response, 0, len(v.ConsumerMap)*2)
		for cName, count := range v.ConsumerMap {
			consumerItems = append(consumerItems, protocol.MakeArrayResponses([]*protocol.Response{
				protocol.MakeBulkString(cName),
				protocol.MakeBulkString("0"),
			}))
			_ = count
		}
		// Actually Redis XPENDING returns [total, min_id, max_id, [[consumer, count], ...]]
		detailItems := make([]*protocol.Response, 0, len(v.ConsumerMap))
		for cName, count := range v.ConsumerMap {
			detailItems = append(detailItems, protocol.MakeArrayResponses([]*protocol.Response{
				protocol.MakeBulkString(cName),
				protocol.MakeBulkString(strconv.FormatInt(count, 10)),
			}))
		}
		return protocol.MakeArrayResponses([]*protocol.Response{
			protocol.MakeInteger(v.Total),
			protocol.MakeBulkString(v.StartID),
			protocol.MakeBulkString(v.EndID),
			protocol.MakeArrayResponses(detailItems),
		})
	case []database.XPendingDetail:
		items := make([]*protocol.Response, 0, len(v))
		for _, d := range v {
			items = append(items, protocol.MakeArrayResponses([]*protocol.Response{
				protocol.MakeBulkString(d.ID),
				protocol.MakeBulkString(d.ConsumerName),
				protocol.MakeInteger(d.IdleMs),
				protocol.MakeInteger(d.DeliveryCount),
			}))
		}
		return protocol.MakeArrayResponses(items)
	default:
		return protocol.MakeNull()
	}
}
