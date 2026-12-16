package server

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

type blockingPlan struct {
	wait      bool
	timeout   time.Duration
	nullArray bool
	try       func() (*protocol.Response, error)
}

func appendBlockingListResponse(dst []byte, ctx *ConnectionContext, cmd string, args [][]byte) []byte {
	resp := executeBlockingCommand(ctx, cmd, args, false, false)
	dst = protocol.AppendResponse(dst, resp)
	protocol.ReleaseResponse(resp)
	return dst
}

// The change channel is captured under the same execution gate as the empty
// read. A writer cannot slip between checking the data and registering a wait.
func executeBlockingCommand(ctx *ConnectionContext, cmd string, args [][]byte, nonBlocking, executionLocked bool) *protocol.Response {
	db := ctx.DB
	var plan *blockingPlan
	var timeout <-chan time.Time
	var timer *time.Timer
	var wait bool
	var keys map[string]struct{}
	if !executionLocked && db.HasResidentReads() {
		keys = make(map[string]struct{})
		if !command.AddBuiltinKeys(keys, cmd, args) {
			keys = nil
		}
	}
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if !executionLocked {
			database.LockExecution(db)
			if keys != nil {
				database.AllowIndependentReads(db, database.ReadExclusions{db: keys})
			}
		}
		if ctx.requestContext().Err() != nil {
			if !executionLocked {
				database.UnlockExecution(db)
			}
			return protocol.MakeError(ctx.requestContext().Err())
		}
		if plan == nil {
			parsed, err := makeBlockingPlan(ctx, cmd, args)
			if err != nil {
				if !executionLocked {
					database.UnlockExecution(db)
				}
				return protocol.MakeError(err)
			}
			plan = parsed
			wait = plan.wait && !nonBlocking
			if wait && plan.timeout > 0 {
				timer = time.NewTimer(plan.timeout)
				timeout = timer.C
			}
		}
		var changed <-chan struct{}
		if wait {
			changed = db.ChangeChannel()
		}
		resp, err := plan.try()
		if !executionLocked {
			database.UnlockExecution(db)
		}
		if err != nil {
			return protocol.MakeError(err)
		}
		if resp != nil {
			return resp
		}
		empty := func() *protocol.Response {
			if plan.nullArray {
				return protocol.MakeNullArray()
			}
			return protocol.MakeNull()
		}
		if !wait {
			return empty()
		}
		ctx.waiting.Store(true)
		select {
		case ctx.waitStarted <- struct{}{}:
		default:
		}
		select {
		case <-changed:
		case <-timeout:
			ctx.waiting.Store(false)
			return empty()
		case <-ctx.requestContext().Done():
			ctx.waiting.Store(false)
			return protocol.MakeError(ctx.requestContext().Err())
		}
		ctx.waiting.Store(false)
	}
}

func makeBlockingPlan(ctx *ConnectionContext, cmd string, args [][]byte) (*blockingPlan, error) {
	plan := &blockingPlan{wait: true}
	switch cmd {
	case "BLPOP", "BRPOP":
		if len(args) < 2 {
			return nil, errors.New("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		timeout, err := parseBlockTimeout(args[len(args)-1])
		if err != nil {
			return nil, err
		}
		plan.timeout, plan.nullArray = timeout, true
		keys := make([]string, len(args)-1)
		for i := range keys {
			keys[i] = string(args[i])
		}
		plan.try = func() (*protocol.Response, error) {
			for _, key := range keys {
				var value string
				var ok bool
				var err error
				if cmd == "BRPOP" {
					value, ok, err = ctx.DB.RPop(key)
				} else {
					value, ok, err = ctx.DB.LPop(key)
				}
				if err != nil {
					return nil, err
				}
				if ok {
					return protocol.MakeArray([]string{key, value}), nil
				}
			}
			return nil, nil
		}
	case "BRPOPLPUSH", "BLMOVE":
		required := 3
		if cmd == "BLMOVE" {
			required = 5
		}
		if len(args) != required {
			return nil, errors.New("ERR wrong number of arguments for '" + strings.ToLower(cmd) + "' command")
		}
		timeout, err := parseBlockTimeout(args[len(args)-1])
		if err != nil {
			return nil, err
		}
		plan.timeout = timeout
		fromLeft, toLeft := false, true
		if cmd == "BLMOVE" {
			fromLeft, err = command.ParseListSide(args[2])
			if err != nil {
				return nil, err
			}
			toLeft, err = command.ParseListSide(args[3])
			if err != nil {
				return nil, err
			}
		}
		source, destination := string(args[0]), string(args[1])
		plan.try = func() (*protocol.Response, error) {
			value, ok, err := ctx.DB.LMove(source, destination, fromLeft, toLeft)
			if err != nil || !ok {
				return nil, err
			}
			return protocol.MakeBulkString(value), nil
		}
	case "BLMPOP":
		if len(args) < 4 {
			return nil, errors.New("ERR wrong number of arguments for 'blmpop' command")
		}
		timeout, err := parseBlockTimeout(args[0])
		if err != nil {
			return nil, err
		}
		keys, fromLeft, count, err := command.ParseBlockingListMPopArgs(args[1:])
		if err != nil {
			return nil, err
		}
		plan.timeout, plan.nullArray = timeout, true
		plan.try = func() (*protocol.Response, error) {
			key, values, ok, err := ctx.DB.LMPop(keys, fromLeft, count)
			if err != nil || !ok {
				return nil, err
			}
			return command.MakeListKeyArrayResponse(key, values), nil
		}
	case "XREAD", "XREADGROUP":
		grouped := cmd == "XREADGROUP"
		request, err := command.ParseBlockingStreamRead(args, grouped)
		if err != nil {
			return nil, err
		}
		plan.wait, plan.nullArray = request.BlockMillis >= 0 && (!grouped || request.IDs[0] == ">"), true
		if request.BlockMillis > 0 {
			plan.timeout = time.Duration(request.BlockMillis) * time.Millisecond
		}
		if !grouped {
			// Resolve "$" once, at registration, so new entries remain visible.
			for i, id := range request.IDs {
				if id != "$" {
					continue
				}
				entries, err := ctx.DB.XRange(request.Keys[i], "+", "-", 1, true)
				if err != nil {
					return nil, err
				}
				request.IDs[i] = "0-0"
				if len(entries) > 0 {
					request.IDs[i] = entries[0].ID
				}
			}
		}
		retry := false
		plan.try = func() (*protocol.Response, error) {
			resp, err := request.Read(ctx.DB, retry)
			retry = true
			return resp, err
		}
	default:
		return nil, errors.New("ERR unknown blocking command")
	}
	return plan, nil
}

func executeQueuedBlockingCommand(ctx *ConnectionContext, queued QueuedCommand) *protocol.Response {
	return executeBlockingCommand(ctx, queued.Cmd, queued.Args, true, true)
}

func executeXReadBlocking(ctx *ConnectionContext, args [][]byte) *protocol.Response {
	return executeBlockingCommand(ctx, "XREAD", args, false, false)
}

func parseBlockTimeout(arg []byte) (time.Duration, error) {
	input := protocol.BytesToString(arg)
	value, err := strconv.ParseFloat(input, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value >= float64(math.MaxInt64)/float64(time.Second) {
		return 0, errors.New("ERR timeout is not a float or out of range")
	}
	if value == 0 {
		// Only an actual zero means no timeout. ParseFloat also rounds tiny
		// nonzero values to zero, including those written with an exponent.
		mantissa := strings.TrimLeft(input, "+-")
		exponent := "eE"
		if strings.HasPrefix(mantissa, "0x") || strings.HasPrefix(mantissa, "0X") {
			mantissa = mantissa[2:]
			exponent = "pP"
		}
		if i := strings.IndexAny(mantissa, exponent); i >= 0 {
			mantissa = mantissa[:i]
		}
		if strings.Trim(mantissa, "0._") == "" {
			return 0, nil
		}
		if input[0] == '-' {
			return 0, errors.New("ERR timeout is not a float or out of range")
		}
	}
	return max(time.Nanosecond, time.Duration(value*float64(time.Second))), nil
}

func isBlockingListCommand(cmd string) bool {
	switch cmd {
	case "BLPOP", "BRPOP", "BRPOPLPUSH", "BLMOVE", "BLMPOP", "XREAD", "XREADGROUP":
		return true
	default:
		return false
	}
}
