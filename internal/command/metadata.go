package command

type commandSpec struct {
	command       Command
	serverManaged bool
	minArgs       int
	maxArgs       int // -1 allows any number of additional arguments
	argStep       int
	readonly      bool
	keys          keySpec
}

// Key positions are relative to the command name at index 0.
type keySpec struct {
	first, last, step int
	countIndex        int
	allowZeroAndPlus  bool
	storeDestination  bool
	streams           bool
	groupedStream     bool
}

func (k keySpec) movable() bool {
	return k.countIndex > 0 || k.streams
}

var (
	firstKey              = keySpec{first: 1, last: 1, step: 1}
	secondKey             = keySpec{first: 2, last: 2, step: 1}
	firstTwoKeys          = keySpec{first: 1, last: 2, step: 1}
	allKeys               = keySpec{first: 1, last: -1, step: 1}
	alternateKeys         = keySpec{first: 1, last: -1, step: 2}
	keysAfterFirst        = keySpec{first: 2, last: -1, step: 1}
	keysBeforeLast        = keySpec{first: 1, last: -2, step: 1}
	countedKeys           = keySpec{countIndex: 1}
	countedKeysAfterFirst = keySpec{countIndex: 2}
	scriptKeys            = keySpec{countIndex: 2, allowZeroAndPlus: true}
	groupedStreamKeys     = keySpec{streams: true, groupedStream: true}
	countedStoreKeys      = keySpec{countIndex: 2, storeDestination: true}
	streamKeys            = keySpec{streams: true}
)

// commandSpecs defines the built-in commands and how the command directory describes them.
var commandSpecs = map[string]commandSpec{
	// 字符串命令
	"SET":         {command: &SetCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"SETNX":       {command: &SetNxCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"SETEX":       {command: &SetExCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"PSETEX":      {command: &PSetExCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"GET":         {command: &GetCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"GETEX":       {command: &GetExCommand{}, minArgs: 1, maxArgs: -1, keys: firstKey},
	"GETDEL":      {command: &GetDelCommand{}, minArgs: 1, maxArgs: 1, keys: firstKey},
	"GETSET":      {command: &GetSetCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"GETRANGE":    {command: &GetRangeCommand{}, minArgs: 3, maxArgs: 3, readonly: true, keys: firstKey},
	"SETRANGE":    {command: &SetRangeCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"DEL":         {command: &DelCommand{}, minArgs: 1, maxArgs: -1, keys: allKeys},
	"EXISTS":      {command: &ExistsCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: allKeys},
	"EXPIRE":      {command: &ExpireCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"EXPIRETIME":  {command: &ExpireTimeCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"PEXPIRE":     {command: &PExpireCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"PEXPIRETIME": {command: &PExpireTimeCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"EXPIREAT":    {command: &ExpireAtCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"PEXPIREAT":   {command: &PExpireAtCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"PERSIST":     {command: &PersistCommand{}, minArgs: 1, maxArgs: 1, keys: firstKey},
	"TYPE":        {command: &TypeCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"KEYS":        {command: &KeysCommand{}, minArgs: 1, maxArgs: 1, readonly: true},
	"RANDOMKEY":   {command: &RandomKeyCommand{}, readonly: true},
	"DUMP":        {command: &DumpCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"SCAN":        {command: &ScanCommand{}, minArgs: 1, maxArgs: -1, readonly: true},
	"TOUCH":       {command: &TouchCommand{}, minArgs: 1, maxArgs: -1, keys: allKeys},
	"UNLINK":      {command: &UnlinkCommand{}, minArgs: 1, maxArgs: -1, keys: allKeys},
	"RESTORE":     {command: &RestoreCommand{}, minArgs: 3, maxArgs: -1, keys: firstKey},
	"FLUSHDB":     {command: &FlushDBCommand{}},
	"FLUSHALL":    {command: &FlushAllCommand{}},
	"DBSIZE":      {command: &DBSizeCommand{}, readonly: true},
	"STRLEN":      {command: &StrLenCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"COPY":        {serverManaged: true, minArgs: 2, maxArgs: -1, keys: firstTwoKeys},
	"MOVE":        {serverManaged: true, minArgs: 2, maxArgs: 2, keys: firstKey},

	// 连接测试命令
	"PING":         {command: &PingCommand{}, maxArgs: 1},
	"ECHO":         {command: &EchoCommand{}, minArgs: 1, maxArgs: 1},
	"INFO":         {command: &InfoCommand{}, maxArgs: 1},
	"TIME":         {command: &TimeCommand{}},
	"QUIT":         {command: &QuitCommand{}},
	"SELECT":       {serverManaged: true, minArgs: 1, maxArgs: 1},
	"MULTI":        {serverManaged: true},
	"EXEC":         {serverManaged: true},
	"DISCARD":      {serverManaged: true},
	"WATCH":        {serverManaged: true, minArgs: 1, maxArgs: -1, keys: allKeys},
	"UNWATCH":      {serverManaged: true},
	"SUBSCRIBE":    {serverManaged: true, minArgs: 1, maxArgs: -1},
	"PSUBSCRIBE":   {serverManaged: true, minArgs: 1, maxArgs: -1},
	"UNSUBSCRIBE":  {serverManaged: true, maxArgs: -1},
	"PUNSUBSCRIBE": {serverManaged: true, maxArgs: -1},
	"PUBLISH":      {serverManaged: true, minArgs: 2, maxArgs: 2},
	"PUBSUB":       {serverManaged: true, minArgs: 1, maxArgs: -1},
	"HELLO":        {command: &HelloCommand{}, maxArgs: -1},
	"CLIENT":       {command: &ClientCommand{}, minArgs: 1, maxArgs: -1},
	"COMMAND":      {command: &CommandCommand{}, maxArgs: -1},
	"EVAL":         {command: &EvalCommand{}, minArgs: 2, maxArgs: -1, keys: scriptKeys},
	"EVALSHA":      {command: &EvalShaCommand{}, minArgs: 2, maxArgs: -1, keys: scriptKeys},
	"SCRIPT":       {command: &ScriptCommand{}, minArgs: 1, maxArgs: -1},

	// 过期时间命令
	"TTL":  {command: &TtlCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"PTTL": {command: &PttlCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},

	// 原子增减命令
	"INCR":        {command: &IncrCommand{}, minArgs: 1, maxArgs: 1, keys: firstKey},
	"INCRBY":      {command: &IncrByCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"INCRBYFLOAT": {command: &IncrByFloatCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"DECR":        {command: &DecrCommand{}, minArgs: 1, maxArgs: 1, keys: firstKey},
	"DECRBY":      {command: &DecrByCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"APPEND":      {command: &AppendCommand{}, minArgs: 2, maxArgs: 2, keys: firstKey},
	"GETBIT":      {command: &GetBitCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"SETBIT":      {command: &SetBitCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"BITCOUNT":    {command: &BitCountCommand{}, minArgs: 1, maxArgs: 4, readonly: true, keys: firstKey},
	"BITOP":       {command: &BitOpCommand{}, minArgs: 3, maxArgs: -1, keys: keysAfterFirst},
	"BITPOS":      {command: &BitPosCommand{}, minArgs: 2, maxArgs: 5, readonly: true, keys: firstKey},

	// 批量操作命令
	"MSET":   {command: &MsetCommand{}, minArgs: 2, maxArgs: -1, argStep: 2, keys: alternateKeys},
	"MSETNX": {command: &MsetNxCommand{}, minArgs: 2, maxArgs: -1, argStep: 2, keys: alternateKeys},
	"MGET":   {command: &MgetCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: allKeys},

	// 重命名命令
	"RENAME":   {command: &RenameCommand{}, minArgs: 2, maxArgs: 2, keys: firstTwoKeys},
	"RENAMENX": {command: &RenamenxCommand{}, minArgs: 2, maxArgs: 2, keys: firstTwoKeys},

	// 列表命令
	"LPUSH":      {command: &LPushCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"LPUSHX":     {command: &LPushXCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"RPUSH":      {command: &RPushCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"RPUSHX":     {command: &RPushXCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"LPOP":       {command: &LPopCommand{}, minArgs: 1, maxArgs: 2, keys: firstKey},
	"RPOP":       {command: &RPopCommand{}, minArgs: 1, maxArgs: 2, keys: firstKey},
	"LLEN":       {command: &LLenCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"LRANGE":     {command: &LRangeCommand{}, minArgs: 3, maxArgs: 3, readonly: true, keys: firstKey},
	"LINDEX":     {command: &LIndexCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"LPOS":       {command: &LPosCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"LREM":       {command: &LRemCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"LSET":       {command: &LSetCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"LTRIM":      {command: &LTrimCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"LMOVE":      {command: &LMoveCommand{}, minArgs: 4, maxArgs: 4, keys: firstTwoKeys},
	"LMPOP":      {command: &LMPopCommand{}, minArgs: 3, maxArgs: -1, keys: countedKeys},
	"RPOPLPUSH":  {command: &RPopLPushCommand{}, minArgs: 2, maxArgs: 2, keys: firstTwoKeys},
	"BLPOP":      {serverManaged: true, minArgs: 2, maxArgs: -1, keys: keysBeforeLast},
	"BRPOP":      {serverManaged: true, minArgs: 2, maxArgs: -1, keys: keysBeforeLast},
	"BRPOPLPUSH": {serverManaged: true, minArgs: 3, maxArgs: 3, keys: firstTwoKeys},
	"BLMOVE":     {serverManaged: true, minArgs: 5, maxArgs: 5, keys: firstTwoKeys},
	"BLMPOP":     {serverManaged: true, minArgs: 4, maxArgs: -1, keys: countedKeysAfterFirst},

	// 哈希命令
	"HSET":         {command: &HSetCommand{}, minArgs: 3, maxArgs: -1, argStep: 2, keys: firstKey},
	"HGET":         {command: &HGetCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"HMSET":        {command: &HMSetCommand{}, minArgs: 3, maxArgs: -1, argStep: 2, keys: firstKey},
	"HMGET":        {command: &HMGetCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"HDEL":         {command: &HDelCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"HLEN":         {command: &HLenCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"HEXISTS":      {command: &HExistsCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"HSETNX":       {command: &HSetNXCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"HSTRLEN":      {command: &HStrLenCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"HKEYS":        {command: &HKeysCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"HVALS":        {command: &HValsCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"HGETALL":      {command: &HGetAllCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"HSCAN":        {command: &HScanCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"HRANDFIELD":   {command: &HRandFieldCommand{}, minArgs: 1, maxArgs: 2, readonly: true, keys: firstKey},
	"HINCRBY":      {command: &HIncrByCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"HINCRBYFLOAT": {command: &HIncrByFloatCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},

	// 集合命令
	"SADD":        {command: &SAddCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"SREM":        {command: &SRemCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"SMEMBERS":    {command: &SMembersCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"SISMEMBER":   {command: &SIsMemberCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"SCARD":       {command: &SCardCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"SPOP":        {command: &SPopCommand{}, minArgs: 1, maxArgs: 2, keys: firstKey},
	"SRANDMEMBER": {command: &SRandMemberCommand{}, minArgs: 1, maxArgs: 2, readonly: true, keys: firstKey},
	"SMOVE":       {command: &SMoveCommand{}, minArgs: 3, maxArgs: 3, keys: firstTwoKeys},
	"SSCAN":       {command: &SScanCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"SINTER":      {command: &SInterCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: allKeys},
	"SINTERSTORE": {command: &SInterStoreCommand{}, minArgs: 2, maxArgs: -1, keys: allKeys},
	"SINTERCARD":  {command: &SInterCardCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: countedKeys},
	"SUNION":      {command: &SUnionCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: allKeys},
	"SUNIONSTORE": {command: &SUnionStoreCommand{}, minArgs: 2, maxArgs: -1, keys: allKeys},
	"SDIFF":       {command: &SDiffCommand{}, minArgs: 1, maxArgs: -1, readonly: true, keys: allKeys},
	"SDIFFSTORE":  {command: &SDiffStoreCommand{}, minArgs: 2, maxArgs: -1, keys: allKeys},
	"SMISMEMBER":  {command: &SMIsMemberCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},

	// 有序集合命令
	"ZADD":             {command: &ZAddCommand{}, minArgs: 3, maxArgs: -1, keys: firstKey},
	"ZREM":             {command: &ZRemCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"ZCARD":            {command: &ZCardCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"ZSCORE":           {command: &ZScoreCommand{}, minArgs: 2, maxArgs: 2, readonly: true, keys: firstKey},
	"ZMSCORE":          {command: &ZMScoreCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"ZINCRBY":          {command: &ZIncrByCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"ZRANGE":           {command: &ZRangeCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"ZREVRANGE":        {command: &ZRevRangeCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"ZCOUNT":           {command: &ZCountCommand{}, minArgs: 3, maxArgs: 3, readonly: true, keys: firstKey},
	"ZDIFF":            {command: &ZDiffCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: countedKeys},
	"ZDIFFSTORE":       {command: &ZDiffStoreCommand{}, minArgs: 3, maxArgs: -1, keys: countedStoreKeys},
	"ZRANK":            {command: &ZRankCommand{}, minArgs: 2, maxArgs: 3, readonly: true, keys: firstKey},
	"ZREVRANK":         {command: &ZRevRankCommand{}, minArgs: 2, maxArgs: 3, readonly: true, keys: firstKey},
	"ZRANGEBYSCORE":    {command: &ZRangeByScoreCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"ZREVRANGEBYSCORE": {command: &ZRevRangeByScoreCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"ZINTER":           {command: &ZInterCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: countedKeys},
	"ZINTERSTORE":      {command: &ZInterStoreCommand{}, minArgs: 3, maxArgs: -1, keys: countedStoreKeys},
	"ZSCAN":            {command: &ZScanCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
	"ZREMRANGEBYRANK":  {command: &ZRemRangeByRankCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"ZREMRANGEBYSCORE": {command: &ZRemRangeByScoreCommand{}, minArgs: 3, maxArgs: 3, keys: firstKey},
	"ZRANDMEMBER":      {command: &ZRandMemberCommand{}, minArgs: 1, maxArgs: 3, readonly: true, keys: firstKey},
	"ZPOPMIN":          {command: &ZPopMinCommand{}, minArgs: 1, maxArgs: 2, keys: firstKey},
	"ZPOPMAX":          {command: &ZPopMaxCommand{}, minArgs: 1, maxArgs: 2, keys: firstKey},
	"ZUNION":           {command: &ZUnionCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: countedKeys},
	"ZUNIONSTORE":      {command: &ZUnionStoreCommand{}, minArgs: 3, maxArgs: -1, keys: countedStoreKeys},

	// Stream 命令
	"XADD":       {command: &XAddCommand{}, minArgs: 4, maxArgs: -1, keys: firstKey},
	"XLEN":       {command: &XLenCommand{}, minArgs: 1, maxArgs: 1, readonly: true, keys: firstKey},
	"XRANGE":     {command: &XRangeCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"XREVRANGE":  {command: &XRevRangeCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: firstKey},
	"XDEL":       {command: &XDelCommand{}, minArgs: 2, maxArgs: -1, keys: firstKey},
	"XTRIM":      {command: &XTrimCommand{}, minArgs: 3, maxArgs: -1, keys: firstKey},
	"XREAD":      {command: &XReadCommand{}, minArgs: 3, maxArgs: -1, readonly: true, keys: streamKeys},
	"XGROUP":     {command: &XGroupCommand{}, minArgs: 2, maxArgs: -1, keys: secondKey},
	"XREADGROUP": {command: &XReadGroupCommand{}, minArgs: 6, maxArgs: -1, keys: groupedStreamKeys},
	"XACK":       {command: &XAckCommand{}, minArgs: 3, maxArgs: -1, keys: firstKey},
	"XPENDING":   {command: &XPendingCommand{}, minArgs: 2, maxArgs: -1, readonly: true, keys: firstKey},
}
