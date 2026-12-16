package command

// IsBuiltin checks the actual handler, not just a possibly overridden name.
func (r *CommandRegistry) IsBuiltin(name string) bool {
	spec, ok := commandSpecs[name]
	if !ok {
		return false
	}
	cmd, _ := r.Get(name)
	if spec.serverManaged {
		return cmd == serverManagedCommand(name)
	}
	return cmd == spec.command
}

// AddExecutionKeys includes source and destination keys of a single-DB
// operation. Script key declarations alone cannot bound redis.call.
func (r *CommandRegistry) AddExecutionKeys(keys map[string]struct{}, name string, args [][]byte) bool {
	if !r.IsBuiltin(name) {
		return false
	}
	return AddBuiltinKeys(keys, name, args)
}

// AddDeclaredScriptKeys reserves KEYS in advance. The dispatcher must also
// enable WithScriptReadIsolation to collect arguments chosen at run time.
func AddDeclaredScriptKeys(keys map[string]struct{}, name string, args [][]byte) bool {
	if (name != "EVAL" && name != "EVALSHA") || len(args) < 2 {
		return false
	}
	return addKeys(keys, name, args, true)
}

// AddBuiltinKeys also serves the blocking dispatcher, which does not call a
// registry handler. A nil destination already protects the entire database.
func AddBuiltinKeys(keys map[string]struct{}, name string, args [][]byte) bool {
	switch name {
	case "COPY", "MOVE", "EVAL", "EVALSHA":
		return false
	}
	spec, ok := commandSpecs[name]
	if !ok || !spec.validArity(len(args)) {
		return false
	}
	switch name {
	case "PING", "ECHO", "TIME", "INFO", "HELLO", "CLIENT", "COMMAND", "SCRIPT":
		return true
	case "KEYS", "RANDOMKEY", "SCAN", "DBSIZE":
		// These inspect the key space without deleting expired entries.
		return true
	}
	return addKeys(keys, name, args, false)
}

func addKeys(keys map[string]struct{}, name string, args [][]byte, allowEmpty bool) bool {
	names, valid := commandKeys(name, args)
	if !valid || (!allowEmpty && len(names) == 0) {
		return false
	}
	if keys != nil {
		for _, k := range names {
			keys[k] = struct{}{}
		}
	}
	return true
}
