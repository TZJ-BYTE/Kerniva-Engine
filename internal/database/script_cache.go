package database

import "sync"

const maxScriptCacheBytes = 16 << 20

// ScriptCache stores Lua source by SHA1. Its zero value is ready to use.
type ScriptCache struct {
	mu      sync.RWMutex
	scripts map[string]string
	bytes   int
}

// ScriptCache returns the instance cache, or a local cache for a standalone database.
func (db *Database) ScriptCache() *ScriptCache {
	if db.manager != nil {
		return &db.manager.scriptCache
	}
	return &db.scriptCache
}

func (cache *ScriptCache) Store(sha, source string) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if _, exists := cache.scripts[sha]; exists {
		return
	}
	if cache.bytes+len(source) > maxScriptCacheBytes {
		cache.clearLocked()
	}
	if cache.scripts == nil {
		cache.scripts = make(map[string]string)
	}
	cache.scripts[sha] = source
	cache.bytes += len(source)
}

func (cache *ScriptCache) Lookup(sha string) (string, bool) {
	cache.mu.RLock()
	source, ok := cache.scripts[sha]
	cache.mu.RUnlock()
	return source, ok
}

func (cache *ScriptCache) Clear() {
	cache.mu.Lock()
	cache.clearLocked()
	cache.mu.Unlock()
}

func (cache *ScriptCache) clearLocked() {
	clear(cache.scripts)
	cache.bytes = 0
}
