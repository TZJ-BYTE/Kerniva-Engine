package database

type lockedShardPair struct {
	source, destination *shard
	sourceFirst         bool
}

// lockShardPair locks the shards in index order. The caller must capture both
// keys before calling this helper and hold the operation lock through unlock.
func (db *Database) lockShardPair(source, destination string) lockedShardPair {
	sourceIndex, destinationIndex := getShardIndex(source), getShardIndex(destination)
	pair := lockedShardPair{
		source:      &db.shards[sourceIndex],
		destination: &db.shards[destinationIndex],
		sourceFirst: sourceIndex <= destinationIndex,
	}
	first, second := pair.source, pair.destination
	if !pair.sourceFirst {
		first, second = second, first
	}
	first.lock.Lock()
	if second != first {
		second.lock.Lock()
	}
	return pair
}

func (pair lockedShardPair) unlock() {
	first, second := pair.source, pair.destination
	if !pair.sourceFirst {
		first, second = second, first
	}
	if second != first {
		second.lock.Unlock()
	}
	first.lock.Unlock()
}
