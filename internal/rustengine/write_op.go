package rustengine

// WriteOp is a single put or delete in a Go-log write batch.
type WriteOp struct {
	Key    []byte
	Value  []byte
	Delete bool
}
