package infrastructure

import "sync/atomic"

type DropCounter struct{ value uint64 }

func (c *DropCounter) Increment()    { atomic.AddUint64(&c.value, 1) }
func (c *DropCounter) Value() uint64 { return atomic.LoadUint64(&c.value) }
