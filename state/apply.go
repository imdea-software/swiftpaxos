package state

import "strconv"

// Evaluation of commands outside the store, for protocols whose coordinator
// computes the writes of a transaction from the values it read (Accord).

// GUARD is a pseudo-command of a TXN command, on no key: the transaction
// writes only if the sum of the counter column V over the records that its
// INCR commands access, read before the transaction, is non-negative (the
// constraint of the Calvin micro-benchmark). Otherwise it writes nothing, and
// each INCR returns the current value of its counter.
const GUARD Operation = TXN + 1

// Guard returns a GUARD command on a counter column.
func Guard(column string) Command {
	return Command{Op: GUARD, V: Value(column)}
}

// HasKey tells whether a command accesses a key (all but GUARD and NONE).
func HasKey(op Operation) bool {
	return op != GUARD && op != NONE && op != TXN
}

// NeedsRead tells whether the coordinator must read the current value of the
// key of a command to compute its result or its write.
func NeedsRead(op Operation) bool {
	return op == GET || op == INCR || op == UPDATE
}

// Eval evaluates a single-key command (not SCAN) on the current value of its
// key (present tells whether the key exists). It returns the new value of the
// key (present: whether it exists after the command) and the result of the
// command, as Execute would.
func (c *Command) Eval(cur Value, present bool) (Value, bool, Value) {
	switch c.Op {
	case PUT:
		return c.V, true, NIL()
	case GET:
		if present {
			return cur, true, cur
		}
		return cur, false, NIL()
	case UPDATE:
		row := Row{}
		if present {
			row = rowOf(cur)
		}
		if cols, err := DecodeRow(c.V); err == nil {
			for n, v := range cols {
				row[n] = v
			}
		}
		return row.Encode(), true, NIL()
	case INCR:
		column, delta, err := decodeIncr(c.V)
		if err != nil {
			return cur, present, NIL()
		}
		row := Row{}
		if present {
			row = rowOf(cur)
		}
		v := increment(row, column, delta)
		return row.Encode(), true, v
	case DELETE:
		return nil, false, NIL()
	}
	return cur, present, NIL()
}

// Counter returns the value of a counter column of a stored value (0 if the
// value is absent, is not a row, or the column is not a number).
func Counter(v Value, present bool, column string) int64 {
	if !present {
		return 0
	}
	n, _ := strconv.ParseInt(string(rowOf(v)[column]), 10, 64)
	return n
}

// Read returns the value stored at a key.
func (st *State) Read(k Key) (Value, bool) {
	st.mutex.Lock()
	defer st.mutex.Unlock()
	if v, ok := st.Store.Get(k); ok {
		return v.(Value), true
	}
	return nil, false
}

// Write stores a value at a key, or removes the key (present = false).
func (st *State) Write(k Key, v Value, present bool) {
	st.mutex.Lock()
	defer st.mutex.Unlock()
	if present {
		st.Store.Put(k, v)
	} else {
		st.Store.Remove(k)
	}
}

// IncrColumn returns the counter column of the argument of an INCR command.
func IncrColumn(v Value) (string, error) {
	col, _, err := decodeIncr(v)
	return col, err
}
