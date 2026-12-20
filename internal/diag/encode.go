package diag

import (
	"sort"
	"strconv"
	"time"
)

// Dropped holds drop counts per cause.
type Dropped struct {
	Rate  uint64
	Queue uint64
	Write uint64
}

// Zero reports whether no count is set.
func (d Dropped) Zero() bool { return d.Rate == 0 && d.Queue == 0 && d.Write == 0 }

type part struct {
	data     []byte
	required bool
	class    uint8 // 0 common, 1 identifier, 2 event field
}

// Encode returns r as one line of at most MaxLine bytes ending in '\n'. Keys
// come in the schema's fixed order and empty values are omitted. A record
// that would be longer is cut at a field boundary from the end, event fields
// first and then identifiers; the required keys and dropped are never cut,
// and the record gets "truncated":true.
func Encode(h Header, r *Record, dropped Dropped) []byte {
	parts := make([]part, 0, 40)
	add := func(class uint8, required bool, key string, value []byte) {
		buf := make([]byte, 0, len(key)+len(value)+4)
		buf = append(buf, '"')
		buf = append(buf, key...)
		buf = append(buf, '"', ':')
		buf = append(buf, value...)
		parts = append(parts, part{data: buf, required: required, class: class})
	}
	str := func(class uint8, required bool, key, value string) {
		if value == "" && !required {
			return
		}
		add(class, required, key, quote(value))
	}
	ts := r.ts
	if ts.IsZero() {
		ts = time.Now()
	}
	str(0, true, "schema", Schema)
	str(0, true, "ts", ts.UTC().Format("2006-01-02T15:04:05.000000000Z"))
	str(0, true, "level", r.Level.String())
	component := h.Component
	if r.Component != "" {
		component = r.Component
	}
	str(0, true, "component", component)
	str(0, false, "build", h.Build)
	str(0, true, "proc", h.Proc)
	add(0, false, "pid", strconv.AppendInt(nil, int64(h.PID), 10))
	str(0, true, "event", r.Event)
	str(0, false, "op", r.Op)
	str(0, false, "result", r.Result)
	if r.Reason != "" {
		str(0, true, "reason", r.Reason)
	}
	if r.Scope != "" {
		str(0, true, "scope", r.Scope)
	}
	if r.Next != "" {
		str(0, true, "next", r.Next)
	}
	if r.HasDur {
		add(0, false, "dur_us", strconv.AppendInt(nil, r.DurUS, 10))
	}
	for _, slot := range idOrder {
		if slot.str {
			value := r.ids[slot.idx]
			if value == "" {
				continue
			}
			str(1, false, idKeys[slot.idx], value)
			if r.idLens[slot.idx] > 0 {
				add(1, false, idKeys[slot.idx]+"_len", strconv.AppendInt(nil, int64(r.idLens[slot.idx]), 10))
			}
			continue
		}
		if !r.hasNum[slot.idx] {
			continue
		}
		switch NumID(slot.idx) {
		case NumCreateSeq, NumHostStart:
			add(1, false, numKeys[slot.idx], strconv.AppendUint(nil, uint64(r.nums[slot.idx]), 10))
		default:
			add(1, false, numKeys[slot.idx], strconv.AppendInt(nil, r.nums[slot.idx], 10))
		}
	}
	fields := append([]fieldValue(nil), r.fields[:r.nfields]...)
	sort.SliceStable(fields, func(i, j int) bool { return fields[i].key < fields[j].key })
	for _, f := range fields {
		if f.key.numeric() {
			add(2, false, fieldKeys[f.key], strconv.AppendInt(nil, f.num, 10))
		} else {
			str(2, false, fieldKeys[f.key], f.str)
		}
	}
	if r.Event == EventTaskServiceSummary && r.taskServiceSummary != nil {
		r.taskServiceSummary.encode(add)
	}
	truncated := r.Truncated
	var tail []byte
	if !dropped.Zero() {
		tail = append(tail, `"dropped":{"rate":`...)
		tail = strconv.AppendUint(tail, dropped.Rate, 10)
		tail = append(tail, `,"queue":`...)
		tail = strconv.AppendUint(tail, dropped.Queue, 10)
		tail = append(tail, `,"write":`...)
		tail = strconv.AppendUint(tail, dropped.Write, 10)
		tail = append(tail, '}')
	}
	const truncatedKey = `"truncated":true`
	size := func() int {
		n := 2 + 1 // braces and newline
		for _, p := range parts {
			n += len(p.data) + 1
		}
		if truncated {
			n += len(truncatedKey) + 1
		}
		if len(tail) > 0 {
			n += len(tail) + 1
		}
		return n
	}
	for _, class := range []uint8{2, 1} {
		for size() > MaxLine {
			index := -1
			for i := len(parts) - 1; i >= 0; i-- {
				if parts[i].class == class && !parts[i].required {
					index = i
					break
				}
			}
			if index < 0 {
				break
			}
			parts = append(parts[:index], parts[index+1:]...)
			truncated = true
		}
	}
	line := make([]byte, 0, size())
	line = append(line, '{')
	for i, p := range parts {
		if i > 0 {
			line = append(line, ',')
		}
		line = append(line, p.data...)
	}
	if truncated {
		line = append(line, ',')
		line = append(line, truncatedKey...)
	}
	if len(tail) > 0 {
		line = append(line, ',')
		line = append(line, tail...)
	}
	line = append(line, '}', '\n')
	return line
}

// quote returns value as a JSON string. Values are schema constants or
// ValidID identifiers; any other byte is escaped, so the line stays one line
// of valid UTF-8 JSON.
func quote(value string) []byte {
	out := make([]byte, 0, len(value)+2)
	out = append(out, '"')
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c == '"' || c == '\\':
			out = append(out, '\\', c)
		case c < 0x20 || c >= 0x7f:
			out = append(out, `\u00`...)
			out = append(out, "0123456789abcdef"[c>>4], "0123456789abcdef"[c&15])
		default:
			out = append(out, c)
		}
	}
	return append(out, '"')
}
