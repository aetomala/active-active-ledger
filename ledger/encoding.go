package ledger

import "encoding/binary"

// encoder collects the bytes that a hash covers, in the encoding of
// docs/design/ledger.md §5.6. It is suitable for one hash, whose fields are
// appended in their fixed order. It isn't safe for concurrent use.
type encoder []byte

// integer appends v as 8 bytes, big-endian, in two's complement.
func (e *encoder) integer(v int64) {
	*e = binary.BigEndian.AppendUint64(*e, uint64(v))
}

// text appends the length of s in bytes as an integer, then the bytes of s as
// they are. The length keeps two neighboring texts apart: "ab" and "c" don't
// give the bytes of "a" and "bc".
func (e *encoder) text(s string) {
	e.integer(int64(len(s)))
	*e = append(*e, s...)
}
