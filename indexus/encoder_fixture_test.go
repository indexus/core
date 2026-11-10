package indexus

// fakeBase is a minimal Encoder: single characters address the hierarchy, so a
// location of length N sits N levels below the root.
type fakeBase struct {
	length int
}

func (fakeBase) Packing() int                    { return 6 }
func (fakeBase) Encode(data []byte) string       { return string(data) }
func (fakeBase) Decode(s string) ([]byte, error) { return []byte(s), nil }
func (fakeBase) Root() string                    { return "@" }
func (b fakeBase) Length() int                   { return b.length }
func (b fakeBase) CharAt(idx int) string {
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789"
	if idx < 0 || idx >= b.length || idx >= len(alphabet) {
		return ""
	}
	return string(alphabet[idx])
}
func (fakeBase) NewID() []byte               { return make([]byte, 16) }
func (fakeBase) RandomName() (string, error) { return "x", nil }
func (fakeBase) Parent(hash string) string {
	if hash == "@" {
		return ""
	}
	if len(hash) == 1 {
		return "@"
	}
	return hash[:len(hash)-1]
}
