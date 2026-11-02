package modelcheck

const (
	maxDepth  = 10
	maxStates = 40000
)

func Explore(w *World, depth int, seen map[[32]byte]struct{}, visit func(*World) error) (int, error) {
	if err := w.Invariants(); err != nil {
		return 0, err
	}
	if visit != nil {
		if err := visit(w); err != nil {
			return 0, err
		}
	}
	h := w.hash()
	if _, ok := seen[h]; ok {
		return 1, nil
	}
	seen[h] = struct{}{}
	if depth >= maxDepth || len(seen) >= maxStates {
		return 1, nil
	}
	n := 1
	for _, a := range w.Enabled() {
		c := w.clone()
		if err := c.Apply(a); err != nil {
			continue
		}
		k, err := Explore(c, depth+1, seen, visit)
		n += k
		if err != nil {
			return n, err
		}
		if len(seen) >= maxStates {
			return n, nil
		}
	}
	return n, nil
}
