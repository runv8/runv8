package c

// h.Done is the function field of the embedded type, not (*sync.WaitGroup).Done.
type shallow struct{ Done func() }

type holder struct{ shallow }

func f(h holder) {
	defer h.Done()
}
