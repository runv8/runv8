package c

type s struct{ stop func() }

func f(x *s) {
	defer x.stop()
}
