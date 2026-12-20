package c

func f(steps []func()) {
	for _, step := range steps {
		defer step()
	}
}
