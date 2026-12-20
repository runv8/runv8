package c

func mk() func() { return mk() }

func f() {
	defer mk()()
}
