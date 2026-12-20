package c

func f(release func()) {
	defer release()
}
