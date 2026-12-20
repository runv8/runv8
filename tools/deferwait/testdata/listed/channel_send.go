package c

var ch chan int

func f() {
	defer func() { ch <- 1 }()
}
