package c

var ch chan int

func f() {
	defer func() {
		for range ch {
		}
	}()
}
