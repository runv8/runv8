package c

var ch chan int

func f() {
	defer func() {
		select {
		case <-ch:
		default:
		}
	}()
}
