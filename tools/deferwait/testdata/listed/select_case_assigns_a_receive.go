package c

func f(a map[int]int, block, ready chan int) {
	defer func() {
		select {
		case a[<-block] = <-ready:
		default:
		}
	}()
}
