package podcgroup

import (
	"fmt"
	"strconv"
	"strings"
)

func cpuMask(text string) ([]byte, error) {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil, fmt.Errorf("empty CPU set")
	}
	var mask []byte
	previous := -1
	for _, field := range strings.Split(text, ",") {
		ends := strings.Split(field, "-")
		if len(ends) > 2 {
			return nil, fmt.Errorf("invalid CPU set %q", text)
		}
		low, err := strconv.Atoi(ends[0])
		if err != nil || low < 0 || low <= previous {
			return nil, fmt.Errorf("invalid CPU set %q", text)
		}
		high := low
		if len(ends) == 2 {
			high, err = strconv.Atoi(ends[1])
			if err != nil || high < low {
				return nil, fmt.Errorf("invalid CPU set %q", text)
			}
		}
		if size := high/8 + 1; size > len(mask) {
			mask = append(mask, make([]byte, size-len(mask))...)
		}
		for cpu := low; ; cpu++ {
			mask[cpu/8] |= 1 << uint(cpu%8)
			if cpu == high {
				break
			}
		}
		previous = high
	}
	return mask, nil
}
