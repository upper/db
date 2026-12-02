package exql

import (
	"strconv"
	"sync"
	"testing"
)

func TestTemplateConcurrentFirstCompile(t *testing.T) {
	var layout Template
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 16; i++ {
		prefix := strconv.Itoa(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if got := layout.MustCompile(prefix+":{{.}}", "value"); got != prefix+":value" {
				t.Errorf("unexpected compiled template: %q", got)
			}
		}()
	}
	close(start)
	wg.Wait()
}
