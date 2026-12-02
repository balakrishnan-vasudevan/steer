// slowclient opens connections to steer, starts a request on each one and
// never finishes it, then reports how many connections steer still has open
// each second. It's for checking that steer gives up on clients like this,
// instead of holding a goroutine and a file descriptor for each forever.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"sync/atomic"
	"time"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "where steer is listening")
	conns := flag.Int("conns", 100, "how many connections to open")
	wait := flag.Duration("for", 30*time.Second, "how long to keep watching")
	flag.Parse()

	var open atomic.Int64
	for i := 0; i < *conns; i++ {
		c, err := net.Dial("tcp", *addr)
		if err != nil {
			log.Fatalf("connection %d: %v", i+1, err)
		}
		// The request line and one header, but not the blank line that
		// says the headers are done, so steer keeps waiting for more.
		fmt.Fprint(c, "GET / HTTP/1.1\r\nHost: steer\r\n")
		open.Add(1)

		go func() {
			// We never send anything else, so Read only returns when steer
			// closes the connection.
			c.Read(make([]byte, 1024))
			open.Add(-1)
			c.Close()
		}()
	}

	start := time.Now()
	fmt.Printf("%5s  %s\n", "t", "still open")
	for {
		n := open.Load()
		fmt.Printf("%4.0fs  %d of %d\n", time.Since(start).Seconds(), n, *conns)
		if n == 0 || time.Since(start) >= *wait {
			return
		}
		time.Sleep(time.Second)
	}
}
