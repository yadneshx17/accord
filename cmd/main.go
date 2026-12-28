package main

import (
	"github.com/yadneshx17/accord/internal/cluster"
)

func main() {
	c, err := cluster.Start()
	if err != nil {
		panic(err)
	}
	defer c.Stop()

	select {} // blocks forever
}
