package main

import (
	"fmt"
	"os"
	"time"
)

func main() {
	stop := make(chan struct{})
	abort := make(chan os.Signal, 1)
	timeWheel := NewTimeWheel(time.Second, stop)
	expiration := time.Now().Add(time.Second * 45)

	fmt.Printf("Task scheduled for: %v\n", expiration)

	timeWheel.AddJob(Job{
		expiration: expiration.UnixNano(),
		task: func() {
			fmt.Printf("Task executed at: %v", time.Now())
		}})

	timeWheel.Start()
	<-abort
}
