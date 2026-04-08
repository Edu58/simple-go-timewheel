package main

import (
	"log"
	"sync"
	"time"
)

type Job struct {
	expiration int64
	task       func()
	next       *Job
}

type Bucket struct {
	head *Job
	mu   sync.Mutex
}

type Wheel struct {
	buckets  []*Bucket
	size     int64 // number of buckets
	interval int64 // time covered by wheel
	position int64
	lower    *Wheel // Next finer wheel
	upper    *Wheel
}

type TimingWheel struct {
	hours   *Wheel
	minutes *Wheel
	seconds *Wheel

	ticker *time.Ticker
	stop   chan struct{}
}

func (b *Bucket) Add(job Job) {
	b.mu.Lock()
	defer b.mu.Unlock()

	job.next = b.head
	b.head = &Job{expiration: job.expiration, task: job.task}

}

func (b *Bucket) Flush(fn func(Job)) {
	b.mu.Lock()
	t := b.head
	b.head = nil
	b.mu.Unlock()
	for t != nil {
		next := t.next
		t.next = nil
		fn(*t)
		t = next
	}
}

func NewWheel(size int64, interval time.Duration) *Wheel {
	buckets := make([]*Bucket, size)
	for i := range size {
		buckets[i] = &Bucket{}
	}

	return &Wheel{buckets: buckets, size: size, interval: int64(interval)}
}

func (w *Wheel) Add(job Job) {
	now := time.Now().UnixNano()
	diff := job.expiration - now

	ticks := diff / w.interval
	pos := (w.position + ticks) % w.size
	log.Println("Job added to slot: ", pos)
	w.buckets[pos].Add(job)
}

func NewTimeWheel(ticker time.Duration, stop chan struct{}) *TimingWheel {
	ticktocker := time.NewTicker(ticker)
	hours_wheel := NewWheel(24, time.Hour)
	minutes_wheel := NewWheel(60, time.Minute)
	seconds_wheel := NewWheel(60, time.Second)

	hours_wheel.lower = minutes_wheel

	minutes_wheel.upper = hours_wheel
	minutes_wheel.lower = seconds_wheel

	seconds_wheel.upper = minutes_wheel

	return &TimingWheel{hours: hours_wheel, minutes: minutes_wheel, seconds: seconds_wheel, ticker: ticktocker, stop: stop}
}

func (tw *TimingWheel) Add(delay time.Duration, task func()) {
	expiration := time.Now().Add(delay).UnixNano()
	job := Job{task: task, expiration: expiration}
	tw.AddJob(job)
}

func (tw *TimingWheel) AddJob(job Job) {
	now := time.Now().UnixNano()
	diff := job.expiration - now

	switch {
	case diff < int64(time.Minute):
		log.Println("Job added to seconds bucket")
		tw.seconds.Add(job)
	case diff < int64(time.Hour):
		log.Println("Job added to minutes bucket")
		tw.minutes.Add(job)
	default:
		log.Println("Job added to hours bucket")
		tw.hours.Add(job)
	}
}

func (tw *TimingWheel) Start() {
	go func() {
		for {
			select {
			case <-tw.ticker.C:
				tw.tick(tw.seconds)
			case <-tw.stop:
				return
			}
		}
	}()
}

func (tw *TimingWheel) tick(w *Wheel) {
	pos := w.position
	bucket := w.buckets[pos]

	log.Println("Position is: ", pos)

	bucket.Flush(func(j Job) {
		if w.lower == nil {
			log.Println("Executing")
			go j.task()
		} else {
			log.Println("Moving Job")
			tw.AddJob(j)
		}
	})

	w.position = (w.position + 1) % w.size

	// Handle overflow (cascade trigger)
	if w.position == 0 && w.upper != nil {
		tw.tick(w.upper)
	}
}
