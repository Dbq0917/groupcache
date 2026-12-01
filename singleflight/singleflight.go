/*
Copyright 2012 Google Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package singleflight provides a duplicate function call suppression
// mechanism.
package singleflight

import "sync"

// call is an in-flight or completed Do call
type call struct {
	// done is closed once the call has completed, at which point val
	// and err hold the result shared by every duplicate waiter.
	done chan struct{}

	val interface{}
	err error
}

// Group represents a class of work and forms a namespace in which
// units of work can be executed with duplicate suppression.
type Group struct {
	mu sync.Mutex       // protects m
	m  map[string]*call // lazily initialized
}

// DoChan is like Do but returns a channel that will receive the results of
// the given function. The function itself runs independently of any caller:
// a caller that stops waiting on the returned channel does not cancel the
// in-flight function. If a duplicate comes in while a call for the same key
// is in-flight, the duplicate caller receives a channel that yields the same
// result once the original completes.
func (g *Group) DoChan(key string, fn func() (interface{}, error)) <-chan Result {
	ch := make(chan Result, 1)

	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()

		// Wait for the in-flight call to finish, then hand its shared
		// result to this duplicate caller. Abandoning this goroutine by
		// no longer reading from ch has no effect on the call.
		go func() {
			<-c.done
			ch <- Result{Val: c.val, Err: c.err}
		}()
		return ch
	}

	c := &call{done: make(chan struct{})}
	g.m[key] = c
	g.mu.Unlock()

	go func() {
		c.val, c.err = fn()
		close(c.done)

		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()

		ch <- Result{Val: c.val, Err: c.err}
	}()

	return ch
}

// Do executes and returns the results of the given function, making
// sure that only one execution is in-flight for a given key at a
// time. If a duplicate comes in, the duplicate caller waits for the
// original to complete and receives the same results.
func (g *Group) Do(key string, fn func() (interface{}, error)) (interface{}, error) {
	r := <-g.DoChan(key, fn)
	return r.Val, r.Err
}

// Result holds the value and error returned by a function executed via
// DoChan.
type Result struct {
	Val interface{}
	Err error
}
