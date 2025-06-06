// Section: core logic
package router

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/AsimAltaf-eg/resumable-stream-router/internal/rpc"
)

var ErrResumeExpired = errors.New("requested sequence is older than retained history")

type Hub struct {
	mu        sync.Mutex
	retention int
	topics    map[string]*topic
	nextSubID uint64
}

type topic struct {
	next        uint64
	events      []rpc.Event
	subscribers map[uint64]chan rpc.Event
}

func NewHub(retention int) *Hub {
	if retention < 1 {
		retention = 256
	}
	return &Hub{retention: retention, topics: make(map[string]*topic)}
}

func (h *Hub) Publish(topicName, publisher string, data json.RawMessage) (rpc.Event, error) {
	topicName, publisher = strings.TrimSpace(topicName), strings.TrimSpace(publisher)
	if topicName == "" || publisher == "" || !json.Valid(data) || len(data) > 64*1024 {
		return rpc.Event{}, errors.New("topic, publisher, and valid JSON data up to 64 KiB are required")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.getTopic(topicName)
	state.next++
	event := rpc.Event{Topic: topicName, Sequence: state.next, Publisher: publisher, PublishedAt: time.Now().UTC().Format(time.RFC3339Nano), Data: append(json.RawMessage(nil), data...)}
	state.events = append(state.events, event)
	if len(state.events) > h.retention {
		state.events = append([]rpc.Event(nil), state.events[len(state.events)-h.retention:]...)
	}
	for id, subscriber := range state.subscribers {
		select {
		case subscriber <- event:
		default:
			close(subscriber)
			delete(state.subscribers, id)
		}
	}
	return event, nil
}

func (h *Hub) Subscribe(topicName string, after uint64) ([]rpc.Event, <-chan rpc.Event, uint64, func(), error) {
	topicName = strings.TrimSpace(topicName)
	if topicName == "" {
		return nil, nil, 0, nil, errors.New("topic is required")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	state := h.getTopic(topicName)
	retainedFrom := state.next + 1
	if len(state.events) > 0 {
		retainedFrom = state.events[0].Sequence
	}
	if after > state.next {
		return nil, nil, retainedFrom, nil, errors.New("requested sequence is in the future")
	}
	if after != 0 && after+1 < retainedFrom {
		return nil, nil, retainedFrom, nil, ErrResumeExpired
	}
	history := make([]rpc.Event, 0)
	for _, event := range state.events {
		if event.Sequence > after {
			history = append(history, clone(event))
		}
	}
	h.nextSubID++
	id := h.nextSubID
	channel := make(chan rpc.Event, 32)
	state.subscribers[id] = channel
	cancel := func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if current, exists := state.subscribers[id]; exists {
			close(current)
			delete(state.subscribers, id)
		}
	}
	return history, channel, retainedFrom, cancel, nil
}

func (h *Hub) getTopic(name string) *topic {
	state := h.topics[name]
	if state == nil {
		state = &topic{subscribers: make(map[uint64]chan rpc.Event)}
		h.topics[name] = state
	}
	return state
}
func clone(event rpc.Event) rpc.Event {
	event.Data = append(json.RawMessage(nil), event.Data...)
	return event
}
