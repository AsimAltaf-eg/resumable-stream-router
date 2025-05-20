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

