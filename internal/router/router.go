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

