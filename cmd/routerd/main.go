package main

import (
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"sync/atomic"

	"github.com/AsimAltaf-eg/resumable-stream-router/internal/router"
	"github.com/AsimAltaf-eg/resumable-stream-router/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type service struct{ hub *router.Hub }

