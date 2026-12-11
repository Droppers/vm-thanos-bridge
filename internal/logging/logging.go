// Package logging sets up the bridge's log/slog logger. It writes logfmt with
// the keys the bridge's logs have always had:
//
//	ts=2026-01-15T12:32:32.162866399Z level=info caller=shipper.go:963 msg="built block" series=1580442
package logging

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"time"
)

// ParseLevel maps a --log.level value (debug, info, warn) to a slog level.
// Anything else is info.
func ParseLevel(s string) slog.Level {
	switch s {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return slog.LevelInfo
}

// New returns a logger writing logfmt lines to w, from the given level up.
func New(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{AddSource: true, Level: level, ReplaceAttr: replaceAttr}))
}

func replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 {
		switch a.Key {
		case slog.TimeKey:
			a.Key = "ts"
		case slog.LevelKey:
			return slog.String(slog.LevelKey, strings.ToLower(a.Value.String()))
		case slog.SourceKey:
			src, ok := a.Value.Any().(*slog.Source)
			if !ok || src.File == "" {
				return slog.Attr{} // no caller (records from GoKit)
			}
			return slog.String("caller", fmt.Sprintf("%s:%d", filepath.Base(src.File), src.Line))
		}
	}
	if a.Value.Kind() == slog.KindTime {
		// UTC with full precision, like the timestamps of the rest of the line.
		a.Value = slog.StringValue(a.Value.Time().UTC().Format(time.RFC3339Nano))
	}
	return a
}

// GoKitLogger is go-kit's log.Logger interface, which thanos-io/objstore takes.
type GoKitLogger interface {
	Log(keyvals ...any) error
}

// GoKit adapts l to the go-kit logger interface that thanos-io/objstore
// expects, without depending on go-kit. go-kit's "level" and "msg" keys become
// the record's level and message.
func GoKit(l *slog.Logger) GoKitLogger { return goKit{l} }

type goKit struct{ l *slog.Logger }

func (g goKit) Log(keyvals ...any) error {
	level, msg := slog.LevelInfo, ""
	attrs := make([]any, 0, len(keyvals))
	for i := 0; i < len(keyvals); i += 2 {
		if i+1 == len(keyvals) {
			attrs = append(attrs, keyvals[i]) // odd number: slog reports it as !BADKEY
			break
		}
		switch k, v := fmt.Sprint(keyvals[i]), keyvals[i+1]; k {
		case "level":
			level = ParseLevel(fmt.Sprint(v))
		case "msg":
			msg = fmt.Sprint(v)
		default:
			attrs = append(attrs, k, v)
		}
	}
	ctx := context.Background()
	if !g.l.Enabled(ctx, level) {
		return nil
	}
	r := slog.NewRecord(time.Now(), level, msg, 0) // no caller: it would point into go-kit
	r.Add(attrs...)
	return g.l.Handler().Handle(ctx, r)
}
