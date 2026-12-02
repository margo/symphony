package margo

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/eclipse-symphony/symphony/coa/pkg/logger"
)

// fieldLogger is implemented by the coa logger (optional capability).
type fieldLogger interface {
	WithFields(fields map[string]interface{}, extraCallerSkip uint) logger.Logger
}

// kvLogger turns ("msg", key, value, ...) into a log line with the message
// in "msg" and each key/value as its own JSON field.
type kvLogger struct {
	base logger.Logger
}

func newKVLogger(name string) *kvLogger {
	return &kvLogger{base: logger.NewLogger(name)}
}

// with returns a logger carrying kv as fields, or false if unsupported.
func (l *kvLogger) with(kv []interface{}) (logger.Logger, bool) {
	fl, ok := l.base.(fieldLogger)
	if !ok {
		return nil, false
	}
	return fl.WithFields(toFields(kv...), 1), true
}

func toFields(kv ...interface{}) map[string]interface{} {
	f := make(map[string]interface{}, len(kv)/2)
	for i := 0; i < len(kv); i += 2 {
		key := fmt.Sprint(kv[i])
		if i+1 >= len(kv) {
			f[key] = "<missing>"
			break
		}
		f[key] = fieldValue(kv[i+1])
	}
	return f
}

// fieldValue dereferences pointers and makes durations/errors readable.
func fieldValue(v interface{}) interface{} {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return nil
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return nil
	}
	v = rv.Interface()
	switch t := v.(type) {
	case time.Duration:
		return t.String() // "96.77732ms"
	case error:
		return t.Error()
	}
	return v
}

// formatKV is the fallback when the base logger has no field support.
func formatKV(msg string, kv ...interface{}) string {
	var sb strings.Builder
	sb.WriteString(msg)
	for i := 0; i < len(kv); i += 2 {
		sb.WriteString(" ")
		sb.WriteString(fmt.Sprint(kv[i]))
		if i+1 < len(kv) {
			sb.WriteString(" ")
			sb.WriteString(fmt.Sprint(fieldValue(kv[i+1])))
		}
	}
	return sb.String()
}

func (l *kvLogger) Debug(msg string, kv ...interface{}) {
	if c, ok := l.with(kv); ok {
		c.Debug(msg)
		return
	}
	l.base.Debug(formatKV(msg, kv...))
}

func (l *kvLogger) Info(msg string, kv ...interface{}) {
	if c, ok := l.with(kv); ok {
		c.Info(msg)
		return
	}
	l.base.Info(formatKV(msg, kv...))
}

func (l *kvLogger) Warn(msg string, kv ...interface{}) {
	if c, ok := l.with(kv); ok {
		c.Warn(msg)
		return
	}
	l.base.Warn(formatKV(msg, kv...))
}

func (l *kvLogger) Error(msg string, kv ...interface{}) {
	if c, ok := l.with(kv); ok {
		c.Error(msg)
		return
	}
	l.base.Error(formatKV(msg, kv...))
}