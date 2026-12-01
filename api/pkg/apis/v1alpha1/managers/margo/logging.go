package margo

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/eclipse-symphony/symphony/coa/pkg/logger"
)

// kvLogger wraps the Symphony logger and turns
// ("msg", key, value, key, value...) into one readable line:
// "msg key value key value".
type kvLogger struct {
	base logger.Logger
}

func newKVLogger(name string) *kvLogger {
	return &kvLogger{base: logger.NewLogger(name)}
}

func formatKV(msg string, kv ...interface{}) string {
	var sb strings.Builder
	sb.WriteString(msg)
	for i := 0; i < len(kv); i += 2 {
		sb.WriteString(" ")
		sb.WriteString(fmt.Sprint(kv[i]))
		if i+1 < len(kv) {
			sb.WriteString(" ")
			sb.WriteString(fmt.Sprint(derefValue(kv[i+1])))
		}
	}
	return sb.String()
}

// derefValue unwraps pointers so values print as "app-1" and not "0xc000123abc".
func derefValue(v interface{}) interface{} {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Ptr {
		if rv.IsNil() {
			return "<nil>"
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return "<nil>"
	}
	return rv.Interface()
}

func (l *kvLogger) Debug(msg string, kv ...interface{}) { l.base.Debug(formatKV(msg, kv...)) }
func (l *kvLogger) Info(msg string, kv ...interface{})  { l.base.Info(formatKV(msg, kv...)) }
func (l *kvLogger) Warn(msg string, kv ...interface{})  { l.base.Warn(formatKV(msg, kv...)) }
func (l *kvLogger) Error(msg string, kv ...interface{}) { l.base.Error(formatKV(msg, kv...)) }