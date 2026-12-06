package brief

import (
	"reflect"

	"github.com/glycerine/greenpack/msgp"
)

// Msg is a greenpack-serializable value.
type Msg interface {
	msgp.Marshaler
	msgp.Unmarshaler
}

func unmarshalMsg(b []byte, v msgp.Unmarshaler) error {
	_, err := v.UnmarshalMsg(b)
	return err
}

func isNilPtr(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}
