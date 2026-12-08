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

// zeroCopy decodes []byte fields as slices of the input.
var zeroCopy = &msgp.RuntimeConfig{ZeroCopyBytes: true}

type cfgUnmarshaler interface {
	UnmarshalMsgWithCfg(b []byte, cfg *msgp.RuntimeConfig) ([]byte, error)
}

// unmarshalAliasing decodes b into v with v's []byte fields pointing
// into b rather than copied out of it. Use it only when nothing will
// change b afterwards, and, if b is reused (as by a store's iterator),
// only to keep fields that are not []byte.
func unmarshalAliasing(b []byte, v cfgUnmarshaler) error {
	_, err := v.UnmarshalMsgWithCfg(b, zeroCopy)
	return err
}

func isNilPtr(v any) bool {
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Pointer && rv.IsNil()
}
