package utstest

import (
	"bytes"
	"reflect"

	"github.com/ugorji/go/codec"
)

// MsgpackContentType is the media type of the MessagePack protocol, as it
// appears in Content-Type and Accept headers.
const MsgpackContentType = "application/x-msgpack"

// msgpackHandle is the harness's MessagePack configuration. It differs from the
// SDK's in one deliberate way: RawToString is off, so a msgpack bin decodes to
// []byte and a str to string.
//
// Several encoding specs turn on that distinction, because under MessagePack a
// binary payload carries no encoding string and the msgpack type is the only
// thing that says it is binary. A harness sharing the SDK's configuration could
// neither build a genuine bin nor tell which type the SDK sent, so it would
// pass whatever the SDK did.
var msgpackHandle codec.MsgpackHandle

func init() {
	msgpackHandle.Raw = true
	msgpackHandle.WriteExt = true
	msgpackHandle.MapType = reflect.TypeOf(map[string]interface{}(nil))
}

// MarshalMsgpack encodes v as MessagePack. A Go string encodes as a msgpack str
// and a []byte as a bin.
func MarshalMsgpack(v any) ([]byte, error) {
	var buf bytes.Buffer
	if err := codec.NewEncoder(&buf, &msgpackHandle).Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// UnmarshalMsgpack decodes MessagePack into v. Decoding into an any gives
// []byte for a bin and string for a str.
func UnmarshalMsgpack(data []byte, v any) error {
	return codec.NewDecoder(bytes.NewReader(data), &msgpackHandle).Decode(v)
}
