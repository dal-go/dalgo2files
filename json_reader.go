package dalgo2files

import (
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"reflect"
)

// readCollectionStart preserves the legacy Token boundary without keeping an
// active legacy decoder. jsontext owns tokenization and stream state.
func readCollectionStart(dec *jsontext.Decoder) error {
	tok, err := dec.ReadToken()
	if err != nil {
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return io.ErrUnexpectedEOF
		}
		return collectionSyntaxError(dec, err)
	}
	if tok.Kind() == '0' {
		// Token historically converted numbers to float64 before checking '['.
		if _, err := tok.Float(); err != nil {
			return &jsonv1.UnmarshalTypeError{Value: "number " + tok.String(), Type: reflect.TypeFor[float64](), Offset: dec.InputOffset()}
		}
	}
	if tok.Kind() != '[' {
		return fmt.Errorf("invalid JSON format for single-file collection: expected array")
	}
	return nil
}

func collectionHasMore(dec *jsontext.Decoder) (bool, error) {
	switch dec.PeekKind() {
	case ']', '}':
		// The old More method stopped on either delimiter without consuming it.
		return false, nil
	case 0:
		// PeekKind hides errors. Let the semantic codec report the same legacy
		// syntax error More previously saved for the following Decode call.
		// This runs inside the opened array, where EOF is a syntax error.
		var discard jsonv1.RawMessage
		err := json.UnmarshalDecode(dec, &discard, jsonv1.DefaultOptionsV1())
		return false, err
	default:
		return true, nil
	}
}

func decodeCollectionEntry(dec *jsontext.Decoder, target any) error {
	data, err := dec.ReadValue()
	if err != nil {
		// Legacy Decode used unexpected EOF here, while More's saved error
		// above used SyntaxError. Keep those distinct observable results.
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return io.ErrUnexpectedEOF
		}
		return collectionSyntaxError(dec, err)
	}
	// Unmarshal the isolated value, retaining legacy value-relative offsets.
	return json.Unmarshal(data, target, jsonv1.DefaultOptionsV1())
}

func collectionSyntaxError(dec *jsontext.Decoder, err error) error {
	var syntax *jsontext.SyntacticError
	if !errors.As(err, &syntax) {
		return err
	}
	// Failed syntax reads leave the decoder state unchanged. The semantic
	// codec applies its supported legacy error conversion; no parser is copied.
	var discard jsonv1.RawMessage
	return json.UnmarshalDecode(dec, &discard, jsonv1.DefaultOptionsV1())
}
