package dalgo2files

import (
	"bytes"
	"context"
	jsonv1 "encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	dalrecord "github.com/dal-go/record"
)

// legacyEntry freezes the pre-migration stream boundary: it deliberately stops
// at the first matching wrapper and does not consume the closing array token.
func legacyEntry(data []byte, id string) (map[string]jsonv1.RawMessage, bool, error) {
	dec := jsonv1.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if errors.Is(err, io.EOF) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if delim, ok := tok.(jsonv1.Delim); !ok || delim != '[' {
		return nil, false, fmt.Errorf("invalid JSON format for single-file collection: expected array")
	}
	for dec.More() {
		var wrapper map[string]jsonv1.RawMessage
		if err := dec.Decode(&wrapper); err != nil {
			return nil, false, err
		}
		var found string
		if raw, ok := wrapper["id"]; ok {
			_ = jsonv1.Unmarshal(raw, &found)
		}
		if found == id {
			return wrapper, true, nil
		}
	}
	return nil, false, nil
}

func TestPublicSingleFileLegacyCompatibility(t *testing.T) {
	for name, text := range map[string]string{
		"empty": "", "whitespace": " \n", "empty array": `[]`,
		"opening only": `[`, "wrong close": `[}`, "wrong top level": `{}`, "truncated token": `"abc`,
		"top number overflow": `1e309`, "invalid first token": `broken`,
		"truncated after comma": `[{"id":"other"},`, "truncated literal": `[tru`,
		"match":                          `[{"id":"wanted","data":{"name":"one","age":1}}]`,
		"case duplicate and null":        `[{"id":"other","id":"wanted","data":{"NAME":"one","name":"two","age":null}}]`,
		"wrapper case remains sensitive": `[{"ID":"wanted","data":{"name":"one"}}]`,
		"missing data":                   `[{"id":"wanted"}]`, "null data": `[{"id":"wanted","data":null}]`,
		"null wrapper": `[null]`, "scalar wrapper": `[1]`, "nonstring id": `[{"id":1,"data":{}}]`,
		"malformed wrapper": `[{"id":"wanted"`, "truncated unmatched": `[{"id":"other","data":{}}`,
		"early return before malformed tail": `[{"id":"wanted","data":{"name":"one"}},broken`,
		"first array only":                   `[{"id":"wanted","data":{"name":"one"}}] {broken`,
		"ignored tail after no match":        `[] {broken`,
		"invalid UTF8":                       "[{\"id\":\"wanted\",\"data\":{\"name\":\"<>&\u2028\u2029\xff\"}}]",
		"custom selected rejection":          `[{"id":"wanted","data":"reject"}]`,
		"bad selected type":                  `[{"id":"wanted","data":"bad"}]`,
	} {
		for _, id := range []string{"wanted", "missing"} {
			t.Run(name+"/"+id, func(t *testing.T) {
				dir := t.TempDir()
				if err := os.Mkdir(filepath.Join(dir, "items"), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "items", "records.json"), []byte(text), 0o600); err != nil {
					t.Fatal(err)
				}
				db, err := NewDB(dir, NewSchemaDefinition(map[string]*CollectionDef{"items": {StoreRecordsAs: StoreCollectionRecordsInSingleFile, RecordFormat: RecordFormatJSON}}))
				if err != nil {
					t.Fatal(err)
				}
				wrapper, found, scanErr := legacyEntry([]byte(text), id)
				key := dalrecord.NewKeyWithID("items", id)
				exists, existsErr := db.Exists(context.Background(), key)
				assertLegacyReadError(t, existsErr, scanErr)
				if exists != found {
					t.Fatalf("Exists changed: got %v, want %v", exists, found)
				}
				want := userDTO{Name: "retained", Age: 7}
				wantErr := scanErr
				if found {
					if data, ok := wrapper["data"]; ok {
						wantErr = jsonv1.Unmarshal(data, &want)
					} else {
						wantErr = fmt.Errorf("record data not found in single-file entry for id=%s", id)
					}
				}
				got := userDTO{Name: "retained", Age: 7}
				rec := dalrecord.NewRecordWithData(key, &got)
				getErr := db.Get(context.Background(), rec)
				assertLegacyReadError(t, getErr, wantErr)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("Get data changed: got %#v, want %#v", got, want)
				}
				if wantErr == nil && rec.Exists() != found {
					t.Fatalf("record existence changed: got %v, want %v", rec.Exists(), found)
				}
				if found && scanErr == nil {
					customWant := &customReadValue{Text: "retained"}
					customErr := fmt.Errorf("record data not found in single-file entry for id=%s", id)
					if data, ok := wrapper["data"]; ok {
						customErr = jsonv1.Unmarshal(data, customWant)
					}
					customGot := &customReadValue{Text: "retained"}
					err := db.Get(context.Background(), dalrecord.NewRecordWithData(key, customGot))
					assertLegacyReadError(t, err, customErr)
					if !reflect.DeepEqual(customGot, customWant) {
						t.Fatalf("selected custom value changed: got %#v, want %#v", customGot, customWant)
					}
				}
			})
		}
	}
}

type customReadValue struct{ Text string }

func (v *customReadValue) UnmarshalJSON(data []byte) error {
	v.Text = string(data)
	if string(data) == `"reject"` {
		return errors.New("custom rejection")
	}
	return nil
}

func TestPublicIndividualFileLegacyCompatibility(t *testing.T) {
	for name, text := range map[string]string{
		"case and duplicate": `{"NAME":"first","name":"last","age":null}`,
		"null":               `null`, "invalid UTF8": "{\"name\":\"\xff\"}", "empty": "", "truncated": `{"name":`,
		"trailing value": `{"name":"one"} {}`, "custom value": `[1,null,{"x":true}]`, "custom rejection": `"reject"`,
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "items"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "items", "wanted.json"), []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
			db, err := NewDB(dir, NewSchemaDefinition(map[string]*CollectionDef{"items": {StoreRecordsAs: StoreCollectionRecordsIndividualFiles, RecordFormat: RecordFormatJSON}}))
			if err != nil {
				t.Fatal(err)
			}
			key := dalrecord.NewKeyWithID("items", "wanted")
			exists, err := db.Exists(context.Background(), key)
			if err != nil || !exists {
				t.Fatalf("individual Exists must use file existence: %v, %v", exists, err)
			}
			for _, custom := range []bool{false, true} {
				var got, want any
				if custom {
					got = &customReadValue{Text: "retained"}
					want = &customReadValue{Text: "retained"}
				} else {
					got = &userDTO{Name: "retained", Age: 7}
					want = &userDTO{Name: "retained", Age: 7}
				}
				wantErr := jsonv1.Unmarshal([]byte(text), want)
				err := db.Get(context.Background(), dalrecord.NewRecordWithData(key, got))
				assertLegacyReadError(t, err, wantErr)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("individual Get changed: got %#v, want %#v", got, want)
				}
			}
			missing := dalrecord.NewKeyWithID("items", "missing")
			exists, err = db.Exists(context.Background(), missing)
			if err != nil || exists {
				t.Fatalf("missing individual Exists changed: %v,%v", exists, err)
			}
		})
	}
}

func assertLegacyReadError(t *testing.T, got, want error) {
	t.Helper()
	if (got == nil) != (want == nil) {
		t.Fatalf("error changed: got %v, want %v", got, want)
	}
	if got != nil && !reflect.DeepEqual(got, want) {
		t.Fatalf("error changed: got %T %v, want %T %v", got, got, want, want)
	}
}
