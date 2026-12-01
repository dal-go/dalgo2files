package dalgo2files

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo/recordset"
	dalrecord "github.com/dal-go/record"
)

// NewDB creates a file-backed dal.DB, sealed by dal.NewDB like every other
// DALgo adapter. This driver has no working write path yet — every
// RunReadwriteTransaction call returns dal.ErrNotImplementedYet before the
// framework's BeforeSave pipeline would ever run — so sealing is a compile-time
// formality here rather than a behaviour change.
func NewDB(dirPath string, schemaDefinition SchemaDefinition) (db dal.DB, err error) {
	if err = schemaDefinition.Validate(); err != nil {
		return
	}
	// Check if directory exists
	if stat, err := os.Stat(dirPath); err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("directory does not exist: %s", dirPath)
		}
		return nil, fmt.Errorf("failed to check directory: %w", err)
	} else if !stat.IsDir() {
		return nil, fmt.Errorf("path is not a directory: %s", dirPath)
	}
	db = dal.NewDB(database{
		dirPath:          dirPath,
		SchemaDefinition: schemaDefinition,
	})
	return
}

type database struct {
	// dal.NoConcurrency: file-backed store concurrency is unproven;
	// the conservative default is correct until stress-tested.
	dal.NoConcurrency
	dirPath string
	SchemaDefinition
}

func (d database) ID() string {
	return d.dirPath
}

func (d database) Adapter() dal.Adapter {
	return adapter{}
}

func (d database) Schema() dal.Schema {
	return nil
}

// RunReadonlyTransaction: for file-based read operations, we don't support real transactions.
// For now, return ErrNotSupported to indicate transactions aren't supported.
func (d database) RunReadonlyTransaction(_ context.Context, _ dal.ROTxWorker, _ ...dal.TransactionOption) error {
	return dal.ErrNotSupported
}

// RunReadwriteTransaction: writing is not implemented yet for this provider.
func (d database) RunReadwriteTransaction(_ context.Context, _ dal.RWTxWorker, _ ...dal.TransactionOption) error {
	return dal.ErrNotImplementedYet
}

// collectionDir returns absolute path to collection directory
func (d database) collectionDir(key *dalrecord.Key) string {
	return filepath.Join(d.dirPath, key.Collection())
}

// singleFilePath returns path to single-file storage for a collection
func (d database) singleFilePath(key *dalrecord.Key) string {
	return filepath.Join(d.collectionDir(key), "records.json")
}

// individualFilePath returns path to a single-record file storage
func (d database) individualFilePath(key *dalrecord.Key) string {
	filename := fmt.Sprintf("%v.json", key.ID)
	return filepath.Join(d.collectionDir(key), filename)
}

// Get loads a record by key according to schema definitions.
func (d database) Get(_ context.Context, record dalrecord.Record) error {
	key := record.Key()
	collectionDef := d.GetCollectionDef(key)
	// Ensure collection directory exists for read path (no creation). If not exists -> not found
	switch collectionDef.StoreRecordsAs {
	case StoreCollectionRecordsIndividualFiles:
		path := d.individualFilePath(key)
		data, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				record.SetError(dal.NewErrNotFoundByKey(key, nil))
				return nil
			}
			return record.SetError(err).Error()
		}
		// Allow accessing target data by marking no error temporarily
		record.SetError(nil) // nil normalizes to record.ErrNoError internally
		target := record.Data()
		if err = json.Unmarshal(data, target, jsonv1.DefaultOptionsV1()); err != nil {
			return record.SetError(err).Error()
		}
		return nil
	case StoreCollectionRecordsInSingleFile:
		path := d.singleFilePath(key)
		f, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				record.SetError(dal.NewErrNotFoundByKey(key, nil))
				return nil
			}
			return record.SetError(err).Error()
		}
		defer func() { _ = f.Close() }()
		dec := jsontext.NewDecoder(f, jsonv1.DefaultOptionsV1())
		// Expect an array of objects: [{"id": <id>, "data": <record>}, ...]
		err = readCollectionStart(dec)
		if err != nil {
			if errors.Is(err, io.EOF) {
				record.SetError(dal.NewErrNotFoundByKey(key, nil))
				return nil
			}
			return record.SetError(err).Error()
		}
		idStr := fmt.Sprintf("%v", key.ID)
		for {
			more, err := collectionHasMore(dec)
			if err != nil {
				return record.SetError(err).Error()
			}
			if !more {
				break
			}
			var wrapper map[string]jsonv1.RawMessage
			if err = decodeCollectionEntry(dec, &wrapper); err != nil {
				return record.SetError(err).Error()
			}
			var wid string
			if v, ok := wrapper["id"]; ok {
				_ = json.Unmarshal(v, &wid, jsonv1.DefaultOptionsV1())
			}
			if wid == idStr {
				// Found, unmarshal data
				record.SetError(nil) // nil normalizes to record.ErrNoError internally
				target := record.Data()
				if v, ok := wrapper["data"]; ok {
					if err = json.Unmarshal(v, target, jsonv1.DefaultOptionsV1()); err != nil {
						return record.SetError(err).Error()
					}
					return nil
				}
				return record.SetError(fmt.Errorf("record data not found in single-file entry for id=%s", idStr)).Error()
			}
		}
		// not found
		record.SetError(dal.NewErrNotFoundByKey(key, nil))
		return nil
	default:
		return record.SetError(fmt.Errorf("unsupported StoreRecordsAs: %s", collectionDef.StoreRecordsAs)).Error()
	}
}

func (d database) Exists(_ context.Context, key *dalrecord.Key) (bool, error) {
	collectionDef := d.GetCollectionDef(key)
	switch collectionDef.StoreRecordsAs {
	case StoreCollectionRecordsIndividualFiles:
		if _, err := os.Stat(d.individualFilePath(key)); err != nil {
			if os.IsNotExist(err) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	case StoreCollectionRecordsInSingleFile:
		path := d.singleFilePath(key)
		f, err := os.Open(path)
		if err != nil {
			if os.IsNotExist(err) {
				return false, nil
			}
			return false, err
		}
		defer func() { _ = f.Close() }()
		dec := jsontext.NewDecoder(f, jsonv1.DefaultOptionsV1())
		// Expect array as above
		err = readCollectionStart(dec)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return false, nil
			}
			return false, err
		}
		idStr := fmt.Sprintf("%v", key.ID)
		for {
			more, err := collectionHasMore(dec)
			if err != nil {
				return false, err
			}
			if !more {
				break
			}
			var wrapper map[string]jsonv1.RawMessage
			if err = decodeCollectionEntry(dec, &wrapper); err != nil {
				return false, err
			}
			var wid string
			if v, ok := wrapper["id"]; ok {
				_ = json.Unmarshal(v, &wid, jsonv1.DefaultOptionsV1())
				if wid == idStr {
					return true, nil
				}
			}
		}
		return false, nil
	default:
		return false, fmt.Errorf("unsupported StoreRecordsAs: %s", collectionDef.StoreRecordsAs)
	}
}

func (d database) GetMulti(ctx context.Context, records []dalrecord.Record) error {
	var firstErr error
	for _, r := range records {
		if err := d.Get(ctx, r); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (d database) ExecuteQueryToRecordsReader(_ context.Context, _ dal.Query) (dal.RecordsReader, error) {
	return nil, dal.ErrNotImplementedYet
}

func (d database) ExecuteQueryToRecordsetReader(_ context.Context, _ dal.Query, _ ...recordset.Option) (dal.RecordsetReader, error) {
	return nil, dal.ErrNotImplementedYet
}
