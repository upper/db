package sqladapter

import (
	"reflect"

	db "github.com/upper/db/v4"
	"github.com/upper/db/v4/internal/reflectx"
	"github.com/upper/db/v4/internal/sqlbuilder"
)

func recordID(store db.Store, record db.Record) (db.Cond, error) {
	if record == nil {
		return nil, db.ErrNilRecord
	}

	if hasConstraints, ok := record.(db.HasConstraints); ok {
		return hasConstraints.Constraints(), nil
	}

	keys, id, err := recordPrimaryKeyFieldValues(store, record)
	if err != nil {
		return nil, err
	}
	if len(id) == 0 || len(id) != len(keys) {
		return nil, db.ErrRecordIDIsZero
	}
	for _, value := range id {
		if isZeroPrimaryKeyValue(value) {
			return nil, db.ErrRecordIDIsZero
		}
	}

	return id, nil
}

func recordPrimaryKeyFieldValues(store db.Store, record db.Record) ([]string, db.Cond, error) {
	sess := store.Session()

	pKeys, err := sess.(Session).PrimaryKeys(store.Name())
	if err != nil {
		return nil, nil, err
	}

	return pKeys, primaryKeyFieldValues(record, pKeys), nil
}

func primaryKeyFieldValues(item interface{}, keys []string) db.Cond {
	itemValue := reflect.Indirect(reflect.ValueOf(item))
	values := make(db.Cond, len(keys))
	switch itemValue.Kind() {
	case reflect.Struct:
		mappedFields := sqlbuilder.Mapper.TypeMap(itemValue.Type()).Names
		for _, key := range keys {
			mapping, ok := mappedFields[key]
			if !ok {
				continue
			}
			field, err := itemValue.FieldByIndexErr(mapping.Index)
			if err == nil && field.CanInterface() {
				values[key] = field.Interface()
			}
		}
	case reflect.Map:
		if itemValue.Type().Key() != reflect.TypeFor[string]() {
			break
		}
		for _, key := range keys {
			if value := itemValue.MapIndex(reflect.ValueOf(key)); value.IsValid() {
				values[key] = value.Interface()
			}
		}
	}
	return values
}

func isZeroPrimaryKeyValue(value interface{}) bool {
	return value == nil || reflect.ValueOf(value).IsZero()
}

func recordCreate(store db.Store, record db.Record, keys []string) error {
	sess := store.Session()

	// The insert mapper expects embedded structs along mapped key paths to exist.
	itemValue := reflect.Indirect(reflect.ValueOf(record))
	if itemValue.Kind() == reflect.Struct {
		mappedFields := sqlbuilder.Mapper.TypeMap(itemValue.Type()).Names
		for _, key := range keys {
			if mapping, ok := mappedFields[key]; ok && len(mapping.Index) > 1 {
				reflectx.FieldByIndexes(itemValue, mapping.Index[:len(mapping.Index)-1])
			}
		}
	}

	if validator, ok := record.(db.Validator); ok {
		if err := validator.Validate(); err != nil {
			return err
		}
	}

	if hook, ok := record.(db.BeforeCreateHook); ok {
		if err := hook.BeforeCreate(sess); err != nil {
			return err
		}
	}

	if creator, ok := store.(db.StoreCreator); ok {
		if err := creator.Create(record); err != nil {
			return err
		}
	} else {
		if err := store.InsertReturning(record); err != nil {
			return err
		}
	}

	if hook, ok := record.(db.AfterCreateHook); ok {
		if err := hook.AfterCreate(sess); err != nil {
			return err
		}
	}
	return nil
}

func recordUpdate(store db.Store, record db.Record) error {
	sess := store.Session()

	if validator, ok := record.(db.Validator); ok {
		if err := validator.Validate(); err != nil {
			return err
		}
	}

	if hook, ok := record.(db.BeforeUpdateHook); ok {
		if err := hook.BeforeUpdate(sess); err != nil {
			return err
		}
	}

	if updater, ok := store.(db.StoreUpdater); ok {
		if err := updater.Update(record); err != nil {
			return err
		}
	} else {
		if err := record.Store(sess).UpdateReturning(record); err != nil {
			return err
		}
	}

	if hook, ok := record.(db.AfterUpdateHook); ok {
		if err := hook.AfterUpdate(sess); err != nil {
			return err
		}
	}
	return nil
}
