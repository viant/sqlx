package cache

import (
	"database/sql"
	"github.com/viant/sqlx/io"
	goIo "io"
)

type Entry struct {
	Stats *Stats `json:"-"` // invocation-local observation target
	// WarmupPublication defers creation metrics until the warmup marker commits.
	WarmupPublication bool
	CreationReported  bool // invocation-local, never persisted
	ReadOnly          bool // invocation-only lookup mode, never persisted
	CacheClosed       bool // invocation-only completed cache close, never persisted
	Meta              Meta
	Data              []byte // Entry is used as Iterator, Data is last streamed line.
	Id                string
	WriteCloser       *WriteCloser
	ReadCloser        *ReadCloser
	Refresh           bool
	index             int
	readErr           error
	RowAdded          bool
	ScanTypes         *ScanTypeHolder // invocation-local destination types, never persisted
	Windowed          bool            // native indexed source already applied the matcher window
}

func (e *Entry) Next() bool {
	line, err := ReadLine(e.ReadCloser)
	e.Data = line
	e.readErr = err

	return err == nil
}

// Err returns the error that stopped iteration, excluding normal end of input.
func (e *Entry) Err() error {
	if e.readErr == goIo.EOF {
		return nil
	}
	return e.readErr
}

func (e *Entry) Has() bool {
	return e.ReadCloser != nil
}

func (e *Entry) SetWriter(writer Writer, closer goIo.Closer) {
	e.WriteCloser = NewWriteCloser(writer, closer)
}

func (e *Entry) SetReader(reader Reader, closer goIo.Closer) {
	e.ReadCloser = NewReadCloser(reader, closer)
}

func (e *Entry) AssignRows(rows *sql.Rows) error {
	if len(e.Meta.Fields) > 0 {
		return nil
	}

	types, err := rows.ColumnTypes()
	if err != nil {
		return err
	}

	ioColumns := io.TypesToColumns(types)
	fields, err := ColumnsToFields(ioColumns)
	if err != nil {
		return err
	}

	e.Meta.Fields = fields
	return nil
}

func ColumnsToFields(ioColumns []io.Column) ([]*Field, error) {
	fields := make([]*Field, len(ioColumns))

	for i, column := range ioColumns {
		length, _ := column.Length()
		precision, scale, _ := column.DecimalSize()
		nullable, _ := column.Nullable()
		fields[i] = &Field{
			ColumnName:         column.Name(),
			ColumnLength:       length,
			ColumnPrecision:    precision,
			ColumnScale:        scale,
			ColumnScanType:     column.ScanType().String(),
			_columnScanType:    column.ScanType(),
			ColumnNullable:     nullable,
			ColumnDatabaseName: column.DatabaseTypeName(),
			ColumnTag:          column.Tag(),
		}
	}

	for _, field := range fields {
		if err := field.Init(); err != nil {
			return nil, err
		}
	}

	return fields, nil
}

func (e *Entry) Close() error {
	return notNil(
		e.closeReader(),
		e.flush(),
		e.closeWriter(),
	)
}

func (e *Entry) closeReader() error {
	if e.ReadCloser == nil {
		return nil
	}

	return e.ReadCloser.Close()
}

func (e *Entry) closeWriter() error {
	if e.WriteCloser == nil {
		return nil
	}

	return e.WriteCloser.Close()
}

func (e *Entry) flush() error {
	if e.WriteCloser == nil {
		return nil
	}

	return e.WriteCloser.Flush()
}

func (e *Entry) Write(data []byte) error {
	_, err := e.WriteCloser.Write(data)
	if err != nil {
		return err
	}

	return nil
}

func notNil(errors ...error) error {
	for _, err := range errors {
		if err != nil {
			return err
		}
	}

	return nil
}
