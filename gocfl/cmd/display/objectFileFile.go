package display

import (
	"io/fs"
	"time"

	"emperror.dev/errors"
)

func NewObjectFileFile(name string, modTime time.Time, fsys *ObjectFS) *ObjectFileFile {
	return &ObjectFileFile{
		name:    name,
		modTime: modTime,
		fsys:    fsys,
	}
}

type ObjectFileFile struct {
	name    string
	modTime time.Time
	fsys    *ObjectFS
}

func (o *ObjectFileFile) ReadDir(_ int) ([]fs.DirEntry, error) {
	return nil, errors.Wrapf(fs.ErrInvalid, "%s is a file", o.name)
}

func (o *ObjectFileFile) Seek(_ int64, _ int) (int64, error) {
	return 0, nil
}

func (o *ObjectFileFile) Read(_ []byte) (int, error) {
	return 0, fs.ErrInvalid
}

func (o *ObjectFileFile) Close() error {
	return nil
}

func (o *ObjectFileFile) Stat() (fs.FileInfo, error) {
	return NewObjectFileInfoFile(o.name, o.modTime, 0), nil
}

var _ fs.File = (*ObjectFileFile)(nil)
var _ fs.ReadDirFile = (*ObjectFileFile)(nil)
