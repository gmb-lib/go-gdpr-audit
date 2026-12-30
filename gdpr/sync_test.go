package gdpr

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"azugo.io/azugo"
	"github.com/go-quicktest/qt"

	"github.com/gmb-lib/go-platform-kit/broker"
)

var errDisk = errors.New("input/output error")

// disk replaces the calls that bring a record to the disk: each is noted, and
// the one named by fail answers errDisk.
func disk(t *testing.T, fail string) *[]string {
	t.Helper()

	realSync, realRename, realDir := syncFile, renameFile, syncDir

	t.Cleanup(func() { syncFile, renameFile, syncDir = realSync, realRename, realDir })

	calls := &[]string{}
	note := func(call, path string) error {
		*calls = append(*calls, call+" "+path)

		if call == fail {
			return errDisk
		}

		return nil
	}

	syncFile = func(f *os.File) error {
		data, err := os.ReadFile(f.Name())
		qt.Check(t, qt.IsNil(err))
		// Everything is written by the time it is synced.
		qt.Check(t, qt.StringContains(string(data), "event_id"))

		if err := note("file", f.Name()); err != nil {
			return err
		}

		return realSync(f)
	}
	renameFile = func(from, to string) error {
		if err := note("rename", to); err != nil {
			return err
		}

		return realRename(from, to)
	}
	syncDir = func(dir string) error {
		if err := note("folder", dir); err != nil {
			return err
		}

		return realDir(dir)
	}

	return calls
}

// onDisk lists the files under dir.
func onDisk(t *testing.T, dir string) []string {
	t.Helper()

	var files []string

	qt.Assert(t, qt.IsNil(filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files = append(files, path)
		}

		return err
	})))

	return files
}

func TestEnqueueSyncsTheFileBeforeTheRenameAndTheFolderAfter(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	calls := disk(t, "")

	enqueue(t, ob, "a")

	files := onDisk(t, dir)
	qt.Assert(t, qt.HasLen(files, 1))
	qt.Check(t, qt.DeepEquals(*calls, []string{"file " + files[0] + ".tmp", "rename " + files[0], "folder " + dir}))
}

func TestARefusedRecordIsSyncedInItsFolder(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	calls := disk(t, "")

	qt.Assert(t, qt.IsNil(ob.setAside(event("a"))))

	refused := filepath.Join(dir, "refused")
	files := onDisk(t, dir)
	qt.Assert(t, qt.HasLen(files, 1))
	// The new refused folder is brought to the disk too.
	qt.Check(t, qt.DeepEquals(*calls, []string{
		"folder " + dir, "file " + files[0] + ".tmp", "rename " + files[0], "folder " + refused,
	}))
}

// Each folder level NewFileOutbox makes is brought to the disk in its parent.
func TestEveryNewSpoolFolderIsSyncedInItsParent(t *testing.T) {
	parent := t.TempDir()
	calls := disk(t, "")

	a := filepath.Join(parent, "a")
	b := filepath.Join(a, "b")
	spool := filepath.Join(b, "spool")

	fileOutbox(t, spool+string(filepath.Separator), 8)

	qt.Check(t, qt.DeepEquals(*calls, []string{"folder " + parent, "folder " + a, "folder " + b}))

	// Nothing is new the second time.
	*calls = nil

	fileOutbox(t, spool, 8)

	qt.Check(t, qt.HasLen(*calls, 0))
}

func TestEnqueueLeavesNothingWhenItCannotReachTheDisk(t *testing.T) {
	for _, fail := range []string{"file", "rename", "folder"} {
		t.Run(fail, func(t *testing.T) {
			dir := t.TempDir()
			ob := fileOutbox(t, dir, 8)
			disk(t, fail)

			err := ob.Enqueue(event("a"))

			qt.Check(t, qt.ErrorIs(err, errDisk))
			qt.Check(t, qt.Equals(ob.Len(), 0))
			qt.Check(t, qt.HasLen(onDisk(t, dir), 0))
		})
	}
}

// When the folder sync fails and the file cannot be taken away either, the
// answer says both: the record may go out twice.
func TestEnqueueSaysWhenItCannotTakeTheFileAway(t *testing.T) {
	dir := t.TempDir()
	ob := fileOutbox(t, dir, 8)
	disk(t, "folder")

	errBusy := errors.New("resource busy")
	realRemove := removeFile

	t.Cleanup(func() { removeFile = realRemove })

	removeFile = func(string) error { return errBusy }

	err := ob.Enqueue(event("a"))

	qt.Check(t, qt.ErrorIs(err, errDisk))
	qt.Check(t, qt.ErrorIs(err, errBusy))
	qt.Check(t, qt.HasLen(onDisk(t, dir), 1))
}

// A record the disk does not take is told to the caller and the dead-letter
// sink, as with a full disk.
func TestRecordWhenTheOutboxCannotReachTheDisk(t *testing.T) {
	for _, fail := range []string{"file", "folder"} {
		t.Run(fail, func(t *testing.T) {
			dir := t.TempDir()
			r := newRig(t, fileOutbox(t, dir, 8), func(int, *broker.Envelope) error { return errAway })
			disk(t, fail)

			inRequest(t, func(ctx *azugo.Context) {
				err := r.client.Record(ctx, EventIdentityRead, access("a"))
				qt.Check(t, qt.ErrorIs(err, errDisk))
				qt.Check(t, qt.ErrorIs(err, errAway))
			})

			qt.Check(t, qt.HasLen(r.dead, 1))
			qt.Check(t, qt.HasLen(onDisk(t, dir), 0))
		})
	}
}
