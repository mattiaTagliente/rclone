package drive

import (
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/memory"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/object"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fstest/mockobject"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/option"
)

// fakeDrive is the part of the Drive API a file write uses, in memory: one
// user's files by ID, a delete for good removes the entry.
type fakeDrive struct {
	mu    sync.Mutex
	files map[string]*drive.File
	body  map[string]string
	next  int
	// onRestore runs once, under the lock, when a file is taken out of
	// the trash: another process acting between a check and the restore
	onRestore func(d *fakeDrive)
}

var (
	qName   = regexp.MustCompile(`name='((?:[^'\\]|\\.)*)'`)
	qParent = regexp.MustCompile(`'([^']+)' in parents`)
)

// matches answers the subset of the query language rclone's listings and
// the guards use: trashed, names, parents and the folder type.
func (d *fakeDrive) matches(q string, f *drive.File) bool {
	if strings.Contains(q, "trashed=false") && f.Trashed || strings.Contains(q, "trashed=true") && !f.Trashed {
		return false
	}
	if strings.Contains(q, "mimeType!='"+driveFolderType+"'") && f.MimeType == driveFolderType ||
		strings.Contains(q, "mimeType='"+driveFolderType+"'") && f.MimeType != driveFolderType {
		return false
	}
	if names := qName.FindAllStringSubmatch(q, -1); len(names) > 0 {
		ok := false
		for _, n := range names {
			ok = ok || strings.ReplaceAll(n[1], `\'`, `'`) == f.Name
		}
		if !ok {
			return false
		}
	}
	if parents := qParent.FindAllStringSubmatch(q, -1); len(parents) > 0 {
		ok := false
		for _, p := range parents {
			ok = ok || len(f.Parents) == 1 && f.Parents[0] == p[1]
		}
		if !ok {
			return false
		}
	}
	return true
}

func (d *fakeDrive) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	reply := func(v any) { w.Header().Set("Content-Type", "application/json"); _ = json.NewEncoder(w).Encode(v) }
	notFound := func(id string) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = fmt.Fprintf(w, `{"error":{"code":404,"message":"File not found: %s.","errors":[{"reason":"notFound","message":"File not found: %s."}]}}`, id, id)
	}
	// meta reads a JSON body or the metadata part and the media part of a
	// multipart one, and the keys the metadata sent
	meta := func() (*drive.File, string, map[string]json.RawMessage, bool) {
		var raw []byte
		media := ""
		mt, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if strings.HasPrefix(mt, "multipart/") {
			mr := multipart.NewReader(r.Body, params["boundary"])
			p, err := mr.NextPart()
			if err != nil {
				return nil, "", nil, false
			}
			raw, _ = io.ReadAll(p)
			if p, err = mr.NextPart(); err == nil {
				b, _ := io.ReadAll(p)
				media = string(b)
			}
		} else {
			raw, _ = io.ReadAll(r.Body)
		}
		in, keys := &drive.File{}, map[string]json.RawMessage{}
		if json.Unmarshal(raw, in) != nil || json.Unmarshal(raw, &keys) != nil {
			return nil, "", nil, false
		}
		return in, media, keys, true
	}
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(path, "/drive/v3/files"):
		out := &drive.FileList{}
		for _, f := range d.files {
			if d.matches(r.URL.Query().Get("q"), f) {
				out.Files = append(out.Files, f)
			}
		}
		reply(out)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/upload/drive/v3/files"):
		in, media, _, ok := meta()
		if !ok {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		d.next++
		in.Id = fmt.Sprintf("new%d", d.next)
		in.Size, in.Md5Checksum = int64(len(media)), md5of(media)
		d.files[in.Id], d.body[in.Id] = in, media
		reply(in)
	case r.Method == http.MethodPost && strings.HasSuffix(path, "/drive/v3/files"):
		in, _, _, ok := meta() // a folder
		if !ok {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		d.next++
		in.Id = fmt.Sprintf("dir%d", d.next)
		d.files[in.Id] = in
		reply(in)
	case r.Method == http.MethodPatch:
		id := path[strings.LastIndex(path, "/")+1:]
		f, ok := d.files[id]
		if !ok {
			notFound(id)
			return
		}
		in, media, keys, ok := meta()
		if !ok {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		if strings.Contains(path, "/upload/") {
			d.body[id] = media
			f.Size, f.Md5Checksum = int64(len(media)), md5of(media)
		}
		if in.ModifiedTime != "" {
			f.ModifiedTime = in.ModifiedTime
		}
		if in.Name != "" {
			f.Name = in.Name
		}
		if _, ok := keys["trashed"]; ok {
			f.Trashed = in.Trashed
			if !f.Trashed && d.onRestore != nil {
				d.onRestore(d)
				d.onRestore = nil
			}
		}
		if add := r.URL.Query().Get("addParents"); add != "" {
			f.Parents = []string{add}
		}
		reply(f) // an update of a trashed file is accepted and keeps it trashed
	default:
		http.Error(w, "unexpected "+r.Method+" "+path, http.StatusNotImplemented)
	}
}

// newFakeDriveFs is an Fs whose API calls go to d, rooted at the folder rootID.
func newFakeDriveFs(t *testing.T, d *fakeDrive) *Fs {
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	ctx := context.Background()
	svc, err := drive.NewService(ctx, option.WithHTTPClient(srv.Client()), option.WithEndpoint(srv.URL+"/drive/v3/"))
	require.NoError(t, err)
	f := &Fs{name: "fake", svc: svc, client: srv.Client(), dirResourceKeys: new(sync.Map)}
	f.opt.UploadCutoff = defaultChunkSize
	f.opt.ChunkSize = defaultChunkSize
	f.opt.ListChunk = 1000
	f.opt.PacerMinSleep = fs.Duration(time.Millisecond)
	f.pacer = fs.NewPacer(ctx, pacer.NewGoogleDrive(pacer.MinSleep(time.Millisecond), pacer.Burst(100)))
	f.dirCache = dircache.New("", "rootID", f)
	f.dirCache.Put("", "rootID")
	f.features = (&fs.Features{}).Fill(ctx, f)
	return f
}

func md5of(s string) string { return fmt.Sprintf("%x", md5.Sum([]byte(s))) }

func fakeFile(id, name, parent string, trashed bool) *drive.File {
	return &drive.File{Id: id, Name: name, Parents: []string{parent}, MimeType: "text/plain", Trashed: trashed,
		ModifiedTime: "2026-01-01T00:00:00.000Z", Size: 2, Md5Checksum: md5of("v1")}
}

// heldObject is the object a mount holds for remote: id, as its directory
// cache saw it before another process deleted it.
func heldObject(t *testing.T, f *Fs, remote, id, parent string) *Object {
	o, err := f.newObjectWithInfo(context.Background(), remote, fakeFile(id, remote[strings.LastIndex(remote, "/")+1:], parent, false))
	require.NoError(t, err)
	return o.(*Object)
}

// copyOver writes body over the held object dst as the VFS writeback does
// (operations.Copy with its low-level retries) and returns the error.
func copyOver(t *testing.T, f *Fs, dst *Object, body string, modTime time.Time) error {
	ctx := context.Background()
	mem, err := fs.NewFs(ctx, ":memory:")
	require.NoError(t, err)
	src, err := mem.Put(ctx, strings.NewReader(body), object.NewStaticObjectInfo(dst.remote, modTime, int64(len(body)), true, nil, mem))
	require.NoError(t, err)
	_, err = operations.Copy(ctx, f, dst, dst.remote, src)
	return err
}

// A write through an object another process trashed meanwhile is restored
// to its folder with the write's modification time (#12086 cases c1, c2).
func TestInternalWriteIntoTrashedFile(t *testing.T) {
	d := &fakeDrive{files: map[string]*drive.File{"id1": fakeFile("id1", "f", "rootID", true)}, body: map[string]string{"id1": "v1"}}
	f := newFakeDriveFs(t, d)
	o := heldObject(t, f, "f", "id1", "rootID")
	mt := time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)

	require.NoError(t, copyOver(t, f, o, "v2-newer", mt))
	assert.False(t, d.files["id1"].Trashed, "the written file is restored from the trash")
	assert.Equal(t, "v2-newer", d.body["id1"])
	assert.Equal(t, mt.Format(timeFormatOut), d.files["id1"].ModifiedTime, "with the write's modification time")
	assert.Equal(t, "id1", o.id)
	assert.Len(t, d.files, 1, "no duplicate")
}

// When the path is occupied by then (a live file, a folder, or an object
// made between the check and the restore), the written file is restored
// beside it under a free from-name, the occupant untouched: never left in
// the trash, never a duplicate at the path.
func TestInternalWriteIntoTrashedFileOccupied(t *testing.T) {
	mt := time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
	folder := func(id, name string) *drive.File {
		return &drive.File{Id: id, Name: name, Parents: []string{"rootID"}, MimeType: driveFolderType}
	}
	for _, tc := range []struct {
		name      string
		occupant  *drive.File // live at the path before the write
		madeLater *drive.File // made at the path between the check and the restore
		taken     []string    // from-names already live
		want      string
	}{
		{name: "file", occupant: fakeFile("id2", "f.tar.gz", "rootID", false), want: "f.from-20261212.tar.gz"},
		{name: "folder", occupant: folder("id2", "f.tar.gz"), want: "f.from-20261212.tar.gz"},
		{name: "race", madeLater: fakeFile("id2", "f.tar.gz", "rootID", false), want: "f.from-20261212.tar.gz"},
		{name: "taken", occupant: fakeFile("id2", "f.tar.gz", "rootID", false), taken: []string{"f.from-20261212.tar.gz"}, want: "f.from-20261212-2.tar.gz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := &fakeDrive{files: map[string]*drive.File{"id1": fakeFile("id1", "f.tar.gz", "rootID", true)}, body: map[string]string{"id1": "v1"}}
			if tc.occupant != nil {
				d.files["id2"] = tc.occupant
			}
			for i, n := range tc.taken {
				id := fmt.Sprintf("tk%d", i)
				d.files[id] = fakeFile(id, n, "rootID", false)
			}
			if tc.madeLater != nil {
				d.onRestore = func(d *fakeDrive) { d.files["id2"] = tc.madeLater }
			}
			f := newFakeDriveFs(t, d)
			o := heldObject(t, f, "f.tar.gz", "id1", "rootID")

			require.NoError(t, copyOver(t, f, o, "v2-newer", mt))
			assert.False(t, d.files["id1"].Trashed, "the written file is not left in the trash")
			assert.Equal(t, tc.want, d.files["id1"].Name, "it is kept beside the occupant")
			assert.Equal(t, "v2-newer", d.body["id1"])
			assert.Equal(t, mt.Format(timeFormatOut), d.files["id1"].ModifiedTime)
			assert.Equal(t, "f.tar.gz", d.files["id2"].Name, "the occupant keeps the path")
			assert.False(t, d.files["id2"].Trashed)
			live := 0
			for _, x := range d.files {
				if x.Name == "f.tar.gz" && !x.Trashed {
					live++
				}
			}
			assert.Equal(t, 1, live, "one live object at the path")
		})
	}
}

// A write through an object another process deleted for good fails 404 once
// and is put anew at its path by the copy's retry (#12086 case c6), in a
// folder made anew when the folder went too.
func TestInternalWriteIntoPurgedFile(t *testing.T) {
	for _, tc := range []struct{ remote, parent string }{{"f", "rootID"}, {"d/f", "idD"}} {
		t.Run(tc.remote, func(t *testing.T) {
			d := &fakeDrive{files: map[string]*drive.File{}, body: map[string]string{}}
			f := newFakeDriveFs(t, d)
			if tc.parent != "rootID" {
				f.dirCache.Put("d", tc.parent) // the purged folder, still cached
			}
			o := heldObject(t, f, tc.remote, "id1", tc.parent)

			err := o.Update(context.Background(), strings.NewReader("x"), mockobject.New(tc.remote))
			require.Error(t, err)
			assert.True(t, fserrors.IsRetryError(err), "a 404 asks for a retry with the content read anew")

			o = heldObject(t, f, tc.remote, "id1", tc.parent)
			require.NoError(t, copyOver(t, f, o, "v2-newer", time.Now()))
			assert.NotEqual(t, "id1", o.id, "the object is the one put anew")
			require.Contains(t, d.files, o.id)
			assert.Equal(t, "v2-newer", d.body[o.id])
			assert.False(t, d.files[o.id].Trashed)
			if tc.parent != "rootID" {
				parent := d.files[d.files[o.id].Parents[0]]
				require.NotNil(t, parent, "the folder was made anew")
				assert.Equal(t, "d", parent.Name)
			}
		})
	}
}

// A 404 is the only update error that marks the object gone.
func TestInternalGoneOnUpdate(t *testing.T) {
	o := &Object{baseObject: baseObject{fs: &Fs{dirCache: dircache.New("", "rootID", nil)}, remote: "f"}}
	other := fmt.Errorf("boom")
	assert.Equal(t, other, o.goneOnUpdate(other))
	assert.False(t, o.gone)
	assert.Equal(t, "trashed=false and name='it\\'s' and 'p' in parents", liveNameQuery("it's", "p"), "folders are occupants too")
	for _, tc := range []struct {
		name string
		n    int
		want string
	}{{"a.tar.gz", 1, "a.from-20261212.tar.gz"}, {"a", 2, "a.from-20261212-2"}, {".env", 1, ".env.from-20261212"}} {
		assert.Equal(t, tc.want, fromName(tc.name, "2026-12-12T08:00:00.000Z", tc.n), "as Sherlock's from_name")
	}
}
