package drive

// A process that holds a file object (a mount's VFS keeps it for as long as
// its directory cache does) updates it BY ID. When another process trashed
// the file in the meantime, Drive accepts the update and keeps the file in
// the trash: the write succeeds and is lost at the path. When the other
// process deleted the file for good, every update fails 404 and the write
// is retried for ever. Measured on two hosts sharing one Drive folder: a
// write made 1.4 s after the other host's delete went into the trash, and
// after a purge the upload failed 404 until the file was unlinked.
//
// So, after an update, an object the answer reports trashed is a write made
// after another process's delete: it is restored to its folder, keeping the
// write's modification time, as a write made once the delete is known
// creates the file anew. When its folder already holds another live object
// of that name (the path was written anew meanwhile), the object is left in
// the trash rather than made a duplicate. An update that fails 404 marks the
// object gone and asks for a retry: the retry puts the content at the path,
// updating what lives there now or creating it.

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/fserrors"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
)

// liveNameQuery is the query that lists the live files named name in folder
// parentID.
func liveNameQuery(name, parentID string) string {
	return fmt.Sprintf("trashed=false and name='%s' and '%s' in parents and mimeType!='%s'",
		escapeQueryName(name), parentID, driveFolderType)
}

// liveSibling returns the ID of a live file other than id named name in
// folder parentID, or "".
func (f *Fs) liveSibling(ctx context.Context, name, parentID, id string) (string, error) {
	var files *drive.FileList
	err := f.pacer.Call(func() (bool, error) {
		var err error
		list := f.svc.Files.List().Q(liveNameQuery(name, parentID)).
			Fields("files(id)").
			PageSize(10).
			SupportsAllDrives(true).
			IncludeItemsFromAllDrives(true)
		if f.isTeamDrive && !f.opt.SharedWithMe {
			list.DriveId(f.opt.TeamDriveID)
			list.Corpora("drive")
		}
		files, err = list.Context(ctx).Do()
		return f.shouldRetry(ctx, err)
	})
	if err != nil {
		return "", err
	}
	for _, item := range files.Files {
		if actualID(item.Id) != actualID(id) {
			return item.Id, nil
		}
	}
	return "", nil
}

// untrashWritten is called with the info a file update returned (after the
// folder check of keepOutOfTrash). When the file itself is trashed it
// restores it in its folder with modTime, unless the folder holds another
// live file of that name, and returns the restored info; else info itself.
func (f *Fs) untrashWritten(ctx context.Context, remote string, info *drive.File, modTime string) (*drive.File, error) {
	if info == nil || !info.Trashed || f.opt.TrashedOnly || len(info.Parents) != 1 {
		return info, nil
	}
	parentID := actualID(info.Parents[0])
	other, err := f.liveSibling(ctx, info.Name, parentID, info.Id)
	if err != nil {
		return nil, fmt.Errorf("checking the folder of %q before restoring it from the trash: %w", remote, err)
	}
	if other != "" {
		fs.Errorf(remote, "the file was trashed by another process before this write reached it and its path now holds another file (%s): leaving the written file %s in the trash", other, info.Id)
		return info, nil
	}
	fs.Logf(remote, "the file was trashed by another process before this write reached it: restoring it from the trash")
	var restored *drive.File
	err = f.pacer.Call(func() (bool, error) {
		restored, err = f.svc.Files.Update(actualID(info.Id), &drive.File{
			Trashed:         false,
			ModifiedTime:    modTime,
			ForceSendFields: []string{"Trashed"},
		}).
			Fields(f.getFileFields(ctx)).
			SupportsAllDrives(true).
			Context(ctx).Do()
		return f.shouldRetry(ctx, err)
	})
	if err != nil {
		return nil, fmt.Errorf("restoring %q from the trash: %w", remote, err)
	}
	return restored, nil
}

// isGoneObject reports whether err is Drive's answer to an update of an
// object that no longer exists.
func isGoneObject(err error) bool {
	var gerr *googleapi.Error
	return errors.As(err, &gerr) && gerr.Code == 404
}

// goneOnUpdate is called with the error of a failed update of o. A 404
// marks o gone, flushes the cached folders of its path when one of them went
// too, and returns a retry error so the copy is tried again with the content
// read anew; any other error is returned as it is.
func (o *Object) goneOnUpdate(err error) error {
	if !isGoneObject(err) {
		return err
	}
	fs.Logf(o, "the file was deleted by another process before this write reached it: writing it anew at its path")
	o.gone = true
	o.fs.flushGoneParent(o.remote, err)
	return fserrors.RetryError(err)
}

// putAnew writes the content of an object marked gone at its path: over the
// object that lives there now, or as a new one, and makes o that object.
func (o *Object) putAnew(ctx context.Context, in io.Reader, src fs.ObjectInfo, options ...fs.OpenOption) error {
	if src.Remote() != o.remote {
		src = fs.NewOverrideRemote(src, o.remote)
	}
	newObj, err := o.fs.Put(ctx, in, src, options...)
	if err != nil {
		return err
	}
	newO, ok := newObj.(*Object)
	if !ok {
		return errors.New("object type changed by update")
	}
	*o = *newO
	return nil
}
