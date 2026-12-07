// Copyright 2014 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package webdav provides a WebDAV server implementation.
package webdav // import "golang.org/x/net/webdav"

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/net"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/setting"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/internal/writeback"
	"github.com/pkg/errors"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	log "github.com/sirupsen/logrus"
)

type writebackPutLockLease struct {
	refs    int
	release func()
}

type Handler struct {
	// Prefix is the URL path prefix to strip from WebDAV resource paths.
	Prefix string
	// LockSystem is the lock management system.
	LockSystem LockSystem
	// Logger is an optional error logger. If non-nil, it will be called
	// for all HTTP requests.
	Logger func(*http.Request, error)

	writebackPutLockMu sync.Mutex
	writebackPutLocks  map[string]*writebackPutLockLease
}

func (h *Handler) stripPrefix(p string) (string, int, error) {
	if h.Prefix == "" {
		return p, http.StatusOK, nil
	}
	if r := strings.TrimPrefix(p, h.Prefix); len(r) < len(p) {
		return r, http.StatusOK, nil
	}
	return p, http.StatusNotFound, errPrefixMismatch
}

func webDAVMethodAllowedDuringWritebackRebuild(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, "PROPFIND", http.MethodOptions:
		return true
	default:
		return false
	}
}

func rejectWebDAVMutationDuringWritebackRebuild(w http.ResponseWriter, r *http.Request) bool {
	if webDAVMethodAllowedDuringWritebackRebuild(r.Method) {
		return false
	}
	w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(StatusText(http.StatusServiceUnavailable)))
	return true
}

func webDAVMethodAllowedDuringReconciliation(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, "PROPFIND", "MKCOL", "LOCK", "UNLOCK":
		return true
	default:
		return false
	}
}

func rejectWebDAVMutationDuringReconciliation(w http.ResponseWriter, r *http.Request, p string) (bool, error) {
	if !writeback.Enabled() || webDAVMethodAllowedDuringReconciliation(r.Method) {
		return false, nil
	}
	blocked, err := writeback.ReconciliationBlocksMutation(p)
	if err != nil || !blocked {
		return false, err
	}
	w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(StatusText(http.StatusServiceUnavailable)))
	return true, nil
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if writeback.Enabled() && writeback.Rebuilding() && rejectWebDAVMutationDuringWritebackRebuild(w, r) {
		return
	}
	if writeback.Enabled() && !webDAVMethodAllowedDuringReconciliation(r.Method) {
		if reqPath, _, pathErr := h.stripPrefix(r.URL.Path); pathErr == nil {
			if user, ok := r.Context().Value(conf.UserKey).(*model.User); ok && user != nil {
				if reqPath, pathErr = user.JoinPath(reqPath); pathErr == nil {
					if rejected, blockErr := rejectWebDAVMutationDuringReconciliation(w, r, reqPath); rejected {
						return
					} else if blockErr != nil {
						w.WriteHeader(http.StatusInternalServerError)
						_, _ = w.Write([]byte(StatusText(http.StatusInternalServerError)))
						return
					}
				}
			}
		}
	}

	status, err := http.StatusBadRequest, errUnsupportedMethod
	brw := newBufferedResponseWriter()
	useBufferedWriter := true
	if h.LockSystem == nil {
		status, err = http.StatusInternalServerError, errNoLockSystem
	} else {
		switch r.Method {
		case "OPTIONS":
			status, err = h.handleOptions(brw, r)
		case "GET", "HEAD", "POST":
			useBufferedWriter = false
			Writer := &common.WrittenResponseWriter{ResponseWriter: w}
			status, err = h.handleGetHeadPost(Writer, r)
			if status != 0 && Writer.IsWritten() {
				status = 0
			}
		case "DELETE":
			status, err = h.handleDelete(brw, r)
		case "PUT":
			status, err = h.handlePut(brw, r)
		case "MKCOL":
			status, err = h.handleMkcol(brw, r)
		case "COPY", "MOVE":
			status, err = h.handleCopyMove(brw, r)
		case "LOCK":
			status, err = h.handleLock(brw, r)
		case "UNLOCK":
			status, err = h.handleUnlock(brw, r)
		case "PROPFIND":
			status, err = h.handlePropfind(brw, r)
		case "PROPPATCH":
			status, err = h.handleProppatch(brw, r)
		}
	}

	if status != 0 {
		w.WriteHeader(status)
		if status != http.StatusNoContent {
			w.Write([]byte(StatusText(status)))
		}
	} else if useBufferedWriter {
		brw.WriteToResponse(w)
	}
	if h.Logger != nil && err != nil {
		h.Logger(r, err)
	}
}

func (h *Handler) lock(now time.Time, root string) (token string, status int, err error) {
	token, err = h.LockSystem.Create(now, LockDetails{
		Root:      root,
		Duration:  infiniteTimeout,
		ZeroDepth: true,
	})
	if err != nil {
		if err == ErrLocked {
			return "", StatusLocked, err
		}
		return "", http.StatusInternalServerError, err
	}
	return token, 0, nil
}

func ifETagConditionsMatch(ctx context.Context, ls LockSystem, name string, conditions []Condition) (bool, error) {
	var obj model.Obj
	objLoaded, objMissing := false, false
	for _, condition := range conditions {
		if condition.ETag == "" {
			continue
		}
		if !objLoaded {
			var err error
			obj, err = fs.Get(ctx, name, &fs.GetArgs{})
			objLoaded = true
			if err != nil {
				if !errs.IsObjectNotFound(err) {
					return false, err
				}
				objMissing = true
			}
		}
		matches := false
		if !objMissing {
			etag, err := findETag(ctx, ls, name, obj)
			if err != nil {
				return false, err
			}
			matches = etag == condition.ETag
		}
		if condition.Not {
			matches = !matches
		}
		if !matches {
			return false, nil
		}
	}
	return true, nil
}

func positiveTokenConditions(conditions []Condition) []Condition {
	ret := make([]Condition, 0, len(conditions))
	for _, condition := range conditions {
		if condition.Token != "" && !condition.Not {
			ret = append(ret, condition)
		}
	}
	return ret
}

func hasNegatedTokenCondition(conditions []Condition) bool {
	for _, condition := range conditions {
		if condition.Token != "" && condition.Not {
			return true
		}
	}
	return false
}

func (h *Handler) confirmLocks(r *http.Request, src, dst string) (release func(), status int, err error) {
	hdr := r.Header.Get("If")
	if hdr == "" {
		now, srcToken, dstToken := time.Now(), "", ""
		if src != "" {
			srcToken, status, err = h.lock(now, src)
			if err != nil {
				return nil, status, err
			}
		}
		if dst != "" {
			dstToken, status, err = h.lock(now, dst)
			if err != nil {
				if srcToken != "" {
					h.LockSystem.Unlock(now, srcToken)
				}
				return nil, status, err
			}
		}
		return func() {
			if dstToken != "" {
				h.LockSystem.Unlock(now, dstToken)
			}
			if srcToken != "" {
				h.LockSystem.Unlock(now, srcToken)
			}
		}, 0, nil
	}

	ih, ok := parseIfHeader(hdr)
	if !ok {
		return nil, http.StatusBadRequest, errInvalidIfHeader
	}
	ctx := r.Context()
	user, _ := ctx.Value(conf.UserKey).(*model.User)
	etagMismatch, hasNegatedToken := false, false
	for _, l := range ih.lists {
		lsrc := l.resourceTag
		if lsrc == "" {
			lsrc = src
		} else {
			u, err := url.Parse(lsrc)
			if err != nil {
				continue
			}
			if u.Host != r.Host {
				continue
			}
			lsrc, status, err = h.stripPrefix(u.Path)
			if err != nil {
				return nil, status, err
			}
			if user != nil {
				lsrc, err = user.JoinPath(lsrc)
				if err != nil {
					return nil, http.StatusForbidden, err
				}
			}
		}
		matches, err := ifETagConditionsMatch(ctx, h.LockSystem, lsrc, l.conditions)
		if err != nil {
			return nil, http.StatusInternalServerError, err
		}
		if !matches {
			etagMismatch = true
			continue
		}
		hasNegatedToken = hasNegatedToken || hasNegatedTokenCondition(l.conditions)
		release, err = h.LockSystem.Confirm(time.Now(), lsrc, dst, positiveTokenConditions(l.conditions)...)
		if err == ErrConfirmationFailed {
			continue
		}
		if err != nil {
			return nil, http.StatusInternalServerError, err
		}
		return release, 0, nil
	}
	if etagMismatch || !hasNegatedToken {
		return nil, http.StatusPreconditionFailed, ErrLocked
	}

	// Litmus expects a corrupt token paired with Not <DAV:no-lock> on an
	// actively locked resource to report the lock conflict.
	now := time.Now()
	for _, name := range []string{src, dst} {
		if name == "" {
			continue
		}
		token, lockStatus, lockErr := h.lock(now, name)
		if lockErr == ErrLocked {
			return nil, lockStatus, lockErr
		}
		if lockErr != nil {
			return nil, lockStatus, lockErr
		}
		if unlockErr := h.LockSystem.Unlock(now, token); unlockErr != nil {
			return nil, http.StatusInternalServerError, unlockErr
		}
	}
	return nil, http.StatusPreconditionFailed, ErrLocked
}

func (h *Handler) writebackPutLockRelease(key string, lease *writebackPutLockLease) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			h.writebackPutLockMu.Lock()
			defer h.writebackPutLockMu.Unlock()
			current := h.writebackPutLocks[key]
			if current != lease || lease.refs <= 0 {
				return
			}
			lease.refs--
			if lease.refs == 0 {
				// Keep the registry mutex held until the underlying temporary
				// WebDAV lock is released. A same-path retry therefore either
				// joins this lease or acquires the next lease; it cannot fall
				// into the tiny gap that used to return a spurious 423.
				lease.release()
				delete(h.writebackPutLocks, key)
			}
		})
	}
}

// confirmWritebackPutLocks preserves the normal WebDAV temporary lock against
// DELETE/MOVE/LOCK while allowing overlapping unconditional PUTs for the exact
// same path to share that lock. Synology Cloud Sync can retry a long upload
// before the first request finishes; treating that retry as a second temporary
// lock turns a recoverable retry into 423 Locked.
//
// Requests carrying an explicit If header retain the standard WebDAV lock
// confirmation path and are never joined implicitly.
func (h *Handler) confirmWritebackPutLocks(r *http.Request, src string) (release func(), status int, err error) {
	if r.Header.Get("If") != "" {
		return h.confirmLocks(r, src, "")
	}

	key := slashClean(src)
	h.writebackPutLockMu.Lock()
	if h.writebackPutLocks == nil {
		h.writebackPutLocks = make(map[string]*writebackPutLockLease)
	}
	if lease := h.writebackPutLocks[key]; lease != nil {
		lease.refs++
		h.writebackPutLockMu.Unlock()
		return h.writebackPutLockRelease(key, lease), 0, nil
	}

	// Serialize lease creation with the registry mutex. Otherwise two first
	// arrivals can both observe no lease: one acquires the LockSystem token and
	// the other receives 423 before the winner has published the shared lease.
	underlyingRelease, status, err := h.confirmLocks(r, src, "")
	if err != nil {
		h.writebackPutLockMu.Unlock()
		return nil, status, err
	}
	lease := &writebackPutLockLease{refs: 1, release: underlyingRelease}
	h.writebackPutLocks[key] = lease
	h.writebackPutLockMu.Unlock()
	return h.writebackPutLockRelease(key, lease), 0, nil
}

func (h *Handler) handleOptions(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	allow := "OPTIONS, LOCK, PUT, MKCOL"
	var fi model.Obj
	var found, inventoryActive bool
	var wbErr error
	if writeback.Enabled() {
		fi, found, inventoryActive, wbErr = writeback.ReconciliationViewObject(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
	}
	deleted := inventoryActive && !found
	if inventoryActive {
		if deleted {
			fi = nil
			err = errs.ObjectNotFound
		}
	} else {
		fi, found, deleted, wbErr = writeback.Canonical(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		if !found {
			fi, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
		} else if deleted {
			fi = nil
			err = errs.ObjectNotFound
		}
	}
	if err == nil && fi != nil {
		if fi.IsDir() {
			allow = "OPTIONS, LOCK, DELETE, PROPPATCH, COPY, MOVE, UNLOCK, PROPFIND"
		} else {
			allow = "OPTIONS, LOCK, GET, HEAD, POST, DELETE, PROPPATCH, COPY, MOVE, UNLOCK, PROPFIND, PUT"
		}
	}
	w.Header().Set("Allow", allow)
	w.Header().Set("DAV", "1, 2")
	w.Header().Set("MS-Author-Via", "DAV")
	return 0, nil
}

func (h *Handler) handleGetHeadPost(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	// TODO: check locks for read-only access??
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	password, _ := ctx.Value(conf.MetaPassKey).(string)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !common.CanAccess(user, meta, reqPath, password) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	var fi model.Obj
	var found, inventoryActive bool
	var wbErr error
	if writeback.Enabled() {
		fi, found, inventoryActive, wbErr = writeback.ReconciliationViewObject(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
	}
	deleted := inventoryActive && !found
	if inventoryActive {
		if deleted {
			return http.StatusNotFound, errs.ObjectNotFound
		}
		if fi.IsDir() {
			if r.Method == http.MethodHead {
				w.Header().Set("Content-Type", "httpd/unix-directory")
				w.Header().Set("Content-Length", "0")
				return http.StatusOK, nil
			}
			return http.StatusMethodNotAllowed, nil
		}
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.FormatInt(fi.GetSize(), 10))
			w.Header().Set("Last-Modified", fi.ModTime().UTC().Format(http.TimeFormat))
			return http.StatusOK, nil
		}
		w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
		return http.StatusServiceUnavailable, nil
	}
	fi, found, deleted, wbErr = writeback.Canonical(reqPath)
	if wbErr != nil {
		return http.StatusInternalServerError, wbErr
	}
	if deleted {
		return http.StatusNotFound, errs.ObjectNotFound
	}
	if !found {
		fi, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
		if err != nil {
			if errs.IsNotFoundError(err) {
				return http.StatusNotFound, err
			}
			return http.StatusInternalServerError, err
		}
		}
	}
	if fi.IsDir() {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Type", "httpd/unix-directory")
			w.Header().Set("Content-Length", "0")
			return http.StatusOK, nil
		}
		return http.StatusMethodNotAllowed, nil
	}
	var canonicalRow *model.WebDAVWritebackObject
	if writeback.Enabled() && found {
		localFile, row, localErr := writeback.OpenLocal(reqPath)
		if localErr != nil {
			return http.StatusInternalServerError, localErr
		}
		canonicalRow = row
		if row != nil {
			w.Header().Set("ETag", row.ETag)
			w.Header().Set("Last-Modified", row.ModTime.UTC().Format(http.TimeFormat))
			if row.MimeType != "" {
				w.Header().Set("Content-Type", row.MimeType)
			}
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				if status := canonicalReadPreconditionStatus(r, row.ETag, row.ModTime); status != 0 {
					return status, nil
				}
				r = canonicalReadRequest(r, row.ETag, row.ModTime)
				if row.Size >= 0 && r.Header.Get("Range") == "" {
					w.Header().Set("Content-Length", strconv.FormatInt(row.Size, 10))
				}
			}
		}
		if localFile != nil {
			defer localFile.Close()
			http.ServeContent(w, r, row.Name, row.ModTime, localFile)
			return 0, nil
		}
		if row != nil && row.State == writeback.StateLockNull && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
			return 0, nil
		}
	}
	// Let ServeContent determine the Content-Type header.
	storage, _ := fs.GetStorage(reqPath, &fs.GetStoragesArgs{})
	if !found && storage.GetStorage().Webdav302() {
		link, _, err := fs.Link(ctx, reqPath, model.LinkArgs{IP: utils.ClientIP(r), Header: r.Header, Redirect: true})
		if err != nil {
			return http.StatusInternalServerError, err
		}
		defer link.Close()
		http.Redirect(w, r, link.URL, http.StatusFound)
		return 0, nil
	}

	if !found && storage.GetStorage().WebdavProxyURL() {
		if url := common.GenerateDownProxyURL(storage.GetStorage(), reqPath); url != "" {
			w.Header().Set("Cache-Control", "max-age=0, no-cache, no-store, must-revalidate")
			http.Redirect(w, r, url, http.StatusFound)
			return 0, nil
		}
	}

	link, _, err := fs.Link(ctx, reqPath, model.LinkArgs{Header: r.Header})
	if err != nil {
		return http.StatusInternalServerError, err
	}
	defer link.Close()

	if storage.GetStorage().ProxyRange || canonicalRow != nil {
		link = common.ProxyRange(ctx, link, fi.GetSize())
	}
	err = common.Proxy(w, r, link, fi)
	if err != nil {
		if statusCode, ok := errs.UnwrapOrSelf(err).(net.HttpStatusCodeError); ok {
			return int(statusCode), err
		}
		return http.StatusInternalServerError, fmt.Errorf("webdav proxy error: %+v", err)
	}
	return 0, nil
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	if !user.CanRemove() {
		return http.StatusForbidden, nil
	}
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	release, status, err := h.confirmLocks(r, reqPath, "")
	if err != nil {
		return status, err
	}
	defer release()
	if writeback.Enabled() {
		if blocked, blockErr := providerOperationPathBlocked(w, reqPath); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		if blocked, blockErr := receivePathBlocked(w, reqPath, true); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		handled, wbErr := writeback.DeleteTree(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		if handled {
			return http.StatusNoContent, nil
		}
	}

	// "godoc os RemoveAll" says that "If the path does not exist, RemoveAll
	// returns nil (no error)." WebDAV semantics are that it should return a
	// "404 Not Found". We therefore have to Stat before we RemoveAll.
	parentPath := path.Dir(reqPath)
	if _, err := fs.List(ctx, parentPath, &fs.ListArgs{Refresh: true, NoLog: true}); err != nil {
		if errs.IsNotFoundError(err) {
			return http.StatusNotFound, err
		}
		return http.StatusMethodNotAllowed, err
	}
	providerObj, err := fs.Get(ctx, reqPath, &fs.GetArgs{})
	if err != nil {
		if errs.IsNotFoundError(err) {
			return http.StatusNotFound, err
		}
		return http.StatusMethodNotAllowed, err
	}
	parentMeta, err := op.GetNearestMeta(parentPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !common.CanWrite(user, parentMeta, parentPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	if writeback.Enabled() {
		// Provider-only objects need a canonical tombstone so an eventually
		// consistent provider cannot make the deleted name reappear.
		handled, wbErr := writeback.StageProviderDelete(ctx, reqPath, providerObj)
		if errors.Is(wbErr, writeback.ErrCanonicalChanged) {
			w.Header().Set("Retry-After", "2")
			return http.StatusServiceUnavailable, wbErr
		}
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		if !handled {
			return http.StatusInternalServerError, errors.New("failed to stage WebDAV delete tombstone")
		}
		return http.StatusNoContent, nil
	}
	removeErr, transactionErr := removeResourceWithDeadProps(ctx, reqPath, func() error {
		return fs.Remove(ctx, reqPath)
	})
	if removeErr != nil {
		return http.StatusMethodNotAllowed, removeErr
	}
	if transactionErr != nil {
		return http.StatusInternalServerError, transactionErr
	}
	return http.StatusNoContent, nil
}

func (h *Handler) handlePut(w http.ResponseWriter, r *http.Request) (status int, err error) {
	drainBody := true
	defer func() {
		if drainBody {
			if n, _ := io.ReadFull(r.Body, []byte{0}); n == 1 {
				_, _ = utils.CopyWithBuffer(io.Discard, r.Body)
			}
		}
		_ = r.Body.Close()
	}()
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	if reqPath == "" {
		return http.StatusMethodNotAllowed, nil
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	var release func()
	if writeback.Enabled() {
		release, status, err = h.confirmWritebackPutLocks(r, reqPath)
	} else {
		release, status, err = h.confirmLocks(r, reqPath, "")
	}
	if err != nil {
		return status, err
	}
	defer release()
	if writeback.Enabled() {
		if blocked, blockErr := providerOperationPathBlocked(w, reqPath); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
	}
	size := r.ContentLength
	if size < 0 {
		sizeStr := r.Header.Get("X-File-Size")
		if sizeStr != "" {
			size, err = strconv.ParseInt(sizeStr, 10, 64)
			if err != nil {
				return http.StatusBadRequest, err
			}
		}
	}
	obj := model.Object{
		Name:     path.Base(reqPath),
		Size:     size,
		Modified: h.getModTime(r),
		Ctime:    h.getCreateTime(r),
	}
	// Check if system file should be ignored
	if setting.GetBool(conf.IgnoreSystemFiles) && utils.IsSystemFile(obj.Name) {
		return http.StatusForbidden, errs.IgnoredSystemFile
	}
	parentPath := path.Dir(reqPath)
	parent, err := fs.Get(ctx, parentPath, &fs.GetArgs{})
	if err != nil {
		if errs.IsNotFoundError(err) {
			return http.StatusConflict, err
		}
		return http.StatusInternalServerError, err
	}
	if !parent.IsDir() {
		return http.StatusConflict, errs.NotFolder
	}
	parentMeta, err := op.GetNearestMeta(parentPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !user.CanWriteContent() && !common.CanWriteContentBypassUserPerms(parentMeta, parentPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	if !common.CanWrite(user, parentMeta, parentPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	mimeType := r.Header.Get("Content-Type")
	if mimeType == "" {
		mimeType = utils.GetMimeType(reqPath)
	}
	writebackModTime := h.getWritebackHeaderTime(r, "X-OC-Mtime")
	writebackCreateTime := h.getWritebackHeaderTime(r, "X-OC-Ctime")
	created, inventoryHandled := false, false
	var inventoryErr error
	if writeback.Enabled() {
		created, inventoryHandled, inventoryErr = writeback.CaptureReconciliationPut(
			ctx, reqPath, r.Body, size, writebackModTime, writebackCreateTime, mimeType,
		)
	}
	if inventoryHandled {
		if inventoryErr != nil {
			drainBody = false
			r.Close = true
			if errors.Is(inventoryErr, writeback.ErrReconciliationPathConflict) {
				return http.StatusConflict, inventoryErr
			}
			if errors.Is(inventoryErr, writeback.ErrReconciliationNotCollecting) || errors.Is(inventoryErr, writeback.ErrRebuildInProgress) {
				w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
				return http.StatusServiceUnavailable, inventoryErr
			}
			return http.StatusInternalServerError, inventoryErr
		}
		if created {
			return http.StatusCreated, nil
		}
		return http.StatusNoContent, nil
	}
	if inventoryErr != nil {
		drainBody = false
		r.Close = true
		return http.StatusInternalServerError, inventoryErr
	}
	var canonicalTarget writeback.CanonicalSnapshot
	if writeback.Enabled() {
		canonical, wbErr := writeback.CanonicalBatch(parentPath, reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		parent := canonical[parentPath]
		if parent.Found && (parent.Deleted || parent.Object == nil || !parent.Object.IsDir()) {
			return http.StatusConflict, errs.ObjectNotFound
		}
		canonicalTarget = canonical[reqPath]
	}

	// Cloud Sync normally relies on the immediate PROPFIND result, but WebDAV
	// clients may also use entity-tag preconditions while retrying an upload.
	// Only resolve the current provider object when a condition header exists;
	// ordinary Cloud Sync PUTs stay independent of slow/eventually-consistent
	// provider lookups.
	ifMatch := r.Header.Get("If-Match")
	ifNoneMatch := r.Header.Get("If-None-Match")
	ifUnmodifiedSince := r.Header.Get("If-Unmodified-Since")
	if ifMatch != "" || ifNoneMatch != "" || ifUnmodifiedSince != "" {
		var current model.Obj
		exists := false
		if canonicalTarget.Found {
			current = canonicalTarget.Object
			exists = !canonicalTarget.Deleted && current != nil
		} else {
			current, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
			if err == nil {
				exists = true
			} else if errs.IsObjectNotFound(err) {
				err = nil
				current = nil
			} else {
				return http.StatusInternalServerError, err
			}
		}
		etag := ""
		modTime := time.Time{}
		if exists {
			modTime = current.ModTime()
			if ifMatch != "" || ifNoneMatch != "" {
				etag, err = findETag(ctx, h.LockSystem, reqPath, current)
				if err != nil {
					return http.StatusInternalServerError, err
				}
			}
		}
		if putPreconditionFailed(ifMatch, ifNoneMatch, ifUnmodifiedSince, exists, etag, modTime) {
			return http.StatusPreconditionFailed, nil
		}
	}

	if writeback.Enabled() &&
		canonicalTarget.Found &&
		!canonicalTarget.Deleted &&
		canonicalTarget.Object != nil &&
		canonicalTarget.Object.IsDir() {
		return http.StatusMethodNotAllowed, nil
	}

	if writeback.Enabled() {
		// Only explicitly supplied client timestamps may mutate an existing
		// canonical generation. The legacy WebDAV helpers intentionally fall
		// back to time.Now()/mtime for synchronous uploads, which would make a
		// header-less Cloud Sync retry look like a metadata change.
		row, created, wbErr := writeback.Commit(ctx, reqPath, r.Body, size, writebackModTime, writebackCreateTime, mimeType)
		if wbErr != nil {
			if errors.Is(wbErr, writeback.ErrReceiveInProgress) || errors.Is(wbErr, writeback.ErrRebuildInProgress) {
				drainBody = false
				r.Close = true
				w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
				return http.StatusServiceUnavailable, wbErr
			}
			if errors.Is(wbErr, writeback.ErrSpoolCapacity) {
				drainBody = false
				r.Close = true
				w.Header().Set("Retry-After", strconv.Itoa(writeback.SpoolAdmissionRetrySeconds()))
				return StatusInsufficientStorage, wbErr
			}
			return http.StatusInternalServerError, wbErr
		}
		w.Header().Set("Etag", row.ETag)
		w.Header().Set("Last-Modified", row.ModTime.UTC().Format(http.TimeFormat))
		if !writebackModTime.IsZero() {
			w.Header().Set("X-OC-MTime", "accepted")
		}
		if created {
			return http.StatusCreated, nil
		}
		return http.StatusNoContent, nil
	}
	fi, err := fs.Get(ctx, reqPath, &fs.GetArgs{})
	exists := err == nil
	if err != nil && !errs.IsObjectNotFound(err) {
		if errs.IsNotFoundError(err) {
			return http.StatusNotFound, err
		}
		return http.StatusInternalServerError, err
	}
	var modTime time.Time
	if exists {
		if fi.IsDir() {
			return http.StatusMethodNotAllowed, nil
		}
		etag, err := findETag(ctx, h.LockSystem, reqPath, fi)
		if err != nil {
			return http.StatusInternalServerError, err
		}
		w.Header().Set("Etag", etag)
		modTime = fi.ModTime()
	}
	if done, _ := net.CheckPreconditions(w, r, modTime, exists); done {
		return 0, nil
	}
	w.Header().Del("Etag")
	fsStream := &stream.FileStream{
		Obj:      &obj,
		Reader:   r.Body,
		Mimetype: mimeType,
	}
	err = fs.PutDirectly(ctx, path.Dir(reqPath), fsStream)
	if errs.IsNotFoundError(err) {
		return http.StatusNotFound, err
	}

	if err != nil {
		if errors.Is(err, errs.PermissionDenied) {
			return http.StatusForbidden, err
		}
		if errors.Is(err, errs.UploadNotSupported) || errs.IsNotImplementError(err) || errs.IsNotSupportError(err) {
			return http.StatusMethodNotAllowed, err
		}
		return http.StatusInternalServerError, err
	}
	fi, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
	if err != nil {
		return http.StatusInternalServerError, err
	}
	etag, err := findETag(ctx, h.LockSystem, reqPath, fi)
	if err != nil {
		return http.StatusInternalServerError, err
	}
	w.Header().Set("Etag", etag)
	if exists {
		w.WriteHeader(http.StatusNoContent)
	} else {
		w.WriteHeader(http.StatusCreated)
	}
	return 0, nil
}

func (h *Handler) handleMkcol(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	release, status, err := h.confirmLocks(r, reqPath, "")
	if err != nil {
		return status, err
	}
	defer release()
	if writeback.Enabled() {
		if blocked, blockErr := providerOperationPathBlocked(w, reqPath); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		if blocked, blockErr := receivePathBlocked(w, reqPath, false); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
	}
	if r.ContentLength > 0 {
		return http.StatusUnsupportedMediaType, nil
	}
	if writeback.Enabled() {
		parentPath := path.Dir(reqPath)
		parentObj, parentFound, inventoryActive, inventoryErr := writeback.ReconciliationViewObject(parentPath)
		if inventoryErr != nil {
			return http.StatusInternalServerError, inventoryErr
		}
		if inventoryActive {
			if !parentFound || parentObj == nil || !parentObj.IsDir() {
				return http.StatusConflict, errs.ObjectNotFound
			}
			if _, exists, _, viewErr := writeback.ReconciliationViewObject(reqPath); viewErr != nil {
				return http.StatusInternalServerError, viewErr
			} else if exists {
				return http.StatusMethodNotAllowed, nil
			}
			parentMeta, metaErr := op.GetNearestMeta(parentPath)
			if metaErr != nil && !errors.Is(errors.Cause(metaErr), errs.MetaNotFound) {
				return http.StatusInternalServerError, metaErr
			}
			if !user.CanWriteContent() && !common.CanWriteContentBypassUserPerms(parentMeta, parentPath) {
				return http.StatusForbidden, errs.PermissionDenied
			}
			if !common.CanWrite(user, parentMeta, parentPath) {
				return http.StatusForbidden, errs.PermissionDenied
			}
			created, handled, recordErr := writeback.RecordReconciliationDirectory(ctx, reqPath, time.Now())
			if handled {
				if recordErr != nil {
					if errors.Is(recordErr, writeback.ErrReconciliationNotCollecting) || errors.Is(recordErr, writeback.ErrRebuildInProgress) {
						w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
						return http.StatusServiceUnavailable, recordErr
					}
					if errors.Is(recordErr, writeback.ErrReconciliationPathConflict) {
						return http.StatusConflict, recordErr
					}
					return http.StatusInternalServerError, recordErr
				}
				if created {
					return http.StatusCreated, nil
				}
				return http.StatusMethodNotAllowed, nil
			}
		}
	}

	// RFC 4918 9.3.1: MKCOL can only create an unmapped URL. In write-back
	// mode the canonical shadow is authoritative while the provider catches up.
	if writeback.Enabled() {
		parentPath := path.Dir(reqPath)
		canonical, wbErr := writeback.CanonicalBatch(reqPath, parentPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		target := canonical[reqPath]
		if target.Found && !target.Deleted && target.Object != nil {
			return http.StatusMethodNotAllowed, nil
		}
		if !target.Found {
			if _, getErr := fs.Get(ctx, reqPath, &fs.GetArgs{}); getErr == nil {
				return http.StatusMethodNotAllowed, nil
			} else if !errs.IsObjectNotFound(getErr) {
				return http.StatusMethodNotAllowed, getErr
			}
		}

		parentOK := false
		parent := canonical[parentPath]
		if parent.Found && !parent.Deleted && parent.Object != nil {
			parentOK = parent.Object.IsDir()
		} else if !parent.Found {
			parentObj, getErr := fs.Get(ctx, parentPath, &fs.GetArgs{})
			if getErr == nil {
				parentOK = parentObj.IsDir()
			} else if !errs.IsObjectNotFound(getErr) {
				return http.StatusMethodNotAllowed, getErr
			}
		}
		if !parentOK {
			return http.StatusConflict, errs.ObjectNotFound
		}

		parentMeta, metaErr := op.GetNearestMeta(parentPath)
		if metaErr != nil && !errors.Is(errors.Cause(metaErr), errs.MetaNotFound) {
			return http.StatusInternalServerError, metaErr
		}
		if !user.CanWriteContent() && !common.CanWriteContentBypassUserPerms(parentMeta, parentPath) {
			return http.StatusForbidden, errs.PermissionDenied
		}
		if !common.CanWrite(user, parentMeta, parentPath) {
			return http.StatusForbidden, errs.PermissionDenied
		}
		_, _, wbErr = writeback.CommitDir(ctx, reqPath, time.Now(), time.Now())
		if errors.Is(wbErr, writeback.ErrDestinationExists) {
			return http.StatusMethodNotAllowed, wbErr
		}
		if errors.Is(wbErr, writeback.ErrRebuildInProgress) {
			w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
			return http.StatusServiceUnavailable, wbErr
		}
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		return http.StatusCreated, nil
	}

	// Standard synchronous OpenList WebDAV behavior when write-back is disabled.
	if _, err := fs.Get(ctx, reqPath, &fs.GetArgs{}); err == nil {
		return http.StatusMethodNotAllowed, err
	} else if !errs.IsNotFoundError(err) {
		return http.StatusInternalServerError, err
	}
	parentPath := path.Dir(reqPath)
	parent, err := fs.Get(ctx, parentPath, &fs.GetArgs{})
	if err != nil {
		if errs.IsNotFoundError(err) {
			return http.StatusConflict, err
		}
		return http.StatusInternalServerError, err
	}
	if !parent.IsDir() {
		return http.StatusConflict, errs.NotFolder
	}
	parentMeta, err := op.GetNearestMeta(parentPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !user.CanWriteContent() && !common.CanWriteContentBypassUserPerms(parentMeta, parentPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	if !common.CanWrite(user, parentMeta, parentPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	if err := fs.MakeDir(ctx, reqPath); err != nil {
		if os.IsNotExist(err) {
			return http.StatusConflict, err
		}
		return http.StatusMethodNotAllowed, err
	}
	return http.StatusCreated, nil
}

func receivePathBlocked(w http.ResponseWriter, p string, recursive bool) (bool, error) {
	var (
		busy bool
		err  error
	)
	if recursive {
		busy, err = writeback.ReceivingTree(p)
	} else {
		busy, err = writeback.Receiving(p)
	}
	if err != nil {
		return false, err
	}
	if !busy {
		return false, nil
	}
	w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
	return true, nil
}

func providerOperationPathBlocked(w http.ResponseWriter, p string) (bool, error) {
	conflict, err := writeback.ProviderOperationPathConflict(p)
	if err != nil {
		return false, err
	}
	if conflict == nil {
		return false, nil
	}
	w.Header().Set("Retry-After", "2")
	return true, nil
}

func providerOperationCopyMoveBlocked(w http.ResponseWriter, method, src, dst string, depth int) (bool, error) {
	conflict, err := writeback.ProviderOperationConflict(method, src, dst, depth)
	if err != nil {
		return false, err
	}
	if conflict == nil {
		return false, nil
	}
	w.Header().Set("Retry-After", "2")
	return true, nil
}

func copyMoveProviderSucceeded(status int) bool {
	return status == http.StatusCreated || status == http.StatusNoContent
}

type providerIntentDisposition uint8

const (
	providerIntentKeep providerIntentDisposition = iota
	providerIntentRetire
	providerIntentFailed
	providerIntentApplied
)

func providerOperationDisposition(method string, mutationStarted bool, status int) providerIntentDisposition {
	if copyMoveProviderSucceeded(status) {
		return providerIntentApplied
	}
	if !mutationStarted {
		return providerIntentRetire
	}
	if strings.EqualFold(method, writeback.ProviderOperationCopy) {
		return providerIntentFailed
	}
	return providerIntentKeep
}

func retryMetadataReconciliation(ctx context.Context, fn func() error) error {
	var lastErr error
	for attempt, delay := range []time.Duration{0, 50 * time.Millisecond, 200 * time.Millisecond} {
		if attempt > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err := fn(); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	return lastErr
}

func providerOperationResponseStatus(op *model.WebDAVProviderOperation) int {
	if op != nil && op.DestinationExisted {
		return http.StatusNoContent
	}
	return http.StatusCreated
}

func recoverProviderCopyMove(ctx context.Context, method, src, dst string, depth int, currentSource model.Obj) (status int, handled bool, err error) {
	op, err := writeback.GetProviderOperation(method, src, dst, depth)
	if err != nil || op == nil {
		return 0, false, err
	}
	sourceChanged := currentSource != nil && !writeback.ProviderOperationSourceMatches(op, currentSource)

	if applied, appliedErr := writeback.ProviderOperationMetadataApplied(op); appliedErr != nil {
		return http.StatusServiceUnavailable, true, appliedErr
	} else if applied {
		_ = writeback.FinishProviderOperation(op.ID)
		if sourceChanged {
			return 0, false, nil
		}
		return providerOperationResponseStatus(op), true, nil
	}

	// PREPARED is durable proof that this process never reached the provider
	// mutation call. It is safe to retire immediately and start the request.
	if op.State == writeback.ProviderOperationPrepared {
		if finishErr := writeback.FinishProviderOperation(op.ID); finishErr != nil {
			return http.StatusServiceUnavailable, true, finishErr
		}
		return 0, false, nil
	}

	recovery, _, recoveryErr := writeback.RecoverProviderOperation(ctx, op)
	confirmed, observeErr := writeback.ObserveProviderOperationRecovery(op, recovery, recoveryErr)
	if observeErr != nil {
		return http.StatusServiceUnavailable, true, observeErr
	}
	if recoveryErr != nil || recovery == writeback.ProviderOperationInconclusive {
		return http.StatusServiceUnavailable, true, recoveryErr
	}
	if recovery == writeback.ProviderOperationNotApplied {
		if !confirmed {
			return http.StatusServiceUnavailable, true, nil
		}
		if op.State == writeback.ProviderOperationFailed && strings.EqualFold(method, writeback.ProviderOperationCopy) {
			cleaned, cleanupErr := writeback.CleanupFailedProviderCopy(ctx, op)
			if cleanupErr != nil || !cleaned {
				return http.StatusServiceUnavailable, true, cleanupErr
			}
		}
		if finishErr := writeback.FinishProviderOperation(op.ID); finishErr != nil {
			return http.StatusServiceUnavailable, true, finishErr
		}
		return 0, false, nil
	}

	if reconcileErr := retryMetadataReconciliation(ctx, func() error {
		return writeback.ReconcileProviderOperationMetadata(op)
	}); reconcileErr != nil {
		return http.StatusServiceUnavailable, true, reconcileErr
	}
	if finishErr := writeback.FinishProviderOperation(op.ID); finishErr != nil {
		log.Warnf("provider %s metadata reconciled but intent cleanup failed for %s -> %s: %v", method, src, dst, finishErr)
	}
	if sourceChanged {
		// The old intent is now safely converged; continue this request against
		// the newer source instead of consuming it as the old retry.
		return 0, false, nil
	}
	if strings.EqualFold(method, writeback.ProviderOperationMove) {
		if recreated, recreateErr := writeback.ProviderOperationSourceRecreated(ctx, op); recreateErr == nil && recreated {
			return 0, false, nil
		}
	}
	return providerOperationResponseStatus(op), true, nil
}

func prepareProviderOperation(ctx context.Context, method, src, dst string, depth int, source model.Obj, overwrite, destinationExisted bool) (*model.WebDAVProviderOperation, error) {
	op, err := writeback.PrepareProviderOperation(ctx, method, src, dst, depth, source, overwrite, destinationExisted)
	if err != nil {
		return nil, err
	}
	if op == nil {
		return nil, nil
	}
	if err := writeback.MarkProviderOperationStarted(op.ID); err != nil {
		return nil, err
	}
	op.State = writeback.ProviderOperationStarted
	return op, nil
}

func (h *Handler) handleCopyMove(w http.ResponseWriter, r *http.Request) (status int, err error) {
	hdr := r.Header.Get("Destination")
	if hdr == "" {
		return http.StatusBadRequest, errInvalidDestination
	}
	u, err := url.Parse(hdr)
	if err != nil {
		return http.StatusBadRequest, errInvalidDestination
	}
	if u.Host != "" && u.Host != r.Host {
		return http.StatusBadGateway, errInvalidDestination
	}

	src, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	dst, status, err := h.stripPrefix(u.Path)
	if err != nil {
		return status, err
	}
	if dst == "" {
		return http.StatusBadGateway, errInvalidDestination
	}
	if dst == src {
		return http.StatusForbidden, errDestinationEqualsSource
	}

	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	src, err = user.JoinPath(src)
	if err != nil {
		return http.StatusForbidden, err
	}
	dst, err = user.JoinPath(dst)
	if err != nil {
		return http.StatusForbidden, err
	}
	if writeback.Enabled() {
		for _, target := range []string{src, dst} {
			blocked, blockErr := writeback.ReconciliationBlocksMutation(target)
			if blockErr != nil {
				return http.StatusInternalServerError, blockErr
			}
			if blocked {
				w.Header().Set("Retry-After", strconv.Itoa(writeback.ReceiveRetrySeconds()))
				return http.StatusServiceUnavailable, nil
			}
		}
	}

	if r.Method == "COPY" {
		release, status, err := h.confirmLocks(r, "", dst)
		if err != nil {
			return status, err
		}
		defer release()

		if writeback.Enabled() {
			if blocked, blockErr := receivePathBlocked(w, src, true); blockErr != nil {
				return http.StatusInternalServerError, blockErr
			} else if blocked {
				return http.StatusServiceUnavailable, nil
			}
			if blocked, blockErr := receivePathBlocked(w, dst, true); blockErr != nil {
				return http.StatusInternalServerError, blockErr
			} else if blocked {
				return http.StatusServiceUnavailable, nil
			}
		}

		depth := infiniteDepth
		if hdr := r.Header.Get("Depth"); hdr != "" {
			depth = parseDepth(hdr)
			if depth != 0 && depth != infiniteDepth {
				return http.StatusBadRequest, errInvalidDepth
			}
		}
		overwrite := r.Header.Get("Overwrite") != "F"
		dstExisted := false
		dstTracked := false
		var sourceRoot model.Obj
		if writeback.Enabled() {
			sourceRoot, err = resourceObject(ctx, src)
			if err != nil {
				if errs.IsObjectNotFound(err) {
					return http.StatusNotFound, err
				}
				return http.StatusInternalServerError, err
			}
			recoveredStatus, recovered, recoveryErr := recoverProviderCopyMove(ctx, writeback.ProviderOperationCopy, src, dst, depth, sourceRoot)
			if recovered {
				if recoveredStatus == http.StatusServiceUnavailable {
					w.Header().Set("Retry-After", "2")
				}
				return recoveredStatus, recoveryErr
			}
			if blocked, blockErr := providerOperationCopyMoveBlocked(w, writeback.ProviderOperationCopy, src, dst, depth); blockErr != nil {
				return http.StatusInternalServerError, blockErr
			} else if blocked {
				return http.StatusServiceUnavailable, nil
			}
			dstExisted, err = resourceExists(ctx, dst)
			if err != nil {
				return http.StatusInternalServerError, err
			}
			if dstExisted && !overwrite {
				return http.StatusPreconditionFailed, nil
			}
			_, dstTracked, _, err = writeback.Canonical(dst)
			if err != nil {
				return http.StatusInternalServerError, err
			}
			if !dstExisted || dstTracked {
				handled, overwritten, wbErr := writeback.CopyPending(src, dst, overwrite, depth != 0)
				if errors.Is(wbErr, writeback.ErrDestinationExists) {
					return http.StatusPreconditionFailed, wbErr
				}
				if wbErr != nil {
					return http.StatusInternalServerError, wbErr
				}
				if handled {
					_ = writeback.DiscardProviderOperation(writeback.ProviderOperationCopy, src, dst, depth)
					if dstExisted || overwritten {
						return http.StatusNoContent, nil
					}
					return http.StatusCreated, nil
				}
			}
			_, busy, prepErr := writeback.ProviderOverwriteReady(dst)
			if prepErr != nil {
				return http.StatusInternalServerError, prepErr
			}
			if busy {
				w.Header().Set("Retry-After", "2")
				return http.StatusServiceUnavailable, nil
			}
		}

		var providerOp *model.WebDAVProviderOperation
		if writeback.Enabled() {
			providerOp, err = prepareProviderOperation(ctx, writeback.ProviderOperationCopy, src, dst, depth, sourceRoot, overwrite, dstExisted)
			if err != nil {
				w.Header().Set("Retry-After", "2")
				return http.StatusServiceUnavailable, err
			}
		}
		copyStatus, copyStarted, copyErr := copyFiles(ctx, src, dst, overwrite, depth)
		if writeback.Enabled() && providerOp != nil {
			switch providerOperationDisposition(writeback.ProviderOperationCopy, copyStarted, copyStatus) {
			case providerIntentRetire:
				if finishErr := writeback.FinishProviderOperation(providerOp.ID); finishErr != nil {
					log.Warnf("provider COPY did not start but intent cleanup failed for %s -> %s: %v", src, dst, finishErr)
				}
			case providerIntentFailed:
				if markErr := writeback.MarkProviderOperationFailed(ctx, providerOp, copyErr); markErr != nil {
					log.Warnf("provider COPY started but failure evidence could not be persisted for %s -> %s: %v", src, dst, markErr)
				}
			}
		}
		if copyErr == nil && writeback.Enabled() && copyMoveProviderSucceeded(copyStatus) {
			if providerOp != nil {
				if markErr := writeback.MarkProviderOperationApplied(providerOp.ID); markErr != nil {
					log.Warnf("provider COPY succeeded but intent apply marker failed for %s -> %s: %v", src, dst, markErr)
				} else {
					providerOp.State = writeback.ProviderOperationApplied
				}
			}
			if wbErr := retryMetadataReconciliation(ctx, func() error {
				return writeback.CopyTreeMetadata(src, dst, sourceRoot)
			}); wbErr != nil {
				w.Header().Set("Retry-After", "2")
				return http.StatusServiceUnavailable, wbErr
			}
			writeback.InvalidateProviderSnapshots(path.Dir(dst), dst)
			if providerOp != nil {
				if finishErr := writeback.FinishProviderOperation(providerOp.ID); finishErr != nil {
					log.Warnf("provider COPY metadata reconciled but intent cleanup failed for %s -> %s: %v", src, dst, finishErr)
				}
			}
		}
		if copyStatus == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "2")
		}
		if copyErr == nil && dstExisted && copyStatus == http.StatusCreated {
			copyStatus = http.StatusNoContent
		}
		return copyStatus, copyErr
	}

	release, status, err := h.confirmLocks(r, src, dst)
	if err != nil {
		return status, err
	}
	defer release()

	if writeback.Enabled() {
		if blocked, blockErr := receivePathBlocked(w, src, true); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		if blocked, blockErr := receivePathBlocked(w, dst, true); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
	}

	if hdr := r.Header.Get("Depth"); hdr != "" && parseDepth(hdr) != infiniteDepth {
		return http.StatusBadRequest, errInvalidDepth
	}

	overwrite := r.Header.Get("Overwrite") != "F"
	dstExisted := false
	dstTracked := false
	if writeback.Enabled() {
		recoveredStatus, recovered, recoveryErr := recoverProviderCopyMove(ctx, writeback.ProviderOperationMove, src, dst, -1, nil)
		if recovered {
			if recoveredStatus == http.StatusServiceUnavailable {
				w.Header().Set("Retry-After", "2")
			}
			return recoveredStatus, recoveryErr
		}
		if blocked, blockErr := providerOperationCopyMoveBlocked(w, writeback.ProviderOperationMove, src, dst, -1); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		dstExisted, err = resourceExists(ctx, dst)
		if err != nil {
			return http.StatusInternalServerError, err
		}
		if dstExisted && !overwrite {
			return http.StatusPreconditionFailed, nil
		}
		_, dstTracked, _, err = writeback.Canonical(dst)
		if err != nil {
			return http.StatusInternalServerError, err
		}
		if !dstExisted || dstTracked {
			handled, overwritten, wbErr := writeback.MovePending(src, dst, overwrite)
			if errors.Is(wbErr, writeback.ErrDestinationExists) {
				return http.StatusPreconditionFailed, wbErr
			}
			if wbErr != nil {
				return http.StatusInternalServerError, wbErr
			}
			if handled {
				_ = writeback.DiscardProviderOperation(writeback.ProviderOperationMove, src, dst, -1)
				if dstExisted || overwritten {
					return http.StatusNoContent, nil
				}
				return http.StatusCreated, nil
			}
		}
		_, busy, prepErr := writeback.ProviderOverwriteReady(dst)
		if prepErr != nil {
			return http.StatusInternalServerError, prepErr
		}
		if busy {
			w.Header().Set("Retry-After", "2")
			return http.StatusServiceUnavailable, nil
		}
	}

	var sourceRoot model.Obj
	var providerOp *model.WebDAVProviderOperation
	if writeback.Enabled() {
		sourceRoot, err = resourceObject(ctx, src)
		if err != nil {
			if errs.IsObjectNotFound(err) {
				return http.StatusNotFound, err
			}
			return http.StatusInternalServerError, err
		}
		providerOp, err = prepareProviderOperation(ctx, writeback.ProviderOperationMove, src, dst, -1, sourceRoot, overwrite, dstExisted)
		if err != nil {
			w.Header().Set("Retry-After", "2")
			return http.StatusServiceUnavailable, err
		}
	}
	moveStatus, moveStarted, moveErr := moveFiles(ctx, src, dst, overwrite)
	if writeback.Enabled() && providerOp != nil &&
		providerOperationDisposition(writeback.ProviderOperationMove, moveStarted, moveStatus) == providerIntentRetire {
		if finishErr := writeback.FinishProviderOperation(providerOp.ID); finishErr != nil {
			log.Warnf("provider MOVE did not start but intent cleanup failed for %s -> %s: %v", src, dst, finishErr)
		}
	}
	if moveErr == nil && writeback.Enabled() && copyMoveProviderSucceeded(moveStatus) {
		if providerOp != nil {
			if markErr := writeback.MarkProviderOperationApplied(providerOp.ID); markErr != nil {
				log.Warnf("provider MOVE succeeded but intent apply marker failed for %s -> %s: %v", src, dst, markErr)
			} else {
				providerOp.State = writeback.ProviderOperationApplied
			}
		}
		if wbErr := retryMetadataReconciliation(ctx, func() error {
			return writeback.MoveTreeMetadata(src, dst, sourceRoot)
		}); wbErr != nil {
			w.Header().Set("Retry-After", "2")
			return http.StatusServiceUnavailable, wbErr
		}
		writeback.InvalidateProviderSnapshots(path.Dir(src), path.Dir(dst), src, dst)
		if providerOp != nil {
			if finishErr := writeback.FinishProviderOperation(providerOp.ID); finishErr != nil {
				log.Warnf("provider MOVE metadata reconciled but intent cleanup failed for %s -> %s: %v", src, dst, finishErr)
			}
		}
	}
	if moveStatus == http.StatusServiceUnavailable {
		w.Header().Set("Retry-After", "2")
	}
	if moveErr == nil && dstExisted && moveStatus == http.StatusCreated {
		moveStatus = http.StatusNoContent
	}
	return moveStatus, moveErr
}

func (h *Handler) handleLock(w http.ResponseWriter, r *http.Request) (retStatus int, retErr error) {
	duration, err := parseTimeout(r.Header.Get("Timeout"))
	if err != nil {
		return http.StatusBadRequest, err
	}
	li, status, err := readLockInfo(r.Body)
	if err != nil {
		return status, err
	}

	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	token, ld, now, created := "", LockDetails{}, time.Now(), false
	if li == (lockInfo{}) {
		// An empty lockInfo means to refresh the lock.
		ih, ok := parseIfHeader(r.Header.Get("If"))
		if !ok {
			return http.StatusBadRequest, errInvalidIfHeader
		}
		if len(ih.lists) == 1 && len(ih.lists[0].conditions) == 1 {
			token = ih.lists[0].conditions[0].Token
		}
		if token == "" {
			return http.StatusBadRequest, errInvalidLockToken
		}
		ld, err = h.LockSystem.Refresh(now, token, duration)
		if err != nil {
			if err == ErrNoSuchLock {
				return http.StatusPreconditionFailed, err
			}
			return http.StatusInternalServerError, err
		}
		if writeback.Enabled() {
			_, _, inventoryActive, inventoryErr := writeback.ReconciliationViewObject(ld.Root)
			if inventoryErr != nil {
				return http.StatusInternalServerError, inventoryErr
			}
			if !inventoryActive {
				if err := writeback.RefreshLockNull(ctx, ld.Root, now, duration); err != nil {
					return http.StatusInternalServerError, err
				}
			}
		}

	} else {
		// Section 9.10.3 says that "If no Depth header is submitted on a LOCK request,
		// then the request MUST act as if a "Depth:infinity" had been submitted."
		depth := infiniteDepth
		if hdr := r.Header.Get("Depth"); hdr != "" {
			depth = parseDepth(hdr)
			if depth != 0 && depth != infiniteDepth {
				// Section 9.10.3 says that "Values other than 0 or infinity must not be
				// used with the Depth header on a LOCK method".
				return http.StatusBadRequest, errInvalidDepth
			}
		}
		reqPath, status, err := h.stripPrefix(r.URL.Path)
		if err != nil {
			return status, err
		}
		reqPath, err = user.JoinPath(reqPath)
		if err != nil {
			return http.StatusForbidden, err
		}
		meta, err := op.GetNearestMeta(reqPath)
		if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
			return http.StatusInternalServerError, err
		}
		if !common.CanWrite(user, meta, reqPath) {
			return http.StatusForbidden, errs.PermissionDenied
		}
		createLockNull := false
		if writeback.Enabled() {
			exists, existsErr := resourceExists(ctx, reqPath)
			if existsErr != nil {
				return http.StatusInternalServerError, existsErr
			}
			if !exists {
				parentPath := path.Dir(reqPath)
				if parentPath != reqPath {
					parentObj, parentErr := resourceObject(ctx, parentPath)
					if parentErr != nil {
						if errs.IsObjectNotFound(parentErr) {
							return http.StatusConflict, parentErr
						}
						return http.StatusInternalServerError, parentErr
					}
					if !parentObj.IsDir() {
						return http.StatusConflict, errs.ObjectNotFound
					}
				}
				createLockNull = true
			}
		} else if _, err := fs.Get(ctx, reqPath, &fs.GetArgs{}); err != nil {
			if !errs.IsNotFoundError(err) {
				return http.StatusInternalServerError, err
			}
			created = true
		}
	}
		ld = LockDetails{
			Root:      reqPath,
			Duration:  duration,
			OwnerXML:  li.Owner.InnerXML,
			ZeroDepth: depth == 0,
			Shared:    li.Shared != nil,
		}
		token, err = h.LockSystem.Create(now, ld)
		if err != nil {
			if err == ErrLocked {
				return StatusLocked, err
			}
			return http.StatusInternalServerError, err
		}
		defer func() {
			if retErr != nil {
				h.LockSystem.Unlock(now, token)
			}
		}()
		_, _, inventoryActive, inventoryErr := writeback.ReconciliationViewObject(reqPath)
		if inventoryErr != nil {
			return http.StatusInternalServerError, inventoryErr
		}
		if createLockNull && !inventoryActive {
			_, lockNullCreated, wbErr := writeback.CommitLockNull(ctx, reqPath, now, duration)
			if wbErr != nil {
				return http.StatusInternalServerError, wbErr
			}
			created = lockNullCreated
		}

		// ??? Why create resource here?
		//// Create the resource if it didn't previously exist.
		//if _, err := h.FileSystem.Stat(ctx, reqPath); err != nil {
		//	f, err := h.FileSystem.OpenFile(ctx, reqPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0666)
		//	if err != nil {
		//		// TODO: detect missing intermediate dirs and return http.StatusConflict?
		//		return http.StatusInternalServerError, err
		//	}
		//	f.Close()
		//	created = true
		//}

		// http://www.webdav.org/specs/rfc4918.html#HEADER_Lock-Token says that the
		// Lock-Token value is a Coded-URL. We add angle brackets.
		w.Header().Set("Lock-Token", "<"+token+">")
	}

	// ld.Root is the storage path; the response's lockroot is the client's URL.
	obj, err := fs.Get(ctx, ld.Root, &fs.GetArgs{})
	ld.Root = lockRootHref(h.Prefix, user.BasePath, ld.Root, err == nil && obj.IsDir())

	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	if created {
		// This is "w.WriteHeader(http.StatusCreated)" and not "return
		// http.StatusCreated, nil" because we write our own (XML) response to w
		// and Handler.ServeHTTP would otherwise write "Created".
		w.WriteHeader(http.StatusCreated)
	}
	writeLockInfo(w, token, ld)
	return 0, nil
}

// lockRootHref maps the storage path a lock is kept under back to the URL path
// the client sees, like the hrefs PROPFIND writes.
func lockRootHref(prefix, basePath, root string, isDir bool) string {
	href := path.Join(prefix, strings.TrimPrefix(root, basePath))
	if href != "/" && isDir {
		href += "/"
	}
	return (&url.URL{Path: href}).EscapedPath()
}

func (h *Handler) handleUnlock(w http.ResponseWriter, r *http.Request) (status int, err error) {
	// http://www.webdav.org/specs/rfc4918.html#HEADER_Lock-Token says that the
	// Lock-Token value is a Coded-URL. We strip its angle brackets.
	t := r.Header.Get("Lock-Token")
	if len(t) < 2 || t[0] != '<' || t[len(t)-1] != '>' {
		return http.StatusBadRequest, errInvalidLockToken
	}
	t = t[1 : len(t)-1]

	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !common.CanWrite(user, meta, reqPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}

	switch err = h.LockSystem.Unlock(time.Now(), t); err {
	case nil:
		if writeback.Enabled() {
			_, _, inventoryActive, inventoryErr := writeback.ReconciliationViewObject(reqPath)
			if inventoryErr != nil {
				return http.StatusInternalServerError, inventoryErr
			}
			if !inventoryActive {
				if wbErr := writeback.ReleaseLockNull(ctx, reqPath); wbErr != nil {
					log.Warnf("released WebDAV lock but failed to remove lock-null shadow for %s: %v", reqPath, wbErr)
				}
			}
		}
		return http.StatusNoContent, err
	case ErrForbidden:
		return http.StatusForbidden, err
	case ErrLocked:
		return StatusLocked, err
	case ErrNoSuchLock:
		return http.StatusConflict, err
	default:
		return http.StatusInternalServerError, err
	}
}

func (h *Handler) handlePropfind(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	userAgent := r.Header.Get("User-Agent")
	ctx = context.WithValue(ctx, conf.UserAgentKey, userAgent)
	user := ctx.Value(conf.UserKey).(*model.User)
	password, _ := ctx.Value(conf.MetaPassKey).(string)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !common.CanAccess(user, meta, reqPath, password) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	var fi model.Obj
	var found, inventoryActive bool
	var wbErr error
	if writeback.Enabled() {
		fi, found, inventoryActive, wbErr = writeback.ReconciliationViewObject(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
	}
	deleted := inventoryActive && !found
	if !inventoryActive {
		fi, found, deleted, wbErr = writeback.Canonical(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
	}
	if deleted {
		return http.StatusNotFound, errs.ObjectNotFound
	}
	if !found {
		fi, err = fs.Get(ctx, reqPath, &fs.GetArgs{})
		if err != nil {
			if errs.IsNotFoundError(err) {
				return http.StatusNotFound, err
			}
			return http.StatusInternalServerError, err
		}
	}
	depth := infiniteDepth
	if hdr := r.Header.Get("Depth"); hdr != "" {
		depth = parseDepth(hdr)
		if depth == invalidDepth {
			return http.StatusBadRequest, errInvalidDepth
		}
	}
	pf, status, err := readPropfind(r.Body)
	if err != nil {
		return status, err
	}

	mw := multistatusWriter{w: w}

	walkFn := func(currentPath string, info model.Obj, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		var pstats []Propstat
		if pf.Propname != nil {
			pnames, err := propnames(ctx, currentPath, info)
			if err != nil {
				return err
			}
			pstat := Propstat{Status: http.StatusOK}
			for _, xmlname := range pnames {
				pstat.Props = append(pstat.Props, Property{XMLName: xmlname})
			}
			pstats = append(pstats, pstat)
		} else if pf.Allprop != nil {
			pstats, walkErr = allprop(ctx, h.LockSystem, currentPath, info, pf.Prop)
		} else {
			pstats, walkErr = props(ctx, h.LockSystem, currentPath, info, pf.Prop)
		}
		if walkErr != nil {
			return walkErr
		}
		href := path.Join(h.Prefix, strings.TrimPrefix(currentPath, user.BasePath))
		if href != "/" && info.IsDir() {
			href += "/"
		}
		return mw.write(makePropstatResponse(href, pstats))
	}

	if walkErr := walkFS(ctx, depth, reqPath, fi, walkFn); walkErr != nil {
		return http.StatusInternalServerError, walkErr
	}
	if closeErr := mw.close(); closeErr != nil {
		return http.StatusInternalServerError, closeErr
	}
	return 0, nil
}

func (h *Handler) handleProppatch(w http.ResponseWriter, r *http.Request) (status int, err error) {
	reqPath, status, err := h.stripPrefix(r.URL.Path)
	if err != nil {
		return status, err
	}
	ctx := r.Context()
	user := ctx.Value(conf.UserKey).(*model.User)
	reqPath, err = user.JoinPath(reqPath)
	if err != nil {
		return http.StatusForbidden, err
	}
	release, status, err := h.confirmLocks(r, reqPath, "")
	if err != nil {
		return status, err
	}
	defer release()
	if writeback.Enabled() {
		if blocked, blockErr := providerOperationPathBlocked(w, reqPath); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
		if blocked, blockErr := receivePathBlocked(w, reqPath, false); blockErr != nil {
			return http.StatusInternalServerError, blockErr
		} else if blocked {
			return http.StatusServiceUnavailable, nil
		}
	}
	meta, err := op.GetNearestMeta(reqPath)
	if err != nil && !errors.Is(errors.Cause(err), errs.MetaNotFound) {
		return http.StatusInternalServerError, err
	}
	if !common.CanWrite(user, meta, reqPath) {
		return http.StatusForbidden, errs.PermissionDenied
	}
	if writeback.Enabled() {
		_, found, deleted, wbErr := writeback.Canonical(reqPath)
		if wbErr != nil {
			return http.StatusInternalServerError, wbErr
		}
		if deleted {
			return http.StatusNotFound, errs.ObjectNotFound
		}
		if !found {
			if _, getErr := fs.Get(ctx, reqPath, &fs.GetArgs{}); getErr != nil {
				if errs.IsObjectNotFound(getErr) {
					return http.StatusNotFound, getErr
				}
				return http.StatusMethodNotAllowed, getErr
			}
		}
	} else if _, getErr := fs.Get(ctx, reqPath, &fs.GetArgs{}); getErr != nil {
		if errs.IsObjectNotFound(getErr) {
			return http.StatusNotFound, getErr
		}
		return http.StatusMethodNotAllowed, getErr
	}
	patches, status, err := readProppatch(r.Body)
	if err != nil {
		return status, err
	}
	pstats, err := patch(ctx, h.LockSystem, reqPath, patches)
	if err != nil {
		return http.StatusInternalServerError, err
	}
	mw := multistatusWriter{w: w}
	writeErr := mw.write(makePropstatResponse(r.URL.Path, pstats))
	closeErr := mw.close()
	if writeErr != nil {
		return http.StatusInternalServerError, writeErr
	}
	if closeErr != nil {
		return http.StatusInternalServerError, closeErr
	}
	return 0, nil
}

func makePropstatResponse(href string, pstats []Propstat) *response {
	resp := response{
		Href:     []string{(&url.URL{Path: href}).EscapedPath()},
		Propstat: make([]propstat, 0, len(pstats)),
	}
	for _, p := range pstats {
		var xmlErr *xmlError
		if p.XMLError != "" {
			xmlErr = &xmlError{InnerXML: []byte(p.XMLError)}
		}
		resp.Propstat = append(resp.Propstat, propstat{
			Status:              fmt.Sprintf("HTTP/1.1 %d %s", p.Status, StatusText(p.Status)),
			Prop:                p.Props,
			ResponseDescription: p.ResponseDescription,
			Error:               xmlErr,
		})
	}
	return &resp
}

const (
	infiniteDepth = -1
	invalidDepth  = -2
)

// parseDepth maps the strings "0", "1" and "infinity" to 0, 1 and
// infiniteDepth. Parsing any other string returns invalidDepth.
//
// Different WebDAV methods have further constraints on valid depths:
//   - PROPFIND has no further restrictions, as per section 9.1.
//   - COPY accepts only "0" or "infinity", as per section 9.8.3.
//   - MOVE accepts only "infinity", as per section 9.9.2.
//   - LOCK accepts only "0" or "infinity", as per section 9.10.3.
//
// These constraints are enforced by the handleXxx methods.
func parseDepth(s string) int {
	switch s {
	case "0":
		return 0
	case "1":
		return 1
	case "infinity":
		return infiniteDepth
	}
	return invalidDepth
}

// http://www.webdav.org/specs/rfc4918.html#status.code.extensions.to.http11
const (
	StatusMulti               = 207
	StatusUnprocessableEntity = 422
	StatusLocked              = 423
	StatusFailedDependency    = 424
	StatusInsufficientStorage = 507
)

func StatusText(code int) string {
	switch code {
	case StatusMulti:
		return "Multi-Status"
	case StatusUnprocessableEntity:
		return "Unprocessable Entity"
	case StatusLocked:
		return "Locked"
	case StatusFailedDependency:
		return "Failed Dependency"
	case StatusInsufficientStorage:
		return "Insufficient Storage"
	}
	return http.StatusText(code)
}

var (
	errDestinationEqualsSource = errors.New("webdav: destination equals source")
	errDirectoryNotEmpty       = errors.New("webdav: directory not empty")
	errInvalidDepth            = errors.New("webdav: invalid depth")
	errInvalidDestination      = errors.New("webdav: invalid destination")
	errInvalidIfHeader         = errors.New("webdav: invalid If header")
	errInvalidLockInfo         = errors.New("webdav: invalid lock info")
	errInvalidLockToken        = errors.New("webdav: invalid lock token")
	errInvalidPropfind         = errors.New("webdav: invalid propfind")
	errInvalidProppatch        = errors.New("webdav: invalid proppatch")
	errInvalidResponse         = errors.New("webdav: invalid response")
	errInvalidTimeout          = errors.New("webdav: invalid timeout")
	errNoFileSystem            = errors.New("webdav: no file system")
	errNoLockSystem            = errors.New("webdav: no lock system")
	errNotADirectory           = errors.New("webdav: not a directory")
	errPrefixMismatch          = errors.New("webdav: prefix mismatch")
	errRecursionTooDeep        = errors.New("webdav: recursion too deep")
	errUnsupportedLockInfo     = errors.New("webdav: unsupported lock info")
	errUnsupportedMethod       = errors.New("webdav: unsupported method")
)
