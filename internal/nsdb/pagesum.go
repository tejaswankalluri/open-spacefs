package nsdb

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"strings"
	"sync"
	"unsafe"

	"modernc.org/libc"
	sqlite3 "modernc.org/sqlite/lib"
)

// sumVFS is what SQLite uses to reach its files: the usual functions of the system,
// but a page of the database gets a checksum when it is written, and that is verified
// each time SQLite reads the page. cksumvfs, an extension of SQLite, does the same.
//
// Pages in the WAL are left as they are. Each of its frames already has a checksum,
// which SQLite only looks at after a crash. It is verified at every read, too, also at
// those of a checkpoint. Or else damage in the WAL would get a valid checksum in the
// database.
//
// This relies on how the driver translates SQLite to Go: a pointer to a C function is
// one to a Go function that takes a *libc.TLS first. TestPageSums notices if an update
// of the driver changes that, or if SQLite reads in a way that is not expected here.
const sumVFS = "nsdb-sum"

// reserved bytes at the end of each page are for the checksum. SQLite takes the number
// from the header of the file, see firstPage.
const reserved = 8

// ioMethods is the table of functions that SQLite calls for an open file. The first
// part must stay as SQLite defines it.
type ioMethods struct {
	sqlite3.Tsqlite3_io_methods
	system uintptr // the table that was there before
	list   int64   // the number of the list of pages, or 0
}

// listParam is a parameter of the URI that a database is opened with, the number of its
// list of pages.
const listParam = "pages"

var sums = struct {
	once   sync.Once
	err    error
	system uintptr // the usual sqlite3_vfs
	mu     sync.Mutex
	tables map[tableKey]uintptr // *ioMethods, never freed: a few hundred bytes for each Open

	lists   sync.Map         // by their number, *pageList
	numbers map[string]int64 // of the list that belongs to a path
	last    int64
}{tables: map[tableKey]uintptr{}, numbers: map[string]int64{}}

type tableKey struct {
	system uintptr
	wal    bool
	list   int64
}

type (
	openFunc   = func(tls *libc.TLS, vfs, name, file uintptr, flags int32, out uintptr) int32
	ioFunc     = func(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32
	accessFunc = func(tls *libc.TLS, vfs, name uintptr, flags int32, out uintptr) int32
	fileFunc   = func(tls *libc.TLS, file uintptr) int32
	sqliteFile = sqlite3.Tsqlite3_file
)

// at gives access to memory of SQLite, which is not that of Go.
func at[T any](p uintptr) *T { return *(**T)(unsafe.Pointer(&p)) }

func bytesAt(p uintptr, n int32) []byte { return unsafe.Slice(at[byte](p), n) }

// cFunc turns a declared function, and not a closure, into a C pointer, and goFunc
// turns such a pointer back. The driver does the same.
func cFunc[T any](f T) uintptr { return *(*uintptr)(unsafe.Pointer(&struct{ f T }{f})) }

func goFunc[T any](p uintptr) T { return *(*T)(unsafe.Pointer(&struct{ p uintptr }{p})) }

func registerSums() error {
	sums.once.Do(func() {
		tls := libc.NewTLS()
		defer tls.Close()
		if sums.system = sqlite3.Xsqlite3_vfs_find(tls, 0); sums.system == 0 {
			sums.err = errors.New("nsdb: SQLite has no file system")
			return
		}
		name, err := libc.CString(sumVFS)
		p := libc.Xcalloc(tls, 1, libc.Tsize_t(unsafe.Sizeof(sqlite3.Tsqlite3_vfs{})))
		if err != nil || p == 0 {
			sums.err = errors.New("nsdb: out of memory")
			return
		}
		vfs := at[sqlite3.Tsqlite3_vfs](p)
		*vfs = *at[sqlite3.Tsqlite3_vfs](sums.system)
		vfs.FpNext, vfs.FzName, vfs.FxOpen, vfs.FxAccess = 0, name, cFunc(sumOpen), cFunc(sumAccess)
		if rc := sqlite3.Xsqlite3_vfs_register(tls, p, 0); rc != sqlite3.SQLITE_OK {
			sums.err = errors.New("nsdb: SQLite does not take the file system")
		}
	})
	return sums.err
}

// sumOpen opens a file as usual and then puts its own functions in the place of some.
func sumOpen(tls *libc.TLS, _, name, file uintptr, flags int32, out uintptr) int32 {
	rc := goFunc[openFunc](at[sqlite3.Tsqlite3_vfs](sums.system).FxOpen)(tls, sums.system, name, file, flags, out)
	wal := flags&sqlite3.SQLITE_OPEN_WAL != 0
	if rc != sqlite3.SQLITE_OK || !wal && flags&sqlite3.SQLITE_OPEN_MAIN_DB == 0 {
		return rc
	}
	f := at[sqliteFile](file)
	var list int64
	if !wal {
		param := tls.Alloc(len(listParam) + 1)
		copy(bytesAt(param, int32(len(listParam)+1)), listParam+"\x00")
		list = sqlite3.Xsqlite3_uri_int64(tls, name, param, 0)
		tls.Free(len(listParam) + 1)
	}
	sums.mu.Lock()
	defer sums.mu.Unlock()
	key := tableKey{f.FpMethods, wal, list}
	if sums.tables[key] == 0 {
		p := libc.Xcalloc(tls, 1, libc.Tsize_t(unsafe.Sizeof(ioMethods{})))
		if p == 0 {
			goFunc[fileFunc](at[sqlite3.Tsqlite3_io_methods](f.FpMethods).FxClose)(tls, file)
			f.FpMethods = 0
			return sqlite3.SQLITE_NOMEM
		}
		m := at[ioMethods](p)
		m.Tsqlite3_io_methods, m.system, m.list = *at[sqlite3.Tsqlite3_io_methods](f.FpMethods), f.FpMethods, list
		m.FiVersion = min(m.FiVersion, 2) // 3 can map the file into memory, and nobody would see the reads
		if wal {
			m.FxRead = cFunc(walRead)
		} else {
			m.FxRead, m.FxWrite, m.FxDeviceCharacteristics = cFunc(pageRead), cFunc(pageWrite), cFunc(pageTraits)
		}
		sums.tables[key] = p
	}
	f.FpMethods = sums.tables[key]
	return rc
}

// sumAccess says that an empty WAL exists, where SQLite says no. Then a new connection
// would read the first page as without a WAL, before it finds out, and no lock would
// keep a checkpoint from writing that page meanwhile. What was read could be of both
// versions, or not fit the list of pages, though nothing is damaged.
func sumAccess(tls *libc.TLS, _, name uintptr, flags int32, out uintptr) int32 {
	access := goFunc[accessFunc](at[sqlite3.Tsqlite3_vfs](sums.system).FxAccess)
	rc := access(tls, sums.system, name, flags, out)
	if rc != sqlite3.SQLITE_OK || *at[int32](out) != 0 || flags != sqlite3.SQLITE_ACCESS_EXISTS || !strings.HasSuffix(libc.GoString(name), "-wal") {
		return rc
	}
	// This does not look at the size. It comes second, as it says no if we may not write.
	return access(tls, sums.system, name, sqlite3.SQLITE_ACCESS_READWRITE, out)
}

// followPages lets connections that are opened to path from now on use a list.
func followPages(path string, l *pageList) {
	sums.mu.Lock()
	defer sums.mu.Unlock()
	old := sums.numbers[path]
	sums.lists.Delete(old)
	delete(sums.numbers, path)
	if l != nil {
		sums.last++
		sums.numbers[path] = sums.last
		sums.lists.Store(sums.last, l)
	}
}

func listNumber(path string) int64 {
	sums.mu.Lock()
	defer sums.mu.Unlock()
	return sums.numbers[path]
}

// listOf returns the list of a file, or nil.
func listOf(file uintptr) *pageList {
	l, _ := sums.lists.Load(at[ioMethods](at[sqliteFile](file).FpMethods).list)
	list, _ := l.(*pageList)
	return list
}

func systemMethods(file uintptr) *sqlite3.Tsqlite3_io_methods {
	return at[sqlite3.Tsqlite3_io_methods](at[ioMethods](at[sqliteFile](file).FpMethods).system)
}

// pageSum also covers the number of the page, as it may be in the wrong place. A page
// of zeros is not valid.
//
// It must not be the CRC that rows have: if a value and its CRC change together, a CRC
// with the same polynomial over both stays as it was.
func pageSum(b []byte, off int64) uint64 {
	var no [8]byte
	binary.LittleEndian.PutUint64(no[:], uint64(off/pageSize)+1)
	return 1<<32 | uint64(crc32.Update(crc32.ChecksumIEEE(no[:]), crc32.IEEETable, b[:pageSize-reserved]))
}

func sealPage(b []byte, off int64) {
	binary.LittleEndian.PutUint64(b[pageSize-reserved:], pageSum(b, off))
}

// sumOf returns the checksum in a page.
func sumOf(b []byte) uint32 { return binary.LittleEndian.Uint32(b[pageSize-reserved:]) }

// pageWrite writes the page first and then its checksum into the list. In between they
// do not fit, but nobody reads the page: SQLite writes to the file only in checkpoints,
// and whoever has a snapshot finds this page in the WAL or keeps the checkpoint away.
// See sumAccess for those without one.
func pageWrite(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	if n != pageSize || off%pageSize != 0 {
		return sqlite3.SQLITE_IOERR_WRITE
	}
	b := bytesAt(buf, n)
	sealPage(b, off)
	rc := goFunc[ioFunc](systemMethods(file).FxWrite)(tls, file, buf, n, off)
	if l := listOf(file); l != nil {
		sum := sumOf(b)
		if rc != sqlite3.SQLITE_OK {
			sum = 0 // nobody knows what is there now
		}
		l.put(off/pageSize, sum)
	}
	return rc
}

// pageRead returns SQLITE_CORRUPT for anything but a whole page with the right
// checksum. SQLite never asks for one past the end of the file, unless the file was
// cut off. It would take that for a page of zeros.
//
// The only other reads are within the header. When the file is opened, it tells SQLite
// the size of the pages; if that is wrong, the next read is not of a whole page. And
// without a WAL, SQLite reads the 16 bytes at offset 24 to see if another process has
// changed the file.
func pageRead(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	rc := goFunc[ioFunc](systemMethods(file).FxRead)(tls, file, buf, n, off)
	if off+int64(n) <= headerSize {
		return rc
	}
	if rc != sqlite3.SQLITE_OK && rc != sqlite3.SQLITE_IOERR_SHORT_READ {
		return rc
	}
	if rc != sqlite3.SQLITE_OK || n != pageSize || off%pageSize != 0 {
		return sqlite3.SQLITE_CORRUPT
	}
	if b := bytesAt(buf, n); binary.LittleEndian.Uint64(b[pageSize-reserved:]) != pageSum(b, off) {
		return sqlite3.SQLITE_CORRUPT
	} else if l := listOf(file); l != nil && !l.fits(off/pageSize, sumOf(b)) {
		return sqlite3.SQLITE_CORRUPT
	}
	return rc
}

// pageTraits keeps SQLite from reading a part of a page, which it does for long values
// if it is told that it can.
func pageTraits(tls *libc.TLS, file uintptr) int32 {
	return goFunc[fileFunc](systemMethods(file).FxDeviceCharacteristics)(tls, file) &^ sqlite3.SQLITE_IOCAP_SUBPAGE_READ
}

// walRead verifies a page by the checksum of its frame, which goes on from that of the
// frame before. SQLite reads a page alone whenever it uses it. It reads the header of
// the file, and whole frames, only where it looks at the checksums by itself.
//
// When the WAL starts anew, the old frames stay behind the new ones. If the disk loses
// several writes in a row, an old frame follows an old one, and their checksums fit. So
// the salts must be those in the header of the file, too. SQLite writes it only with the
// first frame, after it got the locks of all who read from the WAL, so whoever reads a
// frame finds the header that belongs to it. Two cases stay unnoticed: the write of the
// header is lost as well, or the lost frames were written over those of a commit that
// failed halfway, which have the same salts.
func walRead(tls *libc.TLS, file, buf uintptr, n int32, off int64) int32 {
	read := goFunc[ioFunc](systemMethods(file).FxRead)
	rc := read(tls, file, buf, n, off)
	if n != pageSize {
		return rc
	}
	if rc == sqlite3.SQLITE_IOERR_SHORT_READ || off < walHeaderSize+24 || (off-walHeaderSize)%walFrameSize != 24 {
		return sqlite3.SQLITE_CORRUPT
	}
	if rc != sqlite3.SQLITE_OK {
		return rc
	}
	// The first frame goes on from the header of the file.
	before := off - walFrameSize - 24 + 16
	if off == walHeaderSize+24 {
		before = 24
	}
	tmp := tls.Alloc(40)
	defer tls.Free(40)
	if rc = read(tls, file, tmp, 24, off-24); rc == sqlite3.SQLITE_OK {
		rc = read(tls, file, tmp+24, 8, before)
	}
	if rc == sqlite3.SQLITE_OK {
		rc = read(tls, file, tmp+32, 8, 16)
	}
	if rc != sqlite3.SQLITE_OK {
		return rc
	}
	h := bytesAt(tmp, 40)
	sum := walSum{order: walOrder, s0: binary.BigEndian.Uint32(h[24:]), s1: binary.BigEndian.Uint32(h[28:])}
	sum.add(h[:8])
	sum.add(bytesAt(buf, n))
	if !sum.is(h[16:24]) || !bytes.Equal(h[8:16], h[32:]) {
		return sqlite3.SQLITE_CORRUPT
	}
	return rc
}

// walOrder is the byte order of the checksums in a WAL that SQLite makes on this
// machine.
var walOrder = func() binary.ByteOrder {
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		return binary.LittleEndian
	}
	return binary.BigEndian
}()

// firstPage is the only one of an empty database that has room for checksums. The
// driver has no other way to ask SQLite for that.
func firstPage() []byte {
	b := make([]byte, pageSize)
	copy(b, "SQLite format 3\x00")
	binary.BigEndian.PutUint16(b[16:], pageSize)
	copy(b[18:], []byte{1, 1, reserved, 64, 32, 32}) // no WAL yet; the others are fixed
	binary.BigEndian.PutUint32(b[28:], 1)            // the number of pages
	binary.BigEndian.PutUint32(b[56:], 1)            // UTF-8
	b[headerSize] = 13                               // a table without rows
	binary.BigEndian.PutUint16(b[headerSize+5:], pageSize-reserved)
	sealPage(b, 0)
	return b
}
