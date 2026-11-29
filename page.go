package rociadb

import "github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"

// defaultPageSize is the page size used when a caller does not pick one.
const defaultPageSize uint32 = 20

// Page is one page of a listing.
type Page[T any] struct {
	// Items holds the entries on this page, in the order the server returned
	// them.
	Items []T
	// NextCursor is the cursor to pass back to fetch the page after this one.
	// It is empty when this is the last page.
	NextCursor string
}

// Limit returns a pointer to n, for the optional page-size argument of a
// listing call. A nil limit selects the default page size of 20.
func Limit(n uint32) *uint32 { return &n }

// pageRequest builds the wire page request, applying the default page size.
// The server rejects a limit of zero with INVALID_ARGUMENT; it is refused
// here too so the caller gets an immediate, clear error. An empty cursor
// means "first page" and is sent as such.
func pageRequest(limit *uint32, cursor string) (*pb.PageRequest, error) {
	n := defaultPageSize
	if limit != nil {
		if *limit == 0 {
			return nil, validationError("page limit must be greater than zero")
		}
		n = *limit
	}
	return &pb.PageRequest{Limit: &n, Cursor: cursor}, nil
}

// nextCursor extracts the continuation cursor from a page response; the empty
// string means there is no further page.
func nextCursor(resp *pb.PageResponse) string {
	if resp == nil {
		return ""
	}
	return resp.NextCursor
}

// nonEmpty refuses an empty required string argument, naming it in the error.
func nonEmpty(name, value string) error {
	if value == "" {
		return validationError(name + " must not be empty")
	}
	return nil
}
