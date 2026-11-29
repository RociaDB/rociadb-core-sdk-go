package rociadb

import "github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"

// CollectionInfo is one document collection of a tenant, as the collection
// listing returns it: its name and how many documents it holds.
type CollectionInfo = pb.CollectionInfo

// DownloadResponse is one message of a file download stream: the next chunk
// of the file's bytes. The wire contract makes no promise about how a file
// is sliced into chunks.
type DownloadResponse = pb.DownloadResponse

// Neighbor is one neighbour of a graph node: the neighbouring node's id and
// the id of the edge that joins them.
type Neighbor = pb.Neighbor

// UploadRequest is one message of a file upload stream: the first carries
// the file's metadata, and every message may carry a chunk of its bytes.
type UploadRequest = pb.UploadRequest
