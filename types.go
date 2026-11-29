package rociadb

import "github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"

// CollectionInfo is one document collection of a tenant, as the collection
// listing returns it: its name and how many documents it holds.
type CollectionInfo = pb.CollectionInfo

// Neighbor is one neighbour of a graph node: the neighbouring node's id and
// the id of the edge that joins them.
type Neighbor = pb.Neighbor

// UploadRequest is one message of a file upload stream: the first carries
// the file's metadata, and every message may carry a chunk of its bytes.
type UploadRequest = pb.UploadRequest
