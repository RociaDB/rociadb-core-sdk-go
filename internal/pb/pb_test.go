package pb_test

import (
	"testing"

	"github.com/RociaDB/rociadb-core-sdk-go/v2/internal/pb"
)

// TestServicesRegistered checks that the generated descriptor carries the
// four services and 23 methods of the published contract.
func TestServicesRegistered(t *testing.T) {
	services := pb.File_rocia_v1_rocia_proto.Services()
	if got := services.Len(); got != 4 {
		t.Fatalf("services = %d, want 4", got)
	}
	methods := 0
	for i := range services.Len() {
		methods += services.Get(i).Methods().Len()
	}
	if methods != 23 {
		t.Fatalf("methods = %d, want 23", methods)
	}
}
