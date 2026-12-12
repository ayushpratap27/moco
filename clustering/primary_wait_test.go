package clustering

import (
	"context"
	"errors"
	"testing"

	mocov1beta2 "github.com/cybozu-go/moco/api/v1beta2"
	"github.com/cybozu-go/moco/pkg/dbop"
)

// primaryWaitOperator records how configurePrimary handles the replication
// status of a former intermediate primary.
type primaryWaitOperator struct {
	dbop.Operator // methods that configurePrimary does not call panic

	// fresh is the replica status returned by GetStatus after the I/O thread stops.
	fresh        *dbop.ReplicaStatus
	getStatusErr error
	waitErr      error

	ioStopped   bool
	statusCalls int
	waitedFor   []string
}

func (o *primaryWaitOperator) StopReplicaIOThread(context.Context) error {
	o.ioStopped = true
	return nil
}

func (o *primaryWaitOperator) GetStatus(context.Context) (*dbop.MySQLInstanceStatus, error) {
	o.statusCalls++
	if o.getStatusErr != nil {
		return nil, o.getStatusErr
	}
	return &dbop.MySQLInstanceStatus{ReplicaStatus: o.fresh}, nil
}

func (o *primaryWaitOperator) WaitForGTID(_ context.Context, gtid string, _ int) error {
	o.waitedFor = append(o.waitedFor, gtid)
	return o.waitErr
}

func TestConfigurePrimaryWaitsForFreshRetrievedGTIDSet(t *testing.T) {
	errStatus := errors.New("status failed")
	errWait := errors.New("wait failed")

	tests := []struct {
		name string

		// state read before configurePrimary runs
		readOnly  bool
		ioRunning string
		snapshot  string
		noReplica bool

		fresh        string
		getStatusErr error
		waitErr      error

		wantIOStopped   bool
		wantStatusCalls int
		wantWaitedFor   []string
		wantErr         error
		wantRedo        bool
	}{
		{
			name:     "the snapshot was empty but transactions arrived before the stop",
			readOnly: true, ioRunning: "Yes", snapshot: "", fresh: "uuid:1-7",
			wantIOStopped: true, wantStatusCalls: 1, wantWaitedFor: []string{"uuid:1-7"}, wantRedo: true,
		},
		{
			name:     "more transactions arrived after the snapshot",
			readOnly: true, ioRunning: "Yes", snapshot: "uuid:1-5", fresh: "uuid:1-7",
			wantIOStopped: true, wantStatusCalls: 1, wantWaitedFor: []string{"uuid:1-7"}, wantRedo: true,
		},
		{
			name:     "the I/O thread was already stopped and the primary is still read-only",
			readOnly: true, ioRunning: "No", snapshot: "", fresh: "uuid:1-3",
			wantStatusCalls: 1, wantWaitedFor: []string{"uuid:1-3"}, wantRedo: true,
		},
		{
			name:     "nothing was retrieved",
			readOnly: true, ioRunning: "Yes", snapshot: "", fresh: "",
			wantIOStopped: true, wantStatusCalls: 1, wantRedo: true,
		},
		{
			name:     "the fresh status cannot be read",
			readOnly: true, ioRunning: "Yes", snapshot: "uuid:1-5", getStatusErr: errStatus,
			wantIOStopped: true, wantStatusCalls: 1, wantErr: errStatus,
		},
		{
			name:     "the retrieved transactions cannot be confirmed as executed",
			readOnly: true, ioRunning: "Yes", snapshot: "uuid:1-5", fresh: "uuid:1-7", waitErr: errWait,
			wantIOStopped: true, wantStatusCalls: 1, wantWaitedFor: []string{"uuid:1-7"}, wantErr: errWait,
		},
		{
			name:     "the primary is already writable with a leftover replica status",
			readOnly: false, ioRunning: "No", snapshot: "",
		},
		{
			name:      "the primary was never a replica",
			noReplica: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			op := &primaryWaitOperator{
				fresh:        &dbop.ReplicaStatus{RetrievedGtidSet: tt.fresh},
				getStatusErr: tt.getStatusErr,
				waitErr:      tt.waitErr,
			}

			pst := &dbop.MySQLInstanceStatus{}
			pst.GlobalVariables.ReadOnly = tt.readOnly
			if !tt.noReplica {
				pst.ReplicaStatus = &dbop.ReplicaStatus{
					ReplicaIORunning: tt.ioRunning,
					RetrievedGtidSet: tt.snapshot,
				}
			}

			cluster := &mocov1beta2.MySQLCluster{}
			cluster.Spec.Replicas = 1 // stop after the wait; semi-sync setup is not tested here
			ss := &StatusSet{
				Primary:     0,
				Cluster:     cluster,
				DBOps:       []dbop.Operator{op},
				MySQLStatus: []*dbop.MySQLInstanceStatus{pst},
			}
			p := &managerProcess{}

			redo, err := p.configurePrimary(context.Background(), ss)

			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Errorf("configurePrimary returned %v, want an error wrapping %v", err, tt.wantErr)
				}
			} else if err != nil {
				t.Errorf("configurePrimary returned an error: %v", err)
			}
			if redo != tt.wantRedo && tt.wantErr == nil {
				t.Errorf("redo = %v, want %v", redo, tt.wantRedo)
			}
			if op.ioStopped != tt.wantIOStopped {
				t.Errorf("StopReplicaIOThread called = %v, want %v", op.ioStopped, tt.wantIOStopped)
			}
			if op.statusCalls != tt.wantStatusCalls {
				t.Errorf("GetStatus called %d times, want %d", op.statusCalls, tt.wantStatusCalls)
			}
			if len(op.waitedFor) != len(tt.wantWaitedFor) {
				t.Fatalf("WaitForGTID called with %v, want %v", op.waitedFor, tt.wantWaitedFor)
			}
			for i := range op.waitedFor {
				if op.waitedFor[i] != tt.wantWaitedFor[i] {
					t.Errorf("WaitForGTID called with %v, want %v", op.waitedFor, tt.wantWaitedFor)
				}
			}
		})
	}
}
