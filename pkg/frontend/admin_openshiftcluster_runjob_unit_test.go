package frontend

// Copyright (c) Microsoft Corporation.
// Licensed under the Apache License 2.0.

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"go.uber.org/mock/gomock"

	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"

	utilkubernetes "github.com/Azure/ARO-RP/pkg/util/kubernetes"
	mock_adminactions "github.com/Azure/ARO-RP/pkg/util/mocks/adminactions"
)

// TestWaitForJobPod_ErrorBranches exercises the error paths in waitForJobPod
// that are not reachable through the full HTTP handler tests.
func TestWaitForJobPod_ErrorBranches(t *testing.T) {
	for _, tt := range []struct {
		name            string
		sendEvent       func(fw *watch.FakeWatcher)
		wantErrContains string
	}{
		{
			name: "closed channel returns error",
			sendEvent: func(fw *watch.FakeWatcher) {
				fw.Stop() // closes the result channel
			},
			wantErrContains: "pod watch channel closed unexpectedly",
		},
		{
			name: "watch.Error with metav1.Status returns formatted error",
			sendEvent: func(fw *watch.FakeWatcher) {
				fw.Error(&metav1.Status{
					Message: "quota exceeded",
					Reason:  "Forbidden",
					Code:    403,
				})
			},
			wantErrContains: "pod watch error: quota exceeded",
		},
		{
			name: "watch.Error with non-Status object returns type error",
			sendEvent: func(fw *watch.FakeWatcher) {
				// FakeWatcher.Error wraps in a Status; send a raw error event
				// by directly writing to the channel via Action.
				fw.Action(watch.Error, &unstructured.Unstructured{})
			},
			wantErrContains: "pod watch error: unexpected object type",
		},
		{
			name:            "context cancellation returns ctx.Err",
			sendEvent:       nil, // no event; rely on context cancel below
			wantErrContains: "context canceled",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fw := watch.NewFake()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.sendEvent != nil {
				go tt.sendEvent(fw)
			} else {
				// Cancel immediately so waitForJobPod exits via ctx.Done().
				cancel()
			}

			_, err := waitForJobPod(ctx, fw)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if !strings.Contains(err.Error(), tt.wantErrContains) {
				t.Errorf("error %q does not contain %q", err.Error(), tt.wantErrContains)
			}
		})
	}
}

// TestWaitForJobTerminal_MaxErrors verifies that waitForJobTerminal exits after
// maxConsecutiveErrors consecutive KubeGet failures and returns the error string.
func TestWaitForJobTerminal_MaxErrors(t *testing.T) {
	oldRetryDelay := utilkubernetes.RetryDelay
	utilkubernetes.RetryDelay = 0
	t.Cleanup(func() { utilkubernetes.RetryDelay = oldRetryDelay })

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	k := mock_adminactions.NewMockKubeActions(ctrl)

	// KubeGet always returns an error → hits maxConsecutiveErrors (10) and exits.
	k.EXPECT().KubeGet(gomock.Any(), kubeJobResource, "test-ns", "test-job").
		Return(nil, errors.New("apiserver down")).
		Times(10)

	result := waitForJobTerminal(context.Background(), k, "test-ns", "test-job")
	if !strings.Contains(result, "could not fetch job status") {
		t.Errorf("unexpected result %q; want it to contain 'could not fetch job status'", result)
	}
}

// TestRunJobStream_CleanupFailure verifies that a KubeDelete failure during
// cleanup writes "Cleanup failed:" to the stream.
func TestRunJobStream_CleanupFailure(t *testing.T) {
	oldRetryDelay := utilkubernetes.RetryDelay
	utilkubernetes.RetryDelay = 0
	t.Cleanup(func() { utilkubernetes.RetryDelay = oldRetryDelay })

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	k := mock_adminactions.NewMockKubeActions(ctrl)

	fw := watch.NewFake()
	k.EXPECT().KubeWatch(gomock.Any(), gomock.Any(), "batch.kubernetes.io/job-name").Return(fw, nil)

	k.EXPECT().KubeCreateOrUpdate(gomock.Any(), gomock.Any()).Return(nil)

	go func() {
		fw.Add(&unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "test-pod"},
				"status":   map[string]interface{}{"phase": "Succeeded"},
			},
		})
	}()

	k.EXPECT().KubeFollowPodLogs(gomock.Any(), gomock.Any(), "test-pod", "worker", gomock.Any()).Return(nil)

	k.EXPECT().KubeGet(gomock.Any(), kubeJobResource, gomock.Any(), gomock.Any()).
		Return([]byte(`{"status":{"conditions":[{"type":"Complete","status":"True"}]}}`), nil)

	// KubeDelete fails; Retry will attempt 3 times, all failing with a non-NotFound error.
	k.EXPECT().KubeDelete(gomock.Any(), kubeJobResource, gomock.Any(), gomock.Any(), false, gomock.Any()).
		Return(errors.New("delete forbidden")).
		Times(3)

	job := buildEtcdAnalysisJob("master-0", "snap.snapshot", "test-sa")
	job.Namespace = "openshift-azure-operator"
	job.Spec.Template.Spec.Containers[0].Name = "worker"

	var buf bytes.Buffer
	wc := &testWriteCloser{Buffer: &buf}
	runJobStream(context.Background(), k, job, wc)

	got := buf.String()
	if !strings.Contains(got, "Cleanup failed:") {
		t.Errorf("output %q does not contain 'Cleanup failed:'", got)
	}
}

// TestRunJobStream_CleanupNotFound verifies that a KubeDelete 404 during
// cleanup is treated as success (no "Cleanup failed:" in output).
func TestRunJobStream_CleanupNotFound(t *testing.T) {
	oldRetryDelay := utilkubernetes.RetryDelay
	utilkubernetes.RetryDelay = 0
	t.Cleanup(func() { utilkubernetes.RetryDelay = oldRetryDelay })

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	k := mock_adminactions.NewMockKubeActions(ctrl)

	fw := watch.NewFake()
	k.EXPECT().KubeWatch(gomock.Any(), gomock.Any(), "batch.kubernetes.io/job-name").Return(fw, nil)
	k.EXPECT().KubeCreateOrUpdate(gomock.Any(), gomock.Any()).Return(nil)

	go func() {
		fw.Add(&unstructured.Unstructured{
			Object: map[string]interface{}{
				"metadata": map[string]interface{}{"name": "test-pod"},
				"status":   map[string]interface{}{"phase": "Succeeded"},
			},
		})
	}()

	k.EXPECT().KubeFollowPodLogs(gomock.Any(), gomock.Any(), "test-pod", "worker", gomock.Any()).Return(nil)

	k.EXPECT().KubeGet(gomock.Any(), kubeJobResource, gomock.Any(), gomock.Any()).
		Return([]byte(`{"status":{"conditions":[{"type":"Complete","status":"True"}]}}`), nil)

	notFound := kerrors.NewNotFound(schema.GroupResource{Group: "batch", Resource: "jobs"}, "test-job")
	k.EXPECT().KubeDelete(gomock.Any(), kubeJobResource, gomock.Any(), gomock.Any(), false, gomock.Any()).
		Return(notFound)

	job := buildEtcdAnalysisJob("master-0", "snap.snapshot", "test-sa")
	job.Namespace = "openshift-azure-operator"
	job.Spec.Template.Spec.Containers[0].Name = "worker"

	var buf bytes.Buffer
	wc := &testWriteCloser{Buffer: &buf}
	runJobStream(context.Background(), k, job, wc)

	got := buf.String()
	if strings.Contains(got, "Cleanup failed:") {
		t.Errorf("expected no cleanup failure for NotFound, got: %s", got)
	}
	if !strings.Contains(got, "Cleanup complete.") {
		t.Errorf("expected 'Cleanup complete.' in output, got: %s", got)
	}
}

// testWriteCloser is a simple WriteCloser backed by a bytes.Buffer for testing.
type testWriteCloser struct {
	*bytes.Buffer
	closed bool
}

func (w *testWriteCloser) Close() error {
	w.closed = true
	return nil
}
