package kubeevents

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func TestWritesEventsAndLifecycleUnderTheirPod(t *testing.T) {
	at := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	event := func(name, typ, reason, note string, at time.Time) *corev1.Event {
		return &corev1.Event{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "datafocal"}, Type: typ, Reason: reason, Message: note, Count: 1,
			InvolvedObject: corev1.ObjectReference{Kind: "Node", Name: "node-1"}, LastTimestamp: metav1.NewTime(at)}
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "compactor-29887695-pwfbq", Namespace: "datafocal"}, Spec: corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "compactor",
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(at.Add(-time.Hour))}}}}}}
	client := fake.NewClientset(event("pressure", corev1.EventTypeWarning, "SystemOOM", "System OOM encountered", at), pod)
	watching := make(chan struct{}, 4)
	client.PrependWatchReactor("*", func(k8stesting.Action) (bool, watch.Interface, error) {
		watching <- struct{}{}
		return false, nil, nil
	})
	dir := t.TempDir()
	// run writes from a fresh writer over client until it has want lines, after changing
	// the cluster with change once the pod and event watches have started.
	run := func(want int, change func(ctx context.Context)) []map[string]any {
		out, in := io.Pipe()
		written := make(chan map[string]any, 8)
		go func() {
			for s := bufio.NewScanner(out); s.Scan(); {
				var line map[string]any
				assert.NoError(t, json.Unmarshal(s.Bytes(), &line))
				written <- line
			}
		}()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error)
		go func() { done <- New(Config{Client: client, Out: in, StateDir: dir}).Run(ctx) }()
		<-watching
		<-watching
		change(ctx)
		var got []map[string]any
		for len(got) < want {
			select {
			case l := <-written:
				got = append(got, l)
			case <-time.After(5 * time.Second):
				require.Fail(t, "a line was not written", "got %v", got)
			}
		}
		cancel()
		require.NoError(t, <-done)
		require.NoError(t, in.Close())
		assert.Empty(t, written)
		return got
	}

	got := run(2, func(ctx context.Context) {
		oom := pod.DeepCopy()
		oom.Status.ContainerStatuses[0].RestartCount = 1
		oom.Status.ContainerStatuses[0].State = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Reason: "OOMKilled", ExitCode: 137, ContainerID: "containerd://1", FinishedAt: metav1.NewTime(at.Add(time.Second))}}
		_, err := client.CoreV1().Pods("datafocal").UpdateStatus(ctx, oom, metav1.UpdateOptions{})
		require.NoError(t, err)
	})
	assert.ElementsMatch(t, []map[string]any{
		{"time": at.Format(time.RFC3339Nano), "level": "warn", "message": "System OOM encountered", "reason": "SystemOOM",
			"kind": "Node", "object": "node-1", "namespace": "", "count": 1.0, "service": "kube-node"},
		{"time": at.Add(time.Second).Format(time.RFC3339Nano), "level": "error", "message": "container compactor terminated: OOMKilled (exit 137), restarts 1",
			"reason": "OOMKilled", "exit_code": 137.0, "restart_count": 1.0, "pod": "compactor-29887695-pwfbq", "namespace": "datafocal",
			"container": "compactor", "service": "compactor", "host": "node-1"},
	}, got)

	got = run(1, func(ctx context.Context) {
		_, err := client.CoreV1().Events("datafocal").Create(ctx, event("ready", corev1.EventTypeNormal, "NodeReady", "Node is ready", at.Add(2*time.Second)), metav1.CreateOptions{})
		require.NoError(t, err)
	})
	assert.Equal(t, "Node is ready", got[0]["message"], "a restarted writer writes only what it has not")
}
