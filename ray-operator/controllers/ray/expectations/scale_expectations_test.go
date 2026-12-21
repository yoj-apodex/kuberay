package expectations

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	clientFake "sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRayClusterExpectationsHeadPod(t *testing.T) {
	ctx := context.Background()
	// Simulate local Informer with fakeClient.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := NewRayClusterScaleExpectation(fakeClient)
	namespace := "default"
	rayClusterName := "raycluster-test"
	testPods := getTestPod()

	// Expect create head pod.
	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Create)
	// There is no head pod in Informer, return false.
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	// Add a pod to the informer. This is used to simulate the informer syncing with the head pod in etcd.
	// In reality, it should be automatically done by the informer.
	err := fakeClient.Create(ctx, &testPods[0])
	require.NoError(t, err, "Fail to create head pod")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	// Expect delete head pod.
	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Delete)
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	// Delete head pod from the informer.
	err = fakeClient.Delete(ctx, &testPods[0])
	require.NoError(t, err, "Fail to delete head pod")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
}

func TestRayClusterExpectationsForSamePod(t *testing.T) {
	ctx := context.Background()
	// Simulate local Informer with fakeClient.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := NewRayClusterScaleExpectation(fakeClient)
	namespace := "default"
	rayClusterName := "raycluster-test"
	testPods := getTestPod()

	// Expect the same Pod to be created and deleted.
	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Create)
	// Delete, override the expectation for the same Pod
	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Delete)
	// There is no pod in the informer. Satisfied. And delete expectation.
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	err := fakeClient.Create(ctx, &testPods[0])
	require.NoError(t, err, "Fail to create head pod")
	// No expectation
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	err = fakeClient.Delete(ctx, &testPods[0])
	require.NoError(t, err, "Fail to delete head pod")
	// No expectation
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
}

func TestRayClusterExpectationsWorkerGroupPods(t *testing.T) {
	ctx := context.Background()
	// Simulate local Informer with fakeClient.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := NewRayClusterScaleExpectation(fakeClient)
	namespace := "default"
	rayClusterName := "raycluster-test"
	groupA := "test-group-a"
	groupB := "test-group-b"
	testPods := getTestPod()
	// Expect create one worker pod in group-a, two worker pods in group-b.
	exp.ExpectScalePod(namespace, rayClusterName, groupA, testPods[0].Name, Create)
	exp.ExpectScalePod(namespace, rayClusterName, groupB, testPods[1].Name, Create)
	exp.ExpectScalePod(namespace, rayClusterName, groupB, testPods[2].Name, Create)
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	require.NoError(t, fakeClient.Create(ctx, &testPods[1]), "Fail to create worker pod2")
	// All pods within the same group are expected to meet.
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	require.NoError(t, fakeClient.Create(ctx, &testPods[2]), "Fail to create worker pod3")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	// Different groups do not affect each other.
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))
	require.NoError(t, fakeClient.Create(ctx, &testPods[0]), "Fail to create worker pod1")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))

	// Expect delete.
	exp.ExpectScalePod(namespace, rayClusterName, groupA, testPods[0].Name, Delete)
	exp.ExpectScalePod(namespace, rayClusterName, groupB, testPods[1].Name, Delete)
	exp.ExpectScalePod(namespace, rayClusterName, groupB, testPods[2].Name, Delete)
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	require.NoError(t, fakeClient.Delete(ctx, &testPods[1]), "Fail to delete worker pod2")
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	require.NoError(t, fakeClient.Delete(ctx, &testPods[2]), "Fail to delete worker pod3")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupB))
	// Different groups do not affect each other.
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))
	require.NoError(t, fakeClient.Delete(ctx, &testPods[0]), "Fail to delete worker pod1")
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, groupA))
}

func TestRayClusterExpectationsDeleteAll(t *testing.T) {
	ctx := context.Background()
	// Simulate local Informer with fakeClient.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := NewRayClusterScaleExpectation(fakeClient)
	namespace := "default"
	rayClusterName := "raycluster-test"
	group := "test-group"
	testPods := getTestPod()
	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Create)
	exp.ExpectScalePod(namespace, rayClusterName, group, testPods[1].Name, Create)
	exp.ExpectScalePod(namespace, rayClusterName, group, testPods[2].Name, Delete)
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, group))
	// Delete all expectations
	exp.Delete(rayClusterName, namespace)
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, group))
}

func TestRayClusterExpectationsTimeout(t *testing.T) {
	ctx := context.Background()
	// Reduce the timeout duration so that tests don't have to wait for a long time.
	ExpectationsTimeout = 1 * time.Second
	// Simulate local Informer with fakeClient.
	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := NewRayClusterScaleExpectation(fakeClient)
	namespace := "default"
	rayClusterName := "raycluster-test"
	testPods := getTestPod()

	exp.ExpectScalePod(namespace, rayClusterName, HeadGroup, testPods[0].Name, Create)
	assert.False(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
	// Expectations should be released after timeout.
	time.Sleep(ExpectationsTimeout + 1*time.Second)
	assert.True(t, exp.IsSatisfied(ctx, namespace, rayClusterName, HeadGroup))
}

func getTestPod() []corev1.Pod {
	return []corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod1",
				Namespace: "default",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod2",
				Namespace: "default",
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pod3",
				Namespace: "default",
			},
		},
	}
}

func TestIsPodScaled(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		setupFunc      func(client.Client, *corev1.Pod)
		action         ScaleAction
		name           string
		expectedResult bool
	}{
		{
			name:           "Create action - pod exists",
			action:         Create,
			expectedResult: true,
			setupFunc: func(client client.Client, pod *corev1.Pod) {
				err := client.Create(ctx, pod)
				require.NoError(t, err)
			},
		},
		{
			name:           "Create action - pod does not exist",
			action:         Create,
			expectedResult: false,
			setupFunc:      func(_ client.Client, _ *corev1.Pod) {},
		},
		{
			name:           "Delete action - pod exists",
			action:         Delete,
			expectedResult: false,
			setupFunc: func(client client.Client, pod *corev1.Pod) {
				err := client.Create(ctx, pod)
				require.NoError(t, err)
			},
		},
		{
			name:           "Delete action - pod does not exist",
			action:         Delete,
			expectedResult: true,
			setupFunc:      func(_ client.Client, _ *corev1.Pod) {},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
			exp := &rayClusterScaleExpectationImpl{
				Client:     fakeClient,
				itemsCache: nil, // Not used in isPodScaled
			}

			testPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "test-pod",
					Namespace: "default",
				},
			}

			rp := &rayPod{
				name:            testPod.Name,
				namespace:       testPod.Namespace,
				action:          tt.action,
				recordTimestamp: time.Now(),
			}

			tt.setupFunc(fakeClient, testPod)

			result := exp.isPodScaled(ctx, rp)
			assert.Equal(t, tt.expectedResult, result)
		})
	}
}

func TestIsPodScaledTimeout(t *testing.T) {
	ctx := context.Background()

	// Save original timeout and restore after test
	originalTimeout := ExpectationsTimeout
	ExpectationsTimeout = 20 * time.Millisecond
	defer func() { ExpectationsTimeout = originalTimeout }()

	fakeClient := clientFake.NewClientBuilder().WithRuntimeObjects().Build()
	exp := &rayClusterScaleExpectationImpl{
		Client:     fakeClient,
		itemsCache: nil,
	}

	testPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
	}

	rp := &rayPod{
		name:            testPod.Name,
		namespace:       testPod.Namespace,
		action:          Create,
		recordTimestamp: time.Now(),
	}

	// Initially should return false (pod doesn't exist)
	result := exp.isPodScaled(ctx, rp)
	assert.False(t, result)

	// After timeout, should return true even though pod doesn't exist
	time.Sleep(ExpectationsTimeout + 10*time.Millisecond)
	result = exp.isPodScaled(ctx, rp)
	assert.True(t, result)
}

func TestIsPodScaledDeleteWithDeletionTimestamp(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()
	timeout := ExpectationsTimeout

	tests := []struct {
		name           string
		modifyPod      func(*corev1.Pod)
		age            time.Duration
		expectedResult bool
	}{
		{
			name: "terminating pod with running ray container waits for pod disappearance",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating pod with terminated ray container is satisfied",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}},
				}}
			},
			expectedResult: true,
		},
		{
			name: "terminating pod with waiting ray container waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating scheduled pod missing ray container status waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodRunning
				// Only a sidecar status is reported. The Ray container may already
				// be running on an unreachable node, so keep waiting.
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "sidecar",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating pending pod missing ray container status waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodPending
			},
			expectedResult: false,
		},
		{
			name: "terminating failed pod missing ray container status is satisfied",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodFailed
			},
			expectedResult: true,
		},
		{
			name: "terminating succeeded pod with running ray container waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodSucceeded
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating failed pod with running ray container waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodFailed
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating pod with unknown phase but running ray container waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodUnknown
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating pod with pending phase but running ray container waits",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Spec.NodeName = "node-1"
				pod.Status.Phase = corev1.PodPending
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: false,
		},
		{
			name: "terminating unscheduled pod is satisfied",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Status.Phase = corev1.PodPending
			},
			expectedResult: true,
		},
		{
			name: "terminating running pod without node name is treated as never scheduled",
			modifyPod: func(pod *corev1.Pod) {
				pod.DeletionTimestamp = &now
				pod.Status.Phase = corev1.PodRunning
				pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
					Name:  "ray-worker",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}}
			},
			expectedResult: true,
		},
		{
			name: "pod without deletion timestamp waits",
			modifyPod: func(_ *corev1.Pod) {
				// No DeletionTimestamp yet: the DELETE has not been observed.
			},
			expectedResult: false,
		},
		{
			name: "pod without deletion timestamp waits even after timeout",
			modifyPod: func(_ *corev1.Pod) {
				// recordTimestamp is aged below; still no DeletionTimestamp.
			},
			age:            timeout + time.Second,
			expectedResult: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "test-pod", Namespace: "default"},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: "ray-worker"}},
				},
			}
			tt.modifyPod(testPod)
			if testPod.DeletionTimestamp != nil && len(testPod.Finalizers) == 0 {
				testPod.Finalizers = []string{"test/finalizer"}
			}
			fakeClient := clientFake.NewClientBuilder().WithObjects(testPod).Build()
			exp := &rayClusterScaleExpectationImpl{Client: fakeClient, itemsCache: nil}

			rp := &rayPod{
				name:            testPod.Name,
				namespace:       testPod.Namespace,
				action:          Delete,
				recordTimestamp: time.Now().Add(-tt.age),
			}
			assert.Equal(t, tt.expectedResult, exp.isPodScaled(ctx, rp))
			rp.action = WorkerDelete
			assert.Equal(t, testPod.DeletionTimestamp != nil, exp.isPodScaled(ctx, rp))
		})
	}
}

func TestIsPodScaledDeleteMissingRayStatusResolvedByTerminatedOrNotFound(t *testing.T) {
	ctx := context.Background()
	now := metav1.Now()

	newTerminatingPod := func() *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "test-pod",
				Namespace:         "default",
				Finalizers:        []string{"test/finalizer"},
				DeletionTimestamp: &now,
			},
			Spec: corev1.PodSpec{
				NodeName:   "node-1",
				Containers: []corev1.Container{{Name: "ray-worker"}},
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "sidecar",
					State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				}},
			},
		}
	}

	rp := &rayPod{
		name:            "test-pod",
		namespace:       "default",
		action:          Delete,
		recordTimestamp: time.Now(),
	}

	t.Run("Ray container Terminated satisfies", func(t *testing.T) {
		pod := newTerminatingPod()
		fakeClient := clientFake.NewClientBuilder().WithObjects(pod).Build()
		exp := &rayClusterScaleExpectationImpl{Client: fakeClient, itemsCache: nil}

		assert.False(t, exp.isPodScaled(ctx, rp), "sidecar-only status must keep the Delete expectation waiting")

		pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, corev1.ContainerStatus{
			Name:  "ray-worker",
			State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}},
		})
		require.NoError(t, fakeClient.Status().Update(ctx, pod))
		assert.True(t, exp.isPodScaled(ctx, rp), "Ray container Terminated must satisfy the Delete expectation")
	})

	t.Run("Pod NotFound satisfies", func(t *testing.T) {
		fakeClient := clientFake.NewClientBuilder().Build()
		exp := &rayClusterScaleExpectationImpl{Client: fakeClient, itemsCache: nil}
		assert.True(t, exp.isPodScaled(ctx, rp), "NotFound must satisfy the Delete expectation")
	})
}
