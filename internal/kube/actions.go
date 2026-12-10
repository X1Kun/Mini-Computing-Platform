package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/remotecommand"
)

func (c *Client) CreateSuspendedJob(ctx context.Context, t task.Task) (task.Job, error) {
	job := c.buildJob(t)
	suspend := true
	job.Spec.Suspend = &suspend
	return c.createJob(ctx, job)
}

func (c *Client) SuspendJob(ctx context.Context, observed task.Job) (task.Job, error) {
	if observed.ResourceVersion == "" || observed.UID == "" {
		return task.Job{}, errors.New("Job suspension requires a verified UID and resourceVersion")
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]string{"resourceVersion": observed.ResourceVersion, "uid": observed.UID},
		"spec":     map[string]bool{"suspend": true},
	})
	if err != nil {
		return task.Job{}, err
	}
	job := new(batchv1.Job)
	err = c.batch.RESTClient().Patch(types.MergePatchType).Namespace(c.config.Namespace).
		Resource("jobs").Name(observed.Name).MaxRetries(0).Body(patch).Do(ctx).Into(job)
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return task.Job{}, task.ErrJobChanged
	}
	if err != nil {
		return task.Job{}, err
	}
	return jobObservation(job), nil
}

func (c *Client) SignalCompletion(ctx context.Context, podName string) error {
	request := c.core.RESTClient().Post().Namespace(c.config.Namespace).Resource("pods").
		Name(podName).SubResource("exec").VersionedParams(&corev1.PodExecOptions{
		Container: workerName, Command: []string{"touch", "/tmp/complete"}, Stdout: true,
	}, scheme.ParameterCodec)
	executor, err := remotecommand.NewSPDYExecutor(c.rest, http.MethodPost, request.URL())
	if err != nil {
		return err
	}
	return executor.StreamWithContext(ctx, remotecommand.StreamOptions{Stdout: io.Discard})
}
