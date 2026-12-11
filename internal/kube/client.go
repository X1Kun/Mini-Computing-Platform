package kube

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/X1Kun/Mini-Computing-Platform/internal/task"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	batchclient "k8s.io/client-go/kubernetes/typed/batch/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

const (
	TaskAnnotation  = "demo.example.com/task-id"
	defaultResource = corev1.ResourceName("demo.example.com/gpu")
	gpuScheduler    = "gpu-binpack"
	workerName      = "worker"
	durationEnv     = "SIM_DURATION_SECONDS"
)

type Config struct {
	Context       string
	Namespace     string
	WorkerNodes   []string
	GPUResource   string
	TemplatePath  string
	WorkerImage   string
	WrapTransport func(http.RoundTripper) http.RoundTripper
}

type Client struct {
	core     coreclient.CoreV1Interface
	batch    batchclient.BatchV1Interface
	config   Config
	template *batchv1.Job
	gpu      corev1.ResourceName
	rest     *rest.Config
}

func New(config Config) (*Client, error) {
	template, err := loadTemplate(config.TemplatePath)
	if err != nil {
		return nil, err
	}
	loading := clientcmd.NewDefaultClientConfigLoadingRules()
	overrides := &clientcmd.ConfigOverrides{CurrentContext: config.Context}
	restConfig, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loading, overrides).ClientConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig context %q: %w", config.Context, err)
	}
	restConfig.Wrap(config.WrapTransport)
	core, err := coreclient.NewForConfig(restConfig)
	if err != nil {
		return nil, err
	}
	batch, err := batchclient.NewForConfig(restConfig)
	if err != nil {
		return nil, err
	}
	return &Client{
		core: core, batch: batch, config: config, template: template, rest: restConfig,
		gpu: corev1.ResourceName(config.GPUResource),
	}, nil
}

func loadTemplate(path string) (*batchv1.Job, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read Job template: %w", err)
	}
	var job batchv1.Job
	if err := yaml.UnmarshalStrict(content, &job); err != nil {
		return nil, fmt.Errorf("decode Job template: %w", err)
	}
	pod := job.Spec.Template.Spec
	if job.APIVersion != "batch/v1" || job.Kind != "Job" ||
		job.Spec.Completions == nil || *job.Spec.Completions != 1 ||
		job.Spec.Parallelism == nil || *job.Spec.Parallelism != 1 ||
		job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 ||
		job.Spec.TTLSecondsAfterFinished != nil || (job.Spec.Suspend != nil && *job.Spec.Suspend) ||
		pod.RestartPolicy != corev1.RestartPolicyNever || pod.NodeName != "" ||
		len(pod.Containers) != 1 || pod.Containers[0].Name != workerName {
		return nil, fmt.Errorf("Job template must describe one naturally completing worker, with no retries, TTL, suspension or preassigned node")
	}
	switch pod.SchedulerName {
	case "", corev1.DefaultSchedulerName, gpuScheduler:
	default:
		return nil, fmt.Errorf("unsupported Job template scheduler %q", pod.SchedulerName)
	}
	return &job, nil
}

func (c *Client) buildJob(t task.Task) *batchv1.Job {
	job := c.template.DeepCopy()
	job.Name, job.Namespace, job.GenerateName = t.JobName, t.Namespace, ""
	if job.Annotations == nil {
		job.Annotations = make(map[string]string)
	}
	job.Annotations[TaskAnnotation] = t.ID
	worker := &job.Spec.Template.Spec.Containers[0]
	if c.config.WorkerImage != "" {
		worker.Image = c.config.WorkerImage
	}
	worker.Env = setDuration(worker.Env, t.DurationSeconds)
	quantity := *resource.NewQuantity(int64(t.GPUCount), resource.DecimalSI)
	if worker.Resources.Requests == nil {
		worker.Resources.Requests = make(corev1.ResourceList)
	}
	if worker.Resources.Limits == nil {
		worker.Resources.Limits = make(corev1.ResourceList)
	}
	delete(worker.Resources.Requests, defaultResource)
	delete(worker.Resources.Limits, defaultResource)
	worker.Resources.Requests[c.gpu], worker.Resources.Limits[c.gpu] = quantity, quantity
	return job
}

func setDuration(env []corev1.EnvVar, duration int) []corev1.EnvVar {
	entry := corev1.EnvVar{Name: durationEnv, Value: strconv.Itoa(duration)}
	for i := range env {
		if env[i].Name == durationEnv {
			env[i] = entry
			return env
		}
	}
	return append(env, entry)
}

func (c *Client) NamespaceUID(ctx context.Context) (string, error) {
	ns, err := c.core.Namespaces().Get(ctx, c.config.Namespace, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	if ns.UID == "" || ns.Status.Phase != corev1.NamespaceActive {
		return "", fmt.Errorf("namespace %s has no active UID (phase %s)", ns.Name, ns.Status.Phase)
	}
	return string(ns.UID), nil
}

func (c *Client) Nodes(ctx context.Context) ([]task.Node, error) {
	nodes := make([]task.Node, 0, len(c.config.WorkerNodes))
	for _, name := range c.config.WorkerNodes {
		node, err := c.core.Nodes().Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		capacity := node.Status.Allocatable[c.gpu]
		available := false
		for _, condition := range node.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				available = condition.Status == corev1.ConditionTrue && !node.Spec.Unschedulable &&
					node.DeletionTimestamp == nil
				break
			}
		}
		nodes = append(nodes, task.Node{Name: node.Name, Allocatable: int(capacity.Value()), Available: available})
	}
	return nodes, nil
}

func (c *Client) GetJob(ctx context.Context, name string) (task.Job, error) {
	job, err := c.batch.Jobs(c.config.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return task.Job{}, task.ErrJobNotFound
	}
	if err != nil {
		return task.Job{}, err
	}
	return jobObservation(job), nil
}

func (c *Client) CreateJob(ctx context.Context, t task.Task) (task.Job, error) {
	return c.createJob(ctx, c.buildJob(t))
}

func (c *Client) createJob(ctx context.Context, manifest *batchv1.Job) (task.Job, error) {
	job := new(batchv1.Job)
	// Every Create must have its own persisted attempt. An SDK retry could
	// hide an ambiguous earlier response behind a later definitive rejection.
	err := c.batch.RESTClient().Post().Namespace(c.config.Namespace).Resource("jobs").
		MaxRetries(0).Body(manifest).Do(ctx).Into(job)
	switch {
	case apierrors.IsAlreadyExists(err):
		return task.Job{}, task.ErrJobAlreadyExists
	case apierrors.ReasonForError(err) == metav1.StatusReasonInvalid:
		return task.Job{}, fmt.Errorf("%w: %v", task.ErrJobRejected, err)
	case err != nil:
		return task.Job{}, err
	default:
		return jobObservation(job), nil
	}
}

func jobObservation(job *batchv1.Job) task.Job {
	observation := task.Job{
		Name: job.Name, UID: string(job.UID), TaskID: job.Annotations[TaskAnnotation],
		ResourceVersion: job.ResourceVersion, SuspendRequested: job.Spec.Suspend != nil && *job.Spec.Suspend,
	}
	for _, condition := range job.Status.Conditions {
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case batchv1.JobSuspended:
			observation.Suspended = true
			continue
		case batchv1.JobComplete:
			observation.Status = task.Completed
		case batchv1.JobFailed:
			observation.Status = task.Failed
		default:
			continue
		}
		observation.Reason, observation.Message = condition.Reason, condition.Message
		observation.FinishedAt = observedTime(condition.LastTransitionTime)
		if job.Status.CompletionTime != nil {
			observation.FinishedAt = observedTime(*job.Status.CompletionTime)
		}
	}
	return observation
}

func (c *Client) Pods(ctx context.Context, jobUID string) ([]task.Pod, error) {
	// Jobs with manual selectors can own Pods without the default controller UID label.
	pods, err := c.core.Pods(c.config.Namespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	observations := make([]task.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		owner := podJobOwner(pod)
		if owner == nil ||
			(jobUID != "" && string(owner.UID) != jobUID) {
			continue
		}
		observation := podObservation(pod, c.gpu)
		observation.JobUID = string(owner.UID)
		observations = append(observations, observation)
	}
	return observations, nil
}

func podJobOwner(pod *corev1.Pod) *metav1.OwnerReference {
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.Kind != "Job" || owner.APIVersion != "batch/v1" || owner.UID == "" {
		return nil
	}
	return owner
}

func podObservation(pod *corev1.Pod, gpu corev1.ResourceName) task.Pod {
	observation := task.Pod{
		Name: pod.Name,
		Node: pod.Spec.NodeName, Terminal: pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed,
		Terminating: pod.DeletionTimestamp != nil,
	}
	for _, container := range pod.Spec.Containers {
		if container.Name == workerName {
			quantity := container.Resources.Requests[gpu]
			observation.GPUCount = int(quantity.Value())
			break
		}
	}
	if observation.Node == "" {
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse {
				observation.Reason, observation.Message = condition.Reason, condition.Message
				break
			}
		}
	}
	for _, worker := range pod.Status.ContainerStatuses {
		if worker.Name != workerName {
			continue
		}
		switch {
		case worker.State.Running != nil && !observation.Terminal:
			observation.WorkerRunning = true
			observation.StartedAt = observedTime(worker.State.Running.StartedAt)
		case worker.State.Waiting != nil && observation.Node != "":
			observation.Reason, observation.Message = worker.State.Waiting.Reason, worker.State.Waiting.Message
		case worker.State.Terminated != nil:
			exit := int(worker.State.Terminated.ExitCode)
			observation.ExitCode = &exit
			observation.StartedAt = observedTime(worker.State.Terminated.StartedAt)
			observation.Reason, observation.Message = worker.State.Terminated.Reason, worker.State.Terminated.Message
		}
		break
	}
	return observation
}

func observedTime(source metav1.Time) *time.Time {
	if source.IsZero() {
		return nil
	}
	utc := source.UTC()
	return &utc
}
