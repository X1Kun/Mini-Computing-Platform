//go:build integration

package integration

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	authv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes/scheme"
	rbacclient "k8s.io/client-go/kubernetes/typed/rbac/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func restrictedAccount(t *testing.T, ctx context.Context, fixture kindFixture, account, blockedVerb string) (string, func(context.Context) error) {
	t.Helper()
	config, core, namespace, workers := fixture.config, fixture.core, fixture.namespace, fixture.workers
	rbac, err := rbacclient.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(filepath.Join("..", "..", "config", "kind", "api-rbac.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	clusterRoleName := namespace + "-" + account
	var restore func(context.Context) error
	for {
		var raw runtime.RawExtension
		err := decoder.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		obj, _, err := scheme.Codecs.UniversalDeserializer().Decode(raw.Raw, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		switch obj := obj.(type) {
		case *corev1.ServiceAccount:
			obj.Name, obj.Namespace = account, namespace
			_, err = core.ServiceAccounts(namespace).Create(ctx, obj, metav1.CreateOptions{})
		case *rbacv1.Role:
			obj.Name, obj.Namespace = account, namespace
			fullRole := obj.DeepCopy()
			if blockedVerb != "" {
				for i := range obj.Rules {
					rule := &obj.Rules[i]
					if slices.Contains(rule.Resources, "jobs") {
						rule.Verbs = slices.DeleteFunc(rule.Verbs, func(verb string) bool { return verb == blockedVerb })
					}
				}
			}
			roles := rbac.Roles(namespace)
			created, createErr := roles.Create(ctx, obj, metav1.CreateOptions{})
			err = createErr
			if err == nil && blockedVerb != "" {
				fullRole.ResourceVersion = created.ResourceVersion
				restore = func(ctx context.Context) error {
					_, err := roles.Update(ctx, fullRole, metav1.UpdateOptions{})
					return err
				}
			}
		case *rbacv1.RoleBinding:
			obj.Name, obj.Namespace, obj.RoleRef.Name = account, namespace, account
			obj.Subjects[0].Name, obj.Subjects[0].Namespace = account, namespace
			_, err = rbac.RoleBindings(namespace).Create(ctx, obj, metav1.CreateOptions{})
		case *rbacv1.ClusterRole:
			obj.Name = clusterRoleName
			obj.Rules[0].ResourceNames = []string{namespace}
			obj.Rules[1].ResourceNames = []string{workers[0].Name, workers[1].Name}
			if created, createErr := rbac.ClusterRoles().Create(ctx, obj, metav1.CreateOptions{}); createErr == nil {
				cleanupRBAC(t, created, rbac.ClusterRoles().Delete)
			} else {
				err = createErr
			}
		case *rbacv1.ClusterRoleBinding:
			obj.Name, obj.RoleRef.Name = clusterRoleName, clusterRoleName
			obj.Subjects[0].Name, obj.Subjects[0].Namespace = account, namespace
			if created, createErr := rbac.ClusterRoleBindings().Create(ctx, obj, metav1.CreateOptions{}); createErr == nil {
				cleanupRBAC(t, created, rbac.ClusterRoleBindings().Delete)
			} else {
				err = createErr
			}
		default:
			t.Fatalf("unexpected RBAC manifest object %T", obj)
		}
		if err != nil {
			t.Fatal(err)
		}
	}

	token, err := core.ServiceAccounts(namespace).CreateToken(ctx, account, &authv1.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "restricted.kubeconfig")
	kubeconfig := clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{namespace: {
			Server: config.Host, CertificateAuthority: config.CAFile, CertificateAuthorityData: config.CAData,
			TLSServerName: config.ServerName, InsecureSkipTLSVerify: config.Insecure,
		}},
		AuthInfos:      map[string]*clientcmdapi.AuthInfo{account: {Token: token.Status.Token}},
		Contexts:       map[string]*clientcmdapi.Context{account: {Cluster: namespace, AuthInfo: account, Namespace: namespace}},
		CurrentContext: account,
	}
	if err := clientcmd.WriteToFile(kubeconfig, path); err != nil {
		t.Fatal(err)
	}
	return path, restore
}

func cleanupRBAC(t *testing.T, obj metav1.Object, delete func(context.Context, string, metav1.DeleteOptions) error) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		uid := obj.GetUID()
		err := delete(ctx, obj.GetName(), metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		if err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("remove %s: %v", obj.GetName(), err)
		}
	})
}
