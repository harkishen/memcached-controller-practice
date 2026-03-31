/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	cachev1alpha1 "github.com/Harkishen-Singh/memcached-operator/api/v1alpha1"
)

var reconciledCount int64 = 0

// MemcachedReconciler reconciles a Memcached object
type MemcachedReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// SetupWithManager sets up the controller with the Manager.
func (r *MemcachedReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cachev1alpha1.Memcached{}).
		Named("memcached").
		Complete(r)
}

// +kubebuilder:rbac:groups=cache.exmaple.com,resources=memcacheds,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cache.exmaple.com,resources=memcacheds/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cache.exmaple.com,resources=memcacheds/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the Memcached object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.23.3/pkg/reconcile
func (r *MemcachedReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	reconciledCount++
	log.Info("Reconciling Memcached", "reconcile-count", reconciledCount)

	// Get the memcached instance of a memcached custom resource.
	memcached := &cachev1alpha1.Memcached{}
	err := r.Get(ctx, req.NamespacedName, memcached)
	if err != nil {
		if apierrors.IsNotFound(err) {
			// usually means that the resouce has been deleted or not created
			log.Info("memcached resource not found", "namespace", req.Namespace, "name", req.Name)
			return ctrl.Result{}, nil
		}
		log.Error(err, "error getting memcached")
		return ctrl.Result{}, err
	}

	if len(memcached.Status.Conditions) == 0 {
		_ = meta.SetStatusCondition(&memcached.Status.Conditions, metav1.Condition{
			Type: "Avaliable",
			Status: metav1.ConditionUnknown,
			Reason: "Reconciling",
			Message: "Starting reconciliation",
		})
		if err := r.Status().Update(ctx, memcached); err != nil {
			log.Error(err, "failed to update memcached status")
			return ctrl.Result{}, err
		}

		latestMemcached := &cachev1alpha1.Memcached{}
		if err = r.Get(ctx, req.NamespacedName, latestMemcached); err != nil {
			log.Error(err, "failed to re-fetch memcache even after updating the status condition")
			return ctrl.Result{}, err
		}
	}

	found := &appsv1.Deployment{}
	if err = r.Get(ctx, req.NamespacedName, found); err != nil {
		if apierrors.IsNotFound(err) {
			// deployment does not exist, create it
			dep, err := r.deploymentForMemcached(memcached)
			if err != nil {
				log.Error(err, "failed to define new deployment for memcached")
				return ctrl.Result{}, err
			}
			if err = r.Create(ctx, dep); err != nil {
				log.Error(err, "failed to create new deployment for memcached")
				return ctrl.Result{}, err
			}

			return ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		// Some other error occurred
		log.Error(err, "failed to get deployment for memcached")
		return ctrl.Result{}, err
	}

	desiredReplicas := int32(0)
	if memcached.Spec.Size != nil {
		desiredReplicas = *memcached.Spec.Size
	}

	if found.Spec.Replicas == nil || *found.Spec.Replicas != desiredReplicas {
		found.Spec.Replicas = ptr.To(desiredReplicas)
		if err = r.Update(ctx, found); err != nil {
			log.Error(err, "failed to update replicas to desired replicas", "desired", desiredReplicas)

			if err = r.Get(ctx, req.NamespacedName, memcached); err != nil {
				log.Error(err, "failed to re-fetch memcached even after failing to update deployment replicas")
				return ctrl.Result{}, err
			}

			meta.SetStatusCondition(&memcached.Status.Conditions, metav1.Condition{
				Type: "available",
				Status: metav1.ConditionFalse,
				Reason: "Resizing",
				Message: fmt.Sprintf("Failed to update the size for the custom resource (%s): (%s)", memcached.Name, err),
			})

			if err = r.Status().Update(ctx, memcached); err != nil {
				log.Error(err, "failed to update memcached status after failing to update deployment replicas")
				return ctrl.Result{}, err
			}

			return ctrl.Result{}, err
		}

		return ctrl.Result{RequeueAfter: time.Second}, nil
	}

	meta.SetStatusCondition(&memcached.Status.Conditions, metav1.Condition{
		Type: "available",
		Status: metav1.ConditionTrue,
		Reason: "Reconciling",
		Message: fmt.Sprintf("Deployment for custom resource (%s) with %d replicas created successfully", memcached.Name, desiredReplicas),
	})

	if err := r.Status().Update(ctx, memcached); err != nil {
		log.Error(err, "failed to update memcached status after setting available condition")
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *MemcachedReconciler) deploymentForMemcached(memcached *cachev1alpha1.Memcached) (*appsv1.Deployment, error) {
	image := "memcached:1.6.26-alpine3.19"

	dep := &appsv1.Deployment{
        ObjectMeta: metav1.ObjectMeta{
            Name:      memcached.Name,
            Namespace: memcached.Namespace,
        },
        Spec: appsv1.DeploymentSpec{
            Replicas: memcached.Spec.Size,
            Selector: &metav1.LabelSelector{
                MatchLabels: map[string]string{"app.kubernetes.io/name": "project"},
            },
            Template: corev1.PodTemplateSpec{
                ObjectMeta: metav1.ObjectMeta{
                    Labels: map[string]string{"app.kubernetes.io/name": "project"},
                },
                Spec: corev1.PodSpec{
                    SecurityContext: &corev1.PodSecurityContext{
                        RunAsNonRoot: ptr.To(true),
                        SeccompProfile: &corev1.SeccompProfile{
                            Type: corev1.SeccompProfileTypeRuntimeDefault,
                        },
                    },
                    Containers: []corev1.Container{{
                        Image:           image,
                        Name:            "memcached",
                        ImagePullPolicy: corev1.PullIfNotPresent,
                        // Ensure restrictive context for the container
                        // More info: https://kubernetes.io/docs/concepts/security/pod-security-standards/#restricted
                        SecurityContext: &corev1.SecurityContext{
                            RunAsNonRoot:             ptr.To(true),
                            RunAsUser:                ptr.To(int64(1001)),
                            AllowPrivilegeEscalation: ptr.To(false),
                            Capabilities: &corev1.Capabilities{
                                Drop: []corev1.Capability{
                                    "ALL",
                                },
                            },
                        },
                        Ports: []corev1.ContainerPort{{
                            ContainerPort: 11211,
                            Name:          "memcached",
                        }},
                        Command: []string{"memcached", "--memory-limit=64", "-o", "modern", "-v"},
                    }},
                },
            },
        },
    }
	if err := ctrl.SetControllerReference(memcached, dep, r.Scheme); err != nil {
		return nil, err
	}
	return dep, nil
}
