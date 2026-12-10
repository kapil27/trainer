/*
Copyright 2024 The Kubeflow Authors.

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

package webhooks

import (
	"context"
	"fmt"

	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	trainer "github.com/kubeflow/trainer/v2/pkg/apis/trainer/v1alpha1"
	"github.com/kubeflow/trainer/v2/pkg/constants"
	"github.com/kubeflow/trainer/v2/pkg/runtime"
	trainingruntime "github.com/kubeflow/trainer/v2/pkg/util/trainingruntime"
)

type ClusterTrainingRuntimeWebhook struct {
	runtimes             map[string]runtime.Runtime
	secretAccessReviewer secretAccessReviewer
}

func setupWebhookForClusterTrainingRuntime(mgr ctrl.Manager, run map[string]runtime.Runtime) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(&trainer.ClusterTrainingRuntime{}).
		WithValidator(&ClusterTrainingRuntimeWebhook{
			runtimes:             run,
			secretAccessReviewer: &subjectAccessReviewer{client: mgr.GetClient()},
		}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-trainer-kubeflow-org-v1alpha1-clustertrainingruntime,mutating=false,failurePolicy=fail,sideEffects=None,groups=trainer.kubeflow.org,resources=clustertrainingruntimes,verbs=create;update,versions=v1alpha1,name=validator.clustertrainingruntime.trainer.kubeflow.org,admissionReviewVersions=v1

var _ webhook.CustomValidator = (*ClusterTrainingRuntimeWebhook)(nil)

func (w *ClusterTrainingRuntimeWebhook) ValidateCreate(ctx context.Context, obj apiruntime.Object) (admission.Warnings, error) {
	clTrainingRuntime := obj.(*trainer.ClusterTrainingRuntime)
	log := ctrl.LoggerFrom(ctx).WithName("clustertrainingruntime-webhook")
	log.V(5).Info("Validating create", "clusterTrainingRuntime", klog.KObj(clTrainingRuntime))
	var warnings admission.Warnings
	if trainingruntime.IsSupportDeprecated(clTrainingRuntime.Labels) {
		warnings = append(warnings, fmt.Sprintf(
			"ClusterTrainingRuntime \"%s\" is deprecated and will be removed in a future release of Kubeflow Trainer. See runtime deprecation policy: %s",
			clTrainingRuntime.Name,
			constants.RuntimeDeprecationPolicyURL,
		))
	}
	if errors := validateReplicatedJobs(clTrainingRuntime.Spec.Template.Spec.ReplicatedJobs); len(errors) > 0 {
		return warnings, errors.ToAggregate()
	}
	return warnings, validateSecretKeyRefAccess(
		ctx,
		w.secretAccessReviewer,
		"",
		secretReferenceSource{value: clTrainingRuntime.Spec, path: field.NewPath("spec")},
	).ToAggregate()
}

func (w *ClusterTrainingRuntimeWebhook) ValidateUpdate(ctx context.Context, oldObj apiruntime.Object, newObj apiruntime.Object) (admission.Warnings, error) {
	clTrainingRuntimeNew := newObj.(*trainer.ClusterTrainingRuntime)
	log := ctrl.LoggerFrom(ctx).WithName("clustertrainingruntime-webhook")
	log.V(5).Info("Validating update", "clusterTrainingRuntime", klog.KObj(clTrainingRuntimeNew))
	if errors := validateReplicatedJobs(clTrainingRuntimeNew.Spec.Template.Spec.ReplicatedJobs); len(errors) > 0 {
		return nil, errors.ToAggregate()
	}
	return nil, validateSecretKeyRefAccess(
		ctx,
		w.secretAccessReviewer,
		"",
		secretReferenceSource{value: clTrainingRuntimeNew.Spec, path: field.NewPath("spec")},
	).ToAggregate()
}

func (w *ClusterTrainingRuntimeWebhook) ValidateDelete(context.Context, apiruntime.Object) (admission.Warnings, error) {
	return nil, nil
}
