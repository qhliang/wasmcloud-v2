package runtime

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"go.wasmcloud.dev/runtime-operator/v2/api/condition"

	runtimev1alpha1 "go.wasmcloud.dev/runtime-operator/v2/api/runtime/v1alpha1"
)

const (
	workloadDeploymentReconcileInterval = 1 * time.Minute
	workloadDeploymentNameIndex         = "workload.deployment.name"
	// workloadDeploymentNameLabel is stamped onto the ReplicaSets a deployment
	// owns and exposed via the /scale subresource's selector so HPA/KEDA can
	// identify the deployment's workloads.
	workloadDeploymentNameLabel = "runtime.wasmcloud.dev/workload-deployment"
)

// WorkloadDeploymentReconciler reconciles a WorkloadReplicaSet object
type WorkloadDeploymentReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	reconciler condition.AnyConditionedReconciler
}

func (r *WorkloadDeploymentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	return r.reconciler.Reconcile(ctx, req)
}

func (r *WorkloadDeploymentReconciler) reconcileArtifacts(ctx context.Context, deployment *runtimev1alpha1.WorkloadDeployment) error {
	for _, configArtifact := range deployment.Spec.Artifacts {
		artifact := &runtimev1alpha1.Artifact{}
		if err := r.Get(ctx, client.ObjectKey{Name: configArtifact.ArtifactFrom.Name, Namespace: deployment.Namespace}, artifact); err != nil {
			if client.IgnoreNotFound(err) == nil {
				return condition.ErrStatusUnknown(fmt.Errorf("artifact %s not found", configArtifact.ArtifactFrom.Name))
			}
			return err
		}
		if !artifact.Status.AllTrue(runtimev1alpha1.ArtifactConditionPublished) {
			return condition.ErrStatusUnknown(fmt.Errorf("artifact %s not published", configArtifact.ArtifactFrom.Name))
		}
	}

	return nil
}

func (r *WorkloadDeploymentReconciler) reconcileSync(ctx context.Context, deployment *runtimev1alpha1.WorkloadDeployment) error {
	if !deployment.Status.AllTrue(runtimev1alpha1.WorkloadDeploymentConditionArtifact) {
		return condition.ErrStatusUnknown(fmt.Errorf("artifacts not ready"))
	}

	if deployment.Status.CurrentReplicaSet == nil {
		return condition.ErrStatusUnknown(fmt.Errorf("no Active Replicas"))
	}

	currentReplica := &runtimev1alpha1.WorkloadReplicaSet{}

	if err := r.Get(ctx, client.ObjectKey{Name: deployment.Status.CurrentReplicaSet.Name, Namespace: deployment.Namespace}, currentReplica); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return condition.ErrStatusUnknown(fmt.Errorf("current ReplicaSet not found"))
		}
		return err
	}

	templateCopy := deployment.Spec.Template.DeepCopy()
	if err := resolveArtifacts(ctx, r.Client, deployment.Namespace, templateCopy, deployment.Spec.Artifacts); err != nil {
		return err
	}
	if deployment.Spec.Kubernetes != nil {
		templateCopy.Spec.Kubernetes = deployment.Spec.Kubernetes.DeepCopy()
	}

	if want, got := currentReplica.Spec.Template.Hash(), templateCopy.Hash(); want != got {
		return fmt.Errorf("template hash mismatch: want %s, got %s", want, got)
	}

	return nil
}

func (r *WorkloadDeploymentReconciler) reconcileDeploy(ctx context.Context, deployment *runtimev1alpha1.WorkloadDeployment) error {
	// Nothing to do if deployment is synced
	if deployment.Status.AllTrue(
		runtimev1alpha1.WorkloadDeploymentConditionArtifact,
		runtimev1alpha1.WorkloadDeploymentConditionSync) {
		return nil
	}

	// cant proceed if artifacts are not ready
	if !deployment.Status.AllTrue(runtimev1alpha1.WorkloadDeploymentConditionArtifact) {
		return condition.ErrStatusUnknown(fmt.Errorf("artifacts not ready"))
	}

	replicaSetTemplate := deployment.Spec.WorkloadReplicaSetSpec.DeepCopy()
	if err := resolveArtifacts(ctx, r.Client, deployment.Namespace, &replicaSetTemplate.Template, deployment.Spec.Artifacts); err != nil {
		return err
	}

	// Propagate deployment-level service reference into each workload's spec
	// so the WorkloadRouteReconciler can find it via the field index.
	if deployment.Spec.Kubernetes != nil {
		replicaSetTemplate.Template.Spec.Kubernetes = deployment.Spec.Kubernetes.DeepCopy()
	}

	// ⚠️ 名字**由模板 hash 决定**（而不是 `randHash()`）。
	//
	// 旧实现用随机后缀 ⇒ 同一模板被并发/重复 reconcile 时会各建一个，且永远不会
	// `AlreadyExists`；再叠加「Create 先于 status 落库」「status patch 无乐观锁」
	// 以及 `Owns()` 立刻重入队，一次 spec 变更可能建出两个甚至更多 WRS
	// （上游 issue #5786；本仓 2026-11-02 线上在 apiserver 抖动期间放大到 2750 个）。
	//
	// 用内容 hash 命名后，重复 Create 会稳定地撞 `AlreadyExists` ⇒ 收养已有对象即可，
	// 天然幂等。回滚到「同名 WRS 正在删除」的模板时，等它删完再建（见下面的
	// terminating 分支），不再产生新名字。
	replicaSetName := fmt.Sprintf("%s-%s", deployment.Name, replicaSetTemplate.Template.Hash())

	// Copy the deployment's labels and stamp the managed selector label so the
	// /scale subresource's selector actually matches this deployment's
	// ReplicaSets. Build a fresh map to avoid mutating deployment.Labels.
	replicaSetLabels := make(map[string]string, len(deployment.Labels)+1)
	for k, v := range deployment.Labels {
		replicaSetLabels[k] = v
	}
	replicaSetLabels[workloadDeploymentNameLabel] = deployment.Name

	newReplicaSet := &runtimev1alpha1.WorkloadReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   deployment.Namespace,
			Name:        replicaSetName,
			Labels:      replicaSetLabels,
			Annotations: deployment.Annotations,
		},
		Spec: *replicaSetTemplate,
	}
	if err := controllerutil.SetControllerReference(deployment, newReplicaSet, r.Scheme); err != nil {
		return err
	}
	if err := r.Create(ctx, newReplicaSet); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return err
		}
		// ⚠️ **收养**：同名 WRS 已经存在（重复 reconcile / 竞态的另一轮建的）。
		// 必须确认它确实属于**这个** deployment —— 同名 WD 被删除重建后，
		// 旧 WRS 的 ownerRef 指向的是旧 UID（上游 draft PR #5817 修的就是这类
		// 按名字匹配的坑）。
		existing := &runtimev1alpha1.WorkloadReplicaSet{}
		if err := r.Get(ctx, client.ObjectKey{Namespace: deployment.Namespace, Name: replicaSetName}, existing); err != nil {
			return err
		}
		owner := metav1.GetControllerOf(existing)
		if owner == nil || owner.UID != deployment.UID {
			// 别人的遗留对象：删掉，下一轮用干净的再建（不能让同名对象卡住部署）。
			if existing.DeletionTimestamp.IsZero() {
				if err := r.Delete(ctx, existing); err != nil && !apierrors.IsNotFound(err) {
					return err
				}
			}
			return condition.ErrStatusUnknown(fmt.Errorf(
				"replica set %s exists but is not controlled by this deployment (owner=%v)", replicaSetName, owner))
		}
		if !existing.DeletionTimestamp.IsZero() {
			// 同名但正在删除（回滚到刚被替换掉的模板会走到这里）：等它删完再建，
			// 绝不换一个新名字绕过去（那样又会开始堆积）。
			return condition.ErrStatusUnknown(fmt.Errorf("replica set %s is terminating", replicaSetName))
		}
	}

	// ⚠️ 只有在「当前指向的确实是另一个 WRS」时才把它记为 previous：收养路径下
	// `current` 已经等于本次的 `replicaSetName`，再记一次会让 reconcileScale
	// 把刚收养的对象当成 previous 留到下一轮。
	if deployment.Spec.DeployPolicy != runtimev1alpha1.WorkloadDeployPolicyRecreate &&
		deployment.Status.CurrentReplicaSet != nil &&
		deployment.Status.CurrentReplicaSet.Name != replicaSetName {
		// the default policy is rolling
		deployment.Status.PreviousReplicaSet = deployment.Status.CurrentReplicaSet
	}
	deployment.Status.CurrentReplicaSet = &corev1.LocalObjectReference{Name: replicaSetName}

	// Skip remaining reconciliation steps & update API Server because we touched a '.Status' field
	condition.ForceStatusUpdate(ctx)
	return condition.ErrSkipReconciliation()
}

func (r *WorkloadDeploymentReconciler) reconcileScale(ctx context.Context, deployment *runtimev1alpha1.WorkloadDeployment) error {
	if !deployment.Status.AllTrue(runtimev1alpha1.WorkloadDeploymentConditionSync, runtimev1alpha1.WorkloadDeploymentConditionDeploy) {
		return condition.ErrStatusUnknown(fmt.Errorf("deployment is not synced or not deployed"))
	}

	if deployment.Status.CurrentReplicaSet == nil {
		return fmt.Errorf("current ReplicaSet is nil")
	}
	curSetName := deployment.Status.CurrentReplicaSet.Name

	var prevSetName string
	if deployment.Status.PreviousReplicaSet != nil {
		prevSetName = deployment.Status.PreviousReplicaSet.Name
	}

	currentReplica := &runtimev1alpha1.WorkloadReplicaSet{}
	if err := r.Get(ctx, client.ObjectKey{
		Namespace: deployment.Namespace,
		Name:      curSetName,
	}, currentReplica); err != nil {
		return err
	}

	// If all we touched was the replica-count, update-it
	if deployment.Spec.Replicas != nil {
		currentReplica.Spec.Replicas = deployment.Spec.Replicas
		if err := r.Update(ctx, currentReplica); err != nil {
			return err
		}
	}

	expectedReplicas := int32(0)
	if deployment.Spec.Replicas != nil {
		expectedReplicas = *deployment.Spec.Replicas
	}
	currentReplicas := int32(0)
	readyReplicas := int32(0)
	unavailableReplicas := int32(0)

	// Delete any ReplicaSet except current & previous
	replicaSets := &runtimev1alpha1.WorkloadReplicaSetList{}
	if err := r.List(ctx, replicaSets, client.InNamespace(deployment.Namespace), client.MatchingFields{workloadDeploymentNameIndex: deployment.Name}); err != nil {
		return err
	}
	for _, rs := range replicaSets.Items {
		if rsStatus := rs.Status.Replicas; rsStatus != nil {
			currentReplicas += rsStatus.Current
			readyReplicas += rsStatus.Ready
			unavailableReplicas += rsStatus.Unavailable
		}
		if rs.Name == curSetName || rs.Name == prevSetName {
			continue
		}
		if err := r.Delete(ctx, &rs); err != nil {
			return err
		}
	}

	condition.ForceStatusUpdate(ctx)
	deploymentStatus := &runtimev1alpha1.ReplicaSetStatus{
		Expected:    expectedReplicas,
		Current:     currentReplicas,
		Ready:       readyReplicas,
		Unavailable: unavailableReplicas,
	}
	deployment.Status.Replicas = deploymentStatus

	// Populate the flat /scale subresource fields (statusReplicasPath +
	// selectorpath) so HPA/KEDA can read the current replica count and a
	// non-empty selector. Set even on the not-available path below so status
	// reflects what the operator observed.
	deployment.Status.CurrentReplicas = currentReplicas
	deployment.Status.Selector = labels.Set{workloadDeploymentNameLabel: deployment.Name}.String()

	// Gate Scale on the active ReplicaSet actually being available, so
	// WorkloadDeployment.Ready==True implies the underlying Workload is
	// running on a host. Without this, fresh deploys flip Ready=True the
	// moment the RS exists, before any workload has been placed.
	if !currentReplica.Status.IsAvailable() {
		return condition.ErrStatusUnknown(fmt.Errorf(
			"current ReplicaSet not available yet: ready=%d unavailable=%d expected=%d",
			readyReplicas, unavailableReplicas, expectedReplicas))
	}

	if prevSetName != "" {
		if err := r.Delete(ctx, &runtimev1alpha1.WorkloadReplicaSet{
			ObjectMeta: metav1.ObjectMeta{
				Name:      prevSetName,
				Namespace: deployment.Namespace,
			},
		}); err != nil {
			if client.IgnoreNotFound(err) != nil {
				return err
			}
		}

		deployment.Status.PreviousReplicaSet = nil
		return condition.ErrSkipReconciliation()
	}

	return nil
}

func (r *WorkloadDeploymentReconciler) reconcileReady(_ context.Context, deployment *runtimev1alpha1.WorkloadDeployment) error {
	if !deployment.Status.AllTrue(
		runtimev1alpha1.WorkloadDeploymentConditionArtifact,
		runtimev1alpha1.WorkloadDeploymentConditionSync,
		runtimev1alpha1.WorkloadDeploymentConditionDeploy,
		runtimev1alpha1.WorkloadDeploymentConditionScale) {
		return condition.ErrStatusUnknown(fmt.Errorf("deployment is not synced, deployed or scaled"))
	}
	return nil
}

// SetupWithManager sets up the controller with the Manager.
// +kubebuilder:rbac:groups=runtime.wasmcloud.dev,resources=workloaddeployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=runtime.wasmcloud.dev,resources=workloaddeployments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=runtime.wasmcloud.dev,resources=workloaddeployments/finalizers,verbs=update

func (r *WorkloadDeploymentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	reconciler := condition.NewConditionedReconciler(
		r.Client,
		r.Scheme,
		&runtimev1alpha1.WorkloadDeployment{},
		workloadDeploymentReconcileInterval)

	reconciler.SetCondition(runtimev1alpha1.WorkloadDeploymentConditionArtifact, r.reconcileArtifacts)
	reconciler.SetCondition(runtimev1alpha1.WorkloadDeploymentConditionSync, r.reconcileSync)
	reconciler.SetCondition(runtimev1alpha1.WorkloadDeploymentConditionDeploy, r.reconcileDeploy)
	reconciler.SetCondition(runtimev1alpha1.WorkloadDeploymentConditionScale, r.reconcileScale)
	reconciler.SetCondition(condition.TypeReady, r.reconcileReady)

	r.reconciler = reconciler

	// NOTE(lxf): We only touch Replicas that have been setup via Deployment
	deploymentGvk, err := gvkForType(&runtimev1alpha1.WorkloadDeployment{}, r.Scheme)
	if err != nil {
		return err
	}

	err = mgr.GetFieldIndexer().IndexField(context.Background(), &runtimev1alpha1.WorkloadReplicaSet{}, workloadDeploymentNameIndex, func(rawObj client.Object) []string {
		if ownerName, ok := isOwnedByController(rawObj, deploymentGvk); ok {
			return []string{ownerName}
		}

		return []string{}
	})
	if err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&runtimev1alpha1.WorkloadDeployment{}).
		Owns(&runtimev1alpha1.WorkloadReplicaSet{}).
		Named("workload-deployment").
		Complete(r)
}

func resolveArtifacts(ctx context.Context, kubeClient client.Client, namespace string, tpl *runtimev1alpha1.WorkloadReplicaTemplate, artifactsFrom []runtimev1alpha1.WorkloadDeploymentArtifact) error {
	artifactMap := make(map[string]runtimev1alpha1.Artifact)
	for _, a := range artifactsFrom {
		artifact := &runtimev1alpha1.Artifact{}
		if err := kubeClient.Get(ctx, client.ObjectKey{Name: a.ArtifactFrom.Name, Namespace: namespace}, artifact); err != nil {
			if client.IgnoreNotFound(err) == nil {
				return condition.ErrStatusUnknown(fmt.Errorf("artifact %s not found", a.ArtifactFrom.Name))
			}
			return err
		}
		artifactMap[a.Name] = *artifact
	}

	for i, comp := range tpl.Spec.Components {
		if !strings.HasPrefix(comp.Image, "artifact://") {
			continue
		}
		artifactName := strings.TrimPrefix(comp.Image, "artifact://")
		artifact, ok := artifactMap[artifactName]
		if !ok {
			return fmt.Errorf("artifact %s not found in deployment spec", artifactName)
		}
		comp.Image = artifact.Status.ArtifactURL
		tpl.Spec.Components[i] = comp
	}

	if tpl.Spec.Service != nil {
		if strings.HasPrefix(tpl.Spec.Service.Image, "artifact://") {
			artifactName := strings.TrimPrefix(tpl.Spec.Service.Image, "artifact://")
			artifact, ok := artifactMap[artifactName]
			if !ok {
				return fmt.Errorf("artifact %s not found in deployment spec", artifactName)
			}
			tpl.Spec.Service.Image = artifact.Status.ArtifactURL
		}
	}

	return nil
}
