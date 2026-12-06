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
	"maps"
	"slices"
	"time"

	"github.com/robfig/cron"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ref "k8s.io/client-go/tools/reference"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache/cacheapi"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	my_batchv1 "tutorial.kubebuilder.io/building-cron-job/api/v1"
)

type Clock interface {
	Now() time.Time
}

type realClock struct{}

func (_ realClock) Now() time.Time {
	return time.Now()
}

// CronJobReconciler reconciles a CronJob object
type CronJobReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Clock
}

// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=batch.tutorial.kubebuilder.io,resources=cronjobs/finalizers,verbs=update
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs/status,verbs=get

var (
	jobOwnerKey             = ".metadata.controller"
	scheduledTimeAnnotation = "batch.tutorial.kubebuilder.io/scheduled-at"
)

func isJobFinished(job *batchv1.Job) (bool, batchv1.JobConditionType) {
	for _, condition := range job.Status.Conditions {
		if (condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed) && condition.Status == corev1.ConditionTrue {
			return true, condition.Type
		}
	}
	return false, ""
}

func getScheduledTimeForJob(job *batchv1.Job) (*time.Time, error) {
	rawTime := job.Annotations[scheduledTimeAnnotation]
	if len(rawTime) == 0 {
		return nil, nil
	}

	parsedTime, err := time.Parse(time.RFC3339, rawTime)
	if err != nil {
		return nil, err
	}

	return &parsedTime, nil
}

func startTime(j *batchv1.Job) time.Time {
	if j.Status.StartTime == nil {
		return time.Time{}
	}
	return j.Status.StartTime.Time
}

func getNextSchedule(cronJob *my_batchv1.CronJob, now time.Time) (lastMissed time.Time, next time.Time, err error) {
	schedule, err := cron.ParseStandard(cronJob.Spec.Schedule)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("unparseable schedule %q: %w", cronJob.Spec.Schedule, err)
	}

	lookAfter := cronJob.CreationTimestamp.Time
	if cronJob.Status.LastScheduleTime != nil {
		lookAfter = cronJob.Status.LastScheduleTime.Time
	}

	if cronJob.Spec.StartingDeadlineSeconds != nil {
		maxAge := time.Duration(*cronJob.Spec.StartingDeadlineSeconds) * time.Second
		cutoff := now.Add(-maxAge)
		if cutoff.After(lookAfter) {
			lookAfter = cutoff
		}
	}

	if lookAfter.After(now) {
		return time.Time{}, schedule.Next(now), nil
	}

	missedCount := 0
	for scheduled := schedule.Next(lookAfter); !scheduled.After(now); scheduled = schedule.Next(scheduled) {
		lastMissed = scheduled
		missedCount++
		if missedCount > 100 {
			return time.Time{}, time.Time{}, fmt.Errorf("too many missed start times (> 100): set or decrease .spec.startingDeadlineSeconds or check clock skew")
		}
	}

	return lastMissed, schedule.Next(now), nil
}

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the CronJob object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *CronJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var cronJob my_batchv1.CronJob
	if err := r.Get(ctx, req.NamespacedName, &cronJob); err != nil {
		if apierrors.IsNotFound(err) {
			// If the custom resource is not found then it usually means that it was deleted or not created
			// In this way, we will stop the reconciliation
			log.Info("CronJob resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		// Error reading the object - requeue the request.
		log.Error(err, "Failed to get CronJob")
		return ctrl.Result{}, err
	}

	// Initialize status conditions if not yet present
	if len(cronJob.Status.Conditions) == 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeProgressing,
			Status:  metav1.ConditionUnknown,
			Reason:  "Reconciling",
			Message: "Starting reconciliation",
		})

		if err := r.Status().Update(ctx, &cronJob); err != nil {
			log.Error(err, "Failed to update CronJob status")
			return ctrl.Result{}, err
		}

		if err := r.Get(ctx, req.NamespacedName, &cronJob); err != nil {
			log.Error(err, "Failed to re-fetch CronJob")
			return ctrl.Result{}, err
		}
	}

	var jobs batchv1.JobList
	if listErr := r.List(ctx, &jobs, client.InNamespace(req.Namespace), client.MatchingFields{jobOwnerKey: req.Name}); listErr != nil {
		log.Error(listErr, "unable to list child Jobs")

		if refetchErr := r.Get(ctx, req.NamespacedName, &cronJob); refetchErr != nil {
			log.Error(refetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, refetchErr
		}

		// Update status condition to reflect the error
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeDegraded,
			Status:  metav1.ConditionTrue,
			Reason:  "ReconciliationError",
			Message: fmt.Sprintf("Failed to list child jobs: %v", listErr),
		})
		if updateStatusErr := r.Status().Update(ctx, &cronJob); updateStatusErr != nil {
			log.Error(updateStatusErr, "Failed to update CronJob status")
		}

		return ctrl.Result{}, listErr
	}

	var (
		activeJobs     []*batchv1.Job
		successfulJobs []*batchv1.Job
		failedJobs     []*batchv1.Job
		mostRecentTime *time.Time
	)

	for _, job := range jobs.Items {
		_, status := isJobFinished(&job)
		switch status {
		case "":
			activeJobs = append(activeJobs, &job)
		case batchv1.JobFailed:
			failedJobs = append(failedJobs, &job)
		case batchv1.JobComplete:
			successfulJobs = append(successfulJobs, &job)
		}

		// We'll store the launch time in an annotation, so we'll reconstitute that from
		// the active jobs themselves.
		scheduledTime, err := getScheduledTimeForJob(&job)
		if err != nil {
			log.Error(err, "unable to parse schedule time for child job", "job", &job)
			continue
		}
		if scheduledTime != nil {
			if mostRecentTime == nil || mostRecentTime.Before(*scheduledTime) {
				mostRecentTime = scheduledTime
			}
		}
	}

	if mostRecentTime != nil {
		cronJob.Status.LastScheduleTime = &metav1.Time{Time: *mostRecentTime}
	} else {
		cronJob.Status.LastScheduleTime = nil
	}

	cronJob.Status.Active = nil

	for _, job := range activeJobs {
		jobRef, err := ref.GetReference(r.Scheme, job)
		if err != nil {
			log.Error(err, "unable to make reference to active job", "job", job)
			continue
		}
		cronJob.Status.Active = append(cronJob.Status.Active, *jobRef)
	}

	log.V(1).Info("job count", "active jobs", len(activeJobs), "successful jobs", len(successfulJobs), "failed jobs", len(failedJobs))

	isSuspended := cronJob.Spec.Suspend != nil && *cronJob.Spec.Suspend

	if isSuspended {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeAvailable,
			Status:  metav1.ConditionFalse,
			Reason:  "Suspended",
			Message: "CronJob is suspended",
		})
	} else if len(failedJobs) > 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeDegraded,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsFailed",
			Message: fmt.Sprintf("%d job(s) have failed", len(failedJobs)),
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeAvailable,
			Status:  metav1.ConditionFalse,
			Reason:  "JobsFailed",
			Message: fmt.Sprintf("%d job(s) have failed", len(failedJobs)),
		})
	} else if len(activeJobs) > 0 {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeProgressing,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsActve",
			Message: fmt.Sprintf("%d job(s) are currently active", len(activeJobs)),
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeAvailable,
			Status:  metav1.ConditionTrue,
			Reason:  "JobsActive",
			Message: fmt.Sprintf("CronJob is progressing with %d active job(s)", len(activeJobs)),
		})
	} else {
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeAvailable,
			Status:  metav1.ConditionTrue,
			Reason:  "AllJobsCompleted",
			Message: "All jobs have completed successfully",
		})
		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeProgressing,
			Status:  metav1.ConditionFalse,
			Reason:  "NoJobsActive",
			Message: "No jobs are currently active",
		})
	}

	if err := r.Status().Update(ctx, &cronJob); err != nil {
		log.Error(err, "unable to update CronJob status")
		return ctrl.Result{}, err
	}

	if cronJob.Spec.FailedJobsHistoryLimit != nil {
		slices.SortStableFunc(failedJobs, func(a, b *batchv1.Job) int {
			return startTime(a).Compare(startTime(b))
		})

		for i, job := range failedJobs {
			if int32(i) >= int32(len(failedJobs))-*cronJob.Spec.FailedJobsHistoryLimit {
				break
			}
			if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				log.Error(err, "unable to delete old failed job", "job", job)
			} else {
				log.V(1).Info("deleted old failed job", "job", job)
			}
		}
	}

	if cronJob.Spec.SuccessfulJobsHistoryLimit != nil {
		slices.SortStableFunc(successfulJobs, func(a, b *batchv1.Job) int {
			return startTime(a).Compare(startTime(b))
		})

		for i, job := range successfulJobs {
			if int32(i) >= int32(len(successfulJobs))-*cronJob.Spec.SuccessfulJobsHistoryLimit {
				break
			}
			if err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)); err != nil {
				log.Error(err, "unable to delete old successful job", "job", job)
			} else {
				log.V(1).Info("deleted old successful job", "job", job)
			}
		}
	}

	if cronJob.Spec.Suspend != nil && *cronJob.Spec.Suspend {
		log.V(1).Info("cronJob suspended, skipping")
		return ctrl.Result{}, nil
	}

	missedRun, nextRun, err := getNextSchedule(&cronJob, r.Now())
	if err != nil {
		log.Error(err, "unable to calculate CronJob schedule")
		if refetchErr := r.Get(ctx, req.NamespacedName, &cronJob); refetchErr != nil {
			log.Error(refetchErr, "Failed to re-fetch CronJob")
			return ctrl.Result{}, refetchErr
		}

		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeDegraded,
			Status:  metav1.ConditionTrue,
			Reason:  "InvalidSchedule",
			Message: fmt.Sprintf("Failed to parse schedule: %v", err),
		})
		if statusUpdateErr := r.Status().Update(ctx, &cronJob); statusUpdateErr != nil {
			log.Error(statusUpdateErr, "Failed to update CronJob status")
		}
		// don't return an error; we don't want to requeue until an update fixes the schedule
		return ctrl.Result{}, nil
	}

	scheduledResult := ctrl.Result{RequeueAfter: nextRun.Sub(r.Now())}
	log = log.WithValues("now", r.Now(), "next run", nextRun)

	if missedRun.IsZero() {
		log.V(1).Info("no upcoming scheduled times. sleeping until next")
		return scheduledResult, nil
	}

	log = log.WithValues("current run", missedRun)

	isTooLate := false
	if cronJob.Spec.StartingDeadlineSeconds != nil {
		isTooLate = missedRun.Add(time.Duration(*cronJob.Spec.StartingDeadlineSeconds) * time.Second).Before(r.Now())
	}

	if isTooLate {
		log.V(1).Info("missed starting deadline for last run, sleeping until next")
		if refetchErr := r.Get(ctx, req.NamespacedName, &cronJob); refetchErr != nil {
			log.Error(refetchErr, "failed to re-fetch CronJob")
			return ctrl.Result{}, refetchErr
		}

		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeDegraded,
			Status:  metav1.ConditionTrue,
			Reason:  "MissedSchedule",
			Message: fmt.Sprintf("Missed starting deadline for run at %v", missedRun),
		})
		if statusUpdateErr := r.Status().Update(ctx, &cronJob); statusUpdateErr != nil {
			log.Error(statusUpdateErr, "failed to update CronJob status")
		}

		return scheduledResult, nil
	}

	if cronJob.Spec.ConcurrencyPolicy == my_batchv1.ConcurrencyPolicyForbid && len(activeJobs) > 0 {
		log.V(1).Info("concurrency policy blocks concurrent runs; skipping", "num active", len(activeJobs))
		return scheduledResult, nil
	}

	if cronJob.Spec.ConcurrencyPolicy == my_batchv1.ConcurrencyPolicyReplace {
		for _, activeJob := range activeJobs {
			if err := r.Delete(ctx, activeJob, client.PropagationPolicy(metav1.DeletePropagationBackground)); client.IgnoreNotFound(err) != nil {
				log.Error(err, "unable to delete active job", "job", activeJob)
				return ctrl.Result{}, err
			}
		}
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      make(map[string]string),
			Annotations: make(map[string]string),
			Name:        fmt.Sprintf("%s-%d", cronJob.Name, missedRun.Unix()),
			Namespace:   cronJob.Namespace,
		},
		Spec: *cronJob.Spec.JobTemplate.Spec.DeepCopy(),
	}

	maps.Copy(job.Annotations, cronJob.Spec.JobTemplate.Annotations)
	job.Annotations[scheduledTimeAnnotation] = missedRun.Format(time.RFC3339)

	maps.Copy(job.Labels, cronJob.Spec.JobTemplate.Labels)

	if err := ctrl.SetControllerReference(&cronJob, job, r.Scheme); err != nil {
		log.Error(err, "unable to construct job from template")
		return scheduledResult, nil
	}

	if err := r.Create(ctx, job); err != nil {
		log.Error(err, "unable to create Job for CronJob", "job", job)
		if refetchErr := r.Get(ctx, req.NamespacedName, &cronJob); refetchErr != nil {
			log.Error(refetchErr, "failed to re-fetch CronJob")
			return ctrl.Result{}, refetchErr
		}

		meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
			Type:    cronJobTypeDegraded,
			Status:  metav1.ConditionTrue,
			Reason:  "JobCreationFailed",
			Message: fmt.Sprintf("Failed to create job: %v", err),
		})
		if statusUpdateErr := r.Status().Update(ctx, &cronJob); statusUpdateErr != nil {
			log.Error(statusUpdateErr, "failed to update CronJob status")
		}
		return ctrl.Result{}, err
	}

	log.V(1).Info("created Job for CronJob run", "job", job)

	if refetchErr := r.Get(ctx, req.NamespacedName, &cronJob); refetchErr != nil {
		log.Error(refetchErr, "failed to re-fetch CronJob")
		return ctrl.Result{}, refetchErr
	}

	meta.SetStatusCondition(&cronJob.Status.Conditions, metav1.Condition{
		Type:    cronJobTypeProgressing,
		Status:  metav1.ConditionTrue,
		Reason:  "JobCreated",
		Message: fmt.Sprintf("Created job %s", job.Name),
	})
	if statusUpdateErr := r.Status().Update(ctx, &cronJob); statusUpdateErr != nil {
		log.Error(statusUpdateErr, "failed to update CronJob status")
	}

	return scheduledResult, nil
}

var (
	apiGVStr = my_batchv1.GroupVersion.String()
)

// SetupWithManager sets up the controller with the Manager.
func (r *CronJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Clock == nil {
		r.Clock = realClock{}
	}

	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &batchv1.Job{}, jobOwnerKey, func(o cacheapi.Object) []string {
		job := o.(*batchv1.Job)
		owner := metav1.GetControllerOf(job)
		if owner == nil {
			return nil
		}

		if owner.APIVersion != apiGVStr || owner.Kind != "CronJob" {
			return nil
		}

		return []string{owner.Name}
	}); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&my_batchv1.CronJob{}).
		Owns(&batchv1.Job{}).
		Named("cronjob").
		Complete(r)
}

// Definitions to manage status conditions
const (
	// cronJobTypeAvailable represents the status of the CronJob reconciliation
	cronJobTypeAvailable = "Available"
	// cronJobTypeProgressing represents the status used when the CronJob is being reconciled
	cronJobTypeProgressing = "Progressing"
	// cronJobTypeDegraded represents the status used when the CronJob has encountered an error
	cronJobTypeDegraded = "Degraded"
)
