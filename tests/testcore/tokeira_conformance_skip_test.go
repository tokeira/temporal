package testcore

import (
	"regexp"
	"strings"
	"testing"
)

// matchesSkip mirrors Go's -skip for the registry's alternatives of anchored
// paths. A partial match lets the parent run so Go can reach the named subtest.
func matchesSkip(t *testing.T, pattern, name string) bool {
	t.Helper()
	if pattern == "" {
		return false
	}
	nParts := strings.Split(name, "/")
paths:
	for path := range strings.SplitSeq(pattern, "|") {
		parts := strings.Split(path, "/")
		if len(parts) > len(nParts) {
			continue
		}
		for i, part := range parts {
			if !regexp.MustCompile(part).MatchString(nParts[i]) {
				continue paths
			}
		}
		return true
	}
	return false
}

// matchesSkip treats a later full match as a skip; Go does too only while no
// registered name sits beneath another, which this test keeps true.
func TestConformanceSkipRegistry_NoNestedNames(t *testing.T) {
	for _, outer := range conformanceSkips {
		for _, inner := range conformanceSkips {
			if strings.HasPrefix(inner.nameContains, outer.nameContains+"/") {
				t.Errorf("%q is registered beneath %q; register only the outer name", inner.nameContains, outer.nameContains)
			}
		}
	}
}

func TestConformanceSkipRegexp_StandaloneActivity(t *testing.T) {
	const suite = "TestStandaloneActivityTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestStart/RequestValidations/InputTooLarge",
		"TestRequestCancel/RequestValidations/ReasonTooLong",
		"TestTerminate/RequestValidations/ReasonTooLong",
		"TestListActivityExecutions/QueryPausedActivity",
		"TestListActivityExecutions/ExecutionTimeTracksStartDelayUpdates",
		"TestStartDelay/UpdateToZero_DispatchImmediately",
		"TestStartDelay/UpdateLonger_ExtendsDispatch",
		"TestStartDelay/UpdateShorter_ReducesDispatch",
		"TestStartDelay/UpdatePastTime_DispatchesImmediately",
		"TestStartDelay/UpdateAfterDispatch_Rejected",
		"TestStartDelay/UpdateNegative_Rejected",
		"TestStartDelay/UpdateUnrelatedField_ScheduleToCloseRespectsDelay",
		"TestStartDelay/UpdateRestoreOriginal_RestoresStartDelay",
		"TestStartDelay/UpdateRestoreOriginal_OnStartedActivity_LeavesStartDelayUnchanged",
		"TestStartDelay/UpdateRestoreOriginal_OnRetryBackoff_LeavesStartDelayUnchanged",
		"TestStartDelay/ResetRestoreOriginal_RestoresStartDelay",
		"TestStartDelay/ResetRestoreOriginal_PreservesOriginalWallClockTarget",
		"TestStartDelay/ResetRestoreOriginal_AfterDelayElapsed_DispatchesImmediately",
		"TestStartDelay/ResetRestoreOriginal_OnStartedActivity_LeavesStartDelayUnchanged",
		"TestStartDelay/ResetRestoreOriginal_OnRetryBackoff_LeavesStartDelayUnchanged",
		"TestStartDelay/ResetRestoreOriginal_RecomputesScheduleToStartAndScheduleToClose",
		"TestStartDelay/UpdateCamelCaseFieldMask_Rejected",
		"TestStartDelay/UpdateStartDelay_ScheduleToStartReanchored",
		"TestStartDelay/UpdateDuringRetryBackoff_DoesNotReapplyStartDelay",
		"TestStartDelay/PauseDuringDelay_UnpauseHonorsWallClockTarget",
		"TestStartDelay/ResetDuringDelay_HonorsRemainingStartDelay",
		"TestStartDelay/ResetAfterFirstStart_ReportsResetDispatchTime",
		"TestStartDelay/PauseDuringDelay_UnpauseAfterDelay_DispatchesImmediately",
		"TestStartDelay/PausePostDispatch_NoStartDelayReapplied",
		"TestStartDelay/PauseDuringDelay_ScheduleToStartReanchored",
		"TestStartDelay/PauseDuringDelay_MultipleCyclesHonorWallClockTarget",
		"TestStartDelay/UpdateWhilePaused_ShortensDispatch",
		"TestStartDelay/UpdateWhilePaused_AfterWindow_ExtendsDispatch",
		"TestStartDelay/UpdateWhilePaused_AfterWindow_RetractsDispatch",
		"TestStartDelay/UpdateAfterWindow_NotPaused_Rejected",
		"TestUpdateActivityExecutionOptions/InvalidArgument",
		"TestUpdateActivityExecutionOptions/DuplicateRequestIDSucceeds",
		"TestUpdateActivityExecutionOptions/ChangeRetryInterval",
		"TestUpdateActivityExecutionOptions/ChangeRetryInterval_Consecutive",
		"TestUpdateActivityExecutionOptions/UpdateUnrelatedField_PreservesNextRetryDelay",
		"TestUpdateActivityExecutionOptions/UpdateRetryPolicy_PreservesEqualNextRetryDelay",
		"TestUpdateActivityExecutionOptions/ChangeRetryInterval_WhileStarted",
		"TestUpdateActivityExecutionOptions/UpdateStartedActivityKeepsOriginalTaskTokenUsable",
		"TestUpdateActivityExecutionOptions/ClearRetryPolicyNormalizesToDefaultRetryPolicy",
		"TestUpdateActivityExecutionOptions/ChangeScheduleToClose",
		"TestUpdateActivityExecutionOptions/ChangeScheduleToClose_WhileStarted",
		"TestUpdateActivityExecutionOptions/ChangeScheduleToCloseAndRetry",
		"TestUpdateActivityExecutionOptions/ResetDefaultOptions",
		"TestUpdateActivityExecutionOptions/ChangeScheduleToStart",
		"TestUpdateActivityExecutionOptions/ChangeStartToClose",
		"TestUpdateActivityExecutionOptions/ChangeTaskQueue_RedispatchesToNewQueue",
		"TestUpdateActivityExecutionOptions/ChangeHeartbeatTimeout",
		"TestUpdateActivityExecutionOptions/RejectInvalidMergedRetryPolicy",
		"TestIDConflictPolicy/UseExisting/OnConflictOptions",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, method := range []string{
		"TestPauseActivityExecution",
		"TestUnpauseActivityExecution",
		"TestResetActivityExecution",
		"TestCallbacks",
	} {
		if _, ok := conformanceSkipReason(suite + "/" + method); !ok {
			t.Errorf("method exclusion %q must still be enforced by NewEnv", method)
		}
	}

	for _, leaf := range []string{
		"TestStart/RequestValidations/RequestIDTooLong",
		"TestStart/RequestValidations/IdentityTooLong",
		"TestStart/RequestValidations/SearchAttributesInvalid",
		"TestRequestCancel/RequestValidations/EmptyActivityID",
		"TestTerminate/RequestValidations/ActivityIDTooLong",
		"TestComplete/ByToken",
		"TestCallbacksDisabled",
		"TestCallbacksDisabled/StartWithCallbacksFails",
		"TestCallbacksDisabled/OnConflictAttachCallbacksFails",
		"TestIDConflictPolicy/UseExisting/SecondStartReturnsExistingRun",
		"TestIDConflictPolicy/UseExisting/SecondStartWithSameRequestIdReturnsExistingRun",
		"TestIDConflictPolicy/UseExisting/DoesNotApplyToCompletedActivity",
		"TestStart/AttachLinksOnConflictUnionsLinks",
		"TestStart/AttachLinksOnConflictStoresRawInput",
		"TestDescribeActivityExecution/StartDelay",
		"TestListActivityExecutions/QueryByActivityId",
		"TestListActivityExecutions/QueryByActivityType",
		"TestListActivityExecutions/QueryByExecutionStatus",
		"TestListActivityExecutions/QueryByTaskQueue",
		"TestListActivityExecutions/QueryByMultipleFields",
		"TestListActivityExecutions/QueryByExecutionTime",
		"TestListActivityExecutions/QueryByCustomSearchAttribute",
		"TestListActivityExecutions/InvalidQuery",
		"TestListActivityExecutions/InvalidSearchAttribute",
		"TestListActivityExecutions/NamespaceNotFound",
		"TestListActivityExecutions/ZeroPageSizeDefaultsToConfigMax",
		"TestListActivityExecutions/ExceededPageSizeIsCapped",
		"TestStartDelay/Dispatch",
		"TestStartDelay/CompleteAfterDelay",
		"TestStartDelay/ScheduleToStartTimeoutExtended",
		"TestStartDelay/ScheduleToCloseTimeoutExtended",
		"TestStartDelay/CancelDuringDelay",
		"TestStartDelay/TerminateDuringDelay",
		"TestStartDelay/RetryWithStartDelay",
		"TestUpdateActivityExecutionOptions/NilRetryPolicyOnStartUsesDefaultRetryPolicy",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_ActivityParity(t *testing.T) {
	const suite = "TestActivityParityTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	for _, leaf := range []string{
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/PausedBeforeDispatch/StandaloneActivity",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/PausedAfterDispatch/StandaloneActivity",
		"TestPauseRequestedAfterResetKeepPaused/StandaloneActivity",
		"TestUnpauseWithoutPause/StandaloneActivity",
		"TestCompleteByID/WhilePaused/StandaloneActivity",
		"TestResetHeartbeatDetails/Keep/WhileScheduled/StandaloneActivity",
		"TestResetHeartbeatDetails/Keep/WhileStarted/StandaloneActivity",
		"TestResetHeartbeatDetails/Clear/WhileScheduled/StandaloneActivity",
		"TestResetHeartbeatDetails/Clear/WhileStarted/StandaloneActivity",
		"TestMetrics/Pause",
		"TestMetrics/Unpause",
		"TestMetrics/Reset",
		"TestMetrics/UpdateOptions",
		"TestOperatorMetricsPerActivityParity/Pause",
		"TestOperatorMetricsPerActivityParity/Unpause",
		"TestOperatorMetricsPerActivityParity/Reset",
		"TestOperatorMetricsPerActivityParity/UpdateOptions",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	kept := []string{
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/PausedBeforeDispatch/WorkflowActivity",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/PausedAfterDispatch/WorkflowActivity",
		"TestPauseRequestedAfterResetKeepPaused/WorkflowActivity",
		"TestUnpauseWithoutPause/WorkflowActivity",
		"TestCompleteByID/WhilePaused/WorkflowActivity",
		"TestResetHeartbeatDetails/Keep/WhileScheduled/WorkflowActivity",
		"TestResetHeartbeatDetails/Keep/WhileStarted/WorkflowActivity",
		"TestResetHeartbeatDetails/Clear/WhileScheduled/WorkflowActivity",
		"TestResetHeartbeatDetails/Clear/WhileStarted/WorkflowActivity",
		"TestNilFailureExhaustedClosesWithConsumableOutcome",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/StartDelayPending",
		"TestScheduleToStartMetric/TaskQueueBreakdownEnabled/FirstAttempt",
		"TestScheduleToStartMetric/TaskQueueBreakdownEnabled/RetryAttempt",
		"TestScheduleToStartMetric/TaskQueueBreakdownDisabled/FirstAttempt",
		"TestScheduleToStartMetric/TaskQueueBreakdownDisabled/RetryAttempt",
		"TestMetrics/Success",
		"TestMetrics/TerminalFailure",
		"TestMetrics/Cancel",
		"TestMetrics/TerminalTimeout",
		"TestMetrics/RetryableTimeout",
		"TestMetrics/RetryableTaskFailure",
		"TestMetrics/RetryableTaskFailureWithHeartbeatDetails",
		"TestMetrics/Heartbeat",
		"TestMetrics/Terminate",
	}
	for _, scenario := range []string{
		"TestDriversRecognizeTimeoutObservedBeforeWait",
		"TestNonRetryableErrorTypes/StartToClose",
		"TestNonRetryableErrorTypes/Heartbeat",
		"TestRetryableServerFailureIsRetried",
		"TestSyntheticFailuresHaveRetryParity/StartToCloseTimeout",
		"TestSyntheticFailuresHaveRetryParity/HeartbeatTimeout",
		"TestSyntheticFailuresHaveRetryParity/UnknownFailure",
		"TestSyntheticFailuresHaveRetryParity/ScheduleToStartTimeout",
		"TestSyntheticFailuresHaveRetryParity/ScheduleToCloseTimeout",
		"TestTimeoutPreservesUnderlyingFailureCause/StartToClose",
		"TestTimeoutPreservesUnderlyingFailureCause/Heartbeat",
		"TestTimeoutPreservesUnderlyingFailureCause/ScheduleToClose",
		"TestRetriedTimeoutDoesNotChainPriorFailure/StartToCloseElapses",
		"TestRetriedTimeoutDoesNotChainPriorFailure/HeartbeatElapses",
		"TestNilFailureIsRetryable",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/FirstAttemptRunning",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/BackingOff",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/NextRetryDelayOverride",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/RetryDue",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/RetryAttemptRunning",
		"TestCurrentRetryIntervalAndNextAttemptScheduleTime/FinalAttemptRunning",
		"TestCancel",
		"TestRespondCanceledWithoutRequest",
		"TestRespondCanceledByIDWithoutRequest",
		"TestCompleteByID/BeforeStarted",
		"TestLastHeartbeatDetailsPersistedOnAttemptFailure/RespondFailed",
		"TestLastHeartbeatDetailsPersistedOnAttemptFailure/RespondFailedByID",
		"TestRetryableFailureTruncation/RetryableAttemptFailure",
		"TestRetryableFailureTruncation/FinalFailure",
		"TestTerminalRetryState/NonRetryableFailure",
		"TestTerminalRetryState/MaximumAttemptsReachedAfterFailure",
		"TestTerminalRetryState/FailureRetryPreventedByScheduleToClose",
		"TestTerminalRetryState/CancelRequestedBeforeFailure",
		"TestTerminalRetryState/ScheduleToStartTimeout",
		"TestTerminalRetryState/ScheduleToCloseTimeout",
		"TestTerminalRetryState/MaximumAttemptsReachedAfterAttemptTimeout",
		"TestTerminalRetryState/AttemptTimeoutRetryPreventedByScheduleToClose",
		"TestTerminalRetryState/CancelRequestedBeforeAttemptTimeout",
		"TestTerminalRetryState/CancelRequestedBeforeScheduleToCloseTimeout",
	} {
		kept = append(kept, scenario+"/StandaloneActivity", scenario+"/WorkflowActivity")
	}
	for _, leaf := range kept {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_StandaloneActivityBatchAndNexus(t *testing.T) {
	for _, name := range []string{
		"TestActivityAPIBatchCancelClientTestSuite/TestActivityBatchCancel_Success",
		"TestActivityAPIBatchCancelClientTestSuite/TestActivityBatchCancel_TargetsRunningAndPaused",
		"TestActivityAPIBatchDeleteClientTestSuite/TestActivityBatchDelete_Success",
		"TestActivityAPIBatchDeleteClientTestSuite/TestActivityBatchDelete_IncludesNonRunning",
		"TestActivityAPIBatchTerminateClientTestSuite/TestActivityBatchTerminate_Success",
		"TestActivityAPIBatchTerminateClientTestSuite/TestActivityBatchTerminate_TargetExecutionTypeMismatch",
		"TestActivityAPIBatchTerminateClientTestSuite/TestActivityBatchTerminate_NoMatchingActivitiesCompletes",
		"TestActivityAPIBatchTerminateClientTestSuite/TestActivityBatchTerminate_TargetsRunningAndPaused",
		"TestNexusWorkflowTestSuiteCHASM/TestNexusOperationAsyncStandaloneActivityCompletionBeforeStart",
	} {
		suite, _, _ := strings.Cut(name, "/")
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if pattern := ConformanceSkipRegexp(suite); !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, name := range []string{
		"TestActivityAPIBatchTerminateClientTestSuite/TestBatchOperationsForStandaloneActivitiesDisabled",
		"TestActivityAPIBatchTerminateClientTestSuite/TestBatchOperationsForStandaloneActivitiesDisabled/cancel",
		"TestActivityAPIBatchTerminateClientTestSuite/TestBatchOperationsForStandaloneActivitiesDisabled/delete",
		"TestActivityAPIBatchTerminateClientTestSuite/TestBatchOperationsForStandaloneActivitiesDisabled/terminate",
		"TestActivityAPIBatchSecurityTestSuite/TestScheduleActivityOnPerNSTQ_Blocked",
		"TestNexusWorkflowTestSuiteCHASM/TestNexusOperationStartsStandaloneActivityBidirectionalLinks",
		"TestNexusWorkflowTestSuiteHSM/TestNexusOperationAsyncStandaloneActivityCompletionBeforeStart",
	} {
		suite, _, _ := strings.Cut(name, "/")
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if pattern := ConformanceSkipRegexp(suite); matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_EagerWorkflow(t *testing.T) {
	const suite = "TestEagerWorkflowTestSuite"
	// The eager-start suite is fully in scope. TerminateDuplicate asks for a
	// workflow-id reuse interval of 0, which tokeirad refuses, so it runs without
	// it, labelled. It doesn't need the override: v1.32.0 applies that interval to
	// a restart only when history.enableWorkflowIdReuseStartTimeValidation is on,
	// and it is off by default (service/history/api/startworkflow/api.go,
	// service/history/api/workflow_id_dedup.go, common/dynamicconfig/constants.go
	// @ v1.32.0). With no leaf registered, the skip regexp is empty.
	pattern := ConformanceSkipRegexp(suite)
	if pattern != "" {
		t.Fatalf("expected no skip regexp for %s (all leaves in scope), got %q", suite, pattern)
	}

	// Every leaf, including the formerly skipped TerminateDuplicate, must run.
	for _, name := range []string{
		suite + "/TestEagerWorkflowStart_StartNew",
		suite + "/TestEagerWorkflowStart_RetryTaskAfterTimeout",
		suite + "/TestEagerWorkflowStart_RetryStartAfterTimeout",
		suite + "/TestEagerWorkflowStart_RetryStartImmediately",
		suite + "/TestEagerWorkflowStart_TerminateDuplicate",
		suite + "/TestEagerWorkflowStart_WorkflowRetry",
	} {
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_WFTFailureReportedProblems(t *testing.T) {
	const suite = "TestWFTFailureReportedProblemsTestSuite"
	// The reported-problems suite is fully in scope. The dynamic-config bridge
	// (tokeira_dynamic_config_bridge.go) delivers the reported-problems threshold override to
	// the out-of-process tokeirad, so DynamicConfigChanges — which mutates it 0->2 mid-run —
	// runs instead of being skipped. With no leaf registered, the skip regexp is empty.
	pattern := ConformanceSkipRegexp(suite)
	if pattern != "" {
		t.Fatalf("expected no skip regexp for %s (all leaves in scope), got %q", suite, pattern)
	}

	// Every leaf — including the formerly-skipped DynamicConfigChanges — must run.
	for _, name := range []string{
		suite + "/TestWFTFailureReportedProblems_SetAndClear",
		suite + "/TestWFTFailureReportedProblems_NotClearedBySignals",
		suite + "/TestWFTFailureReportedProblems_SetAndClear_FailAfterActivity",
		suite + "/TestWFTFailureReportedProblems_DynamicConfigChanges",
	} {
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_TaskQueue(t *testing.T) {
	const suite = "TestTaskQueueSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestTaskDispatchLatencyMetric_WorkflowAndActivity",
		"TestTaskDispatchLatencyMetric_Query",
		"TestTaskDispatchLatencyMetric_Nexus",
		"TestTaskQueueRateLimit",
		"TestAdminGetTaskQueueUserData_RootPartition",
		"TestAdminGetTaskQueueUserData_NonRootPartition",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestTaskQueueAPIRateLimitOverridesWorkerLimit",
		"TestTaskQueueAPIRateLimitZero",
		"TestDescribeTaskQueue_RateLimitingActive",
		"TestTaskQueueRateLimit_UpdateFromWorkerConfigAndAPI",
		"TestWholeQueueLimit_TighterThanPerKeyDefault_IsEnforced",
		"TestPerKeyRateLimit_Default_IsEnforcedAcrossThreeKeys",
		"TestPerKeyRateLimit_WeightOverride_IsEnforcedAcrossThreeKeys",
		"TestUpdateAndDescribeTaskQueueConfig",
		"TestUpdateUnsetAndDescribeTaskQueueConfig",
		"TestShutdownWorkerCancelsOutstandingPolls",
		"TestShutdownWorkerIsIdempotent",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_WorkerDeploymentInternals(t *testing.T) {
	const suite = "TestWorkerDeploymentSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestForceCAN_WithOverrideState",
		"TestSetManagerIdentity_WithDeleteVersion",
	} {
		name := suite + "/" + leaf
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestForceCAN_NoOpenWFS",
		"TestSetManagerIdentity_RW",
		"TestSetManagerIdentity_WithSetRampSetCurrent",
	} {
		name := suite + "/" + leaf
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_AdvancedVisibilityWorkerVersioning(t *testing.T) {
	for _, suite := range []string{"TestAdvancedVisibilitySuite", "TestAdvancedVisibilitySuiteLegacy"} {
		pattern := ConformanceSkipRegexp(suite)
		if pattern == "" {
			t.Fatalf("expected a skip regexp for %s", suite)
		}

		for _, leaf := range []string{
			"Test_BuildIdIndexedOnCompletion_VersionedWorker",
			"Test_BuildIdIndexedOnReset",
			"Test_BuildIdIndexedOnRetry",
			"TestWorkerTaskReachability_ByBuildId",
			"TestWorkerTaskReachability_ByBuildId_NotInNamespace",
			"TestWorkerTaskReachability_ByBuildId_NotInTaskQueue",
			"TestWorkerTaskReachability_EmptyBuildIds",
			"TestWorkerTaskReachability_TooManyBuildIds",
			"TestWorkerTaskReachability_Unversioned_InNamespace",
			"TestWorkerTaskReachability_Unversioned_InTaskQueue",
			"TestBuildIdScavenger_DeletesUnusedBuildId",
		} {
			name := suite + "/" + leaf
			if !matchesSkip(t, pattern, name) {
				t.Errorf("expected %q to be skipped by %q", name, pattern)
			}
		}

		// WorkerVersionStamp and BuildIds field fidelity remain in-surface even
		// though the deprecated V1/V2 enabled paths are excluded.
		name := suite + "/Test_BuildIdIndexedOnCompletion_UnversionedWorker"
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_NexusV1Versioning(t *testing.T) {
	for _, suite := range []string{
		"TestNexusApiTestSuiteWithLegacyErrorPaths",
		"TestNexusApiTestSuiteWithTemporalFailures",
	} {
		pattern := ConformanceSkipRegexp(suite)
		name := suite + "/TestNexusStartOperation_WithNamespaceAndTaskQueue_SupportsVersioning"
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_SizeLimit(t *testing.T) {
	const suite = "TestSizeLimitFunctionalSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, name := range []string{
		suite + "/TestTerminateWorkflowCausedByHistoryCountLimit",
		suite + "/TestWorkflowFailed_PayloadSizeTooLarge",
		suite + "/TestTerminateWorkflowCausedByMsSizeLimit",
		suite + "/TestTerminateWorkflowCausedByHistorySizeLimit",
	} {
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	if name := suite + "/TestUnregisteredSibling"; matchesSkip(t, pattern, name) {
		t.Errorf("did not expect %q to be skipped by %q", name, pattern)
	}
}

func TestConformanceSkipRegexp_Namespace(t *testing.T) {
	const suite = "TestNamespaceSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"Test_NamespaceDelete_WithMissingWorkflows",
		"Test_NamespaceDelete_Protected",
	} {
		name := suite + "/" + leaf
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"Test_NamespaceDelete_Empty",
		"Test_NamespaceDelete_OverrideDelay",
		"Test_NamespaceDelete_Empty_WithID",
		"Test_NamespaceDelete_WithNameAndID",
		"Test_NamespaceDelete_WithWorkflows",
		"Test_NamespaceDelete_CrossNamespaceChild",
	} {
		name := suite + "/" + leaf
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_ScheduleV1Internals(t *testing.T) {
	const suite = "TestScheduleV1"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestRefresh",
		"TestNextTimeCache",
		"TestCreatesCHASMSentinel",
		"TestSkipsCHASMSentinelWhenDisabled",
	} {
		name := suite + "/" + leaf
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestBasics",
		"TestRateLimit",
		"TestLastCompletionAndError",
		"TestUpdateScheduleMemoRejected",
	} {
		name := suite + "/" + leaf
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

// The CHASM schedule suite skips the leaves that wait for an idle close
// shortened through scheduler.tweakables, the sentinel workflow test and the
// migration test. The idle-close leaves sit one level deeper than the two
// method skips, so they set the -skip depth and NewEnv enforces the method
// skips. The pause tests that assert a schedule stays open keep running.
func TestConformanceSkipRegexp_ScheduleCHASM(t *testing.T) {
	const suite = "TestScheduleCHASM"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"IdleClose/SingleDate",
		"IdleClose/MultiDate",
		"IdleClose/LimitedActions",
		"IdleClose/IntervalEndTime",
		"IdleClose/ManualOnly",
		"IdleClose/PauseDuringWindow",
		"IdleClose/BackfillBlocks",
		"PausedBehavior/DropsCatchup",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestMigrationCallbackAttach",
		"TestCreatesWorkflowSentinel",
		"TestBufferOverrunDropsActions",
		"TestPatchRejectsExcessBackfillers",
		"TestResetWithAdditionalCallback_HSMCallbacks",
		"TestResetWithAdditionalCallback_ChasmCallbacks",
		"TestScheduledWorkflowContinueAsNewCompletion",
		"TestUpdateScheduleMemo",
	} {
		if _, ok := conformanceSkipReason(suite + "/" + leaf); !ok {
			t.Errorf("method exclusion %q must still be enforced by NewEnv", leaf)
		}
	}

	for _, leaf := range []string{
		"TestBasics",
		"TestCreateScheduleAlreadyExists",
		"TestDoubleReset_HSMCallbacks",
		"TestDoubleReset_ChasmCallbacks",
		"TestUpdateScheduleMemoOnly",
		"TestSkipsWorkflowSentinelWhenDisabled",
		"TestPausedScheduleNeverIdles",
		"TestPausedEmptySpecStaysOpen",
		"PausedBehavior/RecentActionsAdvance",
		"PausedBehavior/FutureActionTimesAdvance",
		"PausedBehavior/BackfillDrains",
		"TriggerImmediately/OnActiveSchedule",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

// The 1.32 claim for workflow pause is the stock refusal and the validation
// order. The seventeen pause tests that are new in v1.32.0 and both schedule
// suites that pause scheduled workflows are skipped by exact name, while the
// seven pause tests v1.31.0 shares keep running. TestPauseUnpauseWorkflowExecution
// is the prefix of a skipped name, so it pins the segment-boundary match.
func TestConformanceSkipRegexp_PauseOutsideClaim(t *testing.T) {
	const suite = "TestPauseWorkflowExecutionSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestPauseUnpauseWorkflowExecution_PendingWorkflowTaskAtPauseTime",
		"TestPauseWorkflowExecution_StartedWorkflowTaskSurvivesPause",
		"TestPauseWorkflowExecution_StartedWorkflowTaskTimesOutWhilePaused",
		"TestPauseWorkflowExecution_StartedWorkflowTaskFailsWhilePaused",
		"TestListWorkflowExecutionsPausedHasNoCloseTime",
		"TestPauseDuringInFlightWorkflowTask",
		"TestUpdateWorkflowWhilePaused",
		"TestSignalWithStartWhilePaused",
		"TestSignalBufferingOrderWhilePaused",
		"TestPauseIdempotentSameRequestId",
		"TestTerminateWhilePaused",
		"TestPauseLatestRunEmptyRunId",
		"TestRunTimeoutWhilePaused",
		"TestExecutionTimeoutWhilePaused",
		"TestCancelWhilePaused",
		"TestResetWhilePaused",
		"TestActivityRetryDeferredWhilePaused",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestPauseUnpauseWorkflowExecution",
		"TestPauseWorkflowAndActivity",
		"TestPauseWorkflowExecutionAlreadyPaused",
		"TestPauseWorkflowExecutionRequestValidation",
		"TestQueryWorkflowWhenPaused",
		"TestUnpauseWorkflowExecutionRequestValidation",
		"TestUnpauseWorkflowKeepsActivityPaused",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}

	for _, entrypoint := range []string{
		"TestScheduleV1WorkflowPauseInteraction",
		"TestScheduleCHASMWorkflowPauseInteraction",
	} {
		if !matchesSkip(t, ConformanceSkipRegexp(entrypoint), entrypoint) {
			t.Errorf("expected entrypoint %q to be skipped", entrypoint)
		}
		if _, ok := conformanceSkipReason(entrypoint + "/Overlap"); !ok {
			t.Errorf("expected %q to be skipped through its entrypoint", entrypoint+"/Overlap")
		}
	}

	for _, name := range []string{
		"TestScheduleV1/TestBasics",
		"TestScheduleCHASM/TestBasics",
	} {
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
	}
}

// The reset suite's metric leaf counts workflow_failed through the metric
// capture, which Tokeira has no counter for; every other reset test keeps
// running. TestRepeatedResets is the prefix of the skipped name, so it pins the
// segment-boundary match.
func TestConformanceSkipRegexp_ResetFailedMetric(t *testing.T) {
	const suite = "TestWorkflowResetTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	skipped := suite + "/TestRepeatedResets_FailedWorkflowDoesNotDoubleCountFailedMetric"
	if _, ok := conformanceSkipReason(skipped); !ok {
		t.Errorf("expected %q in the skip registry", skipped)
	}
	if !matchesSkip(t, pattern, skipped) {
		t.Errorf("expected %q to be skipped by %q", skipped, pattern)
	}

	for _, leaf := range []string{
		"TestNoBaseCurrentRunning",
		"TestNoBaseCurrentClosed",
		"TestSameBaseCurrentRunning",
		"TestSameBaseCurrentClosed",
		"TestDifferentBaseCurrentRunning",
		"TestDifferentBaseCurrentClosed",
		"TestRepeatedResets",
		"TestWithMoreClosedRuns",
		"TestOriginalExecutionRunId",
		"TestResetWorkflowWithOptionsUpdate",
		"TestBatchResetWithOptionsUpdate",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); ok {
			t.Errorf("did not expect %q in the skip registry", name)
		}
		if matchesSkip(t, pattern, name) {
			t.Errorf("did not expect %q to be skipped by %q", name, pattern)
		}
	}
}

func TestConformanceSkipRegexp_TimeSkipping(t *testing.T) {
	for _, tc := range []struct {
		suite  string
		leaves []string
	}{
		{
			suite: "TestTimeSkippingTestSuite",
			leaves: []string{
				"TestTimeSkipping_StartWorkflow_DCEnabled",
				"TestTimeSkipping_SignalWithStart_DCEnabled",
				"TestTimeSkipping_ExecuteMultiOperation_DCEnabled",
				"TestTimeSkipping_UpdateWorkflowOptions_DCEnabled",
				"TestTimeSkipping_ResetWithUpdateOptions",
				"TestTimeSkipping_TimerAndActivity",
				"TestTimeSkipping_ActivityRetryBackoff",
				"TestTimeSkipping_PendingSignalExternalBlocksSkip",
				"TestTimeSkipping_StartWithDelay",
				"TestTimeSkipping_CanceledTimerNotUsedAsSkipTarget",
				"TestWorkflowLifecycle_VirtualTimeContract",
				"TestTimeSkippingTransitionEventOrdersAfterOptionsUpdated",
				"TestTimeSkipping_Paused",
			},
		},
		{
			suite: "TestTimeSkippingFastForwardFunctionalSuite",
			leaves: []string{
				"TestFastForward_WithActivity",
				"TestFastForward_PauseLifecycle",
				"TestFastForward_PollWakesOnCompletion",
				"TestFastForward_PollWakesAcrossContinueAsNew",
				"TestFastForward_DescribeFollowsChain",
				"TestFastForward_PollWakesOnWorkflowEnd",
				"TestFastForward_NoUserTimer",
				"TestFastForward_EqualsRunTimeout",
				"TestEventsOrderOfFastForwardTimerFiredDuringStartedWorkflowTask",
				"TestTimeSkipping_ExecutionTimeoutTimesOutIdleWorkflow",
			},
		},
		{
			suite: "TestTimeSkippingPropagationTestSuite",
			leaves: []string{
				"TestTSPInChildWf_Basic",
				"TestTSPInChildWf_InheritsBudgetFreshCount",
				"TestTSPInChildWf_TwoChildren",
				"TestTSPInChildWf_ThreeGenerations",
				"TestTSPInChildWf_AdmissionTimestampsShifted",
				"TestTSPInReset",
				"TestTSPInCaN",
				"TestTSPInCaN_SkipSessionPropagated",
				"TestTSPInRetry",
				"TestTSPInCron",
				"TestTSPInCaN_BudgetCapOverChain",
				"TestTSPInChildWf_PropagationDisabled",
			},
		},
	} {
		if _, ok := conformanceSkipReason(tc.suite); ok {
			t.Errorf("did not expect %q in the skip registry", tc.suite)
		}
		pattern := ConformanceSkipRegexp(tc.suite)
		for _, leaf := range tc.leaves {
			name := tc.suite + "/" + leaf
			if _, ok := conformanceSkipReason(name); !ok {
				t.Errorf("expected %q in the skip registry", name)
			}
			if !matchesSkip(t, pattern, name) {
				t.Errorf("expected %q to be skipped by %q", name, pattern)
			}
		}
	}

	const suite = "TestTimeSkippingTestSuite"
	const kept = suite + "/TestTimeSkipping_FeatureDisabled"
	if _, ok := conformanceSkipReason(kept); ok {
		t.Errorf("did not expect %q in the skip registry", kept)
	}
	if pattern := ConformanceSkipRegexp(suite); matchesSkip(t, pattern, kept) {
		t.Errorf("did not expect %q to be skipped by %q", kept, pattern)
	}
}

// Only the three nested buffer cases reach -skip. NewEnv enforces the
// shallower method exclusions before the pagination overrides take effect.
func TestConformanceSkipRegexp_WorkflowCompletionPagination(t *testing.T) {
	const suite = "TestWorkflowCompletionPaginationTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	for _, leaf := range []string{
		"TestBufferLimits/process_total_exhausted",
		"TestBufferLimits/namespace_share_exhausted",
		"TestBufferLimits/both_limits_sufficiently_large",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestLargeMergedCompletion",
		"TestLargeMergedContinueAsNew",
		"TestBufferLostOnShardClose",
		"TestBufferOverflowFailsWorkflowTask",
		"TestOutOfOrderPagesReassemble",
		"TestResendAfterBufferLost",
	} {
		if _, ok := conformanceSkipReason(suite + "/" + leaf); !ok {
			t.Errorf("method exclusion %q must still be enforced by NewEnv", leaf)
		}
	}

	if _, ok := conformanceSkipReason(suite + "/TestBufferLimits"); ok {
		t.Error("only the individual buffer limit cases should be registered")
	}
	const kept = suite + "/TestPaginationDisabledRejected"
	if _, ok := conformanceSkipReason(kept); ok {
		t.Errorf("did not expect %q in the skip registry", kept)
	}
	if matchesSkip(t, pattern, kept) {
		t.Errorf("did not expect %q to be skipped by %q", kept, pattern)
	}
}

func TestConformanceSkipRegexp_WorkerCommands(t *testing.T) {
	const suite = "TestWorkerCommandsTaskSuite"
	pattern := ConformanceSkipRegexp(suite)
	if _, ok := conformanceSkipReason(suite); ok {
		t.Errorf("did not expect %q in the skip registry", suite)
	}

	for _, leaf := range []string{
		"TestDispatchCancelToWorker",
		"TestDispatchCancelOnWorkflowTermination",
		"TestDispatchCancelOnWorkflowReset",
		"TestDispatchCancelOnWorkflowTimeout",
		"TestDispatchCancelOnContinueAsNew",
		"TestPollWorkerCommandsWithDeploymentOptions",
		"TestPollWorkerCommandsWithWorkerVersionCapabilities",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok {
			t.Errorf("expected %q in the skip registry", name)
		}
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	const eager = "TestDispatchCancelToWorkerWithEagerActivity"
	if _, ok := conformanceSkipReason(eager); !ok || !matchesSkip(t, ConformanceSkipRegexp(eager), eager) {
		t.Errorf("expected standalone test %q to be skipped", eager)
	}
}

func TestConformanceSkipRegexp_UnknownEntrypointIsEmpty(t *testing.T) {
	if got := ConformanceSkipRegexp("TestNoSuchSuite"); got != "" {
		t.Errorf("expected empty skip regexp for an unregistered entrypoint, got %q", got)
	}
}

func TestConformanceSkipRegexp_Nexus(t *testing.T) {
	check := func(name string, wantSkip bool) {
		t.Helper()
		suite, _, _ := strings.Cut(name, "/")
		if _, skipped := conformanceSkipReason(name); skipped != wantSkip {
			t.Errorf("registry classification for %s: skipped=%v, want %v", name, skipped, wantSkip)
		}
		if skipped := matchesSkip(t, ConformanceSkipRegexp(suite), name); skipped != wantSkip {
			t.Errorf("runner classification for %s: skipped=%v, want %v", name, skipped, wantSkip)
		}
	}

	for _, suite := range []string{"TestNexusWorkflowTestSuiteHSM", "TestNexusWorkflowTestSuiteCHASM"} {
		check(suite, false)
		check(suite+"/TestNexusOperationSystemEndpoint", true)
		// The CHASM entrypoint skips these methods before they create an environment.
		for _, method := range []string{
			"TestNexusOperationCancellationCrossTree",
			"TestNexusOperationCancellationBufferedCrossTree",
			"TestNexusOperationAsyncCompletionAfterFrameworkFlip",
			"TestNexusOperationSurvivesResetCrossTree",
		} {
			check(suite+"/"+method, suite == "TestNexusWorkflowTestSuiteHSM")
		}
		for _, method := range []string{
			"TestNexusOperationCancelation",
			"TestNexusOperationCallerMetrics",
			"TestNexusOperationStartsStandaloneActivityBidirectionalLinks",
			"TestNexusOperationSyncCompletion_LargePayload",
			"TestNexusOperationAsyncCompletionBeforeStart",
			"TestNexusOperationAsyncFailure",
			"TestNexusOperationCancelBeforeStarted_CancelationEventuallyDelivered",
			"TestNexusOperationAsyncCompletionAfterReset",
			"TestNexusAsyncOperationWithNilIO",
			"TestNexusSyncOperationErrorRehydration",
			"TestNexusAsyncOperationErrorRehydration",
			"TestNexusCallbackAfterCallerComplete",
			"TestNexusOperationSyncNexusFailure",
			"TestNexusAsyncOperationWithMultipleCallers",
			"TestNexusOperationScheduleToCloseTimeout",
			"TestNexusOperationScheduleToStartTimeout",
			"TestNexusOperationStartToCloseTimeout",
		} {
			check(suite+"/"+method, false)
		}
	}

	for _, suite := range []string{"TestCallbacksSuiteCHASM", "TestCallbacksSuiteHSM"} {
		check(suite, false)
		check(suite+"/TestScheduledCallbackTokenMigration_LegacyWriteEnvelopeRead", true)
		for _, method := range []string{
			"TestWorkflowCallbacks_InvalidArgument",
			"TestWorkflowNexusCallbacks_CarriedOver",
			"TestNexusResetWorkflowWithCallback",
			"TestNexusResetWorkflowWithCallback_ResetToNotBaseRun",
		} {
			check(suite+"/"+method, false)
		}
	}

	for _, name := range []string{
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateAsyncAttachedNexusOperation",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateNoCallbackAttachedOnAlreadyCompletedUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestDescribeWorkflowShowsUpdateCallbacks",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackAfterResetInflightUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackAfterResetRejectedUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnWorkflowTerminate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnWorkflowComplete",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnWorkflowContinueAsNew",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnWorkflowFailedWithRetry",
		"TestUpdateWorkflowSdkSuite/TestUpdateSameRequestIDDeduplicatesCallbacks",
	} {
		check(name, true)
	}

	for _, suite := range []string{"TestNexusApiTestSuiteWithLegacyErrorPaths", "TestNexusApiTestSuiteWithTemporalFailures"} {
		check(suite, false)
		for _, method := range []string{
			"TestNexusStartOperation_Outcomes",
			"TestNexusStartOperation_Claims",
			"TestNexusCancelOperation_Outcomes",
			"TestNexusClientNameMetricPropagation",
		} {
			check(suite+"/"+method, false)
		}
	}

	for _, name := range []string{
		"TestNexusEndpointsCommonSuite",
		"TestNexusEndpointsCommonSuite/TestListOrdering",
		"TestNexusEndpointsMatchingSuite",
		"TestNexusEndpointsMatchingSuite/TestCreate",
		"TestNexusEndpointsMatchingSuite/TestUpdate",
		"TestNexusEndpointsMatchingSuite/TestDelete",
		"TestNexusEndpointsMatchingSuite/TestList",
		"TestNexusWorkflowUpdateTestSuite",
		"TestUpdateWorkflowSdkSuite",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateAsyncNexusOperation",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackAfterResetCompletedUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateSyncReturnForCompletedWorkflow",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnFailedUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateCallbackOnRejectedUpdate",
		"TestNexusWorkflowUpdateTestSuite/TestWorkflowUpdateRequestIDInAcceptedEvent",
		"TestUpdateWorkflowSdkSuite/TestTerminateWorkflowAfterUpdateAdmitted",
		"TestUpdateWorkflowSdkSuite/TestTimeoutWorkflowAfterUpdateAccepted",
		"TestUpdateWorkflowSdkSuite/TestTerminateWorkflowAfterUpdateAccepted",
		"TestUpdateWorkflowSdkSuite/TestContinueAsNewAfterUpdateAdmitted",
		"TestUpdateWorkflowSdkSuite/TestTimeoutWithRetryAfterUpdateAdmitted",
	} {
		check(name, false)
	}

	for _, suite := range []string{
		"TestCallbacksMigrationSuite",
		"TestNexusEndpointsOperatorSuite",
		"TestNexusAPIValidationTestSuite",
		"TestSignalWithStartFromWorkflowTestSuite",
		"TestLinksTestSuite",
	} {
		if pattern := ConformanceSkipRegexp(suite); pattern != "" {
			t.Errorf("expected no exclusions for %s, got %q", suite, pattern)
		}
	}
}

func TestConformanceSkipRegexp_StandaloneNexus(t *testing.T) {
	const suite = "TestNexusStandaloneTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	for _, leaf := range []string{
		"TestListStandaloneNexusOperation/ListAndVerifyFields",
		"TestListStandaloneNexusOperation/ListWithCustomSearchAttributes",
		"TestListStandaloneNexusOperation/QueryByMultipleFields",
		"TestListStandaloneNexusOperation/QueryBySupportedSearchAttributes",
		"TestListStandaloneNexusOperation/PageSizeCapping",
		"TestListStandaloneNexusOperation/InvalidQuery",
		"TestListStandaloneNexusOperation/InvalidSearchAttribute",
		"TestCountStandaloneNexusOperation/CountByOperationID",
		"TestCountStandaloneNexusOperation/CountByEndpoint",
		"TestCountStandaloneNexusOperation/CountByExecutionStatus",
		"TestCountStandaloneNexusOperation/GroupByExecutionStatus",
		"TestCountStandaloneNexusOperation/CountByCustomSearchAttribute",
		"TestCountStandaloneNexusOperation/GroupByUnsupportedField",
		"TestCountStandaloneNexusOperation/InvalidQuery",
		"TestCountStandaloneNexusOperation/InvalidSearchAttribute",
	} {
		name := suite + "/" + leaf
		if _, ok := conformanceSkipReason(name); !ok || !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q in the registry and runner exclusions", name)
		}
	}

	// List and count set the runner's skip depth. NewEnv enforces the other methods.
	for _, method := range []string{
		"TestStartStandaloneNexusOperation",
		"TestDescribeStandaloneNexusOperation",
		"TestStandaloneNexusOperationCancel",
		"TestTerminateStandaloneNexusOperation",
		"TestDeleteStandaloneNexusOperation",
		"TestStandaloneNexusOperationPoll",
		"TestAsyncCompletionIgnoresExecutionTransitionInCallbackToken",
		"TestStandaloneNexusOperationPoll/NamespaceNotFound",
	} {
		if _, ok := conformanceSkipReason(suite + "/" + method); !ok {
			t.Errorf("expected NewEnv to exclude %q", method)
		}
	}
	for _, method := range []string{"TestListStandaloneNexusOperation", "TestCountStandaloneNexusOperation"} {
		name := suite + "/" + method + "/NamespaceNotFound"
		if _, ok := conformanceSkipReason(name); ok || matchesSkip(t, pattern, name) {
			t.Errorf("namespace lookup must remain active for %q", name)
		}
	}
}

func TestConformanceSkipRegexp_AdminRefreshAndScheduleRollout(t *testing.T) {
	const suite = "TestAdminBatchRefreshWorkflowTasksTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	if _, ok := conformanceSkipReason(suite); ok {
		t.Errorf("did not expect %q in the skip registry", suite)
	}
	for _, method := range []string{
		"TestStartAdminBatchOperation_RefreshWorkflowTasks_Success",
		"TestStartAdminBatchOperation_RefreshWorkflowTasks_WithVisibilityQuery",
		"TestStartAdminBatchOperation_InvalidArgument_NoOperation",
		"TestStartAdminBatchOperation_InvalidArgument_NoNamespace",
		"TestStartAdminBatchOperation_InvalidArgument_NoJobId",
		"TestStartAdminBatchOperation_InvalidArgument_NoExecutionsOrQuery",
		"TestStartAdminBatchOperation_0_SeparateLimitFromFrontendBatchOperation",
	} {
		name := suite + "/" + method
		if _, ok := conformanceSkipReason(name); !ok || !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q in the registry and runner exclusions", name)
		}
	}

	const rollout = "TestScheduleCreationRolloutPercent"
	if _, ok := conformanceSkipReason(rollout); !ok || !matchesSkip(t, ConformanceSkipRegexp(rollout), rollout) {
		t.Errorf("expected standalone test %q to be skipped", rollout)
	}
	for _, name := range []string{
		"TestWorkflowAPIBatchSignalClientTestSuite/TestWorkflowBatchSignal_SeparateJobsNotDeduped",
		"TestScheduleNextActionTimeVisibility",
		"TestScheduleCHASM/TestBasics",
		"TestScheduleV1/TestBasics",
	} {
		entrypoint, _, _ := strings.Cut(name, "/")
		if _, ok := conformanceSkipReason(name); ok || matchesSkip(t, ConformanceSkipRegexp(entrypoint), name) {
			t.Errorf("expected %q to remain active", name)
		}
	}
}

func TestConformanceSkipRegexp_ClosingWorkflowRetainsPublicRetry(t *testing.T) {
	pattern := ConformanceSkipRegexp("TestUpdateWithStartSuite")
	if matchesSkip(t, pattern, "TestUpdateWithStartSuite/TestUpdateIsAbortedByClosingWorkflow/retry_request_once_when_workflow_was_not_started") {
		t.Fatal("public retry must run")
	}
	if !matchesSkip(t, pattern, "TestUpdateWithStartSuite/TestUpdateIsAbortedByClosingWorkflow/return_retryable_error_after_retry") {
		t.Fatal("internal retry hook subcase must be classified")
	}
	if _, ok := conformanceSkipReason("TestUpdateWithStartSuite/TestReturnUpdateInFlightLimitError"); !ok {
		t.Fatal("shallower method exclusion must still be enforced by NewEnv")
	}
}

func TestConformanceSkipRegistryRestoresSupportedSurfaces(t *testing.T) {
	for _, name := range []string{
		"TestPrioritySuite/TestStickyInteraction_SinglePartition",
		"TestWorkflowUpdateSuite/TestContinueAsNew_Suggestion",
		"TestUpdateWithStartSuite/TestReturnUpdateRateLimitError",
		"TestTransientTaskSuite/TestTransientWorkflowTaskHistorySize",
		"TestWorkflowResetTestSuite/TestResetWorkflowWithOptionsUpdate",
		"TestWorkflowResetTestSuite/TestBatchResetWithOptionsUpdate",
		"TestNexusWorkflowTestSuiteHSM/TestNexusOperationAsyncFailure",
		"TestNexusWorkflowTestSuiteCHASM/TestNexusOperationAsyncCompletionAfterReset",
	} {
		if reason, ok := conformanceSkipReason(name); ok {
			t.Errorf("restored test %s still excluded: %s", name, reason)
		}
	}
}

func TestConformanceSkipRegistryTaskQueueStatisticsScope(t *testing.T) {
	const suite = "TestTaskQueueStats_Pri_Suite"
	const orderDependent = suite + "/TestVersioningSuite/NoTaskForwardNoPollForwardAllowSyncSuite/TestMultipleTasks_ValidateStats"
	pattern := ConformanceSkipRegexp(suite)
	for _, behavior := range AllMatchingBehaviors() {
		internal := behavior.ForceTaskForward || behavior.ForcePollForward || behavior.ForceAsync
		for _, leaf := range []string{
			"TestMultipleTasks_ValidateStats",
			"TestCurrentVersionAbsorbsUnversionedBacklog_NoRamping",
			"TestRampingAndCurrentAbsorbUnversionedBacklog",
			"TestCurrentAbsorbsUnversionedBacklog_WhenRampingToUnversioned",
			"TestRampingAbsorbsUnversionedBacklog_WhenCurrentIsUnversioned",
			"TestInactiveVersionDoesNotAbsorbUnversionedBacklog",
		} {
			name := suite + "/TestVersioningSuite/" + behavior.Name() + "Suite/" + leaf
			wantSkip := internal || name == orderDependent
			if _, skipped := conformanceSkipReason(name); skipped != wantSkip {
				t.Errorf("registry classification for %s: skipped=%v, want %v", name, skipped, wantSkip)
			}
			if skipped := matchesSkip(t, pattern, name); skipped != wantSkip {
				t.Errorf("runner classification for %s: skipped=%v, want %v", name, skipped, wantSkip)
			}
		}
	}
	for _, leaf := range []string{"TestDescribeTaskQueue_NonRoot", "TestNoTasks_ValidateStats"} {
		name := suite + "/" + leaf
		if _, skipped := conformanceSkipReason(name); skipped || matchesSkip(t, pattern, name) {
			t.Errorf("public statistics case must remain active: %s", name)
		}
	}
	// The runner filters deeper scenario groups; NewEnv must enforce this method exclusion.
	if _, skipped := conformanceSkipReason(suite + "/TestAddMultipleTasks_ValidateStats_Cached"); !skipped {
		t.Fatal("cache-lifetime case must be excluded by the environment hook")
	}
}

func TestConformanceSkipRegistryContextMetadataTrailerScope(t *testing.T) {
	const name = "TestActivityApiPause_AttributesToActivityInContextMetadata"
	if _, skipped := conformanceSkipReason(name); !skipped || !matchesSkip(t, ConformanceSkipRegexp(name), name) {
		t.Fatal("startup-only context-metadata trailer case must be excluded")
	}
	for _, publicName := range []string{"TestActivityApiPauseClientTestSuite", name + "StockDefault"} {
		if _, skipped := conformanceSkipReason(publicName); skipped {
			t.Errorf("exact exclusion must not filter %s", publicName)
		}
	}
}
