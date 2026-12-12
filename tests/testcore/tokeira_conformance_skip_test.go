package testcore

import (
	"regexp"
	"strings"
	"testing"
)

// matchesSkip mirrors `go test`'s positional skip matching: split the test
// identifier and the skip pattern on unbracketed '/', and require each pattern
// element to match the corresponding identifier element (extra pattern elements
// past the identifier's depth are ignored). It lets the test assert which leaves
// the generated regexp would skip without spawning a real `go test`.
func matchesSkip(t *testing.T, pattern, name string) bool {
	t.Helper()
	if pattern == "" {
		return false
	}
	pParts := strings.Split(pattern, "/")
	nParts := strings.Split(name, "/")
	for i, n := range nParts {
		if i >= len(pParts) {
			break
		}
		re := regexp.MustCompile(pParts[i])
		if !re.MatchString(n) {
			return false
		}
	}
	return true
}

func TestConformanceSkipRegexp_StandaloneActivity(t *testing.T) {
	const suite = "TestStandaloneActivityTestSuite"
	pattern := ConformanceSkipRegexp(suite)
	if pattern == "" {
		t.Fatalf("expected a skip regexp for %s", suite)
	}

	skipped := []string{
		suite + "/TestStart/RequestValidations/InputTooLarge",
		suite + "/TestRequestCancel/RequestValidations/ReasonTooLong",
		suite + "/TestTerminate/RequestValidations/ReasonTooLong",
	}
	for _, name := range skipped {
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	// Sibling validations and happy paths must keep running.
	kept := []string{
		suite + "/TestStart/RequestValidations/RequestIDTooLong",
		suite + "/TestStart/RequestValidations/IdentityTooLong",
		suite + "/TestStart/RequestValidations/SearchAttributesInvalid",
		suite + "/TestRequestCancel/RequestValidations/EmptyActivityID",
		suite + "/TestTerminate/RequestValidations/ActivityIDTooLong",
		suite + "/TestComplete/ByToken",
	}
	for _, name := range kept {
		if matchesSkip(t, pattern, name) {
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

func TestConformanceSkipRegexp_TaskQueueMetrics(t *testing.T) {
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
	} {
		name := suite + "/" + leaf
		if !matchesSkip(t, pattern, name) {
			t.Errorf("expected %q to be skipped by %q", name, pattern)
		}
	}

	for _, leaf := range []string{
		"TestTaskQueueRateLimit_UpdateFromWorkerConfigAndAPI",
		"TestUpdateAndDescribeTaskQueueConfig",
		"TestShutdownWorkerCancelsOutstandingPolls",
	} {
		name := suite + "/" + leaf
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

func TestConformanceSkipRegexp_CallbacksRemainActive(t *testing.T) {
	for _, suite := range []string{"TestCallbacksSuiteCHASM", "TestCallbacksSuiteHSM"} {
		if got := ConformanceSkipRegexp(suite); got != "" {
			t.Errorf("%s must run at the v1.32 stock gate, got %q", suite, got)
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
			if _, skipped := conformanceSkipReason(name); skipped != internal {
				t.Errorf("registry classification for %s: skipped=%v, internal=%v", name, skipped, internal)
			}
			if skipped := matchesSkip(t, pattern, name); skipped != internal {
				t.Errorf("runner classification for %s: skipped=%v, internal=%v", name, skipped, internal)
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
