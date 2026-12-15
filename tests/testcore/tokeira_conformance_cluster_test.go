package testcore

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/quick"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/authorization"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/testing/mockapi/operatorservicemock/v1"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestConformanceHarnessReusesRunnerProcess(t *testing.T) {
	t.Setenv(tokeiraFrontendAddrEnv, "127.0.0.1:1")
	t.Setenv(tokeiradBinEnv, "/nonexistent/must-not-launch")
	t.Setenv(tokeiraMetricsAddrEnv, "127.0.0.1:2")
	t.Setenv(tokeiraControlAddrEnv, "127.0.0.1:3")
	process := StartTokeirad(t)
	require.Nil(t, process.cmd)
	require.Equal(t, "127.0.0.1:1", process.Addr)
	require.Equal(t, "127.0.0.1:2", process.MetricsAddr)
	require.Equal(t, "127.0.0.1:3", process.ControlAddr)
	process.Stop(t)
}

func TestConformanceClusterOwnsClientsAndDefaultLifetime(t *testing.T) {
	var calls atomic.Int32
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer control.Close()
	t.Setenv("TOKEIRA_CONFORMANCE_FRONTEND_ADDR", "127.0.0.1:1")
	t.Setenv(tokeiraControlAddrEnv, strings.TrimPrefix(control.URL, "http://"))
	cluster, err := NewTestClusterFactory().NewCluster(t, &TestClusterConfig{}, log.NewNoopLogger())
	require.NoError(t, err)
	conn := cluster.host.frontend.conn
	require.NotNil(t, cluster.FrontendClient())
	require.IsType(t, &conformanceMatchingClient{}, cluster.MatchingClient())
	require.Same(t, cluster.MatchingClient().(*conformanceMatchingClient).nexus, cluster.OperatorClient())
	require.IsType(t, &conformanceHistoryClient{}, cluster.HistoryClient())
	require.NotNil(t, cluster.ExecutionManager())
	require.NotEmpty(t, cluster.ClusterName())
	harness := len(cluster.host.conformanceConfig.defaults)
	require.EqualValues(t, harness, calls.Load())
	t.Run("test override", func(t *testing.T) {
		cluster.host.overrideDynamicConfigForTest(t, dynamicconfig.EnableChasm.Key(), true)
	})
	require.EqualValues(t, harness+2, calls.Load())
	// Harness settings stay with tokeirad: a fresh cluster torn down at the end of
	// its test must not clear them for pooled clusters that still serve tests.
	require.NoError(t, cluster.TearDownCluster())
	require.EqualValues(t, harness+2, calls.Load())
	require.Equal(t, connectivity.Shutdown, conn.GetState())
	require.NoError(t, cluster.TearDownCluster())
	require.EqualValues(t, harness+2, calls.Load())
}

func TestConformancePriorityObservationProjection(t *testing.T) {
	// Feature: task-queue-priority-fairness, Property 18
	property := func(pollerCount uint8, backlog uint16, timestampSeed uint32, batchSeed uint8) bool {
		pollerCount %= 16
		pollers := make([]*taskqueuepb.PollerInfo, int(pollerCount))
		for i := range pollers {
			pollers[i] = &taskqueuepb.PollerInfo{
				Identity:       fmt.Sprintf("worker-%d", i),
				LastAccessTime: timestamppb.New(time.Unix(int64(timestampSeed)+int64(i), 0)),
			}
		}
		public := &workflowservice.DescribeTaskQueueResponse{
			Pollers: pollers,
			Stats: &taskqueuepb.TaskQueueStats{
				ApproximateBacklogCount: int64(backlog),
			},
			StatsByPriorityKey: map[int32]*taskqueuepb.TaskQueueStats{
				1: {ApproximateBacklogCount: int64(backlog)},
			},
		}
		projected := projectConformanceTaskQueuePartition(public)
		physical := projected.GetVersionsInfoInternal()[""].GetPhysicalTaskQueueInfo()
		if len(physical.GetPollers()) != len(pollers) ||
			physical.GetTaskQueueStats().GetApproximateBacklogCount() != int64(backlog) ||
			physical.GetInternalTaskQueueStatus()[0].GetApproximateBacklogCount() != int64(backlog) ||
			physical.GetTaskQueueStatsByPriorityKey()[1].GetApproximateBacklogCount() != int64(backlog) {
			return false
		}
		for i := range pollers {
			if physical.GetPollers()[i].GetIdentity() != pollers[i].GetIdentity() ||
				!physical.GetPollers()[i].GetLastAccessTime().AsTime().Equal(
					pollers[i].GetLastAccessTime().AsTime(),
				) {
				return false
			}
		}
		batch := int32(batchSeed%32) + 1
		tasks := projectConformanceTaskQueueTasks(public, batch)
		expected := min(int64(backlog), int64(batch))
		if len(tasks.GetTasks()) != int(expected) {
			return false
		}
		for _, name := range []string{
			"TestFairnessSuite/TestMigration_FromClassic",
			"TestFairnessSuite/TestMigration_FromPri",
			"TestFairnessSuite/TestMigration_FromFair",
			"TestFairnessAutoEnableSuite/TestMigration_FromClassic",
			"TestFairnessAutoEnableSuite/TestMigration_FromPri",
			"TestFairnessAutoEnableSuite/TestMigration_FromFair",
			"TestFairnessSuite/TestUpdateWorkflowExecutionOptions_InvalidatesPendingTask",
		} {
			if _, ok := conformanceSkipReason(name); !ok {
				return false
			}
		}
		for _, name := range []string{
			"TestPrioritySuite/TestActivity_Basic",
			"TestPrioritySuite/TestStickyInteraction_SinglePartition",
			"TestPrioritySuite/TestSubqueue_Migration",
			"TestFairnessSuite/Test_Activity_Basic",
			"TestFairnessAutoEnableSuite/Test_Activity_Basic",
		} {
			if _, ok := conformanceSkipReason(name); ok {
				return false
			}
		}
		return true
	}
	require.NoError(t, quick.Check(property, &quick.Config{
		MaxCount: 100,
		Rand:     rand.New(rand.NewSource(31)),
	}))
}

type conformanceAdminDelegate struct {
	adminservice.AdminServiceClient
	called bool
}

func (d *conformanceAdminDelegate) DescribeCluster(
	_ context.Context,
	_ *adminservice.DescribeClusterRequest,
	_ ...grpc.CallOption,
) (*adminservice.DescribeClusterResponse, error) {
	d.called = true
	return &adminservice.DescribeClusterResponse{}, nil
}

func TestConformancePriorityObservationDelegatesUnrelatedAdminMethods(t *testing.T) {
	delegate := &conformanceAdminDelegate{}
	client := &conformanceAdminClient{AdminServiceClient: delegate}
	_, err := client.DescribeCluster(context.Background(), &adminservice.DescribeClusterRequest{})
	require.NoError(t, err)
	require.True(t, delegate.called)
}

func TestConformanceAuthorizationBridgeRoutesByExactNamespace(t *testing.T) {
	hostA := &temporalImpl{}
	hostB := &temporalImpl{}
	namespacesA := newConformanceNamespaceSet()
	namespacesA.add("namespace-a")
	namespacesB := newConformanceNamespaceSet()
	namespacesB.add("namespace-b")
	hostA.SetOnGetClaims(func(info *authorization.AuthInfo) (*authorization.Claims, error) {
		require.Equal(t, "Bearer test", info.AuthToken)
		require.Equal(t, "extra", info.ExtraData)
		return &authorization.Claims{Subject: "mapped-subject"}, nil
	})
	hostA.SetOnAuthorize(func(
		ctx context.Context,
		claims *authorization.Claims,
		_ *authorization.CallTarget,
	) (authorization.Result, error) {
		md, ok := metadata.FromIncomingContext(ctx)
		require.True(t, ok)
		require.Equal(t, []string{"forwarded-value"}, md.Get("this-header-forwarded"))
		if claims != nil {
			return authorization.Result{Decision: authorization.DecisionDeny, Reason: claims.Subject}, nil
		}
		return authorization.Result{Decision: authorization.DecisionDeny, Reason: "host-a"}, nil
	})
	hostB.SetOnAuthorize(func(
		context.Context,
		*authorization.Claims,
		*authorization.CallTarget,
	) (authorization.Result, error) {
		return authorization.Result{Decision: authorization.DecisionDeny, Reason: "host-b"}, nil
	})
	registerConformanceAuthorizationHost(hostA, namespacesA)
	registerConformanceAuthorizationHost(hostB, namespacesB)
	t.Cleanup(func() {
		unregisterConformanceAuthorizationHost(hostA)
		unregisterConformanceAuthorizationHost(hostB)
	})

	call := func(namespace, authToken, extraData string) (int, conformanceAuthorizeResponse) {
		body := `{"api_name":"api","namespace":"` + namespace +
			`","auth_token":"` + authToken + `","extra_data":"` + extraData +
			`","metadata":{"this-header-forwarded":["forwarded-value"]}}`
		request := httptest.NewRequest(http.MethodPost, "/authorize", strings.NewReader(body))
		response := httptest.NewRecorder()
		handleConformanceAuthorize(response, request)
		var decoded conformanceAuthorizeResponse
		if response.Code == http.StatusOK {
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &decoded))
		}
		return response.Code, decoded
	}

	status, response := call("namespace-a", "", "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "deny", response.Decision)
	require.Equal(t, "host-a", *response.Reason)
	status, response = call("namespace-a", "Bearer test", "extra")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "mapped-subject", *response.Reason)
	status, response = call("namespace-b", "", "")
	require.Equal(t, http.StatusOK, status)
	require.Equal(t, "host-b", *response.Reason)
	status, _ = call("unknown", "", "")
	require.Equal(t, http.StatusNotFound, status)

	unregisterConformanceAuthorizationHost(hostA)
	status, _ = call("namespace-a", "", "")
	require.Equal(t, http.StatusNotFound, status)
}

type conformanceNexusOperator struct {
	operatorservice.OperatorServiceClient
	endpoints []*nexuspb.Endpoint
	deleted   []string
}

func (o *conformanceNexusOperator) DeleteNexusEndpoint(
	_ context.Context,
	request *operatorservice.DeleteNexusEndpointRequest,
	_ ...grpc.CallOption,
) (*operatorservice.DeleteNexusEndpointResponse, error) {
	o.deleted = append(o.deleted, request.GetId())
	return &operatorservice.DeleteNexusEndpointResponse{}, nil
}

func TestCleanupConformanceNexusEndpointsForNamespaceIsExact(t *testing.T) {
	workerTarget := func(namespace string) *nexuspb.EndpointTarget {
		return &nexuspb.EndpointTarget{
			Variant: &nexuspb.EndpointTarget_Worker_{
				Worker: &nexuspb.EndpointTarget_Worker{
					Namespace: namespace,
					TaskQueue: "task-queue",
				},
			},
		}
	}
	operator := &conformanceNexusOperator{endpoints: []*nexuspb.Endpoint{
		{Id: "exact", Version: 1, Spec: &nexuspb.EndpointSpec{Target: workerTarget("namespace-a")}},
		{Id: "prefix", Version: 1, Spec: &nexuspb.EndpointSpec{Target: workerTarget("namespace-a-sibling")}},
		{Id: "foreign", Version: 1, Spec: &nexuspb.EndpointSpec{Target: workerTarget("namespace-b")}},
	}}

	require.NoError(t, cleanupConformanceNexusEndpointsForNamespace(
		context.Background(),
		operator,
		"namespace-a",
	))
	require.Equal(t, []string{"exact"}, operator.deleted)
}

func (o *conformanceNexusOperator) ListNexusEndpoints(
	context.Context,
	*operatorservice.ListNexusEndpointsRequest,
	...grpc.CallOption,
) (*operatorservice.ListNexusEndpointsResponse, error) {
	return &operatorservice.ListNexusEndpointsResponse{Endpoints: o.endpoints}, nil
}

type conformanceMatchingFrontend struct {
	workflowservice.WorkflowServiceClient
	response                  *workflowservice.DescribeWorkerDeploymentVersionResponse
	request                   *workflowservice.DescribeWorkerDeploymentVersionRequest
	describeTaskQueueResponse *workflowservice.DescribeTaskQueueResponse
	describeTaskQueueRequest  *workflowservice.DescribeTaskQueueRequest
	describeTaskQueueCalls    int
	deploymentResponse        *workflowservice.DescribeWorkerDeploymentResponse
	deploymentCalls           int
}

func (f *conformanceMatchingFrontend) DescribeWorkerDeployment(
	_ context.Context,
	_ *workflowservice.DescribeWorkerDeploymentRequest,
	_ ...grpc.CallOption,
) (*workflowservice.DescribeWorkerDeploymentResponse, error) {
	f.deploymentCalls++
	if f.deploymentResponse == nil {
		return nil, status.Error(codes.NotFound, "deployment not found")
	}
	return f.deploymentResponse, nil
}

func (f *conformanceMatchingFrontend) DescribeWorkerDeploymentVersion(
	_ context.Context,
	request *workflowservice.DescribeWorkerDeploymentVersionRequest,
	_ ...grpc.CallOption,
) (*workflowservice.DescribeWorkerDeploymentVersionResponse, error) {
	f.request = request
	return f.response, nil
}

func (f *conformanceMatchingFrontend) DescribeTaskQueue(
	_ context.Context,
	request *workflowservice.DescribeTaskQueueRequest,
	_ ...grpc.CallOption,
) (*workflowservice.DescribeTaskQueueResponse, error) {
	f.describeTaskQueueCalls++
	f.describeTaskQueueRequest = request
	return f.describeTaskQueueResponse, nil
}

func TestConformanceMatchingClientChecksPublicDeploymentProjection(t *testing.T) {
	namespaces := newConformanceNamespaceSet()
	namespaces.addID("namespace-id", "namespace-name")
	frontend := &conformanceMatchingFrontend{
		response: &workflowservice.DescribeWorkerDeploymentVersionResponse{
			VersionTaskQueues: []*workflowservice.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue{
				{
					Name: "workflow-queue",
					Type: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
				},
			},
		},
	}
	client := &conformanceMatchingClient{frontend: frontend, namespaces: namespaces}

	response, err := client.CheckTaskQueueVersionMembership(
		context.Background(),
		&matchingservice.CheckTaskQueueVersionMembershipRequest{
			NamespaceId:   "namespace-id",
			TaskQueue:     "workflow-queue",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
			Version: &deploymentspb.WorkerDeploymentVersion{
				DeploymentName: "deployment",
				BuildId:        "build-id",
			},
		},
	)
	require.NoError(t, err)
	require.True(t, response.GetIsMember())
	require.Equal(t, "namespace-name", frontend.request.GetNamespace())
	require.Equal(t, &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: "deployment",
		BuildId:        "build-id",
	}, frontend.request.GetDeploymentVersion())
}

func TestConformanceMatchingClientRejectsUnknownNamespaceID(t *testing.T) {
	client := &conformanceMatchingClient{
		frontend:   &conformanceMatchingFrontend{},
		namespaces: newConformanceNamespaceSet(),
	}

	response, err := client.CheckTaskQueueVersionMembership(
		context.Background(),
		&matchingservice.CheckTaskQueueVersionMembershipRequest{NamespaceId: "unknown"},
	)
	require.ErrorContains(t, err, "namespace id \"unknown\" is not registered")
	require.Nil(t, response)
}

func TestConformanceMatchingClientProjectsTaskQueueLocalUserData(t *testing.T) {
	namespaces := newConformanceNamespaceSet()
	namespaces.addID("namespace-id", "namespace-name")
	updateTime := timestamppb.New(time.Unix(1234, 0))
	current := &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: "deployment",
		BuildId:        "current-build",
	}
	ramping := &deploymentpb.WorkerDeploymentVersion{
		DeploymentName: "deployment",
		BuildId:        "ramping-build",
	}
	frontend := &conformanceMatchingFrontend{
		describeTaskQueueResponse: &workflowservice.DescribeTaskQueueResponse{
			Pollers: []*taskqueuepb.PollerInfo{
				{DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName: "deployment",
					BuildId:        "inactive-build",
				}},
				{DeploymentOptions: &deploymentpb.WorkerDeploymentOptions{
					DeploymentName: "deployment",
					BuildId:        "draining-build",
				}},
			},
			VersioningInfo: &taskqueuepb.TaskQueueVersioningInfo{
				CurrentDeploymentVersion: current,
				RampingDeploymentVersion: ramping,
				RampingVersionPercentage: 25,
				UpdateTime:               updateTime,
			},
		},
		deploymentResponse: &workflowservice.DescribeWorkerDeploymentResponse{
			WorkerDeploymentInfo: &deploymentpb.WorkerDeploymentInfo{
				VersionSummaries: []*deploymentpb.WorkerDeploymentInfo_WorkerDeploymentVersionSummary{
					{
						DeploymentVersion: &deploymentpb.WorkerDeploymentVersion{
							DeploymentName: "deployment",
							BuildId:        "draining-build",
						},
						Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING,
					},
				},
			},
		},
	}
	client := &conformanceMatchingClient{frontend: frontend, namespaces: namespaces}

	response, err := client.GetTaskQueueUserData(
		context.Background(),
		&matchingservice.GetTaskQueueUserDataRequest{
			NamespaceId:   "namespace-id",
			TaskQueue:     "/_sys/workflow-queue/3",
			TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		},
	)
	require.NoError(t, err)
	require.Equal(t, 1, frontend.describeTaskQueueCalls)
	require.Equal(t, "namespace-name", frontend.describeTaskQueueRequest.GetNamespace())
	require.Equal(t, "workflow-queue", frontend.describeTaskQueueRequest.GetTaskQueue().GetName())
	require.Equal(t, enumspb.TASK_QUEUE_TYPE_WORKFLOW, frontend.describeTaskQueueRequest.GetTaskQueueType())

	data := response.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_WORKFLOW)].
		GetDeploymentData().GetDeploymentsData()["deployment"]
	require.Equal(t, 1, frontend.deploymentCalls)
	require.Equal(t, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_INACTIVE, data.GetVersions()["inactive-build"].GetStatus())
	require.Equal(t, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_DRAINING, data.GetVersions()["draining-build"].GetStatus())
	require.Equal(t, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, data.GetVersions()["current-build"].GetStatus())
	require.Equal(t, enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, data.GetVersions()["ramping-build"].GetStatus())
	require.Equal(t, current, data.GetRoutingConfig().GetCurrentDeploymentVersion())
	require.Equal(t, ramping, data.GetRoutingConfig().GetRampingDeploymentVersion())
	require.InDelta(t, float32(25), data.GetRoutingConfig().GetRampingVersionPercentage(), 0.0001)
	require.Equal(t, updateTime, data.GetRoutingConfig().GetCurrentVersionChangedTime())
}

type conformanceHistoryAdmin struct {
	adminservice.AdminServiceClient
	request  *adminservice.DescribeMutableStateRequest
	response *adminservice.DescribeMutableStateResponse
}

func (a *conformanceHistoryAdmin) DescribeMutableState(
	_ context.Context,
	request *adminservice.DescribeMutableStateRequest,
	_ ...grpc.CallOption,
) (*adminservice.DescribeMutableStateResponse, error) {
	a.request = request
	return a.response, nil
}

func TestConformanceHistoryClientProjectsStickyQueueFromAdminService(t *testing.T) {
	namespaces := newConformanceNamespaceSet()
	namespaces.addID("namespace-id", "namespace-name")
	execution := &commonpb.WorkflowExecution{WorkflowId: "workflow-id", RunId: "run-id"}
	admin := &conformanceHistoryAdmin{
		response: &adminservice.DescribeMutableStateResponse{
			DatabaseMutableState: &persistencespb.WorkflowMutableState{
				ExecutionInfo: &persistencespb.WorkflowExecutionInfo{
					StickyTaskQueue: "sticky-queue",
				},
			},
		},
	}
	client := &conformanceHistoryClient{admin: admin, namespaces: namespaces}

	response, err := client.GetMutableState(
		context.Background(),
		&historyservice.GetMutableStateRequest{
			NamespaceId: "namespace-id",
			Execution:   execution,
		},
	)
	require.NoError(t, err)
	require.Equal(t, "namespace-name", admin.request.GetNamespace())
	require.Equal(t, execution, admin.request.GetExecution())
	require.Equal(t, "sticky-queue", response.GetStickyTaskQueue().GetName())
	require.True(t, response.GetIsStickyTaskQueueEnabled())
}

func TestConformanceNexusOperatorCreatesAdvanceListVersion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		operator := operatorservicemock.NewMockOperatorServiceClient(gomock.NewController(t))
		state := newConformanceNexusEndpointState(operator, nil, newConformanceNamespaceSet())
		manager := &conformanceNexusEndpointManager{state: state}
		matching := &conformanceMatchingClient{nexus: state}
		ctx := t.Context()

		first := &nexuspb.Endpoint{Id: "a", Version: 1}
		second := &nexuspb.Endpoint{Id: "b", Version: 1}
		create := func(endpoint *nexuspb.Endpoint) {
			t.Helper()
			req := &operatorservice.CreateNexusEndpointRequest{Spec: &nexuspb.EndpointSpec{Name: endpoint.Id}}
			operator.EXPECT().CreateNexusEndpoint(ctx, req).Return(&operatorservice.CreateNexusEndpointResponse{Endpoint: endpoint}, nil)
			_, err := state.CreateNexusEndpoint(ctx, req)
			require.NoError(t, err)
		}
		create(first)
		operator.EXPECT().ListNexusEndpoints(ctx, gomock.Any()).Return(&operatorservice.ListNexusEndpointsResponse{
			Endpoints: []*nexuspb.Endpoint{first},
		}, nil)
		page, err := manager.ListNexusEndpoints(ctx, &persistence.ListNexusEndpointsRequest{LastKnownTableVersion: 1, PageSize: 1})
		require.NoError(t, err)
		require.Equal(t, int64(1), page.TableVersion)
		require.Len(t, page.Entries, 1)
		require.Equal(t, first.Id, page.Entries[0].Id)

		var poll *matchingservice.ListNexusEndpointsResponse
		var pollErr error
		go func() {
			poll, pollErr = matching.ListNexusEndpoints(ctx, &matchingservice.ListNexusEndpointsRequest{
				LastKnownTableVersion: page.TableVersion, Wait: true, PageSize: 1,
			})
		}()
		synctest.Wait()
		duplicate := serviceerror.NewAlreadyExists("duplicate endpoint")
		operator.EXPECT().CreateNexusEndpoint(ctx, gomock.Any()).Return(nil, duplicate)
		_, err = state.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: &nexuspb.EndpointSpec{Name: first.Id}})
		require.ErrorIs(t, err, duplicate)
		synctest.Wait()
		require.Nil(t, poll)
		require.NoError(t, pollErr)

		operator.EXPECT().ListNexusEndpoints(ctx, gomock.Any()).Return(&operatorservice.ListNexusEndpointsResponse{
			Endpoints: []*nexuspb.Endpoint{first, second},
		}, nil)
		create(second)
		synctest.Wait()
		require.NoError(t, pollErr)
		require.Equal(t, int64(2), poll.GetTableVersion())
		require.Equal(t, []byte(second.Id), poll.GetNextPageToken())
	})
}

func TestConformanceNexusMatchingWritesAdvanceVersionOnce(t *testing.T) {
	operator := operatorservicemock.NewMockOperatorServiceClient(gomock.NewController(t))
	state := newConformanceNexusEndpointState(operator, nil, newConformanceNamespaceSet())
	matching := &conformanceMatchingClient{nexus: state}
	ctx := t.Context()
	spec := &persistencespb.NexusEndpointSpec{Name: "endpoint"}

	created := &nexuspb.Endpoint{Id: "id", Version: 1}
	operator.EXPECT().CreateNexusEndpoint(ctx, gomock.Any()).Return(&operatorservice.CreateNexusEndpointResponse{Endpoint: created}, nil)
	_, err := matching.CreateNexusEndpoint(ctx, &matchingservice.CreateNexusEndpointRequest{Spec: spec})
	require.NoError(t, err)
	require.Equal(t, int64(1), state.tableVersion)

	updated := &nexuspb.Endpoint{Id: created.Id, Version: 2}
	operator.EXPECT().UpdateNexusEndpoint(ctx, gomock.Any()).Return(&operatorservice.UpdateNexusEndpointResponse{Endpoint: updated}, nil)
	update := &matchingservice.UpdateNexusEndpointRequest{Id: created.Id, Version: created.Version, Spec: spec}
	_, err = matching.UpdateNexusEndpoint(ctx, update)
	require.NoError(t, err)
	require.Equal(t, int64(2), state.tableVersion)

	stale := serviceerror.NewFailedPrecondition("stale version")
	operator.EXPECT().UpdateNexusEndpoint(ctx, gomock.Any()).Return(nil, stale)
	_, err = matching.UpdateNexusEndpoint(ctx, update)
	require.ErrorIs(t, err, stale)
	require.Equal(t, int64(2), state.tableVersion)

	operator.EXPECT().ListNexusEndpoints(ctx, gomock.Any()).Return(&operatorservice.ListNexusEndpointsResponse{
		Endpoints: []*nexuspb.Endpoint{updated},
	}, nil)
	deleteReq := &operatorservice.DeleteNexusEndpointRequest{Id: updated.Id, Version: updated.Version}
	operator.EXPECT().DeleteNexusEndpoint(ctx, deleteReq).Return(&operatorservice.DeleteNexusEndpointResponse{}, nil)
	_, err = matching.DeleteNexusEndpoint(ctx, &matchingservice.DeleteNexusEndpointRequest{Id: updated.Id})
	require.NoError(t, err)
	require.Equal(t, int64(3), state.tableVersion)

	missing := serviceerror.NewNotFound("missing endpoint")
	operator.EXPECT().DeleteNexusEndpoint(ctx, deleteReq).Return(nil, missing)
	_, err = state.DeleteNexusEndpoint(ctx, deleteReq)
	require.ErrorIs(t, err, missing)
	require.Equal(t, int64(3), state.tableVersion)
}

func TestConformanceNexusStatePreservesInternalListContract(t *testing.T) {
	// A previous functional cluster can own the namespace while endpoints remain visible
	// cluster-wide to this cluster. The process catalog must preserve the stored ID.
	registeredNamespaces := newConformanceNamespaceSet()
	registeredNamespaces.addID("namespace-id", "namespace-name")
	currentNamespaces := newConformanceNamespaceSet()
	workerTarget := func() *nexuspb.EndpointTarget {
		return &nexuspb.EndpointTarget{
			Variant: &nexuspb.EndpointTarget_Worker_{
				Worker: &nexuspb.EndpointTarget_Worker{
					Namespace: "namespace-name",
					TaskQueue: "task-queue",
				},
			},
		}
	}
	operator := &conformanceNexusOperator{
		endpoints: []*nexuspb.Endpoint{
			{Id: "c", Version: 1, Spec: &nexuspb.EndpointSpec{Name: "c", Target: workerTarget()}},
			{Id: "a", Version: 1, Spec: &nexuspb.EndpointSpec{Name: "a", Target: workerTarget()}},
			{Id: "b", Version: 1, Spec: &nexuspb.EndpointSpec{Name: "b", Target: workerTarget()}},
		},
	}
	state := newConformanceNexusEndpointState(operator, &conformanceMatchingFrontend{}, currentNamespaces)
	state.advanceTableVersion()

	tableVersion, nextPageToken, entries, err := state.list(
		context.Background(),
		1,
		nil,
		2,
		false,
	)
	require.NoError(t, err)
	require.Equal(t, int64(1), tableVersion)
	require.Equal(t, []byte("c"), nextPageToken)
	require.Equal(t, []string{"a", "b"}, []string{entries[0].GetId(), entries[1].GetId()})
	require.Equal(t, "namespace-id", entries[0].GetEndpoint().GetSpec().GetTarget().GetWorker().GetNamespaceId())
	require.NotNil(t, entries[0].GetEndpoint().GetClock())

	_, _, entries, err = state.list(context.Background(), 1, nextPageToken, 2, false)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "c", entries[0].GetId())

	_, _, _, err = state.list(context.Background(), 2, nil, 2, false)
	var failedPrecondition *serviceerror.FailedPrecondition
	require.ErrorAs(t, err, &failedPrecondition)

	type listResult struct {
		tableVersion int64
		entries      int
		err          error
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	result := make(chan listResult, 1)
	go func() {
		version, _, waitedEntries, waitErr := state.list(ctx, 1, nil, 3, true)
		result <- listResult{tableVersion: version, entries: len(waitedEntries), err: waitErr}
	}()
	state.advanceTableVersion()
	waited := <-result
	require.NoError(t, waited.err)
	require.Equal(t, int64(2), waited.tableVersion)
	require.Equal(t, 3, waited.entries)
}
