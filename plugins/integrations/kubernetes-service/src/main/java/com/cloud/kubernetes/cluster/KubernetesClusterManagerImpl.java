// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
package com.cloud.kubernetes.cluster;

import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.CONTROL;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.DEFAULT;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.ETCD;
import static com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType.WORKER;
import static com.cloud.utils.NumbersUtil.toHumanReadableSize;
import static com.cloud.vm.UserVmManager.AllowUserExpungeRecoverVm;

import java.lang.reflect.InvocationTargetException;
import java.net.MalformedURLException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.inject.Inject;
import javax.naming.ConfigurationException;

import com.cloud.configuration.Resource;
import com.cloud.user.ResourceLimitService;
import org.apache.cloudstack.acl.ApiKeyPairVO;
import org.apache.cloudstack.acl.ControlledEntity;
import org.apache.cloudstack.acl.Role;
import org.apache.cloudstack.acl.RolePermission;
import org.apache.cloudstack.acl.RolePermissionEntity;
import org.apache.cloudstack.acl.RoleService;
import org.apache.cloudstack.acl.RoleType;
import org.apache.cloudstack.acl.Rule;
import org.apache.cloudstack.acl.SecurityChecker;
import org.apache.cloudstack.acl.dao.ApiKeyPairDao;
import org.apache.cloudstack.acl.apikeypair.ApiKeyPair;
import org.apache.cloudstack.affinity.AffinityGroupService;
import org.apache.cloudstack.affinity.AffinityGroupVO;
import org.apache.cloudstack.affinity.AffinityProcessorBase;
import org.apache.cloudstack.affinity.dao.AffinityGroupDao;
import org.apache.cloudstack.affinity.dao.AffinityGroupVMMapDao;
import org.apache.cloudstack.annotation.AnnotationService;
import org.apache.cloudstack.annotation.dao.AnnotationDao;
import org.apache.cloudstack.api.ApiCommandResourceType;
import org.apache.cloudstack.api.ApiConstants;
import org.apache.cloudstack.api.ApiConstants.VMDetails;
import org.apache.cloudstack.api.ApiErrorCode;
import org.apache.cloudstack.api.BaseCmd;
import org.apache.cloudstack.api.ResponseObject.ResponseView;
import org.apache.cloudstack.api.ServerApiException;
import org.apache.cloudstack.api.command.admin.user.RegisterUserKeysCmd;
import org.apache.cloudstack.api.command.user.address.AssociateIPAddrCmd;
import org.apache.cloudstack.api.command.user.address.DisassociateIPAddrCmd;
import org.apache.cloudstack.api.command.user.address.ListPublicIpAddressesCmd;
import org.apache.cloudstack.api.command.user.config.ListCapabilitiesCmd;
import org.apache.cloudstack.api.command.user.firewall.CreateFirewallRuleCmd;
import org.apache.cloudstack.api.command.user.firewall.DeleteFirewallRuleCmd;
import org.apache.cloudstack.api.command.user.firewall.ListFirewallRulesCmd;
import org.apache.cloudstack.api.command.user.job.QueryAsyncJobResultCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.AddNodesToKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.AddVirtualMachinesToKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.ApplyKubernetesClusterMigrationsCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.CreateKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.DeleteKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.GetKubernetesClusterConfigCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.ListKubernetesClusterMigrationsCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.ListKubernetesClustersCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.RemoveNodesFromKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.RemoveVirtualMachinesFromKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.RotateKubernetesClusterCertificatesCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.RotateKubernetesClusterKeysCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.ScaleKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.StartKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.StopKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.UpdateKubernetesClusterAffinityGroupCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.UpdateKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.kubernetes.cluster.UpgradeKubernetesClusterCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.AssignToLoadBalancerRuleCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.CreateLBStickinessPolicyCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.CreateLoadBalancerRuleCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.DeleteLBStickinessPolicyCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.DeleteLoadBalancerRuleCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.ListLBStickinessPoliciesCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.ListLoadBalancerRuleInstancesCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.ListLoadBalancerRulesCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.RemoveFromLoadBalancerRuleCmd;
import org.apache.cloudstack.api.command.user.loadbalancer.UpdateLoadBalancerRuleCmd;
import org.apache.cloudstack.api.command.user.network.CreateNetworkACLCmd;
import org.apache.cloudstack.api.command.user.network.DeleteNetworkACLCmd;
import org.apache.cloudstack.api.command.user.network.ListNetworkACLListsCmd;
import org.apache.cloudstack.api.command.user.network.ListNetworkACLsCmd;
import org.apache.cloudstack.api.command.user.network.ListNetworksCmd;
import org.apache.cloudstack.api.command.user.network.UpdateNetworkACLItemCmd;
import org.apache.cloudstack.api.command.user.snapshot.CreateSnapshotCmd;
import org.apache.cloudstack.api.command.user.snapshot.DeleteSnapshotCmd;
import org.apache.cloudstack.api.command.user.snapshot.ListSnapshotsCmd;
import org.apache.cloudstack.api.command.user.vm.ListVMsCmd;
import org.apache.cloudstack.api.command.user.volume.AttachVolumeCmd;
import org.apache.cloudstack.api.command.user.volume.CreateVolumeCmd;
import org.apache.cloudstack.api.command.user.volume.DeleteVolumeCmd;
import org.apache.cloudstack.api.command.user.volume.DetachVolumeCmd;
import org.apache.cloudstack.api.command.user.volume.ListVolumesCmd;
import org.apache.cloudstack.api.command.user.volume.ResizeVolumeCmd;
import org.apache.cloudstack.api.command.user.vpc.ListVPCsCmd;
import org.apache.cloudstack.api.command.user.zone.ListZonesCmd;
import org.apache.cloudstack.api.response.KubernetesClusterConfigResponse;
import org.apache.cloudstack.api.response.KubernetesClusterMigrationResponse;
import org.apache.cloudstack.api.response.KubernetesClusterResponse;
import org.apache.cloudstack.api.response.KubernetesUserVmResponse;
import org.apache.cloudstack.api.response.ListResponse;
import org.apache.cloudstack.api.response.RemoveVirtualMachinesFromKubernetesClusterResponse;
import org.apache.cloudstack.api.response.UserVmResponse;
import org.apache.cloudstack.config.ApiServiceConfiguration;
import org.apache.cloudstack.context.CallContext;
import org.apache.cloudstack.engine.orchestration.service.NetworkOrchestrationService;
import org.apache.cloudstack.framework.config.ConfigKey;
import org.apache.cloudstack.framework.jobs.dao.AsyncJobDao;
import org.apache.cloudstack.framework.jobs.impl.AsyncJobVO;
import org.apache.cloudstack.managed.context.ManagedContextRunnable;
import org.apache.cloudstack.network.RoutedIpv4Manager;
import org.apache.cloudstack.storage.datastore.db.TemplateDataStoreDao;
import org.apache.cloudstack.storage.datastore.db.TemplateDataStoreVO;
import org.apache.cloudstack.utils.identity.ManagementServerNode;
import org.apache.commons.beanutils.BeanUtils;
import org.apache.commons.codec.binary.Base64;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.math.NumberUtils;
import org.apache.logging.log4j.Level;

import com.cloud.api.ApiDBUtils;
import com.cloud.api.ApiResponseHelper;
import com.cloud.api.query.dao.NetworkOfferingJoinDao;
import com.cloud.api.query.dao.TemplateJoinDao;
import com.cloud.api.query.dao.UserVmJoinDao;
import com.cloud.api.query.vo.NetworkOfferingJoinVO;
import com.cloud.api.query.vo.UserVmJoinVO;
import com.cloud.bgp.BGPService;
import com.cloud.capacity.CapacityManager;
import com.cloud.dc.ClusterDetailsDao;
import com.cloud.dc.ClusterDetailsVO;
import com.cloud.dc.ClusterVO;
import com.cloud.dc.DataCenter;
import com.cloud.dc.DataCenterVO;
import com.cloud.dc.DedicatedResourceVO;
import com.cloud.dc.dao.ClusterDao;
import com.cloud.dc.dao.DataCenterDao;
import com.cloud.dc.dao.DedicatedResourceDao;
import com.cloud.deploy.DeployDestination;
import com.cloud.event.ActionEvent;
import com.cloud.event.EventVO;
import com.cloud.exception.ConcurrentOperationException;
import com.cloud.exception.InsufficientCapacityException;
import com.cloud.exception.InsufficientServerCapacityException;
import com.cloud.exception.InvalidParameterValueException;
import com.cloud.exception.ManagementServerException;
import com.cloud.exception.PermissionDeniedException;
import com.cloud.exception.ResourceAllocationException;
import com.cloud.exception.ResourceUnavailableException;
import com.cloud.host.Host;
import com.cloud.host.HostVO;
import com.cloud.host.dao.HostDao;
import com.cloud.hypervisor.Hypervisor;
import com.cloud.kubernetes.cluster.KubernetesServiceHelper.KubernetesClusterNodeType;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterActionWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterAddWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterCertificateWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterNodeSettingsWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterDestroyWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterNodeTaintWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterRemoveWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterRollingUpdateWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterScaleWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterStartWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterStopWorker;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterUpgradeWorker;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterCertificateUtil;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterCertificateUtil.CertificateExpiry;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterCertificateUtil.CertificateExpiryReport;
import com.cloud.kubernetes.cluster.actionworkers.KubernetesClusterUserKubeConfigWorker;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterAffinityGroupMapDao;
import com.cloud.kubernetes.cluster.migrations.DeleteForeverJoinTokenMigration;
import com.cloud.kubernetes.cluster.migrations.DynamicScalingMigration;
import com.cloud.kubernetes.cluster.migrations.ExternalCloudProviderMigration;
import com.cloud.kubernetes.cluster.migrations.HaOfferingMigration;
import com.cloud.kubernetes.cluster.migrations.HeadlampMigration;
import com.cloud.kubernetes.cluster.migrations.KubernetesClusterMigration;
import com.cloud.kubernetes.cluster.migrations.NodeTypeSettingsMigration;
import com.cloud.kubernetes.cluster.migrations.OwnApiKeyPairMigration;
import com.cloud.kubernetes.cluster.migrations.PinnedAddonsMigration;
import com.cloud.kubernetes.cluster.utils.KubernetesClusterUtil;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterDetailsDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterMigrationDao;
import com.cloud.kubernetes.cluster.dao.KubernetesClusterVmMapDao;
import com.cloud.kubernetes.cluster.utils.KubeadmConfigBuilder;
import com.cloud.kubernetes.cluster.utils.KubernetesNodeSettings;
import com.cloud.kubernetes.version.KubernetesSupportedVersion;
import com.cloud.kubernetes.version.KubernetesSupportedVersionVO;
import com.cloud.kubernetes.version.KubernetesVersionManagerImpl;
import com.cloud.kubernetes.version.dao.KubernetesSupportedVersionDao;
import com.cloud.network.IpAddress;
import com.cloud.network.Network;
import com.cloud.network.Network.Service;
import com.cloud.network.NetworkModel;
import com.cloud.network.NetworkService;
import com.cloud.network.Networks;
import com.cloud.network.PhysicalNetwork;
import com.cloud.network.dao.FirewallRulesDao;
import com.cloud.network.dao.IPAddressDao;
import com.cloud.network.dao.IPAddressVO;
import com.cloud.network.dao.NetworkDao;
import com.cloud.network.dao.NetworkVO;
import com.cloud.network.dao.NsxProviderDao;
import com.cloud.network.dao.PhysicalNetworkDao;
import com.cloud.network.element.NsxProviderVO;
import com.cloud.network.router.NetworkHelper;
import com.cloud.network.rules.FirewallRule;
import com.cloud.network.rules.FirewallRuleVO;
import com.cloud.network.rules.PortForwardingRuleVO;
import com.cloud.network.rules.dao.PortForwardingRulesDao;
import com.cloud.network.security.SecurityGroup;
import com.cloud.network.security.SecurityGroupManager;
import com.cloud.network.security.SecurityGroupService;
import com.cloud.network.security.SecurityRule;
import com.cloud.network.vpc.NetworkACL;
import com.cloud.offering.NetworkOffering;
import com.cloud.offering.ServiceOffering;
import com.cloud.offerings.NetworkOfferingServiceMapVO;
import com.cloud.offerings.NetworkOfferingVO;
import com.cloud.offerings.dao.NetworkOfferingDao;
import com.cloud.offerings.dao.NetworkOfferingServiceMapDao;
import com.cloud.org.Cluster;
import com.cloud.org.Grouping;
import com.cloud.projects.Project;
import com.cloud.projects.ProjectAccount;
import com.cloud.projects.ProjectManager;
import com.cloud.resource.ResourceManager;
import com.cloud.service.ServiceOfferingVO;
import com.cloud.service.dao.ServiceOfferingDao;
import com.cloud.storage.DataStoreRole;
import com.cloud.storage.DiskOfferingVO;
import com.cloud.storage.Storage;
import com.cloud.storage.VMTemplateStorageResourceAssoc;
import com.cloud.storage.VMTemplateVO;
import com.cloud.storage.Volume;
import com.cloud.storage.VolumeVO;
import com.cloud.storage.dao.DiskOfferingDao;
import com.cloud.storage.dao.VMTemplateDao;
import com.cloud.storage.dao.VolumeDao;
import com.cloud.template.TemplateApiService;
import com.cloud.template.VirtualMachineTemplate;
import com.cloud.user.Account;
import com.cloud.user.AccountManager;
import com.cloud.user.AccountService;
import com.cloud.user.AccountVO;
import com.cloud.user.SSHKeyPairVO;
import com.cloud.user.User;
import com.cloud.user.UserAccount;
import com.cloud.user.UserDataVO;
import com.cloud.user.UserVO;
import com.cloud.user.dao.AccountDao;
import com.cloud.user.dao.SSHKeyPairDao;
import com.cloud.user.dao.UserDao;
import com.cloud.user.dao.UserDataDao;
import com.cloud.uservm.UserVm;
import com.cloud.utils.Pair;
import com.cloud.utils.Ternary;
import com.cloud.utils.UuidUtils;
import com.cloud.utils.component.ComponentContext;
import com.cloud.utils.component.ManagerBase;
import com.cloud.utils.concurrency.NamedThreadFactory;
import com.cloud.utils.crypt.DBEncryptionUtil;
import com.cloud.utils.db.Filter;
import com.cloud.utils.db.GlobalLock;
import com.cloud.utils.db.SearchBuilder;
import com.cloud.utils.db.SearchCriteria;
import com.cloud.utils.db.Transaction;
import com.cloud.utils.db.TransactionCallback;
import com.cloud.utils.db.TransactionCallbackNoReturn;
import com.cloud.utils.db.TransactionStatus;
import com.cloud.utils.exception.CloudRuntimeException;
import com.cloud.utils.fsm.NoTransitionException;
import com.cloud.utils.fsm.StateMachine2;
import com.cloud.utils.net.NetUtils;
import com.cloud.vm.NicVO;
import com.cloud.vm.UserVmService;
import com.cloud.vm.VMInstanceDetailVO;
import com.cloud.vm.VMInstanceVO;
import com.cloud.vm.VirtualMachine;
import com.cloud.vm.dao.NicDao;
import com.cloud.vm.dao.VMInstanceDao;
import com.cloud.vm.dao.VMInstanceDetailsDao;

public class KubernetesClusterManagerImpl extends ManagerBase implements KubernetesClusterService {

    private static final String DEFAULT_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME = "DefaultNetworkOfferingforKubernetesService";
    /** APIs called by the CloudStack Kubernetes provider (cloud controller manager) and the cluster autoscaler. */
    protected static final List<Class<?>> CLUSTER_KEY_PAIR_ALLOWED_APIS = Arrays.asList(
            QueryAsyncJobResultCmd.class,
            ListCapabilitiesCmd.class,
            ListVMsCmd.class,
            ListNetworksCmd.class,
            ListPublicIpAddressesCmd.class,
            AssociateIPAddrCmd.class,
            DisassociateIPAddrCmd.class,
            ListLoadBalancerRulesCmd.class,
            CreateLoadBalancerRuleCmd.class,
            UpdateLoadBalancerRuleCmd.class,
            DeleteLoadBalancerRuleCmd.class,
            AssignToLoadBalancerRuleCmd.class,
            RemoveFromLoadBalancerRuleCmd.class,
            ListLoadBalancerRuleInstancesCmd.class,
            ListLBStickinessPoliciesCmd.class,
            CreateLBStickinessPolicyCmd.class,
            DeleteLBStickinessPolicyCmd.class,
            ListFirewallRulesCmd.class,
            CreateFirewallRuleCmd.class,
            DeleteFirewallRuleCmd.class,
            ListNetworkACLListsCmd.class,
            ListNetworkACLsCmd.class,
            CreateNetworkACLCmd.class,
            UpdateNetworkACLItemCmd.class,
            DeleteNetworkACLCmd.class,
            ListKubernetesClustersCmd.class,
            ScaleKubernetesClusterCmd.class
    );
    /** APIs called by the CloudStack CSI driver. */
    protected static final List<Class<?>> CSI_KEY_PAIR_ALLOWED_APIS = Arrays.asList(
            ListZonesCmd.class,
            ListVolumesCmd.class,
            CreateVolumeCmd.class,
            DeleteVolumeCmd.class,
            AttachVolumeCmd.class,
            DetachVolumeCmd.class,
            ResizeVolumeCmd.class,
            ListSnapshotsCmd.class,
            CreateSnapshotCmd.class,
            DeleteSnapshotCmd.class
    );
    protected static final List<Class<?>> PROJECT_KUBERNETES_ACCOUNT_ROLE_ALLOWED_APIS = Collections.unmodifiableList(
            Stream.concat(Stream.concat(CLUSTER_KEY_PAIR_ALLOWED_APIS.stream(), CSI_KEY_PAIR_ALLOWED_APIS.stream()),
                    Stream.of(ListVPCsCmd.class)).collect(Collectors.toList()));
    protected static final String KEY_PAIR_ID_DETAIL = "apiKeyPairId";
    protected static final String UPGRADED_KEY_PAIR_NAME = "Active key pair";
    /** The SHA-256 of the API key the cluster's cloudstack-secret held before the cluster had a key pair of its own */
    public static final String LEGACY_API_KEY_HASH_DETAIL = "legacyApiKeyHash";
    protected static final String KEY_ROTATION_LOCK = "KubernetesCluster.KeyRotation.";
    protected static final int KEY_ROTATION_LOCK_TIMEOUT = 1;
    private static final String NODE_SETTINGS_PARAMETERS = String.join(", ", ApiConstants.API_SERVER_ARGS, ApiConstants.ETCD_ARGS,
            ApiConstants.CONTROLLER_MANAGER_ARGS, ApiConstants.SCHEDULER_ARGS, ApiConstants.KUBELET_CONFIG, ApiConstants.AUDIT_POLICY);
    private static final String NODE_SETTINGS_UPDATE_PARAMETERS = String.join(", ", KubernetesNodeSettings.PARAMETERS);
    private static final String PROJECT_KUBERNETES_ACCOUNT_FIRST_NAME = "Kubernetes";
    private static final String PROJECT_KUBERNETES_ACCOUNT_LAST_NAME = "Service User";
    /**
     * The ceph-csi values are written into Kubernetes manifests, so this and the patterns below accept only characters
     * that cannot break them.
     */
    private static final Pattern CEPH_CSI_MONITOR_PATTERN = Pattern.compile("[A-Za-z0-9.:\\[\\]-]+");
    private static final Pattern CEPH_CSI_NAME_PATTERN = Pattern.compile("[A-Za-z0-9._-]+");
    private static final Pattern CEPH_CSI_KEY_PATTERN = Pattern.compile("[A-Za-z0-9+/]+={0,2}");
    private static final String DEFAULT_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT = "Network Offering used for CloudStack Kubernetes service";
    private static final String DEFAULT_NSX_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME = "DefaultNSXNetworkOfferingforKubernetesService";
    private static final String DEFAULT_NSX_VPC_TIER_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME = "DefaultNSXVPCNetworkOfferingforKubernetesService";
    private static final String DEFAULT_NSX_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT = "Network Offering for NSX CloudStack Kubernetes Service";
    private static final String DEFAULT_NSX_VPC_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT = "Network Offering for NSX CloudStack Kubernetes service on VPC";
    private static final String DEFAULT_NETRIS_VPC_TIER_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME = "DefaultNetrisVPCNetworkOfferingforKubernetesService";
    private static final String DEFAULT_NETRIS_VPC_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT = "Network Offering for Netris CloudStack Kubernetes Service on VPC";

    protected StateMachine2<KubernetesCluster.State, KubernetesCluster.Event, KubernetesCluster> _stateMachine = KubernetesCluster.State.getStateMachine();
    private KubernetesClusterVmMapChecker vmMapChecker;

    protected final static List<String> CLUSTER_NODES_TYPES_LIST = Arrays.asList(WORKER.name(), CONTROL.name(), ETCD.name());
    private static final Set<VirtualMachine.State> GONE_VM_STATES = EnumSet.of(VirtualMachine.State.Destroyed,
            VirtualMachine.State.Expunging, VirtualMachine.State.Error);

    protected static final long CERTIFICATE_SCANNER_INTERVAL_SECONDS = 15 * 60;
    protected static final int CERTIFICATE_ROTATION_THREADS = 4;
    /** Automatic renewal is not retried within this long of a failed rotation; the failure already raised an alert. */
    protected static final long CERTIFICATE_AUTO_RENEW_RETRY_BACKOFF_MS = TimeUnit.HOURS.toMillis(24);

    ScheduledExecutorService _gcExecutor;
    ScheduledExecutorService _stateScanner;
    ScheduledExecutorService _certificateScanner;
    ExecutorService _certificateRotationExecutor;
    private final Set<Long> queuedCertificateRotations = ConcurrentHashMap.newKeySet();

    @Inject
    public KubernetesClusterDao kubernetesClusterDao;
    @Inject
    public KubernetesClusterVmMapDao kubernetesClusterVmMapDao;
    @Inject
    public KubernetesClusterDetailsDao kubernetesClusterDetailsDao;
    @Inject
    public KubernetesClusterAffinityGroupMapDao kubernetesClusterAffinityGroupMapDao;
    @Inject
    public KubernetesClusterMigrationDao kubernetesClusterMigrationDao;
    @Inject
    public KubernetesSupportedVersionDao kubernetesSupportedVersionDao;
    @Inject
    protected SSHKeyPairDao sshKeyPairDao;
    @Inject
    protected DataCenterDao dataCenterDao;
    @Inject
    protected ClusterDao clusterDao;
    @Inject
    protected ClusterDetailsDao clusterDetailsDao;
    @Inject
    protected HostDao hostDao;
    @Inject
    protected AffinityGroupDao affinityGroupDao;
    @Inject
    protected AffinityGroupVMMapDao affinityGroupVMMapDao;
    @Inject
    protected AffinityGroupService affinityGroupService;
    @Inject
    protected ServiceOfferingDao serviceOfferingDao;
    @Inject
    protected UserDataDao userDataDao;
    @Inject
    protected VMTemplateDao templateDao;
    @Inject
    protected TemplateJoinDao templateJoinDao;
    @Inject
    protected TemplateDataStoreDao templateDataStoreDao;
    @Inject
    protected DedicatedResourceDao dedicatedResourceDao;
    @Inject
    protected AccountDao accountDao;
    @Inject
    protected AccountService accountService;
    @Inject
    protected AccountManager accountManager;
    @Inject
    protected UserDao userDao;
    @Inject
    protected ApiKeyPairDao apiKeyPairDao;
    @Inject
    protected VMInstanceDao vmInstanceDao;
    @Inject
    protected VolumeDao volumeDao;
    @Inject
    protected DiskOfferingDao diskOfferingDao;
    @Inject
    protected AsyncJobDao asyncJobDao;
    @Inject
    protected UserVmJoinDao userVmJoinDao;
    @Inject
    protected NetworkOfferingDao networkOfferingDao;
    @Inject
    protected NetworkOfferingJoinDao networkOfferingJoinDao;
    @Inject
    protected NetworkOfferingServiceMapDao networkOfferingServiceMapDao;
    @Inject
    protected NetworkService networkService;
    @Inject
    protected NetworkModel networkModel;
    @Inject
    protected PhysicalNetworkDao physicalNetworkDao;
    @Inject
    protected NetworkOrchestrationService networkMgr;
    @Inject
    protected NetworkDao networkDao;
    @Inject
    protected IPAddressDao ipAddressDao;
    @Inject
    protected CapacityManager capacityManager;
    @Inject
    protected ResourceManager resourceManager;
    @Inject
    protected FirewallRulesDao firewallRulesDao;
    @Inject
    private AnnotationDao annotationDao;
    @Inject
    private SecurityGroupManager securityGroupManager;
    @Inject
    public SecurityGroupService securityGroupService;
    @Inject
    public NetworkHelper networkHelper;
    @Inject
    private NsxProviderDao nsxProviderDao;
    @Inject
    private NicDao nicDao;
    @Inject
    private UserVmService userVmService;
    @Inject
    private TemplateApiService templateService;
    @Inject
    private PortForwardingRulesDao pfRuleDao;
    @Inject
    RoutedIpv4Manager routedIpv4Manager;
    @Inject
    private BGPService bgpService;
    @Inject
    public ProjectManager projectManager;
    @Inject
    RoleService roleService;
    @Inject
    ResourceLimitService resourceLimitService;
    @Inject
    VMInstanceDetailsDao vmInstanceDetailsDao;

    private void logMessage(final Level logLevel, final String message, final Exception e) {
        if (logLevel == Level.WARN) {
            if (e != null) {
                logger.warn(message, e);
            } else {
                logger.warn(message);
            }
        } else {
            if (e != null) {
                logger.error(message, e);
            } else {
                logger.error(message);
            }
        }
    }

    private void logTransitStateAndThrow(final Level logLevel, final String message, final Long kubernetesClusterId, final KubernetesCluster.Event event, final Exception e) throws CloudRuntimeException {
        logMessage(logLevel, message, e);
        if (kubernetesClusterId != null && event != null) {
            stateTransitTo(kubernetesClusterId, event);
        }
        if (e == null) {
            throw new CloudRuntimeException(message);
        }
        throw new CloudRuntimeException(message, e);
    }

    private void logAndThrow(final Level logLevel, final String message) throws CloudRuntimeException {
        logTransitStateAndThrow(logLevel, message, null, null, null);
    }

    private void logAndThrow(final Level logLevel, final String message, final Exception ex) throws CloudRuntimeException {
        logTransitStateAndThrow(logLevel, message, null, null, ex);
    }

    private boolean isKubernetesServiceNetworkOfferingConfigured(DataCenter zone, Long networkId) {
        // Check network offering
        String networkOfferingName = KubernetesClusterNetworkOffering.value();
        if (StringUtils.isEmpty(networkOfferingName) && networkId == null) {
            logger.warn("Global setting: {} is empty. Admin has not yet specified the network offering to be used for provisioning isolated network for the cluster nor has a pre-created network been passed", KubernetesClusterNetworkOffering.key());
            return false;
        }
        NetworkOfferingVO networkOffering = null;
        if (networkId != null) {
            NetworkVO network = networkDao.findById(networkId);
            if (network == null) {
                logger.warn("Unable to find the network with ID: {} passed for the Kubernetes cluster", networkId);
                return false;
            }
            if (isDirectAccess(network)) {
                return true;
            }
            networkOffering = networkOfferingDao.findById(network.getNetworkOfferingId());
            if (networkOffering == null) {
                logger.warn("Unable to find the network offering of the network: {} ({}) to be used for provisioning Kubernetes cluster", network.getName(), network.getUuid());
                return false;
            }
        } else if (StringUtils.isNotEmpty(networkOfferingName)) {
            networkOffering = networkOfferingDao.findByUniqueName(networkOfferingName);
            if (networkOffering == null) {
                logger.warn("Unable to find the network offering: {} to be used for provisioning Kubernetes cluster", networkOfferingName);
                return false;
            }
        }

        if (networkOffering.getState() == NetworkOffering.State.Disabled) {
            logger.warn("Network offering: {} is not enabled", networkOffering);
            return false;
        }
        List<String> services = networkOfferingServiceMapDao.listServicesForNetworkOffering(networkOffering.getId());
        if (services == null || services.isEmpty() || !services.contains("SourceNat")) {
            logger.warn("Network offering: {} does not have necessary services to provision Kubernetes cluster", networkOffering);
            return false;
        }
        if (!networkOffering.isForVpc() && !networkOffering.isEgressDefaultPolicy()) {
            logger.warn("Network offering: {} has egress default policy turned off should be on to provision Kubernetes cluster", networkOffering);
            return false;
        }
        boolean offeringAvailableForZone = false;
        List<NetworkOfferingJoinVO> networkOfferingJoinVOs = networkOfferingJoinDao.findByZoneId(zone.getId(), true);
        for (NetworkOfferingJoinVO networkOfferingJoinVO : networkOfferingJoinVOs) {
            if (networkOffering.getId() == networkOfferingJoinVO.getId()) {
                offeringAvailableForZone = true;
                break;
            }
        }
        if (!offeringAvailableForZone) {
            logger.warn("Network offering: {} is not available for zone: {}", networkOffering, zone);
            return false;
        }
        long physicalNetworkId = networkModel.findPhysicalNetworkId(zone.getId(), networkOffering.getTags(), networkOffering.getTrafficType());
        PhysicalNetwork physicalNetwork = physicalNetworkDao.findById(physicalNetworkId);
        if (physicalNetwork == null) {
            logger.warn(String.format("Unable to find physical network with tag: %s", networkOffering.getTags()));
            return false;
        }
        return true;
    }

    private boolean isKubernetesServiceConfigured(DataCenter zone, Long networkId) {
        if (!isKubernetesServiceNetworkOfferingConfigured(zone, networkId)) {
            return false;
        }
        return true;
    }

    private IpAddress getSourceNatIp(Network network) {
        List<? extends IpAddress> addresses = networkModel.listPublicIpsAssignedToGuestNtwk(network.getId(), true);
        if (CollectionUtils.isEmpty(addresses)) {
            return null;
        }
        for (IpAddress address : addresses) {
            if (address.isSourceNat()) {
                return address;
            }
        }
        return null;
    }

    public VMTemplateVO getKubernetesServiceTemplate(DataCenter dataCenter, Hypervisor.HypervisorType hypervisorType, Map<String, Long> templateNodeTypeMap, KubernetesClusterNodeType nodeType,
                                                     KubernetesSupportedVersion clusterKubernetesVersion) {
        String systemVMPreferredArchitecture = ResourceManager.SystemVmPreferredArchitecture.valueIn(dataCenter.getId());
        VMTemplateVO cksIso = clusterKubernetesVersion != null ?
                templateDao.findById(clusterKubernetesVersion.getIsoId()) :
                null;
        String preferredArchitecture = getCksClusterPreferredArch(systemVMPreferredArchitecture, cksIso);
        VMTemplateVO template = templateDao.findSystemVMReadyTemplate(dataCenter.getId(), hypervisorType, preferredArchitecture);
        if (DataCenter.Type.Edge.equals(dataCenter.getType()) && template != null && !template.isDirectDownload()) {
            logger.debug(String.format("Template %s can not be used for edge zone %s", template, dataCenter));
            template = templateDao.findRoutingTemplate(hypervisorType, networkHelper.getHypervisorRouterTemplateConfigMap().get(hypervisorType).valueIn(dataCenter.getId()));
        }
        switch (nodeType) {
            case CONTROL:
            case ETCD:
            case WORKER:
                VMTemplateVO nodeTemplate = Objects.nonNull(templateNodeTypeMap) ? templateDao.findById(templateNodeTypeMap.getOrDefault(nodeType.name(), 0L)) : template;
                template = Objects.nonNull(nodeTemplate) ? nodeTemplate : template;
                if (Objects.isNull(template)) {
                    throwDefaultCksTemplateNotFound(dataCenter.getUuid());
                }
                return template;
            default:
                if (Objects.isNull(template)) {
                    throwDefaultCksTemplateNotFound(dataCenter.getUuid());
                }
                return template;
        }
    }

    public void throwDefaultCksTemplateNotFound(String datacenterId) {
        throw new CloudRuntimeException("Not able to find the System or Routing template in ready state for the zone " + datacenterId);
    }

    protected String getCksClusterPreferredArch(String systemVMPreferredArchitecture, VMTemplateVO cksIso) {
        if (cksIso == null) {
            return systemVMPreferredArchitecture;
        }
        String cksIsoArchName = cksIso.getArch().getType();
        return cksIsoArchName.equals(systemVMPreferredArchitecture) ? systemVMPreferredArchitecture : cksIsoArchName;
    }

    protected void validateIsolatedNetworkIpRules(long ipId, FirewallRule.Purpose purpose, Network network, int clusterTotalNodeCount) {
        List<FirewallRuleVO> rules = firewallRulesDao.listByIpPurposeProtocolAndNotRevoked(ipId, purpose, NetUtils.TCP_PROTO);
        for (FirewallRuleVO rule : rules) {
            int startPort = ObjectUtils.defaultIfNull(rule.getSourcePortStart(), 1);
            int endPort = ObjectUtils.defaultIfNull(rule.getSourcePortEnd(), NetUtils.PORT_RANGE_MAX);
            if (logger.isDebugEnabled()) {
                logger.debug("Validating rule with purpose: {} for network: {} with ports: {}-{}", purpose.toString(), network, startPort, endPort);
            }
            if (startPort <= KubernetesClusterActionWorker.CLUSTER_API_PORT && KubernetesClusterActionWorker.CLUSTER_API_PORT <= endPort) {
                throw new InvalidParameterValueException(String.format("Network: %s has conflicting %s rules to provision Kubernetes cluster for API access", network, purpose.toString().toLowerCase()));
            }
            int expectedSshStart = KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_START_SSH_PORT;
            int expectedSshEnd = expectedSshStart + clusterTotalNodeCount - 1;
            if (Math.max(expectedSshStart, startPort) <= Math.min(expectedSshEnd, endPort)) {
                throw new InvalidParameterValueException(String.format("Network: %s has conflicting %s rules to provision Kubernetes cluster for node VM SSH access", network, purpose.toString().toLowerCase()));
            }
        }
    }

    private void validateIsolatedNetwork(Network network, int clusterTotalNodeCount) {
        if (!Network.GuestType.Isolated.equals(network.getGuestType())) {
            return;
        }
        if (Network.State.Allocated.equals(network.getState())) { // Allocated networks won't have IP and rules
            return;
        }
        IpAddress sourceNatIp = getSourceNatIp(network);
        if (sourceNatIp == null) {
            throw new InvalidParameterValueException(String.format("Network ID: %s does not have a source NAT IP associated with it. To provision a Kubernetes Cluster, source NAT IP is required", network.getUuid()));
        }
        validateIsolatedNetworkIpRules(sourceNatIp.getId(), FirewallRule.Purpose.Firewall, network, clusterTotalNodeCount);
        validateIsolatedNetworkIpRules(sourceNatIp.getId(), FirewallRule.Purpose.PortForwarding, network, clusterTotalNodeCount);
    }

    public boolean isNetrisNetwork(Network network) {
        return networkModel.isProviderSupportServiceInNetwork(
                network.getId(), Service.Lb, Network.Provider.Netris);
    }

    protected void validateNetrisNetwork(Network network) {
        if (network.getVpcId() == null) {
            throw new InvalidParameterValueException(String.format(
                    "Netris Kubernetes provider supports only VPC networks / tiers. " +
                            "Network '%s' (id: %s) is not part of a VPC. " +
                            "Please create the cluster within a VPC tier.",
                    network.getName(), network.getUuid()));
        }
    }

    protected void validateVpcTier(Network network) {
        if (Network.State.Allocated.equals(network.getState())) { // Allocated networks won't have IP and rules
            return;
        }
        if (network.getNetworkACLId() == NetworkACL.DEFAULT_DENY) {
            throw new InvalidParameterValueException(String.format("Network ID: %s can not be used for Kubernetes cluster as it uses default deny ACL", network.getUuid()));
        }
    }

    private void validateNetwork(Network network, int clusterTotalNodeCount) {
        NetworkOffering networkOffering = networkOfferingDao.findById(network.getNetworkOfferingId());
        if (networkOffering.isSystemOnly()) {
            throw new InvalidParameterValueException(String.format("Network ID: %s is for system use only", network.getUuid()));
        }
        if (!networkModel.areServicesSupportedInNetwork(network.getId(), Service.UserData)) {
            throw new InvalidParameterValueException(String.format("Network ID: %s does not support userdata that is required for Kubernetes cluster", network.getUuid()));
        }
        if (!networkModel.areServicesSupportedInNetwork(network.getId(), Service.Dhcp)) {
            throw new InvalidParameterValueException(String.format("Network ID: %s does not support DHCP that is required for Kubernetes cluster", network.getUuid()));
        }
        if (routedIpv4Manager.isRoutedNetwork(network)) {
            logger.debug("No need to add firewall and port forwarding rules for ROUTED network. Assume the VMs are reachable.");
            return;
        }
        Long vpcId = network.getVpcId();
        if (vpcId == null && !networkModel.areServicesSupportedInNetwork(network.getId(), Service.Firewall)) {
            throw new InvalidParameterValueException(String.format("Network ID: %s does not support firewall that is required for Kubernetes cluster", network.getUuid()));
        }
        if (!networkModel.areServicesSupportedInNetwork(network.getId(), Service.PortForwarding)) {
            throw new InvalidParameterValueException(String.format("Network ID: %s does not support port forwarding that is required for Kubernetes cluster", network.getUuid()));
        }
        if (network.getVpcId() != null) {
            validateVpcTier(network);
            return;
        }
        validateIsolatedNetwork(network, clusterTotalNodeCount);
    }

    protected void validateServiceOffering(final ServiceOffering serviceOffering, final KubernetesSupportedVersion version) throws InvalidParameterValueException {
        if (serviceOffering.isDynamic()) {
            throw new InvalidParameterValueException(String.format("Custom service offerings are not supported for creating clusters, service offering ID: %s", serviceOffering.getUuid()));
        }
        if (serviceOffering.getCpu() < MIN_KUBERNETES_CLUSTER_NODE_CPU || serviceOffering.getRamSize() < MIN_KUBERNETES_CLUSTER_NODE_RAM_SIZE) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster cannot be created with service offering ID: %s, Kubernetes cluster Template needs minimum %d vCPUs and %d MB RAM", serviceOffering.getUuid(), MIN_KUBERNETES_CLUSTER_NODE_CPU, MIN_KUBERNETES_CLUSTER_NODE_RAM_SIZE));
        }
        if (serviceOffering.getCpu() < version.getMinimumCpu()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster cannot be created with service offering ID: %s, Kubernetes version ID: %s needs minimum %d vCPUs", serviceOffering.getUuid(), version.getUuid(), version.getMinimumCpu()));
        }
        if (serviceOffering.getRamSize() < version.getMinimumRamSize()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster cannot be created with service offering ID: %s, associated Kubernetes version ID: %s needs minimum %d MB RAM", serviceOffering.getUuid(), version.getUuid(), version.getMinimumRamSize()));
        }
    }

    /**
     * Checks that the registry details are all set or all unset, and that the URL parses. The URL is parsed as a URI,
     * which refuses characters such as double quotes, backslashes and whitespace that would break the containerd
     * config.
     */
    protected void validateDockerRegistryParams(final String dockerRegistryUserName,
                                                final String dockerRegistryPassword,
                                                final String dockerRegistryUrl) {
        // if no params related to docker registry specified then nothing to validate so return true
        if ((dockerRegistryUserName == null || dockerRegistryUserName.isEmpty()) &&
                (dockerRegistryPassword == null || dockerRegistryPassword.isEmpty()) &&
                (dockerRegistryUrl == null || dockerRegistryUrl.isEmpty())) {
            return;
        }

        // all params related to docker registry must be specified or nothing
        if (!((dockerRegistryUserName != null && !dockerRegistryUserName.isEmpty()) &&
                (dockerRegistryPassword != null && !dockerRegistryPassword.isEmpty()) &&
                (dockerRegistryUrl != null && !dockerRegistryUrl.isEmpty()))) {

            throw new InvalidParameterValueException("All the docker private registry parameters (username, password, url) required are specified");
        }

        try {
            new URI(dockerRegistryUrl).toURL();
        } catch (URISyntaxException | MalformedURLException | IllegalArgumentException e) {
            throw new InvalidParameterValueException("Invalid docker registry url specified");
        }
    }

    public Long getExplicitAffinityGroup(Long domainId) {
        AffinityGroupVO groupVO = affinityGroupDao.findDomainLevelGroupByType(domainId, "ExplicitDedication");
        if (Objects.nonNull(groupVO)) {
            return groupVO.getId();
        }
        return null;
    }

    private DeployDestination plan(final long nodesCount, final DataCenter zone, final ServiceOffering offering,
                                   final Long domainId, final Long accountId, Hypervisor.HypervisorType hypervisorType) throws InsufficientServerCapacityException {
        final int cpu_requested = offering.getCpu() * offering.getSpeed();
        final long ram_requested = offering.getRamSize() * 1024L * 1024L;
        boolean useDedicatedHosts = false;
        Long group = getExplicitAffinityGroup(domainId);
        List<HostVO> hosts = new ArrayList<>();
        if (Objects.nonNull(group)) {
            List<DedicatedResourceVO> dedicatedHosts = new ArrayList<>();
            if (Objects.nonNull(accountId)) {
                dedicatedHosts = dedicatedResourceDao.listByAccountId(accountId);
            } else if (Objects.nonNull(domainId)) {
                dedicatedHosts = dedicatedResourceDao.listByDomainId(domainId);
            }
            for (DedicatedResourceVO dedicatedResource : dedicatedHosts) {
                hosts.addAll(getHostsForDedicatedResource(dedicatedResource, zone));
                useDedicatedHosts = true;
            }
        }
        if (hosts.isEmpty()) {
            hosts = resourceManager.listAllHostsInOneZoneByType(Host.Type.Routing, zone.getId());
        }
        if (hypervisorType != null) {
            hosts = hosts.stream().filter(x -> x.getHypervisorType() == hypervisorType).collect(Collectors.toList());
        }
        final Map<String, Pair<HostVO, Integer>> hosts_with_resevered_capacity = new ConcurrentHashMap<String, Pair<HostVO, Integer>>();
        for (HostVO h : hosts) {
            hosts_with_resevered_capacity.put(h.getUuid(), new Pair<HostVO, Integer>(h, 0));
        }
        boolean suitable_host_found = false;
        Cluster planCluster = null;
        HostVO suitableHost = null;
        for (int i = 1; i <= nodesCount; i++) {
            suitable_host_found = false;
            for (Map.Entry<String, Pair<HostVO, Integer>> hostEntry : hosts_with_resevered_capacity.entrySet()) {
                Pair<HostVO, Integer> hp = hostEntry.getValue();
                HostVO hostVO = hp.first();
                hostDao.loadHostTags(hostVO);
                if (!hostVO.checkHostServiceOfferingTags(offering)) {
                    continue;
                }
                int reserved = hp.second();
                reserved++;
                ClusterVO cluster = clusterDao.findById(hostVO.getClusterId());
                ClusterDetailsVO cluster_detail_cpu = clusterDetailsDao.findDetail(cluster.getId(), "cpuOvercommitRatio");
                ClusterDetailsVO cluster_detail_ram = clusterDetailsDao.findDetail(cluster.getId(), "memoryOvercommitRatio");
                Float cpuOvercommitRatio = Float.parseFloat(cluster_detail_cpu.getValue());
                Float memoryOvercommitRatio = Float.parseFloat(cluster_detail_ram.getValue());
                if (logger.isDebugEnabled()) {
                    logger.debug("Checking host: {} for capacity already reserved {}", hostVO, reserved);
                }
                if (capacityManager.checkIfHostHasCapacity(hostVO, cpu_requested * reserved, ram_requested * reserved, false, cpuOvercommitRatio, memoryOvercommitRatio, true)) {
                    logger.debug("Found host {} to have enough capacity, CPU={} RAM={}", hostVO, cpu_requested * reserved, toHumanReadableSize(ram_requested * reserved));
                    hostEntry.setValue(new Pair<HostVO, Integer>(hostVO, reserved));
                    suitable_host_found = true;
                    suitableHost = hostVO;
                    planCluster = cluster;
                    break;
                }
            }
            if (!suitable_host_found) {
                if (logger.isInfoEnabled()) {
                    logger.info("Suitable hosts not found in datacenter: {} for node {} with offering: {}", zone, i, offering);
                }
                break;
            }
        }
        if (suitable_host_found) {
            if (logger.isInfoEnabled()) {
                logger.info("Suitable hosts found in datacenter: {}, creating deployment destination", zone);
            }
            if (useDedicatedHosts) {
                planCluster = clusterDao.findById(suitableHost.getClusterId());
                return new DeployDestination(zone, null, planCluster, suitableHost);
            }
            return new DeployDestination(zone, null, planCluster, null);
        }
        String msg = String.format("Cannot find enough capacity for Kubernetes cluster(requested cpu=%d memory=%s) with offering: %s",
                cpu_requested * nodesCount, toHumanReadableSize(ram_requested * nodesCount), offering);
        logger.warn(msg);
        throw new InsufficientServerCapacityException(msg, DataCenter.class, zone.getId());
    }

    public List<HostVO> getHostsForDedicatedResource(DedicatedResourceVO dedicatedResource, DataCenter zone) {
        if (dedicatedResource.getHostId() != null) {
            HostVO host = hostDao.findById(dedicatedResource.getHostId());
            return host != null ? List.of(host) : Collections.emptyList();
        }
        if (dedicatedResource.getClusterId() != null) {
            return hostDao.findByClusterId(dedicatedResource.getClusterId());
        }
        if (dedicatedResource.getPodId() != null) {
            return hostDao.findByPodId(dedicatedResource.getPodId(), Host.Type.Routing);
        }
        if (dedicatedResource.getDataCenterId() != null) {
            return resourceManager.listAllHostsInOneZoneByType(Host.Type.Routing, dedicatedResource.getDataCenterId());
        }
        return Collections.emptyList();
    }

    protected String getTemplateUuid(Long templateId) {
        VMTemplateVO template = templateId == null ? null : templateDao.findByIdIncludingRemoved(templateId);
        return template == null ? null : template.getUuid();
    }

    protected void setNodeTypeServiceOfferingResponse(KubernetesClusterResponse response,
                                                      KubernetesClusterNodeType nodeType,
                                                      Long offeringId) {
        if (offeringId == null) {
            return;
        }
        ServiceOfferingVO offering = serviceOfferingDao.findById(offeringId);
        if (offering != null) {
            setServiceOfferingResponseForNodeType(response, offering, nodeType);
        }
    }

    protected void setServiceOfferingResponseForNodeType(KubernetesClusterResponse response,
                                                         ServiceOfferingVO offering,
                                                         KubernetesClusterNodeType nodeType) {
        if (CONTROL == nodeType) {
            response.setControlOfferingId(offering.getUuid());
            response.setControlOfferingName(offering.getName());
        } else if (WORKER == nodeType) {
            response.setWorkerOfferingId(offering.getUuid());
            response.setWorkerOfferingName(offering.getName());
        } else if (ETCD == nodeType) {
            response.setEtcdOfferingId(offering.getUuid());
            response.setEtcdOfferingName(offering.getName());
        }
    }

    protected Map<String, String> getEtcdIps(List<KubernetesClusterVmMapVO> vmList) {
        return vmList.stream().filter(KubernetesClusterVmMapVO::isEtcdNode)
                .flatMap(vmMap -> pfRuleDao.listByVm(vmMap.getVmId()).stream())
                .filter(rule -> rule.getState() != FirewallRule.State.Revoke
                        && NetUtils.TCP_PROTO.equalsIgnoreCase(rule.getProtocol())
                        && rule.getDestinationPortStart() == KubernetesClusterActionWorker.DEFAULT_SSH_PORT
                        && rule.getDestinationPortEnd() == KubernetesClusterActionWorker.DEFAULT_SSH_PORT)
                .map(PortForwardingRuleVO::getSourceIpAddressId).distinct()
                .map(ipAddressDao::findById).filter(Objects::nonNull)
                .collect(Collectors.toMap(IPAddressVO::getUuid, ip -> ip.getAddress().addr(), (a, b) -> a));
    }

    @Override
    public KubernetesClusterResponse createKubernetesClusterResponse(long kubernetesClusterId) {
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        KubernetesClusterResponse response = new KubernetesClusterResponse();
        response.setObjectName(KubernetesCluster.class.getSimpleName().toLowerCase());
        response.setId(kubernetesCluster.getUuid());
        response.setName(kubernetesCluster.getName());
        response.setDescription(kubernetesCluster.getDescription());
        DataCenterVO zone = ApiDBUtils.findZoneById(kubernetesCluster.getZoneId());
        response.setZoneId(zone.getUuid());
        response.setZoneName(zone.getName());
        response.setMasterNodes(kubernetesCluster.getControlNodeCount());
        response.setControlNodes(kubernetesCluster.getControlNodeCount());
        response.setClusterSize(kubernetesCluster.getNodeCount());
        VMTemplateVO template = ApiDBUtils.findTemplateById(kubernetesCluster.getTemplateId());
        if (template != null) {
            response.setTemplateId(template.getUuid());
            response.setTemplateName(template.getName());
        }
        ServiceOfferingVO offering = serviceOfferingDao.findByIdIncludingRemoved(kubernetesCluster.getServiceOfferingId());
        if (offering != null) {
            response.setServiceOfferingId(offering.getUuid());
            response.setServiceOfferingName(offering.getName());
        }

        setCniConfigResponse(response, kubernetesCluster.getCniConfigId());
        setNodeTypeServiceOfferingResponse(response, WORKER, kubernetesCluster.getWorkerNodeServiceOfferingId());
        setNodeTypeServiceOfferingResponse(response, CONTROL, kubernetesCluster.getControlNodeServiceOfferingId());
        setNodeTypeServiceOfferingResponse(response, ETCD, kubernetesCluster.getEtcdNodeServiceOfferingId());
        response.setControlNodeRootDiskSize(getNodeRootDiskSizeOrNull(kubernetesCluster, CONTROL));
        response.setWorkerNodeRootDiskSize(getNodeRootDiskSizeOrNull(kubernetesCluster, WORKER));
        response.setEtcdNodeRootDiskSize(getNodeRootDiskSizeOrNull(kubernetesCluster, ETCD));
        response.setControlNodeTemplateId(getTemplateUuid(kubernetesCluster.getControlNodeTemplateId()));
        response.setWorkerNodeTemplateId(getTemplateUuid(kubernetesCluster.getWorkerNodeTemplateId()));
        response.setEtcdNodeTemplateId(getTemplateUuid(kubernetesCluster.getEtcdNodeTemplateId()));
        if (KubernetesCluster.ClusterType.CloudManaged.equals(kubernetesCluster.getClusterType())) {
            Set<Long> settingsOutOfDate = getVmIdsWithOutOfDateSettings(kubernetesCluster);
            Map<KubernetesClusterNodeType, Integer> outOfDate = countOutOfDateNodes(kubernetesCluster, settingsOutOfDate);
            response.setControlNodesOutOfDate(outOfDate.get(CONTROL));
            response.setWorkerNodesOutOfDate(outOfDate.get(WORKER));
            response.setEtcdNodesOutOfDate(outOfDate.get(ETCD));
            response.setNodeSettingsOutOfDate(settingsOutOfDate.size());
            KubernetesClusterDetailsVO lastError = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), ROLLOUT_LAST_ERROR_DETAIL);
            response.setLastError(lastError == null ? null : lastError.getValue());
        }

        if (kubernetesCluster.getEtcdNodeCount() != null) {
            response.setEtcdNodes(kubernetesCluster.getEtcdNodeCount());
        }
        KubernetesSupportedVersionVO version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (version != null) {
            response.setKubernetesVersionId(version.getUuid());
            response.setKubernetesVersionName(version.getName());
        }
        ApiResponseHelper.populateOwner(response, kubernetesCluster);
        response.setKeypair(kubernetesCluster.getKeyPair());
        response.setState(kubernetesCluster.getState().toString());
        response.setCores(String.valueOf(kubernetesCluster.getCores()));
        response.setMemory(String.valueOf(kubernetesCluster.getMemory()));
        NetworkVO ntwk = networkDao.findByIdIncludingRemoved(kubernetesCluster.getNetworkId());
        response.setEndpoint(kubernetesCluster.getEndpoint());
        if (ntwk != null) {
            response.setNetworkId(ntwk.getUuid());
            response.setAssociatedNetworkName(ntwk.getName());
            if (!isDirectAccess(ntwk)) {
                List<IPAddressVO> ipAddresses = ipAddressDao.listByAssociatedNetwork(ntwk.getId(), true);
                if (ipAddresses != null && ipAddresses.size() == 1) {
                    response.setIpAddress(ipAddresses.get(0).getAddress().addr());
                    response.setIpAddressId(ipAddresses.get(0).getUuid());
                }
            }
        }

        List<KubernetesUserVmResponse> vmResponses = new ArrayList<>();
        List<KubernetesClusterVmMapVO> vmList = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        ResponseView userVmResponseView = ResponseView.Restricted;
        Account caller = CallContext.current().getCallingAccount();
        if (accountService.isRootAdmin(caller.getId())) {
            userVmResponseView = ResponseView.Full;
        }
        final String responseName = "virtualmachine";
        if (vmList != null && !vmList.isEmpty()) {
            Map<Long, KubernetesClusterVmMapVO> vmMapById = vmList.stream()
                    .collect(Collectors.toMap(KubernetesClusterVmMapVO::getVmId, vm -> vm));
            Long[] vmIds = vmMapById.keySet().toArray(new Long[0]);
            List<UserVmJoinVO> userVmJoinVOs = userVmJoinDao.searchByIds(vmIds);
            if (userVmJoinVOs != null && !userVmJoinVOs.isEmpty()) {
                Map<Long, UserVmResponse> vmResponseMap = new HashMap<>();
                for (UserVmJoinVO userVM : userVmJoinVOs) {
                    Long vmId = userVM.getId();
                    UserVmResponse vmResponse = vmResponseMap.get(vmId);
                    if (vmResponse == null) {
                        vmResponse = ApiDBUtils.newUserVmResponse(userVmResponseView, responseName, userVM,
                                EnumSet.of(VMDetails.nics, VMDetails.affgrp), caller);
                        vmResponseMap.put(vmId, vmResponse);
                    } else {
                        ApiDBUtils.fillVmDetails(userVmResponseView, vmResponse, userVM);
                    }
                }
                for (Map.Entry<Long, UserVmResponse> vmIdResponseEntry : vmResponseMap.entrySet()) {
                    KubernetesUserVmResponse kubernetesUserVmResponse = new KubernetesUserVmResponse();
                    try {
                        BeanUtils.copyProperties(kubernetesUserVmResponse, vmIdResponseEntry.getValue());
                    } catch (IllegalAccessException | InvocationTargetException e) {
                        throw new ServerApiException(ApiErrorCode.INTERNAL_ERROR, "Failed to generate zone metrics response");
                    }
                    KubernetesClusterVmMapVO vmMapVO = vmMapById.get(vmIdResponseEntry.getKey());
                    kubernetesUserVmResponse.setExternalNode(vmMapVO.isExternalNode());
                    kubernetesUserVmResponse.setControlNode(vmMapVO.isControlNode());
                    kubernetesUserVmResponse.setEtcdNode(vmMapVO.isEtcdNode());
                    kubernetesUserVmResponse.setNodeVersion(vmMapVO.getNodeVersion());
                    vmResponses.add(kubernetesUserVmResponse);
                }
            }
            response.setEtcdIps(getEtcdIps(vmList));
        }
        response.setHasAnnotation(annotationDao.hasAnnotations(kubernetesCluster.getUuid(),
                AnnotationService.EntityType.KUBERNETES_CLUSTER.name(), accountService.isRootAdmin(caller.getId())));
        response.setVirtualMachines(vmResponses);
        response.setAutoscalingEnabled(kubernetesCluster.getAutoscalingEnabled());
        response.setMinSize(kubernetesCluster.getMinSize());
        response.setMaxSize(kubernetesCluster.getMaxSize());
        response.setClusterType(kubernetesCluster.getClusterType());
        response.setCsiEnabled(kubernetesCluster.isCsiEnabled());
        KubernetesClusterDetailsVO apiServerSans = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), ApiConstants.API_SERVER_SANS);
        if (apiServerSans != null) {
            response.setApiServerSans(Arrays.asList(apiServerSans.getValue().split(",")));
        }
        KubernetesClusterDetailsVO cephCsiPool = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), ApiConstants.CEPH_CSI_POOL);
        if (cephCsiPool != null) {
            response.setCephCsiPool(cephCsiPool.getValue());
        }
        response.setCreated(kubernetesCluster.getCreated());
        setNodeSettingsResponse(response, kubernetesCluster.getId());
        setNodeTypeAffinityGroupResponse(response, kubernetesCluster.getId());

        return response;
    }

    protected void setNodeSettingsResponse(KubernetesClusterResponse response, long clusterId) {
        Map<String, String> details = kubernetesClusterDetailsDao.listDetailsKeyPairs(clusterId, List.of(ApiConstants.API_SERVER_ARGS,
                ApiConstants.ETCD_ARGS, ApiConstants.CONTROLLER_MANAGER_ARGS, ApiConstants.SCHEDULER_ARGS, ApiConstants.KUBELET_CONFIG, ApiConstants.AUDIT_POLICY));
        response.setApiServerArgs(argsDetail(details, ApiConstants.API_SERVER_ARGS));
        response.setEtcdArgs(argsDetail(details, ApiConstants.ETCD_ARGS));
        response.setControllerManagerArgs(argsDetail(details, ApiConstants.CONTROLLER_MANAGER_ARGS));
        response.setSchedulerArgs(argsDetail(details, ApiConstants.SCHEDULER_ARGS));
        response.setKubeletConfig(details.get(ApiConstants.KUBELET_CONFIG));
        response.setAuditPolicy(details.get(ApiConstants.AUDIT_POLICY));
    }

    private Map<String, String> argsDetail(Map<String, String> details, String name) {
        String args = details.get(name);
        return StringUtils.isEmpty(args) ? null : KubeadmConfigBuilder.argsFromJson(args);
    }

    protected void setNodeTypeAffinityGroupResponse(KubernetesClusterResponse response, long clusterId) {
        setAffinityGroupResponseForNodeType(response, clusterId, CONTROL.name());
        setAffinityGroupResponseForNodeType(response, clusterId, WORKER.name());
        setAffinityGroupResponseForNodeType(response, clusterId, ETCD.name());
    }

    protected void setAffinityGroupResponseForNodeType(KubernetesClusterResponse response, long clusterId, String nodeType) {
        List<Long> affinityGroupIds = kubernetesClusterAffinityGroupMapDao.listAffinityGroupIdsByClusterIdAndNodeType(clusterId, nodeType);
        if (CollectionUtils.isEmpty(affinityGroupIds)) {
            return;
        }
        List<String> affinityGroupUuids = new ArrayList<>();
        List<String> affinityGroupNames = new ArrayList<>();
        for (Long affinityGroupId : affinityGroupIds) {
            AffinityGroupVO affinityGroup = affinityGroupDao.findById(affinityGroupId);
            if (affinityGroup != null) {
                affinityGroupUuids.add(affinityGroup.getUuid());
                affinityGroupNames.add(affinityGroup.getName());
            }
        }
        String affinityGroupUuidsCsv = String.join(",", affinityGroupUuids);
        String affinityGroupNamesCsv = String.join(",", affinityGroupNames);
        if (CONTROL.name().equals(nodeType)) {
            response.setControlAffinityGroupIds(affinityGroupUuidsCsv);
            response.setControlAffinityGroupNames(affinityGroupNamesCsv);
        } else if (WORKER.name().equals(nodeType)) {
            response.setWorkerAffinityGroupIds(affinityGroupUuidsCsv);
            response.setWorkerAffinityGroupNames(affinityGroupNamesCsv);
        } else if (ETCD.name().equals(nodeType)) {
            response.setEtcdAffinityGroupIds(affinityGroupUuidsCsv);
            response.setEtcdAffinityGroupNames(affinityGroupNamesCsv);
        }
    }

    protected void setCniConfigResponse(KubernetesClusterResponse response, Long cniConfigId) {
        if (cniConfigId == null) {
            return;
        }
        UserDataVO cniConfig = userDataDao.findByIdIncludingRemoved(cniConfigId);
        if (cniConfig != null) {
            response.setCniConfigId(cniConfig.getUuid());
            response.setCniConfigName(cniConfig.getName());
        }
    }

    private DataCenter validateAndGetZoneForKubernetesCreateParameters(Long zoneId, Long networkId) {
        DataCenter zone = dataCenterDao.findById(zoneId);
        if (zone == null) {
            throw new InvalidParameterValueException("Unable to find zone by ID: " + zoneId);
        }
        if (zone.getAllocationState() == Grouping.AllocationState.Disabled) {
            throw new PermissionDeniedException(String.format("Cannot perform this operation, zone ID: %s is currently disabled", zone.getUuid()));
        }
        if (DataCenter.Type.Edge.equals(zone.getType()) && networkId == null) {
            throw new PermissionDeniedException("Kubernetes clusters cannot be created on an edge zone without an existing network");
        }
        return zone;
    }

    private void validateSshKeyPairForKubernetesCreateParameters(String sshKeyPair, Account owner) {
        if (!StringUtils.isBlank(sshKeyPair)) {
            SSHKeyPairVO sshKeyPairVO = sshKeyPairDao.findByName(owner.getAccountId(), owner.getDomainId(), sshKeyPair);
            if (sshKeyPairVO == null) {
                throw new InvalidParameterValueException(String.format("Given SSH key pair with name: %s was not found for the account %s", sshKeyPair, owner.getAccountName()));
            }
        }
    }

    private Network validateAndGetNetworkForKubernetesCreateParameters(Long networkId) {
        Network network = null;
        if (networkId != null) {
            network = networkService.getNetwork(networkId);
            if (network == null) {
                throw new InvalidParameterValueException("Unable to find network with given ID");
            }
        }
        return network;
    }

    protected void validateUnmanagedKubernetesClusterCreateParameters(final CreateKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (CollectionUtils.isNotEmpty(cmd.getApiServerSans())) {
            throw new InvalidParameterValueException(String.format("%s is not supported for %s clusters, whose certificates CloudStack does not issue",
                    ApiConstants.API_SERVER_SANS, KubernetesCluster.ClusterType.ExternalManaged));
        }

        final String name = cmd.getName();
        final Long zoneId = cmd.getZoneId();
        final Account owner = accountService.getActiveAccountById(cmd.getEntityOwnerId());
        final Long networkId = cmd.getNetworkId();
        final String sshKeyPair = cmd.getSSHKeyPairName();
        final String dockerRegistryUserName = cmd.getDockerRegistryUserName();
        final String dockerRegistryPassword = cmd.getDockerRegistryPassword();
        final String dockerRegistryUrl = cmd.getDockerRegistryUrl();
        final Long nodeRootDiskSize = cmd.getNodeRootDiskSize();
        final String externalLoadBalancerIpAddress = cmd.getExternalLoadBalancerIpAddress();

        if (name == null || name.isEmpty()) {
            throw new InvalidParameterValueException("Invalid name for the Kubernetes cluster name: " + name);
        }

        validateAndGetZoneForKubernetesCreateParameters(zoneId, networkId);
        validateSshKeyPairForKubernetesCreateParameters(sshKeyPair, owner);

        if (nodeRootDiskSize != null && nodeRootDiskSize <= 0) {
            throw new InvalidParameterValueException(String.format("Invalid value for %s", ApiConstants.NODE_ROOT_DISK_SIZE));
        }

        validateDockerRegistryParams(dockerRegistryUserName, dockerRegistryPassword, dockerRegistryUrl);

        validateAndGetNetworkForKubernetesCreateParameters(networkId);

        if (StringUtils.isNotEmpty(externalLoadBalancerIpAddress) && (!NetUtils.isValidIp4(externalLoadBalancerIpAddress) && !NetUtils.isValidIp6(externalLoadBalancerIpAddress))) {
            throw new InvalidParameterValueException("Invalid external load balancer IP address");
        }

        if (hasNodeSettings(cmd)) {
            throw new InvalidParameterValueException(String.format("%s are not supported for %s clusters",
                    NODE_SETTINGS_PARAMETERS, KubernetesCluster.ClusterType.ExternalManaged));
        }
    }

    private boolean hasNodeSettings(final CreateKubernetesClusterCmd cmd) {
        return !cmd.getComponentArgs().isEmpty() || StringUtils.isNotBlank(cmd.getKubeletConfig()) || StringUtils.isNotEmpty(cmd.getAuditPolicy());
    }

    protected void validateNodeSettings(final CreateKubernetesClusterCmd cmd, final KubernetesSupportedVersion clusterKubernetesVersion) {
        if (!hasNodeSettings(cmd)) {
            return;
        }
        cmd.getComponentArgs().forEach(KubeadmConfigBuilder::validateArgs);
        KubeadmConfigBuilder.normalizeKubeletConfig(cmd.getKubeletConfig());
        KubeadmConfigBuilder.validateAuditPolicy(cmd.getAuditPolicy());
        checkNodeSettingsVersion(clusterKubernetesVersion, NODE_SETTINGS_PARAMETERS);
    }

    /** Refuses node settings on a Kubernetes version below {@link KubeadmConfigBuilder#MIN_KUBERNETES_VERSION} */
    protected static void checkNodeSettingsVersion(KubernetesSupportedVersion version, String parameters) {
        boolean supported;
        try {
            supported = version != null && KubernetesVersionManagerImpl.compareSemanticVersions(version.getSemanticVersion(), KubeadmConfigBuilder.MIN_KUBERNETES_VERSION) >= 0;
        } catch (IllegalArgumentException e) {
            supported = false;
        }
        if (!supported) {
            throw new InvalidParameterValueException(String.format("%s need Kubernetes version %s or above", parameters, KubeadmConfigBuilder.MIN_KUBERNETES_VERSION));
        }
    }

    public boolean isCommandSupported(KubernetesCluster cluster, String cmdName) {
        switch (cluster.getClusterType()) {
            case CloudManaged:
                return Arrays.asList(
                        BaseCmd.getCommandNameByClass(CreateKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(ListKubernetesClustersCmd.class),
                        BaseCmd.getCommandNameByClass(DeleteKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(ScaleKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(StartKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(StopKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(UpgradeKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(RotateKubernetesClusterCertificatesCmd.class),
                        BaseCmd.getCommandNameByClass(AddNodesToKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(RemoveNodesFromKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(UpdateKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(ListKubernetesClusterMigrationsCmd.class),
                        BaseCmd.getCommandNameByClass(ApplyKubernetesClusterMigrationsCmd.class),
                        BaseCmd.getCommandNameByClass(RotateKubernetesClusterKeysCmd.class)
                ).contains(cmdName);
            case ExternalManaged:
                return Arrays.asList(
                        BaseCmd.getCommandNameByClass(CreateKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(ListKubernetesClustersCmd.class),
                        BaseCmd.getCommandNameByClass(DeleteKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(AddVirtualMachinesToKubernetesClusterCmd.class),
                        BaseCmd.getCommandNameByClass(RemoveVirtualMachinesFromKubernetesClusterCmd.class)
                ).contains(cmdName);
            default:
                return false;
        }
    }

    private void validateManagedKubernetesClusterCreateParameters(final CreateKubernetesClusterCmd cmd) throws CloudRuntimeException {
        ApiServiceConfiguration.validateEndpointUrl();
        final String name = cmd.getName();
        final Long zoneId = cmd.getZoneId();
        final Long kubernetesVersionId = cmd.getKubernetesVersionId();
        final Account owner = accountService.getActiveAccountById(cmd.getEntityOwnerId());
        final Long networkId = cmd.getNetworkId();
        final String sshKeyPair = cmd.getSSHKeyPairName();
        final Long controlNodeCount = cmd.getControlNodes();
        final Long clusterSize = cmd.getClusterSize();
        final String dockerRegistryUserName = cmd.getDockerRegistryUserName();
        final String dockerRegistryPassword = cmd.getDockerRegistryPassword();
        final String dockerRegistryUrl = cmd.getDockerRegistryUrl();
        final Long nodeRootDiskSize = cmd.getNodeRootDiskSize();
        final String externalLoadBalancerIpAddress = cmd.getExternalLoadBalancerIpAddress();
        final Map<String, Long> serviceOfferingNodeTypeMap = cmd.getServiceOfferingNodeTypeMap();
        final Long defaultServiceOfferingId = cmd.getServiceOfferingId();

        if (name == null || name.isEmpty()) {
            throw new InvalidParameterValueException("Invalid name for the Kubernetes cluster name: " + name);
        }

        if (controlNodeCount < 1) {
            throw new InvalidParameterValueException("Invalid cluster control nodes count: " + controlNodeCount);
        }
        if (clusterSize == null || clusterSize < 1) {
            throw new InvalidParameterValueException("Invalid cluster size: " + clusterSize);
        }

        int maxClusterSize = KubernetesMaxClusterSize.valueIn(owner.getId());
        final long totalNodeCount = controlNodeCount + clusterSize;
        if (totalNodeCount > maxClusterSize) {
            throw new InvalidParameterValueException(
                String.format("Maximum cluster size can not exceed %d. Please contact your administrator", maxClusterSize));
        }

        DataCenter zone = validateAndGetZoneForKubernetesCreateParameters(zoneId, networkId);

        if (!isKubernetesServiceConfigured(zone, networkId)) {
            throw new CloudRuntimeException("Kubernetes service has not been configured properly to provision Kubernetes clusters");
        }

        final KubernetesSupportedVersion clusterKubernetesVersion = kubernetesSupportedVersionDao.findById(kubernetesVersionId);
        if (clusterKubernetesVersion == null) {
            throw new InvalidParameterValueException("Unable to find given Kubernetes version in supported versions");
        }
        if (!KubernetesSupportedVersion.State.Enabled.equals(clusterKubernetesVersion.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes version ID: %s is in %s state", clusterKubernetesVersion.getUuid(), clusterKubernetesVersion.getState()));
        }
        if (clusterKubernetesVersion.getZoneId() != null && !clusterKubernetesVersion.getZoneId().equals(zone.getId())) {
            throw new InvalidParameterValueException(String.format("Kubernetes version ID: %s is not available for zone ID: %s", clusterKubernetesVersion.getUuid(), zone.getUuid()));
        }
        if (controlNodeCount > 1 ) {
            try {
                if (KubernetesVersionManagerImpl.compareSemanticVersions(clusterKubernetesVersion.getSemanticVersion(), MIN_KUBERNETES_VERSION_HA_SUPPORT) < 0) {
                    throw new InvalidParameterValueException(String.format("HA support is available only for Kubernetes version %s and above. Given version ID: %s is %s", MIN_KUBERNETES_VERSION_HA_SUPPORT, clusterKubernetesVersion.getUuid(), clusterKubernetesVersion.getSemanticVersion()));
                }
            } catch (IllegalArgumentException e) {
                logAndThrow(Level.WARN, String.format("Unable to compare Kubernetes version for given version ID: %s with %s", clusterKubernetesVersion.getUuid(), MIN_KUBERNETES_VERSION_HA_SUPPORT), e);
            }
        }

        if (clusterKubernetesVersion.getZoneId() != null && clusterKubernetesVersion.getZoneId() != zone.getId()) {
            throw new InvalidParameterValueException(String.format("Kubernetes version ID: %s is not available for zone ID: %s", clusterKubernetesVersion.getUuid(), zone.getUuid()));
        }

        VMTemplateVO iso = templateDao.findById(clusterKubernetesVersion.getIsoId());
        if (iso == null) {
            throw new InvalidParameterValueException(String.format("Invalid ISO associated with version ID: %s",  clusterKubernetesVersion.getUuid()));
        }
        if (CollectionUtils.isEmpty(templateJoinDao.newTemplateView(iso, zone.getId(), true))) {
            throw new InvalidParameterValueException(String.format("ISO associated with version ID: %s is not in Ready state for datacenter ID: %s",  clusterKubernetesVersion.getUuid(), zone.getUuid()));
        }

        validateServiceOfferingsForNodeTypes(serviceOfferingNodeTypeMap, defaultServiceOfferingId, cmd.getEtcdNodes(), clusterKubernetesVersion);

        validateSshKeyPairForKubernetesCreateParameters(sshKeyPair, owner);

        validateCniConfigForKubernetesCreateParameters(cmd.getCniConfigId());

        if (nodeRootDiskSize != null && nodeRootDiskSize <= 0) {
            throw new InvalidParameterValueException(String.format("Invalid value for %s", ApiConstants.NODE_ROOT_DISK_SIZE));
        }

        validateDockerRegistryParams(dockerRegistryUserName, dockerRegistryPassword, dockerRegistryUrl);
        KubernetesClusterUtil.normalizeApiServerSans(cmd.getApiServerSans());

        validateNodeSettings(cmd, clusterKubernetesVersion);

        validateCephCsiParams(cmd.getCephCsiMonitors(), cmd.getCephCsiPool(), cmd.getCephCsiUser(), cmd.getCephCsiSecretKey());

        Network network = validateAndGetNetworkForKubernetesCreateParameters(networkId);

        if (StringUtils.isNotEmpty(externalLoadBalancerIpAddress)) {
            NsxProviderVO nsxProviderVO = nsxProviderDao.findByZoneId(zone.getId());
            if (Objects.nonNull(nsxProviderVO)) {
                throw new InvalidParameterValueException("External load balancer IP address is not supported on NSX-enabled zones");
            }
            if (!NetUtils.isValidIp4(externalLoadBalancerIpAddress) && !NetUtils.isValidIp6(externalLoadBalancerIpAddress)) {
                throw new InvalidParameterValueException("Invalid external load balancer IP address");
            }
            if (network == null) {
                throw new InvalidParameterValueException(String.format("%s parameter must be specified along with %s parameter", ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS, ApiConstants.NETWORK_ID));
            }
            if (!Network.GuestType.Shared.equals(network.getGuestType()) || routedIpv4Manager.isRoutedNetwork(network)) {
                throw new InvalidParameterValueException(String.format("%s parameter must be specified when network type is not %s or is %s network", ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS, Network.GuestType.Shared, NetworkOffering.NetworkMode.ROUTED));
            }
        }

        if (!KubernetesClusterExperimentalFeaturesEnabled.value() && !StringUtils.isAllEmpty(dockerRegistryUrl, dockerRegistryUserName, dockerRegistryPassword)) {
            throw new CloudRuntimeException(String.format("Private registry for the Kubernetes cluster is an experimental feature. Use %s configuration for enabling experimental features", KubernetesClusterExperimentalFeaturesEnabled.key()));
        }
    }

    protected void validateCniConfigForKubernetesCreateParameters(Long cniConfigId) {
        if (cniConfigId == null) {
            return;
        }
        UserDataVO cniConfig = userDataDao.findById(cniConfigId);
        if (cniConfig == null) {
            throw new InvalidParameterValueException("Unable to find the CNI configuration with the specified ID");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), null, false, cniConfig);
    }

    protected void validateCephCsiParams(final String monitors, final String pool, final String user, final String secretKey) {
        if (StringUtils.isAllEmpty(monitors, pool, user, secretKey)) {
            return;
        }
        if (StringUtils.isAnyEmpty(monitors, pool, user, secretKey)) {
            throw new InvalidParameterValueException(String.format("%s, %s, %s and %s must be given together",
                    ApiConstants.CEPH_CSI_MONITORS, ApiConstants.CEPH_CSI_POOL, ApiConstants.CEPH_CSI_USER, ApiConstants.CEPH_CSI_SECRET_KEY));
        }
        for (String monitor : monitors.split(",", -1)) {
            if (!CEPH_CSI_MONITOR_PATTERN.matcher(monitor.trim()).matches()) {
                throw new InvalidParameterValueException(String.format("Invalid Ceph monitor address '%s' in %s: give host or host:port, separated by commas",
                        monitor, ApiConstants.CEPH_CSI_MONITORS));
            }
        }
        if (user.startsWith("client.")) {
            throw new InvalidParameterValueException(String.format("Give %s without the 'client.' prefix", ApiConstants.CEPH_CSI_USER));
        }
        if (!CEPH_CSI_NAME_PATTERN.matcher(pool).matches() || !CEPH_CSI_NAME_PATTERN.matcher(user).matches()) {
            throw new InvalidParameterValueException(String.format("%s and %s may contain only letters, digits, '.', '_' and '-'",
                    ApiConstants.CEPH_CSI_POOL, ApiConstants.CEPH_CSI_USER));
        }
        if (!CEPH_CSI_KEY_PATTERN.matcher(secretKey).matches()) {
            throw new InvalidParameterValueException(String.format("Invalid %s: give the key as printed by 'ceph auth get-key'", ApiConstants.CEPH_CSI_SECRET_KEY));
        }
    }

    protected void validateServiceOfferingsForNodeTypes(Map<String, Long> map,
                                                        Long defaultServiceOfferingId,
                                                        Long etcdNodes,
                                                        KubernetesSupportedVersion clusterKubernetesVersion) {
        for (String key : CLUSTER_NODES_TYPES_LIST) {
            validateServiceOfferingForNode(map, defaultServiceOfferingId, key, etcdNodes, clusterKubernetesVersion);
        }
    }

    protected void validateServiceOfferingForNode(Map<String, Long> map,
                                                  Long defaultServiceOfferingId,
                                                  String key, Long etcdNodes,
                                                  KubernetesSupportedVersion clusterKubernetesVersion) {
        if (ETCD.name().equalsIgnoreCase(key) && (etcdNodes == null || etcdNodes == 0)) {
            return;
        }
        Long serviceOfferingId = map.getOrDefault(key, defaultServiceOfferingId);
        ServiceOffering serviceOffering = serviceOfferingId != null ? serviceOfferingDao.findById(serviceOfferingId) : null;
        if (serviceOffering == null) {
            throw new InvalidParameterValueException("When serviceofferingid is not specified, " +
                    "service offerings for each node type must be specified in the nodeofferings parameter.");
        }
        try {
            validateServiceOffering(serviceOffering, clusterKubernetesVersion);
        } catch (InvalidParameterValueException e) {
            String msg = String.format("Given service offering ID: %s for %s nodes is not suitable for the Kubernetes cluster version %s - %s",
                    serviceOffering, key, clusterKubernetesVersion, e.getMessage());
            logger.error(msg);
            throw new InvalidParameterValueException(msg);
        }
    }

    private Network getKubernetesClusterNetworkIfMissing(final String clusterName, final DataCenter zone,  final Account owner, final int controlNodesCount,
                         final int nodesCount, final String externalLoadBalancerIpAddress, final Long networkId, final Long asNumber) throws CloudRuntimeException {
        Network network = null;
        if (networkId != null) {
            network = networkDao.findById(networkId);
            if (isNetrisNetwork(network)) {
                validateNetrisNetwork(network);
            }
            if (Network.GuestType.Isolated.equals(network.getGuestType())) {
                if (kubernetesClusterDao.listByNetworkId(network.getId()).isEmpty()) {
                    validateNetwork(network, controlNodesCount + nodesCount);
                    networkModel.checkNetworkPermissions(owner, network);
                } else {
                    throw new InvalidParameterValueException(String.format("Network ID: %s is already under use by another Kubernetes cluster", network.getUuid()));
                }
            }
            if (isDirectAccess(network)) {
                if (controlNodesCount > 1 && StringUtils.isEmpty(externalLoadBalancerIpAddress)) {
                    throw new InvalidParameterValueException(String.format("Multi-control nodes, HA Kubernetes cluster with %s network ID: %s needs an external load balancer IP address. %s parameter can be used",
                            network.getGuestType().toString(), network.getUuid(), ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS));
                }
            }
        } else { // user has not specified network in which cluster VM's to be provisioned, so create a network for Kubernetes cluster
            NetworkOfferingVO networkOffering = networkOfferingDao.findByUniqueName(KubernetesClusterNetworkOffering.value());

            long physicalNetworkId = networkModel.findPhysicalNetworkId(zone.getId(), networkOffering.getTags(), networkOffering.getTrafficType());
            PhysicalNetwork physicalNetwork = physicalNetworkDao.findById(physicalNetworkId);

            if (logger.isInfoEnabled()) {
                logger.info("Creating network for account: {} from the network offering: {} as part of Kubernetes cluster: {} deployment process", owner, networkOffering, clusterName);
            }

            CallContext networkContext = CallContext.register(CallContext.current(), ApiCommandResourceType.Network);
            try {
                Long zoneId = zone.getId();
                Integer publicMTU = NetworkService.VRPublicInterfaceMtu.valueIn(zoneId);
                Integer privateMTU = NetworkService.VRPrivateInterfaceMtu.valueIn(zoneId);
                network = networkService.createGuestNetwork(networkOffering.getId(), clusterName + "-network",
                        owner.getAccountName() + "-network", owner, physicalNetwork, zoneId,
                        ControlledEntity.ACLType.Account, new Pair<>(publicMTU, privateMTU));
                if (!networkOffering.isForVpc() && NetworkOffering.RoutingMode.Dynamic == networkOffering.getRoutingMode()) {
                    bgpService.allocateASNumber(zone.getId(), asNumber, network.getId(), null);
                }
            } catch (ConcurrentOperationException | InsufficientCapacityException | ResourceAllocationException e) {
                logAndThrow(Level.ERROR, String.format("Unable to create network for the Kubernetes cluster: %s", clusterName));
            } finally {
                CallContext.unregister();
            }
        }
        return network;
    }

    private void persistAffinityGroupMappings(long clusterId, Map<String, List<Long>> affinityGroupNodeTypeMap) {
        if (MapUtils.isEmpty(affinityGroupNodeTypeMap)) {
            return;
        }
        for (Map.Entry<String, List<Long>> nodeTypeAffinityGroupEntry : affinityGroupNodeTypeMap.entrySet()) {
            String nodeType = nodeTypeAffinityGroupEntry.getKey();
            List<Long> affinityGroupIds = nodeTypeAffinityGroupEntry.getValue();
            for (Long affinityGroupId : affinityGroupIds) {
                kubernetesClusterAffinityGroupMapDao.persist(
                    new KubernetesClusterAffinityGroupMapVO(clusterId, nodeType, affinityGroupId));
            }
        }
    }

    protected String getDefaultAntiAffinityGroupName(KubernetesCluster kubernetesCluster, String nodeType) {
        return String.format("cks-%s-%s", kubernetesCluster.getUuid(), nodeType.toLowerCase());
    }

    protected Map<String, List<Long>> addDefaultAntiAffinityGroups(KubernetesClusterVO kubernetesCluster, Account owner,
            Map<String, Long> nodeTypeCount, Map<String, List<Long>> affinityGroupNodeTypeMap) {
        Map<String, List<Long>> result = MapUtils.isEmpty(affinityGroupNodeTypeMap) ? new HashMap<>() : new HashMap<>(affinityGroupNodeTypeMap);
        if (!KubernetesClusterDefaultAntiAffinityEnabled.valueIn(owner.getId())) {
            return result;
        }
        if (!affinityGroupService.isAffinityGroupProcessorAvailable(AffinityProcessorBase.AFFINITY_TYPE_NON_STRICT_HOST_ANTI)) {
            logger.warn("Not adding default anti-affinity groups for Kubernetes cluster {}: affinity group type '{}' is not available",
                    kubernetesCluster, AffinityProcessorBase.AFFINITY_TYPE_NON_STRICT_HOST_ANTI);
            return result;
        }
        for (String nodeType : CLUSTER_NODES_TYPES_LIST) {
            if (nodeTypeCount.getOrDefault(nodeType, 0L) < getMinNodesForDefaultAntiAffinityGroup(nodeType)
                    || CollectionUtils.isNotEmpty(result.get(nodeType))) {
                continue;
            }
            AffinityGroupVO group = affinityGroupDao.persist(new AffinityGroupVO(getDefaultAntiAffinityGroupName(kubernetesCluster, nodeType),
                    AffinityProcessorBase.AFFINITY_TYPE_NON_STRICT_HOST_ANTI,
                    String.format("Spreads %s nodes of Kubernetes cluster %s across hosts", nodeType.toLowerCase(), kubernetesCluster.getName()),
                    owner.getDomainId(), owner.getId(), ControlledEntity.ACLType.Account));
            result.put(nodeType, List.of(group.getId()));
        }
        return result;
    }

    /**
     * The node count from which a node type gets a default anti-affinity group: one for workers, two for the other
     * types. Only worker nodes can be scaled later, so a single control or etcd node has nothing to spread from.
     */
    private long getMinNodesForDefaultAntiAffinityGroup(String nodeType) {
        return WORKER.name().equals(nodeType) ? 1 : 2;
    }

    private boolean isVmLive(long vmId) {
        VMInstanceVO vm = vmInstanceDao.findById(vmId);
        return vm != null && !GONE_VM_STATES.contains(vm.getState());
    }

    public void deleteDefaultAntiAffinityGroups(KubernetesCluster kubernetesCluster) {
        String[] names = CLUSTER_NODES_TYPES_LIST.stream()
                .map(nodeType -> getDefaultAntiAffinityGroupName(kubernetesCluster, nodeType)).toArray(String[]::new);
        List<AffinityGroupVO> groups;
        try {
            groups = affinityGroupDao.findByAccountAndNames(kubernetesCluster.getAccountId(), names);
        } catch (Exception e) {
            logger.warn("Failed to look up the default affinity groups of Kubernetes cluster {}", kubernetesCluster, e);
            return;
        }
        for (AffinityGroupVO group : groups) {
            try {
                if (!AffinityProcessorBase.AFFINITY_TYPE_NON_STRICT_HOST_ANTI.equals(group.getType())) {
                    continue;
                }
                if (CollectionUtils.isNotEmpty(kubernetesClusterAffinityGroupMapDao.listByAffinityGroupId(group.getId())) ||
                        affinityGroupVMMapDao.listVmIdsByAffinityGroup(group.getId()).stream().anyMatch(this::isVmLive)) {
                    logger.info("Keeping affinity group {} of Kubernetes cluster {}: it is still in use", group, kubernetesCluster);
                    continue;
                }
                affinityGroupService.deleteAffinityGroup(group.getId(), null, null, null, null);
            } catch (Exception e) {
                logger.warn("Failed to delete affinity group {} of Kubernetes cluster {}", group, kubernetesCluster, e);
            }
        }
    }

    private void addKubernetesClusterDetails(final KubernetesCluster kubernetesCluster, final Network network, final CreateKubernetesClusterCmd cmd) {
        final String externalLoadBalancerIpAddress = cmd.getExternalLoadBalancerIpAddress();
        final String dockerRegistryUserName = cmd.getDockerRegistryUserName();
        final String dockerRegistryPassword = cmd.getDockerRegistryPassword();
        final String dockerRegistryUrl = cmd.getDockerRegistryUrl();
        final boolean networkCleanup = cmd.getNetworkId() == null;
        final Map<KubeadmConfigBuilder.Component, Map<String, String>> componentArgs = cmd.getComponentArgs();
        final String kubeletConfig = KubeadmConfigBuilder.normalizeKubeletConfig(cmd.getKubeletConfig());
        final String auditPolicy = cmd.getAuditPolicy();
        final List<String> apiServerSans = KubernetesClusterUtil.normalizeApiServerSans(cmd.getApiServerSans());
        Transaction.execute(new TransactionCallbackNoReturn() {
            @Override
            public void doInTransactionWithoutResult(TransactionStatus status) {
                List<KubernetesClusterDetailsVO> details = new ArrayList<>();
                long kubernetesClusterId = kubernetesCluster.getId();

                if ((network != null && isDirectAccess(network)) || kubernetesCluster.getClusterType() == KubernetesCluster.ClusterType.ExternalManaged) {
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS, externalLoadBalancerIpAddress, true);
                }

                addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.DOCKER_REGISTRY_USER_NAME, dockerRegistryUserName, true);
                addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.DOCKER_REGISTRY_PASSWORD, dockerRegistryPassword, false);
                addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.DOCKER_REGISTRY_URL, dockerRegistryUrl, true);
                componentArgs.forEach((component, args) ->
                        details.add(new KubernetesClusterDetailsVO(kubernetesClusterId, component.getParameter(), KubeadmConfigBuilder.argsToJson(args), true)));
                addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.KUBELET_CONFIG, kubeletConfig, true);
                addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.AUDIT_POLICY, auditPolicy, true);
                if (kubernetesCluster.getClusterType() == KubernetesCluster.ClusterType.CloudManaged) {
                    details.add(new KubernetesClusterDetailsVO(kubernetesClusterId, "networkCleanup", String.valueOf(networkCleanup), true));
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.API_SERVER_SANS, String.join(",", apiServerSans), true);
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.CEPH_CSI_MONITORS, cmd.getCephCsiMonitors(), true);
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.CEPH_CSI_POOL, cmd.getCephCsiPool(), true);
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.CEPH_CSI_USER, cmd.getCephCsiUser(), true);
                    addKubernetesClusterDetailIfIsNotEmpty(details, kubernetesClusterId, ApiConstants.CEPH_CSI_SECRET_KEY,
                            DBEncryptionUtil.encrypt(cmd.getCephCsiSecretKey()), false);
                }
                kubernetesClusterDetailsDao.saveDetails(details);
            }
        });
    }

    protected void addKubernetesClusterDetailIfIsNotEmpty(List<KubernetesClusterDetailsVO> details, long id, String name, String value, boolean display) {
        if (StringUtils.isNotEmpty(value)) {
            details.add(new KubernetesClusterDetailsVO(id, name, value, display));
        }
    }

    protected void validateKubernetesClusterScaleSize(final KubernetesClusterVO kubernetesCluster, final Long clusterSize, final int maxClusterSize, final DataCenter zone) {
        if (clusterSize == null) {
            return;
        }
        if (clusterSize == kubernetesCluster.getNodeCount()) {
            return;
        }
        if (clusterSize < 1) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be scaled for size, %d", kubernetesCluster.getName(), clusterSize));
        }
        final long workerNodeCount = getWorkerNodeCount(kubernetesCluster);
        if (clusterSize == workerNodeCount) {
            return;
        }
        if (kubernetesCluster.getState().equals(KubernetesCluster.State.Stopped)) { // Cannot scale stopped cluster currently for cluster size
            throw new PermissionDeniedException(String.format("Kubernetes cluster : %s is in %s state", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        if (workerNodeCount == 0) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s has no worker nodes and can not be scaled", kubernetesCluster.getName()));
        }
        if (workerNodeCount != kubernetesCluster.getNodeCount()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s records size %d but has %d worker nodes. Scale it to size %d first to correct this, then to the size wanted",
                    kubernetesCluster.getName(), kubernetesCluster.getNodeCount(), workerNodeCount, workerNodeCount));
        }
        validateKubernetesClusterSizeNotBelowAddedNodes(kubernetesCluster, ApiConstants.SIZE, clusterSize);
        if (clusterSize + kubernetesCluster.getControlNodeCount() > maxClusterSize) {
            throw new InvalidParameterValueException(
                    String.format("Maximum cluster size can not exceed %d. Please contact your administrator", maxClusterSize));
        }
        if (clusterSize > workerNodeCount) {
            VMTemplateVO template = templateDao.findById(kubernetesCluster.getTemplateId());
            if (template == null) {
                throw new InvalidParameterValueException(String.format("Invalid Template associated with Kubernetes cluster : %s",  kubernetesCluster.getName()));
            }
            if (CollectionUtils.isEmpty(templateJoinDao.newTemplateView(template, zone.getId(), true))) {
                throw new InvalidParameterValueException(String.format("Template : %s associated with Kubernetes cluster : %s is not in Ready state for datacenter : %s", template.getName(), kubernetesCluster.getName(), zone.getName()));
            }
        }
    }

    private boolean isServiceOfferingChange(final KubernetesClusterVO kubernetesCluster, final Long serviceOfferingId,
                                            final Map<String, Long> serviceOfferingNodeTypeMap) {
        if (serviceOfferingId != null && !serviceOfferingId.equals(kubernetesCluster.getServiceOfferingId())) {
            return true;
        }
        if (MapUtils.isEmpty(serviceOfferingNodeTypeMap)) {
            return false;
        }
        for (Map.Entry<String, Long> entry : serviceOfferingNodeTypeMap.entrySet()) {
            Long existingOfferingId = getExistingServiceOfferingIdForNodeType(entry.getKey(), kubernetesCluster);
            if (existingOfferingId == null) {
                existingOfferingId = kubernetesCluster.getServiceOfferingId();
            }
            if (entry.getValue() != null && !entry.getValue().equals(existingOfferingId)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The same test as KubernetesClusterScaleWorker.isAutoscalingChanged().
     */
    private boolean isAutoscalingChange(final KubernetesClusterVO kubernetesCluster, final Boolean isAutoscalingEnabled,
                                        final Long minSize, final Long maxSize) {
        return isAutoscalingEnabled != null && (isAutoscalingEnabled != kubernetesCluster.getAutoscalingEnabled() ||
                (minSize != null && !minSize.equals(kubernetesCluster.getMinSize())) || (maxSize != null && !maxSize.equals(kubernetesCluster.getMaxSize())));
    }

    /**
     * The worker node count from the cluster's VMs, which the scale worker also uses, as the stored count can be out of date
     */
    protected long getWorkerNodeCount(final KubernetesClusterVO kubernetesCluster) {
        if (KubernetesCluster.State.Created.equals(kubernetesCluster.getState())) {
            return kubernetesCluster.getNodeCount();
        }
        List<KubernetesClusterVmMapVO> clusterVMs = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        if (!areNodeTypesKnown(kubernetesCluster, clusterVMs)) {
            return kubernetesCluster.getNodeCount();
        }
        return clusterVMs.stream().filter(vm -> !vm.isControlNode() && !vm.isEtcdNode()).count();
    }

    /**
     * Whether the cluster's VMs show which of them are control nodes. Clusters created before the control node flag
     * existed have it unset on every VM, so their VMs can not be told apart.
     */
    public static boolean areNodeTypesKnown(final KubernetesCluster kubernetesCluster, final List<KubernetesClusterVmMapVO> clusterVMs) {
        return kubernetesCluster.getControlNodeCount() == 0 || clusterVMs.stream().anyMatch(KubernetesClusterVmMapVO::isControlNode);
    }

    protected void validateKubernetesClusterSizeNotBelowAddedNodes(final KubernetesClusterVO kubernetesCluster, final String parameter, final long size) {
        long externalNodeCount = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId()).stream()
                .filter(KubernetesClusterVmMapVO::isExternalNode).count();
        if (size < externalNodeCount) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be scaled to %s %d, it has %d nodes added with addNodesToKubernetesCluster which scaling does not remove. Use removeNodesFromKubernetesCluster to remove them",
                    kubernetesCluster.getName(), parameter, size, externalNodeCount));
        }
    }

    protected void validateKubernetesClusterScaleNodeIds(final KubernetesClusterVO kubernetesCluster, final List<Long> nodeIds) {
        List<KubernetesClusterVmMapVO> nodes = kubernetesClusterVmMapDao.listByClusterIdAndVmIdsIn(kubernetesCluster.getId(), nodeIds);
        if (nodes == null || nodes.size() != nodeIds.size()) {
            throw new InvalidParameterValueException("Invalid node ids");
        }
        if (nodes.stream().anyMatch(KubernetesClusterVmMapVO::isExternalNode)) {
            throw new InvalidParameterValueException("nodeids can not include nodes added with addNodesToKubernetesCluster, use removeNodesFromKubernetesCluster to remove them");
        }
        if (nodes.stream().anyMatch(x -> x.isControlNode() || x.isEtcdNode())) {
            throw new InvalidParameterValueException("nodeids can only include worker nodes, control and etcd nodes can not be removed by scaling");
        }
        if (nodes.size() >= getWorkerNodeCount(kubernetesCluster)) {
            throw new InvalidParameterValueException("Can not remove all nodes from a cluster");
        }
    }

    /**
     * A cluster in Alert (for example with one worker VM stopped) can still change its size or have
     * specific nodes removed, which is often what is needed to get it healthy again. A service
     * offering or autoscaling change acts on every node and is refused until the cluster is
     * recovered. Passing the offerings and the autoscaling setting the cluster already has is
     * allowed, so a client that always sends them with a new size still works. In Alert:
     * <ul>
     * <li>the cluster must have one VM per node; VMs left by a failed scale-up would only be added to;</li>
     * <li>the first control node VM, which scaling reaches over SSH, must be running;</li>
     * <li>no control or etcd VM may be down, as etcd may have lost quorum and new nodes may not join;</li>
     * <li>some worker VM must be down (see KubernetesClusterScaleWorker.isVmDown). Scaling works around
     * those; with none down, the cluster is in Alert for another reason, such as a failed start or
     * upgrade, or a VM on a disconnected host, which scaling won't fix. External nodes don't count,
     * as scaling leaves them alone (see removeVirtualMachinesFromKubernetesCluster);</li>
     * <li>only worker nodes can be removed.</li>
     * </ul>
     */
    protected void validateKubernetesClusterStateForScale(final KubernetesClusterVO kubernetesCluster, final Long clusterSize, final List<Long> nodeIds,
                                                          final Long serviceOfferingId, final Map<String, Long> serviceOfferingNodeTypeMap,
                                                          final Boolean isAutoscalingEnabled, final Long minSize, final Long maxSize) {
        List<KubernetesCluster.State> validClusterStates = Arrays.asList(KubernetesCluster.State.Created, KubernetesCluster.State.Running,
                KubernetesCluster.State.Stopped, KubernetesCluster.State.Alert);
        if (!(validClusterStates.contains(kubernetesCluster.getState()))) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state and can not be scaled", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        if (!KubernetesCluster.State.Alert.equals(kubernetesCluster.getState())) {
            return;
        }
        if (isServiceOfferingChange(kubernetesCluster, serviceOfferingId, serviceOfferingNodeTypeMap) ||
                isAutoscalingChange(kubernetesCluster, isAutoscalingEnabled, minSize, maxSize)) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state; only its size can be changed or nodes removed. " +
                    "Recover the cluster before changing its service offering or autoscaling", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        boolean sizeChange = (clusterSize != null && clusterSize != kubernetesCluster.getNodeCount()) || CollectionUtils.isNotEmpty(nodeIds);
        if (!sizeChange) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is in %s state; only its size can be changed or nodes removed, " +
                    "and the request does neither", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        List<KubernetesClusterVmMapVO> clusterVmMaps = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        if (clusterVmMaps.size() != kubernetesCluster.getTotalNodeCount()) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state and has %d VMs for %d nodes; " +
                    "stop and start the cluster to recover it before scaling it", kubernetesCluster.getName(), kubernetesCluster.getState().toString(),
                    clusterVmMaps.size(), kubernetesCluster.getTotalNodeCount()));
        }
        KubernetesClusterVmMapVO firstControlVmMap = clusterVmMaps.stream().filter(KubernetesClusterVmMapVO::isControlNode).findFirst().orElse(null);
        VMInstanceVO firstControlVm = firstControlVmMap != null ? vmInstanceDao.findById(firstControlVmMap.getVmId()) : null;
        if (firstControlVm == null || !VirtualMachine.State.Running.equals(firstControlVm.getState())) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state and its first control node VM is not running; " +
                    "stop and start the cluster to recover it before scaling it", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        boolean controlPlaneVmDown = false;
        boolean workerVmDown = false;
        for (KubernetesClusterVmMapVO vmMap : clusterVmMaps) {
            VMInstanceVO vm = vmInstanceDao.findById(vmMap.getVmId());
            if (vm == null || !KubernetesClusterScaleWorker.isVmDown(vm.getState())) {
                continue;
            }
            if (vmMap.isControlNode() || vmMap.isEtcdNode()) {
                controlPlaneVmDown = true;
            } else if (!vmMap.isExternalNode()) {
                workerVmDown = true;
            }
        }
        if (controlPlaneVmDown) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state and a control or etcd node VM is down; " +
                    "recover the control plane before scaling the cluster", kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
        if (!workerVmDown) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state but none of its worker VMs is stopped or in error, so it is in %s " +
                    "for another reason, such as a failed start or upgrade, or a VM on a disconnected host; investigate and recover the cluster before scaling it",
                    kubernetesCluster.getName(), kubernetesCluster.getState().toString(), kubernetesCluster.getState().toString()));
        }
        if (CollectionUtils.isNotEmpty(nodeIds) && clusterVmMaps.stream().anyMatch(vm -> nodeIds.contains(vm.getVmId()) && (vm.isControlNode() || vm.isEtcdNode() || vm.isExternalNode()))) {
            throw new PermissionDeniedException(String.format("Kubernetes cluster %s is in %s state; only worker nodes can be removed from it",
                    kubernetesCluster.getName(), kubernetesCluster.getState().toString()));
        }
    }

    private KubernetesClusterVO validateKubernetesClusterScaleParameters(ScaleKubernetesClusterCmd cmd) {
        final Long kubernetesClusterId = cmd.getId();
        final Long clusterSize = cmd.getClusterSize();
        final List<Long> nodeIds = cmd.getNodeIds();
        final Boolean isAutoscalingEnabled = cmd.isAutoscalingEnabled();
        final Long minSize = cmd.getMinSize();
        final Long maxSize = cmd.getMaxSize();
        final Long defaultServiceOfferingId = cmd.getServiceOfferingId();
        final Map<String, Long> serviceOfferingNodeTypeMap = cmd.getServiceOfferingNodeTypeMap();

        if (kubernetesClusterId == null || kubernetesClusterId < 1L) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }

        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null || kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }

        final DataCenter zone = dataCenterDao.findById(kubernetesCluster.getZoneId());
        if (zone == null) {
            logAndThrow(Level.WARN, String.format("Unable to find zone for Kubernetes cluster : %s", kubernetesCluster.getName()));
        }

        if (defaultServiceOfferingId == null && isAnyNodeOfferingEmpty(serviceOfferingNodeTypeMap)
                && clusterSize == null && nodeIds == null && isAutoscalingEnabled == null) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s cannot be scaled, either service offering or cluster size or nodeids to be removed or autoscaling must be passed", kubernetesCluster.getName()));
        }

        Account caller = CallContext.current().getCallingAccount();
        accountManager.checkAccess(caller, SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Scale kubernetes cluster is not supported for an externally managed cluster (%s)", kubernetesCluster.getName()));
        }

        final KubernetesSupportedVersion clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (clusterVersion == null) {
            throw new CloudRuntimeException(String.format("Invalid Kubernetes version associated with Kubernetes cluster : %s", kubernetesCluster.getName()));
        }
        validateKubernetesClusterStateForScale(kubernetesCluster, clusterSize, nodeIds, defaultServiceOfferingId, serviceOfferingNodeTypeMap,
                isAutoscalingEnabled, minSize, maxSize);

        int maxClusterSize = KubernetesMaxClusterSize.valueIn(kubernetesCluster.getAccountId());
        if (isAutoscalingEnabled != null && isAutoscalingEnabled) {
            if (clusterSize != null || nodeIds != null) {
                throw new InvalidParameterValueException("Autoscaling can not be passed along with nodeids or clustersize");
            }

            if (!KubernetesVersionManagerImpl.versionSupportsAutoscaling(clusterVersion)) {
                throw new InvalidParameterValueException(String.format("Autoscaling requires Kubernetes Version %s or above",
                    KubernetesVersionManagerImpl.MINIMUN_AUTOSCALER_SUPPORTED_VERSION ));
            }

            ApiServiceConfiguration.validateEndpointUrl();

            if (minSize == null || maxSize == null) {
                throw new InvalidParameterValueException("Autoscaling requires minsize and maxsize to be passed");
            }
            if (minSize < 1) {
                throw new InvalidParameterValueException("Minsize must be at least than 1");
            }
            validateKubernetesClusterSizeNotBelowAddedNodes(kubernetesCluster, ApiConstants.MIN_SIZE, minSize);
            if (maxSize <= minSize) {
                throw new InvalidParameterValueException("Maxsize must be greater than minsize");
            }
            if (maxSize + kubernetesCluster.getControlNodeCount() > maxClusterSize) {
                throw new InvalidParameterValueException(
                    String.format("Maximum cluster size can not exceed %d. Please contact your administrator", maxClusterSize));
            }
        }

        Long workerOfferingId = serviceOfferingNodeTypeMap != null ? serviceOfferingNodeTypeMap.getOrDefault(WORKER.name(), null) : null;
        if (nodeIds != null) {
            if (clusterSize != null || defaultServiceOfferingId != null || workerOfferingId != null) {
                throw new InvalidParameterValueException("nodeids can not be passed along with clustersize or service offering");
            }
            validateKubernetesClusterScaleNodeIds(kubernetesCluster, nodeIds);
        }

        validateServiceOfferingsForNodeTypesScale(serviceOfferingNodeTypeMap, defaultServiceOfferingId, kubernetesCluster, clusterVersion);

        validateKubernetesClusterScaleSize(kubernetesCluster, clusterSize, maxClusterSize, zone);

        ensureResourceLimitsForScale(kubernetesCluster, serviceOfferingNodeTypeMap,
                getClusterSizeChange(kubernetesCluster, clusterSize), kubernetesCluster.getAccountId());
        return kubernetesCluster;
    }

    /**
     * The requested size to check the resource limits for, or null when the size does not change. A size equal to the
     * recorded one is not a size change, even if the recorded size is out of date.
     */
    private Long getClusterSizeChange(final KubernetesClusterVO kubernetesCluster, final Long clusterSize) {
        if (clusterSize != null && clusterSize == kubernetesCluster.getNodeCount()
                && !KubernetesCluster.State.Created.equals(kubernetesCluster.getState())) {
            return null;
        }
        return clusterSize;
    }

    protected void ensureResourceLimitsForScale(final KubernetesClusterVO cluster,
                                                final Map<String, Long> requestedServiceOfferingIds,
                                                final Long targetNodeCounts,
                                                final Long accountId) {

        long totalAdditionalVms = 0L;
        long totalAdditionalCpuUnits = 0L;
        long totalAdditionalRamMb = 0L;


        List<KubernetesClusterVmMapVO> clusterVmMapVOS = kubernetesClusterVmMapDao.listByClusterIdAndVmType(cluster.getId(), WORKER);
        long currentCount = clusterVmMapVOS != null ? clusterVmMapVOS.size() : 0L;
        long desiredCount = targetNodeCounts != null ? targetNodeCounts : currentCount;
        long additional = Math.max(0L, desiredCount - currentCount);
        if (additional == 0L) {
            return;
        }

        Long offeringId = (requestedServiceOfferingIds != null && requestedServiceOfferingIds.containsKey(WORKER.name())) ?
                requestedServiceOfferingIds.get(WORKER.name()) :
                getExistingServiceOfferingIdForNodeType(WORKER.name(), cluster);

        if (offeringId == null) {
            offeringId = cluster.getServiceOfferingId();
        }

        ServiceOffering so = serviceOfferingDao.findById(offeringId);
        if (so == null) {
            throw new InvalidParameterValueException(String.format("Invalid service offering for node type %s", WORKER.name()));
        }

        totalAdditionalVms += additional;
        totalAdditionalCpuUnits += so.getCpu() * additional;
        totalAdditionalRamMb += so.getRamSize() * additional;

        try {
            resourceLimitService.checkResourceLimit(accountDao.findById(accountId), Resource.ResourceType.user_vm, totalAdditionalVms);
            resourceLimitService.checkResourceLimit(accountDao.findById(accountId), Resource.ResourceType.cpu, totalAdditionalCpuUnits);
            resourceLimitService.checkResourceLimit(accountDao.findById(accountId), Resource.ResourceType.memory, totalAdditionalRamMb);
        } catch (Exception e) {
            throw new CloudRuntimeException("Resource limits prevent scaling the cluster: " + e.getMessage(), e);
        }
    }


    protected void validateServiceOfferingsForNodeTypesScale(Map<String, Long> map, Long defaultServiceOfferingId, KubernetesClusterVO kubernetesCluster, KubernetesSupportedVersion clusterVersion) {
        for (String key : CLUSTER_NODES_TYPES_LIST) {
            Long serviceOfferingId = map.getOrDefault(key, defaultServiceOfferingId);
            if (serviceOfferingId != null) {
                ServiceOffering serviceOffering = serviceOfferingDao.findById(serviceOfferingId);
                if (serviceOffering == null) {
                    throw new InvalidParameterValueException("Failed to find service offering ID: " + serviceOfferingId);
                }
                checkServiceOfferingForNodesScale(serviceOffering, kubernetesCluster, clusterVersion);
                Long nodeTypeOfferingId = getExistingServiceOfferingIdForNodeType(key, kubernetesCluster);
                if (nodeTypeOfferingId == null) {
                    nodeTypeOfferingId = kubernetesCluster.getServiceOfferingId();
                }
                final ServiceOffering existingServiceOffering = serviceOfferingDao.findById(nodeTypeOfferingId);
                if (KubernetesCluster.State.Running.equals(kubernetesCluster.getState()) && (serviceOffering.getRamSize() < existingServiceOffering.getRamSize() ||
                        serviceOffering.getCpu() * serviceOffering.getSpeed() < existingServiceOffering.getCpu() * existingServiceOffering.getSpeed())) {
                    logAndThrow(Level.WARN, String.format("Kubernetes cluster cannot be scaled down for service offering. Service offering : %s offers lesser resources as compared to service offering : %s of Kubernetes cluster : %s",
                            serviceOffering.getName(), existingServiceOffering.getName(), kubernetesCluster.getName()));
                }
            }
        }
    }

    private Long getExistingServiceOfferingIdForNodeType(String key, KubernetesClusterVO kubernetesCluster) {
        if (key.equalsIgnoreCase(WORKER.name())) {
            return kubernetesCluster.getWorkerNodeServiceOfferingId();
        } else if (key.equalsIgnoreCase(CONTROL.name())) {
            return kubernetesCluster.getControlNodeServiceOfferingId();
        } else if (key.equalsIgnoreCase(ETCD.name())) {
            return kubernetesCluster.getEtcdNodeServiceOfferingId();
        }
        return kubernetesCluster.getServiceOfferingId();
    }

    protected void checkServiceOfferingForNodesScale(ServiceOffering serviceOffering, KubernetesClusterVO kubernetesCluster, KubernetesSupportedVersion clusterVersion) {
        if (serviceOffering.isDynamic()) {
            throw new InvalidParameterValueException(String.format("Custom service offerings are not supported for Kubernetes clusters. Kubernetes cluster : %s, service offering : %s", kubernetesCluster.getName(), serviceOffering.getName()));
        }
        if (serviceOffering.getCpu() < MIN_KUBERNETES_CLUSTER_NODE_CPU || serviceOffering.getRamSize() < MIN_KUBERNETES_CLUSTER_NODE_RAM_SIZE) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be scaled with service offering : %s, Kubernetes cluster template(CoreOS) needs minimum %d vCPUs and %d MB RAM",
                    kubernetesCluster.getName(), serviceOffering.getName(), MIN_KUBERNETES_CLUSTER_NODE_CPU, MIN_KUBERNETES_CLUSTER_NODE_RAM_SIZE));
        }
        if (serviceOffering.getCpu() < clusterVersion.getMinimumCpu()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be scaled with service offering : %s, associated Kubernetes version : %s needs minimum %d vCPUs",
                    kubernetesCluster.getName(), serviceOffering.getName(), clusterVersion.getName(), clusterVersion.getMinimumCpu()));
        }
        if (serviceOffering.getRamSize() < clusterVersion.getMinimumRamSize()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be scaled with service offering : %s, associated Kubernetes version : %s needs minimum %d MB RAM",
                    kubernetesCluster.getName(), serviceOffering.getName(), clusterVersion.getName(), clusterVersion.getMinimumRamSize()));
        }
    }

    protected boolean isAnyNodeOfferingEmpty(Map<String, Long> map) {
        if (MapUtils.isEmpty(map)) {
            return true;
        }
        return map.values().stream().anyMatch(Objects::isNull);
    }

    /**
     * Tells whether upgrading a cluster in Alert state to a version retries an upgrade to that version that failed.
     * An upgrade records the version it is upgrading to as a detail of the cluster, which is removed once the cluster
     * is Running again.
     * For an upgrade that failed before that detail was recorded, the nodes' versions are used: the version of the cluster is only changed once every node has been upgraded, while the version recorded for
     * each node is changed as soon as that node has been upgraded. So, a cluster that is still at an older version
     * but has nodes at the target version is one whose upgrade to that version stopped part way. Nodes that are
     * upgraded manually are left out, as they may be at any version.
     * A version with the same semantic version as the cluster's is not an upgrade. A version with the same semantic
     * version as the one that failed, for example one registered with a fixed ISO, retries that upgrade.
     */
    protected boolean isRetryOfFailedUpgrade(KubernetesCluster kubernetesCluster, KubernetesSupportedVersion upgradeVersion) {
        if (Objects.equals(upgradeVersion.getId(), kubernetesCluster.getKubernetesVersionId())) {
            return false;
        }
        KubernetesSupportedVersionVO clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (clusterVersion == null || KubernetesClusterUtil.isSameNodeVersion(clusterVersion.getSemanticVersion(), upgradeVersion.getSemanticVersion())) {
            return false;
        }
        KubernetesClusterDetailsVO upgradeDetail = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KubernetesClusterUpgradeWorker.UPGRADE_VERSION_DETAIL);
        if (upgradeDetail != null) {
            if (String.valueOf(upgradeVersion.getId()).equals(upgradeDetail.getValue())) {
                return true;
            }
            KubernetesSupportedVersionVO failedVersion = NumberUtils.isDigits(upgradeDetail.getValue()) ?
                    kubernetesSupportedVersionDao.findByIdIncludingRemoved(Long.parseLong(upgradeDetail.getValue())) : null;
            return failedVersion != null && KubernetesClusterUtil.isSameNodeVersion(failedVersion.getSemanticVersion(), upgradeVersion.getSemanticVersion());
        }
        List<KubernetesClusterVmMapVO> vmMaps = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        return vmMaps != null && vmMaps.stream()
                .filter(vmMap -> !vmMap.isManualUpgrade())
                .anyMatch(vmMap -> KubernetesClusterUtil.isSameNodeVersion(vmMap.getNodeVersion(), upgradeVersion.getSemanticVersion()));
    }

    /**
     * The Kubernetes version of an upgrade that stopped part way: the one it recorded once it ran the upgrade script on
     * a node, else the one recorded for the nodes it upgraded; null if every node is at the version of the cluster,
     * which only changes once all are upgraded. Nodes upgraded manually are left out.
     */
    protected String getUnfinishedUpgradeVersion(KubernetesCluster kubernetesCluster, KubernetesSupportedVersion clusterVersion) {
        KubernetesClusterDetailsVO unfinished = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KubernetesClusterUpgradeWorker.UPGRADE_UNFINISHED_DETAIL);
        if (unfinished != null && StringUtils.isNotBlank(unfinished.getValue())) {
            return unfinished.getValue().trim();
        }
        return kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId()).stream()
                .filter(vmMap -> !vmMap.isManualUpgrade() && StringUtils.isNotBlank(vmMap.getNodeVersion())
                        && !KubernetesClusterUtil.isSameNodeVersion(vmMap.getNodeVersion(), clusterVersion.getSemanticVersion()))
                .map(vmMap -> vmMap.getNodeVersion().trim()).findFirst().orElse(null);
    }

    private void validateKubernetesClusterUpgradeParameters(UpgradeKubernetesClusterCmd cmd) {
        // Validate parameters
        ApiServiceConfiguration.validateEndpointUrl();

        final Long kubernetesClusterId = cmd.getId();
        final Long upgradeVersionId = cmd.getKubernetesVersionId();
        if (kubernetesClusterId == null || kubernetesClusterId < 1L) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        if (upgradeVersionId == null || upgradeVersionId < 1L) {
            throw new InvalidParameterValueException("Invalid Kubernetes version ID");
        }
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null || kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Upgrade kubernetes cluster is not supported for an externally managed cluster (%s)", kubernetesCluster.getName()));
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        boolean inAlert = KubernetesCluster.State.Alert.equals(kubernetesCluster.getState());
        if (!inAlert && !KubernetesCluster.State.Running.equals(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s is not in running state", kubernetesCluster.getName()));
        }
        final DataCenter zone = dataCenterDao.findById(kubernetesCluster.getZoneId());
        if (zone == null) {
            logAndThrow(Level.WARN, String.format("Unable to find zone for Kubernetes cluster : %s", kubernetesCluster.getName()));
        }
        KubernetesSupportedVersionVO upgradeVersion = kubernetesSupportedVersionDao.findById(upgradeVersionId);
        if (upgradeVersion == null || upgradeVersion.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes version ID");
        }
        if (!KubernetesSupportedVersion.State.Enabled.equals(upgradeVersion.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes version ID: %s for upgrade is in %s state", upgradeVersion.getUuid(), upgradeVersion.getState()));
        }
        if (inAlert) {
            if (!isRetryOfFailedUpgrade(kubernetesCluster, upgradeVersion)) {
                throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s is in Alert state. It can be upgraded in that state only " +
                        "to retry an upgrade that failed, to the same Kubernetes version as that upgrade", kubernetesCluster.getName()));
            }
            if (!isClusterVMsInDesiredState(kubernetesCluster, VirtualMachine.State.Running)) {
                throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s is in Alert state and not all of its VMs are running. " +
                        "Start them before retrying the upgrade", kubernetesCluster.getName()));
            }
        }
        KubernetesSupportedVersionVO clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (clusterVersion == null || clusterVersion.getRemoved() != null) {
            throw new InvalidParameterValueException(String.format("Invalid Kubernetes version associated with cluster : %s",
                    kubernetesCluster.getName()));
        }
        String unfinishedVersion = getUnfinishedUpgradeVersion(kubernetesCluster, clusterVersion);
        if (unfinishedVersion != null && !KubernetesClusterUtil.isSameNodeVersion(unfinishedVersion, upgradeVersion.getSemanticVersion())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s has nodes at Kubernetes version %s from an upgrade that did not finish. " +
                    "Upgrade it to that version to finish that upgrade first", kubernetesCluster.getName(), unfinishedVersion));
        }
        final ServiceOffering serviceOffering = serviceOfferingDao.findByIdIncludingRemoved(kubernetesCluster.getServiceOfferingId());
        if (serviceOffering == null) {
            throw new CloudRuntimeException(String.format("Invalid service offering associated with Kubernetes cluster : %s", kubernetesCluster.getName()));
        }
        if (serviceOffering.getCpu() < upgradeVersion.getMinimumCpu()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be upgraded with Kubernetes version : %s which needs minimum %d vCPUs while associated service offering : %s offers only %d vCPUs",
                    kubernetesCluster.getName(), upgradeVersion.getName(), upgradeVersion.getMinimumCpu(), serviceOffering.getName(), serviceOffering.getCpu()));
        }
        if (serviceOffering.getRamSize() < upgradeVersion.getMinimumRamSize()) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s cannot be upgraded with Kubernetes version : %s which needs minimum %d MB RAM while associated service offering : %s offers only %d MB RAM",
                    kubernetesCluster.getName(), upgradeVersion.getName(), upgradeVersion.getMinimumRamSize(), serviceOffering.getName(), serviceOffering.getRamSize()));
        }
        // Check upgradeVersion is either patch upgrade or immediate minor upgrade
        try {
            KubernetesVersionManagerImpl.canUpgradeKubernetesVersion(clusterVersion.getSemanticVersion(), upgradeVersion.getSemanticVersion());
        } catch (IllegalArgumentException e) {
            throw new InvalidParameterValueException(e.getMessage());
        }

        VMTemplateVO iso = templateDao.findById(upgradeVersion.getIsoId());
        if (iso == null) {
            throw new InvalidParameterValueException(String.format("Invalid ISO associated with version : %s",  upgradeVersion.getName()));
        }
        if (CollectionUtils.isEmpty(templateJoinDao.newTemplateView(iso, zone.getId(), true))) {
            throw new InvalidParameterValueException(String.format("ISO associated with version : %s is not in Ready state for datacenter : %s",  upgradeVersion.getName(), zone.getName()));
        }
    }

    /**
     * Moves the cluster on with the event. As in KubernetesClusterActionWorker.stateTransitTo, a cluster that is
     * Running or Stopped again is no longer in Alert because of a failed upgrade, so the detail recording that
     * upgrade is removed.
     */
    protected boolean stateTransitTo(long kubernetesClusterId, KubernetesCluster.Event e) {
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        try {
            boolean transited = _stateMachine.transitTo(kubernetesCluster, e, null, kubernetesClusterDao);
            if (transited && (KubernetesCluster.State.Running.equals(kubernetesCluster.getState()) ||
                    KubernetesCluster.State.Stopped.equals(kubernetesCluster.getState()))) {
                kubernetesClusterDetailsDao.removeDetail(kubernetesClusterId, KubernetesClusterUpgradeWorker.UPGRADE_VERSION_DETAIL);
            }
            return transited;
        } catch (NoTransitionException nte) {
            logger.warn("Failed to transition state of the Kubernetes cluster: {} in state {} on event {}", kubernetesCluster, kubernetesCluster.getState().toString(), e.toString(), nte);
            return false;
        }
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_CREATE,
            eventDescription = "creating Kubernetes cluster", create = true)
    public KubernetesCluster createUnmanagedKubernetesCluster(CreateKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }

        validateUnmanagedKubernetesClusterCreateParameters(cmd);

        final DataCenter zone = dataCenterDao.findById(cmd.getZoneId());
        final long controlNodeCount = cmd.getControlNodes();
        final long clusterSize = Objects.requireNonNullElse(cmd.getClusterSize(), 0L);
        final ServiceOffering serviceOffering = serviceOfferingDao.findById(cmd.getServiceOfferingId());
        Map<String, Long> nodeTypeOfferingMap = cmd.getServiceOfferingNodeTypeMap();
        final Account owner = accountService.getActiveAccountById(cmd.getEntityOwnerId());
        final KubernetesSupportedVersion clusterKubernetesVersion = kubernetesSupportedVersionDao.findById(cmd.getKubernetesVersionId());

        final Network network = networkDao.findById(cmd.getNetworkId());
        long cores = 0;
        long memory = 0;
        Long serviceOfferingId = null;
        if (serviceOffering != null) {
            serviceOfferingId = serviceOffering.getId();
            cores = serviceOffering.getCpu() * (controlNodeCount + clusterSize);
            memory = serviceOffering.getRamSize() * (controlNodeCount + clusterSize);
        }

        final Long finalServiceOfferingId = serviceOfferingId;
        final Long defaultNetworkId = network == null ? null : network.getId();
        final Long clusterKubernetesVersionId = clusterKubernetesVersion == null ? null : clusterKubernetesVersion.getId();
        final long finalCores = cores;
        final long finalMemory = memory;
        final KubernetesClusterVO cluster = Transaction.execute(new TransactionCallback<KubernetesClusterVO>() {
            @Override
            public KubernetesClusterVO doInTransaction(TransactionStatus status) {
                KubernetesClusterVO newCluster = new KubernetesClusterVO(cmd.getName(), cmd.getDisplayName(), zone.getId(), clusterKubernetesVersionId,
                        finalServiceOfferingId, null, defaultNetworkId, owner.getDomainId(),
                        owner.getAccountId(), controlNodeCount, clusterSize, KubernetesCluster.State.Running, cmd.getSSHKeyPairName(), finalCores, finalMemory,
                        cmd.getNodeRootDiskSize(), "", KubernetesCluster.ClusterType.ExternalManaged);
                kubernetesClusterDao.persist(newCluster);
                return newCluster;
            }
        });

        addKubernetesClusterDetails(cluster, network, cmd);

        if (logger.isInfoEnabled()) {
            logger.info(String.format("Kubernetes cluster with name: %s and ID: %s has been created", cluster.getName(), cluster.getUuid()));
        }
        CallContext.current().putContextParameter(KubernetesCluster.class, cluster.getUuid());
        return cluster;
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_CREATE,
            eventDescription = "creating Kubernetes cluster", create = true)
    public KubernetesCluster createManagedKubernetesCluster(CreateKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }

        validateManagedKubernetesClusterCreateParameters(cmd);

        final DataCenter zone = dataCenterDao.findById(cmd.getZoneId());
        final long controlNodeCount = cmd.getControlNodes();
        final long clusterSize = cmd.getClusterSize();
        final long etcdNodes = cmd.getEtcdNodes();
        final Map<String, Long> nodeTypeCount = Map.of(WORKER.name(), clusterSize,
                CONTROL.name(), controlNodeCount, ETCD.name(), etcdNodes);
        final Account owner = accountService.getActiveAccountById(cmd.getEntityOwnerId());
        final KubernetesSupportedVersion clusterKubernetesVersion = kubernetesSupportedVersionDao.findById(cmd.getKubernetesVersionId());
        final Hypervisor.HypervisorType hypervisor = cmd.getHypervisorType();
        final Long asNumber = cmd.getAsNumber();

        Map<String, Long> serviceOfferingNodeTypeMap = cmd.getServiceOfferingNodeTypeMap();
        Long defaultServiceOfferingId = cmd.getServiceOfferingId();
        String accountName = cmd.getAccountName();
        Long domainId = cmd.getDomainId();
        Long accountId = null;
        if (Objects.nonNull(accountName) && Objects.nonNull(domainId)) {
            Account account = accountDao.findActiveAccount(accountName, domainId);
            if (Objects.nonNull(account)) {
                accountId = account.getId();
            }
        }
        Hypervisor.HypervisorType hypervisorType = getHypervisorTypeAndValidateNodeDeployments(serviceOfferingNodeTypeMap, defaultServiceOfferingId, nodeTypeCount, zone, domainId, accountId, hypervisor);

        SecurityGroup securityGroup = null;
        if (zone.isSecurityGroupEnabled()) {
            securityGroup = getOrCreateSecurityGroupForAccount(owner);
        }

        Map<String, Long> templateNodeTypeMap = cmd.getTemplateNodeTypeMap();
        Map<String, List<Long>> affinityGroupNodeTypeMap = cmd.getAffinityGroupNodeTypeMap();
        final VMTemplateVO finalTemplate = getKubernetesServiceTemplate(zone, hypervisorType, templateNodeTypeMap, DEFAULT, clusterKubernetesVersion);
        final VMTemplateVO controlNodeTemplate = getKubernetesServiceTemplate(zone, hypervisorType, templateNodeTypeMap, CONTROL, clusterKubernetesVersion);
        final VMTemplateVO workerNodeTemplate = getKubernetesServiceTemplate(zone, hypervisorType, templateNodeTypeMap, WORKER, clusterKubernetesVersion);
        final VMTemplateVO etcdNodeTemplate = getKubernetesServiceTemplate(zone, hypervisorType, templateNodeTypeMap, ETCD, clusterKubernetesVersion);
        final Network defaultNetwork = getKubernetesClusterNetworkIfMissing(cmd.getName(), zone, owner, (int)controlNodeCount, (int)clusterSize, cmd.getExternalLoadBalancerIpAddress(), cmd.getNetworkId(), asNumber);

        final SecurityGroup finalSecurityGroup = securityGroup;
        final KubernetesClusterVO cluster = Transaction.execute(new TransactionCallback<KubernetesClusterVO>() {
            @Override
            public KubernetesClusterVO doInTransaction(TransactionStatus status) {
                Pair<Long, Long> capacityPair = calculateClusterCapacity(serviceOfferingNodeTypeMap, nodeTypeCount, defaultServiceOfferingId);
                final long cores = capacityPair.first();
                final long memory = capacityPair.second();

                KubernetesClusterVO newCluster = new KubernetesClusterVO(cmd.getName(), cmd.getDisplayName(), zone.getId(), clusterKubernetesVersion.getId(),
                        defaultServiceOfferingId, Objects.nonNull(finalTemplate) ? finalTemplate.getId() : null,
                        defaultNetwork.getId(), owner.getDomainId(), owner.getAccountId(), controlNodeCount, clusterSize,
                        KubernetesCluster.State.Created, cmd.getSSHKeyPairName(), cores, memory,
                        cmd.getNodeRootDiskSize(), "", KubernetesCluster.ClusterType.CloudManaged);
                newCluster.setCniConfigId(cmd.getCniConfigId());
                String cniConfigDetails = null;
                if (MapUtils.isNotEmpty(cmd.getCniConfigDetails())) {
                    cniConfigDetails = cmd.getCniConfigDetails().toString();
                }
                newCluster.setCniConfigDetails(cniConfigDetails);
                if (serviceOfferingNodeTypeMap.containsKey(WORKER.name())) {
                    newCluster.setWorkerNodeServiceOfferingId(serviceOfferingNodeTypeMap.get(WORKER.name()));
                }
                if (serviceOfferingNodeTypeMap.containsKey(CONTROL.name())) {
                    newCluster.setControlNodeServiceOfferingId(serviceOfferingNodeTypeMap.get(CONTROL.name()));
                }
                if (etcdNodes > 0) {
                    newCluster.setEtcdNodeTemplateId(etcdNodeTemplate.getId());
                    newCluster.setEtcdNodeCount(etcdNodes);
                    if (serviceOfferingNodeTypeMap.containsKey(ETCD.name())) {
                        newCluster.setEtcdNodeServiceOfferingId(serviceOfferingNodeTypeMap.get(ETCD.name()));
                    }
                }
                newCluster.setWorkerNodeTemplateId(workerNodeTemplate.getId());
                newCluster.setControlNodeTemplateId(controlNodeTemplate.getId());
                if (zone.isSecurityGroupEnabled()) {
                    newCluster.setSecurityGroupId(finalSecurityGroup.getId());
                }
                newCluster.setCsiEnabled(cmd.getEnableCsi());
                // born with what the node-type-settings migration gives the clusters of an older version
                copyServiceOfferingToNodeTypes(newCluster);
                kubernetesClusterDao.persist(newCluster);
                if (hasNodeTypeServiceOfferings(newCluster)) {
                    markMigrationApplied(newCluster.getId(), NodeTypeSettingsMigration.ID);
                }
                // nodes join with a token created for them
                markMigrationApplied(newCluster.getId(), DeleteForeverJoinTokenMigration.ID);
                // given a key pair of its own when it starts
                markMigrationApplied(newCluster.getId(), OwnApiKeyPairMigration.ID);
                persistAffinityGroupMappings(newCluster.getId(),
                        addDefaultAntiAffinityGroups(newCluster, owner, nodeTypeCount, affinityGroupNodeTypeMap));
                addKubernetesClusterDetails(newCluster, defaultNetwork, cmd);
                return newCluster;
            }
        });

        if (logger.isInfoEnabled()) {
            logger.info("Kubernetes cluster {} has been created", cluster);
        }
        CallContext.current().putContextParameter(KubernetesCluster.class, cluster.getUuid());
        return cluster;
    }

    protected Pair<Long, Long> calculateClusterCapacity(Map<String, Long> map, Map<String, Long> nodeTypeCount, Long defaultServiceOfferingId) {
        long cores = 0L;
        long memory = 0L;
        for (String key : CLUSTER_NODES_TYPES_LIST) {
            if (nodeTypeCount.getOrDefault(key, 0L) == 0) {
                continue;
            }
            Long serviceOfferingId = map.getOrDefault(key, defaultServiceOfferingId);
            ServiceOffering serviceOffering = serviceOfferingDao.findById(serviceOfferingId);
            Long nodes = nodeTypeCount.get(key);
            cores = cores + (serviceOffering.getCpu() * nodes);
            memory = memory + (serviceOffering.getRamSize() * nodes);
        }
        return new Pair<>(cores, memory);
    }

    protected Hypervisor.HypervisorType getHypervisorTypeAndValidateNodeDeployments(Map<String, Long> serviceOfferingNodeTypeMap,
                                                                                    Long defaultServiceOfferingId,
                                                                                    Map<String, Long> nodeTypeCount,
                                                                                    DataCenter zone, Long domainId, Long accountId,
                                                                                    Hypervisor.HypervisorType hypervisorType) {
        Hypervisor.HypervisorType deploymentHypervisor = null;
        for (String nodeType : CLUSTER_NODES_TYPES_LIST) {
            if (!nodeTypeCount.containsKey(nodeType)) {
                continue;
            }
            Long serviceOfferingId = serviceOfferingNodeTypeMap.getOrDefault(nodeType, defaultServiceOfferingId);
            ServiceOffering serviceOffering = serviceOfferingDao.findById(serviceOfferingId);
            Long nodes = nodeTypeCount.getOrDefault(nodeType, defaultServiceOfferingId);
            try {
                if (nodeType.equalsIgnoreCase(ETCD.name()) &&
                        (!serviceOfferingNodeTypeMap.containsKey(ETCD.name()) || nodes == 0)) {
                    continue;
                }
                DeployDestination deployDestination = plan(nodes, zone, serviceOffering, domainId, accountId, hypervisorType);
                if (deployDestination.getCluster() == null) {
                    logAndThrow(Level.ERROR, String.format("Creating Kubernetes cluster failed due to error while finding suitable deployment plan for cluster in zone : %s", zone.getName()));
                }
                if (deploymentHypervisor == null) {
                    deploymentHypervisor = deployDestination.getCluster().getHypervisorType();
                    if (hypervisorType != deploymentHypervisor) {
                        String msg = String.format("The hypervisor type planned for the CKS cluster deployment %s is different " +
                                "from the selected hypervisor %s", deployDestination.getCluster().getHypervisorType(), hypervisorType);
                        logger.warn(msg);
                    }
                }
            } catch (InsufficientCapacityException e) {
                logAndThrow(Level.ERROR, String.format("Creating Kubernetes cluster failed due to insufficient capacity for %d nodes cluster in zone : %s with service offering : %s", nodes, zone.getName(), serviceOffering.getName()));
            }
        }
        return deploymentHypervisor;
    }

    private SecurityGroup getOrCreateSecurityGroupForAccount(Account owner) {
        String securityGroupName = String.format("%s-%s", KubernetesClusterActionWorker.CKS_CLUSTER_SECURITY_GROUP_NAME, owner.getUuid());
        String securityGroupDesc = String.format("%s and account %s", KubernetesClusterActionWorker.CKS_SECURITY_GROUP_DESCRIPTION, owner.getName());
        SecurityGroup securityGroup = securityGroupManager.getSecurityGroup(securityGroupName, owner.getId());
        if (securityGroup == null) {
            securityGroup = securityGroupManager.createSecurityGroup(securityGroupName, securityGroupDesc, owner.getDomainId(), owner.getId(), owner.getAccountName());
            if (securityGroup == null) {
                throw new CloudRuntimeException(String.format("Failed to create security group: %s", KubernetesClusterActionWorker.CKS_CLUSTER_SECURITY_GROUP_NAME));
            }
            List<String> cidrList = new ArrayList<>();
            cidrList.add(NetUtils.ALL_IP4_CIDRS);
            securityGroupService.authorizeSecurityGroupRule(securityGroup.getId(), NetUtils.TCP_PROTO,
                    KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_SSH_PORT_SG, KubernetesClusterActionWorker.CLUSTER_NODES_DEFAULT_SSH_PORT_SG,
                    null, null, cidrList, null, SecurityRule.SecurityRuleType.IngressRule);
            securityGroupService.authorizeSecurityGroupRule(securityGroup.getId(), NetUtils.TCP_PROTO,
                    KubernetesClusterActionWorker.CLUSTER_API_PORT, KubernetesClusterActionWorker.CLUSTER_API_PORT,
                    null, null, cidrList, null, SecurityRule.SecurityRuleType.IngressRule);
            securityGroupService.authorizeSecurityGroupRule(securityGroup.getId(), NetUtils.ALL_PROTO,
                    null, null, null, null, cidrList, null, SecurityRule.SecurityRuleType.EgressRule);
        }
        return securityGroup;
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_CREATE,
            eventDescription = "creating Kubernetes cluster", async = true)
    public void startKubernetesCluster(CreateKubernetesClusterCmd cmd) throws CloudRuntimeException, ManagementServerException, ResourceUnavailableException, InsufficientCapacityException {
        final Long id = cmd.getEntityId();
        if (KubernetesCluster.ClusterType.valueOf(cmd.getClusterType()) != KubernetesCluster.ClusterType.CloudManaged) {
            return;
        }
        final KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(id);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Failed to find Kubernetes cluster with given ID");
        }
        Account account = accountService.getAccount(kubernetesCluster.getAccountId());
        if (!startKubernetesCluster(kubernetesCluster.getId(), kubernetesCluster.getDomainId(), account.getAccountName(), cmd.getAsNumber(), true)) {
            throw new CloudRuntimeException(String.format("Failed to start created Kubernetes cluster: %s",
                    kubernetesCluster.getName()));
        }
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_START,
            eventDescription = "starting Kubernetes cluster", async = true)
    public void startKubernetesCluster(StartKubernetesClusterCmd cmd) throws CloudRuntimeException, ManagementServerException, ResourceUnavailableException, InsufficientCapacityException {
        final Long id = cmd.getId();
        if (id == null || id < 1L) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID provided");
        }
        final KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(id);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Given Kubernetes cluster was not found");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Start kubernetes cluster is not supported for " +
                    "an externally managed cluster (%s)", kubernetesCluster.getName()));
        }
        Account account = accountService.getAccount(kubernetesCluster.getAccountId());
        if (!startKubernetesCluster(kubernetesCluster.getId(), kubernetesCluster.getDomainId(), account.getAccountName(), null, false)) {
            throw new CloudRuntimeException(String.format("Failed to start Kubernetes cluster: %s",
                    kubernetesCluster.getName()));
        }
    }

    /**
     * Start operation can be performed at two different life stages of Kubernetes cluster. First when a freshly created cluster
     * in which case there are no resources provisioned for the Kubernetes cluster. So during start all the resources
     * are provisioned from scratch. Second kind of start, happens on  Stopped Kubernetes cluster, in which all resources
     * are provisioned (like volumes, nics, networks etc). It just that VM's are not in running state. So just
     * start the VM's (which can possibly implicitly start the network also).
     *
     * @param kubernetesClusterId
     * @param domainId
     * @param accountName
     * @param onCreate
     * @return
     * @throws CloudRuntimeException
     */
    @Override
    public boolean startKubernetesCluster(long kubernetesClusterId, Long domainId, String accountName, Long asNumber, boolean onCreate)
            throws CloudRuntimeException, ManagementServerException, ResourceUnavailableException, InsufficientCapacityException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        final KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Failed to find Kubernetes cluster with given ID");
        }
        if (kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s is already deleted",
                    kubernetesCluster.getName()));
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (kubernetesCluster.getState().equals(KubernetesCluster.State.Running)) {
            if (logger.isDebugEnabled()) {
                logger.debug("Kubernetes cluster {} is in running state", kubernetesCluster);
            }
            return true;
        }
        if (kubernetesCluster.getState().equals(KubernetesCluster.State.Starting)) {
            if (logger.isDebugEnabled())
                logger.debug("Kubernetes cluster {} is already in starting state", kubernetesCluster);
            return true;
        }
        if (KubernetesCluster.State.RotatingCertificates.equals(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is renewing its certificates", kubernetesCluster.getName()));
        }
        final DataCenter zone = dataCenterDao.findById(kubernetesCluster.getZoneId());
        if (zone == null) {
            logAndThrow(Level.WARN, String.format("Unable to find zone for Kubernetes cluster %s", kubernetesCluster));
        }
        Long accountId = null;
        if (Objects.nonNull(accountName) && Objects.nonNull(domainId)) {
            Account account = accountDao.findActiveAccount(accountName, domainId);
            if (Objects.nonNull(account)) {
                accountId = account.getId();
            }
        }
        KubernetesClusterStartWorker startWorker =
            new KubernetesClusterStartWorker(kubernetesCluster, this);
        startWorker = ComponentContext.inject(startWorker);
        if (onCreate) {
            // Start for Kubernetes cluster in 'Created' state
            startWorker.setKeys(createKubernetesClusterKeys(kubernetesCluster));
            return startWorker.startKubernetesClusterOnCreate(domainId, accountId, asNumber);
        } else {
            // Start for Kubernetes cluster in 'Stopped' state. Resources are already provisioned, just need to be started
            return startWorker.startStoppedKubernetesCluster(domainId, accountId);
        }
    }

    /**
     * Returns the user of the service account that the cluster's key pairs belong to, creating it if needed. A
     * project's service account has a single user of the same name. An account whose name starts as the project
     * service accounts' do is not one.
     */
    protected long getServiceUserId(Account serviceAccount, boolean project) {
        String username = project ? serviceAccount.getAccountName() : serviceAccount.getAccountName() + "-" + KUBEADMIN_ACCOUNT_NAME;
        UserAccount kubeadmin = accountService.getActiveUserAccount(username, serviceAccount.getDomainId());
        if (kubeadmin == null) {
            return userDao.persist(new UserVO(serviceAccount.getAccountId(), username, UUID.randomUUID().toString(), serviceAccount.getAccountName(),
                    KUBEADMIN_ACCOUNT_NAME, "kubeadmin", null, UUID.randomUUID().toString(), User.Source.UNKNOWN)).getId();
        }
        if (kubeadmin.getAccountId() != serviceAccount.getId()) {
            throw new CloudRuntimeException(String.format("User %s of the Kubernetes service account %s belongs to another account",
                    username, serviceAccount.getAccountName()));
        }
        return kubeadmin.getId();
    }

    /**
     * Creates an API key pair for the cluster's service user. Its rules allow only the APIs that the CloudStack
     * components in the cluster call, and that the service account's role grants.
     */
    protected ApiKeyPair createKubernetesClusterKeyPair(KubernetesCluster kubernetesCluster) {
        Account owner = accountService.getActiveAccountById(kubernetesCluster.getAccountId());
        if (owner == null) {
            owner = CallContext.current().getCallingAccount();
        }
        boolean project = owner.getType() == Account.Type.PROJECT;
        Account serviceAccount = project ? getProjectKubernetesAccount(owner) : owner;
        Map<String, Map<String, String>> rules = new HashMap<>();
        for (String api : getKeyPairAllowedApis(kubernetesCluster, serviceAccount)) {
            rules.put(String.valueOf(rules.size()), new HashMap<>(Map.of(ApiConstants.RULE, api,
                    ApiConstants.PERMISSION, RolePermissionEntity.Permission.ALLOW.toString())));
        }
        RegisterUserKeysCmd cmd = new RegisterUserKeysCmd();
        cmd.roleService = roleService;
        cmd.setUserId(getServiceUserId(serviceAccount, project));
        cmd.setName(getKeyPairName(kubernetesCluster));
        cmd.setDescription(String.format("CloudStack components of Kubernetes cluster %s", kubernetesCluster.getName()));
        cmd.setRules(rules);
        CallContext.register(User.UID_SYSTEM, Account.ACCOUNT_ID_SYSTEM);
        try {
            return accountService.createApiKeyAndSecretKey(cmd);
        } finally {
            CallContext.unregister();
        }
    }

    /**
     * Returns the APIs the cluster's key pair allows: those its components call that the service account's role
     * allows. None is refused, as a key pair without rules has every permission of its account.
     */
    protected List<String> getKeyPairAllowedApis(KubernetesCluster kubernetesCluster, Account serviceAccount) {
        List<Class<?>> apis = new ArrayList<>(CLUSTER_KEY_PAIR_ALLOWED_APIS);
        if (kubernetesCluster.isCsiEnabled()) {
            apis.addAll(CSI_KEY_PAIR_ALLOWED_APIS);
        }
        Map<String, RolePermissionEntity> rolePermissions = roleService.getRoleRulesAndPermissions(
                roleService.findAllRolePermissionsEntityBy(serviceAccount.getRoleId(), true));
        List<String> allowed = new ArrayList<>();
        List<String> notGranted = new ArrayList<>();
        for (Class<?> api : apis) {
            String apiName = BaseCmd.getCommandNameByClass(api);
            RolePermissionEntity permission = rolePermissions.get(apiName);
            if (permission != null && permission.getPermission() == RolePermissionEntity.Permission.ALLOW) {
                allowed.add(apiName);
            } else {
                notGranted.add(apiName);
            }
        }
        if (!notGranted.isEmpty()) {
            logger.warn("The role of {} does not allow {}, so the API key pair of Kubernetes cluster {} does not allow them either",
                    serviceAccount, notGranted, kubernetesCluster);
        }
        if (allowed.isEmpty()) {
            throw new CloudRuntimeException(String.format("The role of %s allows none of the APIs needed by Kubernetes cluster %s",
                    serviceAccount, kubernetesCluster.getName()));
        }
        return allowed;
    }

    private static String getKeyPairName(KubernetesCluster kubernetesCluster) {
        return String.format("cks-%s", kubernetesCluster.getUuid());
    }

    /**
     * Returns the keys of the cluster's key pair, creating the key pair if the cluster has none. An earlier start of
     * the cluster may have failed after creating it.
     */
    protected String[] createKubernetesClusterKeys(KubernetesCluster kubernetesCluster) {
        ApiKeyPair keyPair = getKubernetesClusterKeyPair(kubernetesCluster);
        if (keyPair != null) {
            return toKeys(keyPair);
        }
        keyPair = createKubernetesClusterKeyPair(kubernetesCluster);
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KEY_PAIR_ID_DETAIL, String.valueOf(keyPair.getId()), false);
        return toKeys(keyPair);
    }

    private static String[] toKeys(ApiKeyPair keyPair) {
        return new String[]{keyPair.getApiKey(), keyPair.getSecretKey()};
    }

    public ApiKeyPair getKubernetesClusterKeyPair(KubernetesCluster kubernetesCluster) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KEY_PAIR_ID_DETAIL);
        return detail == null ? null : accountService.getKeyPairById(Long.parseLong(detail.getValue()));
    }

    /**
     * Returns null for a cluster created before clusters had key pairs of their own: its cloudstack-secret
     * holds the key pair it shares with the other clusters of its account until it is rotated.
     */
    private String[] getKubernetesClusterKeys(KubernetesCluster kubernetesCluster) {
        ApiKeyPair keyPair = getKubernetesClusterKeyPair(kubernetesCluster);
        return keyPair == null ? null : toKeys(keyPair);
    }

    /**
     * Deletes the key pairs of the cluster other than keep, found by name, as a rotation that did not complete
     * leaves the key pairs that may still be in use. A key pair shared with other clusters stays.
     */
    public void deleteKubernetesClusterKeyPairs(KubernetesCluster kubernetesCluster, ApiKeyPair keep) {
        for (ApiKeyPairVO keyPair : apiKeyPairDao.listByName(getKeyPairName(kubernetesCluster))) {
            if (keep == null || keyPair.getId() != keep.getId()) {
                accountService.deleteApiKey(keyPair);
            }
        }
    }

    /**
     * Gives the cluster a new key pair. The current key pairs stay until a rotation completes or the cluster is
     * deleted. A new key pair that the cluster failed to store stays too, as the script may have stored it before it
     * failed.
     */
    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_KEYS_ROTATE,
            eventDescription = "rotating Kubernetes cluster API keys", async = true)
    public void rotateKubernetesClusterKeys(RotateKubernetesClusterKeysCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(cmd.getId());
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Failed to find Kubernetes cluster with given ID");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Rotating API keys is not supported for an externally managed cluster (%s)",
                    kubernetesCluster.getName()));
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (kubernetesCluster.getState() != KubernetesCluster.State.Running) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is %s, its API keys can be rotated only while it is Running",
                    kubernetesCluster.getName(), kubernetesCluster.getState()));
        }
        rotateKubernetesClusterKeys(kubernetesCluster);
    }

    /**
     * Gives the cluster a new key pair of its own, as rotateKubernetesClusterKeys does, without checking whether it
     * may. Once rotated, it no longer uses the key pair older versions shared between the clusters of its account.
     */
    public void rotateKubernetesClusterKeys(KubernetesCluster kubernetesCluster) {
        // the API and a rollout of migrations both rotate; two at once would each delete the other's new key pair
        GlobalLock lock = GlobalLock.getInternLock(KEY_ROTATION_LOCK + kubernetesCluster.getId());
        try {
            if (!lock.lock(KEY_ROTATION_LOCK_TIMEOUT)) {
                throw new CloudRuntimeException(String.format("The API keys of Kubernetes cluster %s are being rotated already, try again once " +
                        "that has finished", kubernetesCluster.getName()));
            }
            try {
                // which shared key pair the cluster leaves, read before the secret holds the new one
                String legacyApiKeyHash = recordLegacyApiKeyHash(kubernetesCluster);
                ApiKeyPair newKeyPair = createKubernetesClusterKeyPair(kubernetesCluster);
                refuseNewKeyPairOfClusterBeingDeleted(kubernetesCluster, newKeyPair);
                String output = updateCloudStackSecret(kubernetesCluster, newKeyPair);
                if (output == null) {
                    throw new CloudRuntimeException(String.format("Failed to store the new API keys in Kubernetes cluster %s, its current keys " +
                            "are kept; rotate them again", kubernetesCluster.getName()));
                }
                kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KEY_PAIR_ID_DETAIL, String.valueOf(newKeyPair.getId()), false);
                if (!output.contains(KubernetesClusterActionWorker.COMPONENTS_RESTARTED)) {
                    throw new CloudRuntimeException(String.format("Kubernetes cluster %s has its new API keys, but not every CloudStack component " +
                            "in it restarted, so its previous keys are kept: %s", kubernetesCluster.getName(), output));
                }
                // every component runs on the new key pair: off the shared one, whatever the clean-up below does
                markMigrationApplied(kubernetesCluster.getId(), OwnApiKeyPairMigration.ID);
                retireSharedKeyPairs(kubernetesCluster.getAccountId(), legacyApiKeyHash);
                deleteKubernetesClusterKeyPairs(kubernetesCluster, newKeyPair);
            } finally {
                lock.unlock();
            }
        } finally {
            lock.releaseRef();
        }
    }

    /**
     * The SHA-256 of the API key the cluster's cloudstack-secret held before the cluster had a key pair of its own,
     * as recorded, or read and recorded if read is set and no key pair of its own was ever made for it (until then,
     * nothing but a rotation changes the secret); null if unknown. The read takes the cluster's rotation lock, so that
     * it never sees a key a rotation is storing; a rotation of the cluster holds it already.
     */
    public String getLegacyApiKeyHash(KubernetesCluster cluster, boolean read) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(cluster.getId(), LEGACY_API_KEY_HASH_DETAIL);
        if (detail != null || !read) {
            return detail == null ? null : detail.getValue();
        }
        // off the shared key pair already: nothing to read, and no lock to take
        if (kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(cluster.getId(), OwnApiKeyPairMigration.ID) != null) {
            return null;
        }
        GlobalLock lock = GlobalLock.getInternLock(KEY_ROTATION_LOCK + cluster.getId());
        try {
            if (!lock.lock(KEY_ROTATION_LOCK_TIMEOUT)) {
                return null;
            }
            try {
                return recordLegacyApiKeyHash(cluster);
            } finally {
                lock.unlock();
            }
        } finally {
            lock.releaseRef();
        }
    }

    /**
     * Deletes the new key pair and fails the rotation if the cluster is being deleted. A deletion of the cluster
     * deletes its key pairs once it is Destroyed, so one that started before the new key pair was created may have
     * missed it.
     */
    private void refuseNewKeyPairOfClusterBeingDeleted(KubernetesCluster kubernetesCluster, ApiKeyPair newKeyPair) {
        KubernetesClusterVO current = kubernetesClusterDao.findById(kubernetesCluster.getId());
        if (current != null && current.getState() != KubernetesCluster.State.Destroying && current.getState() != KubernetesCluster.State.Destroyed) {
            return;
        }
        try {
            accountService.deleteApiKey(newKeyPair);
        } catch (RuntimeException e) {
            logger.warn("Failed to delete the new API key pair {} of Kubernetes cluster {}, delete it with deleteUserKeys",
                    newKeyPair.getUuid(), kubernetesCluster, e);
        }
        throw new CloudRuntimeException(String.format("Kubernetes cluster %s is being deleted", kubernetesCluster.getName()));
    }

    /** As getLegacyApiKeyHash, for a caller that holds the cluster's rotation lock */
    protected String recordLegacyApiKeyHash(KubernetesCluster cluster) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(cluster.getId(), LEGACY_API_KEY_HASH_DETAIL);
        if (detail != null) {
            return detail.getValue();
        }
        if (hasHadKeyPair(cluster)) {
            return null;
        }
        String hash = readCloudStackSecretApiKeyHash(cluster);
        if (hash != null) {
            kubernetesClusterDetailsDao.addDetail(cluster.getId(), LEGACY_API_KEY_HASH_DETAIL, hash, false);
        }
        return hash;
    }

    /** Whether a key pair of its own was made for the cluster: a rotation that failed may have stored it without recording it */
    private boolean hasHadKeyPair(KubernetesCluster cluster) {
        return kubernetesClusterDetailsDao.findDetail(cluster.getId(), KEY_PAIR_ID_DETAIL) != null
                || !apiKeyPairDao.listByName(getKeyPairName(cluster)).isEmpty();
    }

    protected String readCloudStackSecretApiKeyHash(KubernetesCluster cluster) {
        KubernetesClusterActionWorker worker = ComponentContext.inject(new KubernetesClusterActionWorker(cluster, this));
        return worker.getCloudStackSecretApiKeyHash();
    }

    /**
     * Deletes the key pairs that older versions shared between clusters once no cluster may still use them: that of
     * the account, and, given the hash of the API key a cluster held, that of the account of the Kubernetes service
     * user whose key pair it is, as a project cluster may hold that of the account that created it. A cluster uses none once it has
     * migration own-api-key-pair, which it gets with a key pair of its own. Each caller records its cluster before it
     * looks, so that of two clusters moved at the same time the last sees the other. The clusters are moved whether
     * or not a key pair is deleted, so a failure is only logged.
     */
    public void retireSharedKeyPairs(long accountId, String legacyApiKeyHash) {
        Set<Long> accountIds = new LinkedHashSet<>();
        accountIds.add(accountId);
        if (legacyApiKeyHash != null) {
            try {
                for (UserVO user : userDao.findUsersLike("-" + KUBEADMIN_ACCOUNT_NAME)) {
                    if (!user.getUsername().endsWith("-" + KUBEADMIN_ACCOUNT_NAME)) {
                        continue;
                    }
                    for (String name : List.of(UPGRADED_KEY_PAIR_NAME, String.valueOf(user.getId()))) {
                        apiKeyPairDao.listByUserIdAndName(user.getId(), name).stream()
                                .filter(keyPair -> legacyApiKeyHash.equals(DigestUtils.sha256Hex(keyPair.getApiKey())))
                                .forEach(keyPair -> accountIds.add(keyPair.getAccountId()));
                    }
                }
            } catch (RuntimeException e) {
                logger.warn("Failed to look for the API key pair held by a Kubernetes cluster of account {}", accountId, e);
            }
        }
        accountIds.forEach(this::retireSharedKeyPairs);
    }

    private void retireSharedKeyPairs(long accountId) {
        List<ApiKeyPairVO> shared;
        try {
            shared = listUnusedSharedKeyPairs(accountId);
        } catch (RuntimeException e) {
            logger.warn("Failed to look for the API key pair shared by the Kubernetes clusters of account {}", accountId, e);
            return;
        }
        for (ApiKeyPairVO keyPair : shared) {
            logger.info("Deleting API key pair {} ({}) of the Kubernetes service user of account {}, as no Kubernetes cluster uses it any more",
                    keyPair.getUuid(), keyPair.getName(), accountId);
            try {
                accountService.deleteApiKey(keyPair);
            } catch (RuntimeException e) {
                logger.warn("Failed to delete API key pair {} of the Kubernetes service user of account {}, delete it with deleteUserKeys",
                        keyPair.getUuid(), accountId, e);
            }
        }
    }

    /**
     * The shared key pair, once no cluster may use it: that of the service user which older versions created, named
     * "Active key pair" by the upgrade that moved the users' keys into key pairs, or after the user's ID, and without
     * rules of its own. Besides the account's clusters, any project cluster, or cluster of a removed account, may use
     * it: versions before 4.19.3 gave project clusters the service user of the account that created them, which may
     * since have left the project, and older versions gave the clusters of a removed account that of the caller. Of
     * those, a cluster whose secret is known to hold another key does not; one that is not known is read if Running.
     */
    protected List<ApiKeyPairVO> listUnusedSharedKeyPairs(long accountId) {
        Account owner = accountService.getActiveAccountById(accountId);
        Long userId = owner == null ? null : findServiceUserId(owner);
        if (userId == null) {
            return List.of();
        }
        List<ApiKeyPairVO> shared = new ArrayList<>();
        for (String name : List.of(UPGRADED_KEY_PAIR_NAME, String.valueOf(userId))) {
            apiKeyPairDao.listByUserIdAndName(userId, name).stream()
                    .filter(keyPair -> accountService.getAllExplicitKeyPairPermissions(keyPair.getId()).isEmpty()).forEach(shared::add);
        }
        if (shared.isEmpty()) {
            return shared;
        }
        boolean project = owner.getType() == Account.Type.PROJECT;
        List<KubernetesClusterVO> mayUse = kubernetesClusterDao.listAll().stream()
                .filter(cluster -> KubernetesCluster.ClusterType.CloudManaged.equals(cluster.getClusterType()))
                .filter(cluster -> kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(cluster.getId(), OwnApiKeyPairMigration.ID) == null)
                .filter(cluster -> cluster.getAccountId() == accountId || (!project && mayUseAnotherAccountsKeyPair(cluster)))
                .collect(Collectors.toList());
        Set<String> sharedHashes = shared.stream().map(keyPair -> DigestUtils.sha256Hex(keyPair.getApiKey())).collect(Collectors.toSet());
        // the recorded hashes first, as reading one takes SSH
        List<KubernetesClusterVO> unknown = new ArrayList<>();
        for (KubernetesClusterVO cluster : mayUse) {
            String hash = getLegacyApiKeyHash(cluster, false);
            if (hash == null) {
                unknown.add(cluster);
            } else if (sharedHashes.contains(hash)) {
                return keepSharedKeyPairs(accountId, cluster);
            }
        }
        for (KubernetesClusterVO cluster : unknown) {
            String hash = KubernetesCluster.State.Running.equals(cluster.getState()) ? getLegacyApiKeyHash(cluster, true) : null;
            if (hash == null || sharedHashes.contains(hash)) {
                return keepSharedKeyPairs(accountId, cluster);
            }
        }
        return shared;
    }

    private List<ApiKeyPairVO> keepSharedKeyPairs(long accountId, KubernetesCluster using) {
        logger.info("Keeping the API key pair shared by the Kubernetes clusters of account {}, as Kubernetes cluster {} without migration {} may still use it",
                accountId, using, OwnApiKeyPairMigration.ID);
        return List.of();
    }

    private boolean mayUseAnotherAccountsKeyPair(KubernetesCluster cluster) {
        Account account = accountDao.findByIdIncludingRemoved(cluster.getAccountId());
        return account == null || account.getRemoved() != null || account.getType() == Account.Type.PROJECT;
    }

    /**
     * The Kubernetes service user of the account, without creating it or its project service account: a user of the
     * service account named as getServiceUserId names it, or null if there is none
     */
    protected Long findServiceUserId(Account owner) {
        boolean project = owner.getType() == Account.Type.PROJECT;
        Account serviceAccount = project ? getProjectKubernetesAccount(owner, false) : owner;
        if (serviceAccount == null) {
            return null;
        }
        // an account of a person whose name starts as the project service accounts' do is not one
        String username = project ? serviceAccount.getAccountName() : serviceAccount.getAccountName() + "-" + KUBEADMIN_ACCOUNT_NAME;
        UserAccount user = accountService.getActiveUserAccount(username, serviceAccount.getDomainId());
        return user == null || user.getAccountId() != serviceAccount.getId() ? null : user.getId();
    }

    protected String updateCloudStackSecret(KubernetesCluster kubernetesCluster, ApiKeyPair keyPair) {
        KubernetesClusterActionWorker worker = ComponentContext.inject(new KubernetesClusterActionWorker(kubernetesCluster, this));
        return worker.updateCloudStackSecret(toKeys(keyPair));
    }

    protected Role createProjectKubernetesAccountRole() {
        Role role = roleService.createRole(PROJECT_KUBEADMIN_ACCOUNT_ROLE_NAME, RoleType.User,
                PROJECT_KUBEADMIN_ACCOUNT_ROLE_NAME, false);
        for (Class<?> allowedApi : PROJECT_KUBERNETES_ACCOUNT_ROLE_ALLOWED_APIS) {
            createAllowedApiPermission(role, BaseCmd.getCommandNameByClass(allowedApi));
        }
        roleService.createRolePermission(role, new Rule("*"), RolePermissionEntity.Permission.DENY,
                "Deny all");
        logger.debug(String.format("Created default role for Kubernetes service account in projects: %s", role));
        return role;
    }

    private RolePermission createAllowedApiPermission(Role role, String apiName) {
        return roleService.createRolePermission(role, new Rule(apiName), RolePermissionEntity.Permission.ALLOW,
                String.format("Allow %s", apiName));
    }

    public Role getProjectKubernetesAccountRole() {
        List<Role> roles = roleService.findRolesByName(PROJECT_KUBEADMIN_ACCOUNT_ROLE_NAME);
        if (CollectionUtils.isNotEmpty(roles)) {
            Role role = roles.get(0);
            logger.debug(String.format("Found default role for Kubernetes service account in projects: %s", role));
            return role;
        }
        return createProjectKubernetesAccountRole();
    }

    /**
     * Adds the allowed APIs that a role created by an older version lacks, in front of its "*" rule.
     * Rules already present, whatever their permission, are left alone, so an explicit DENY keeps an API out.
     */
    protected void addMissingProjectKubernetesAccountRolePermissions(Role role) {
        if (role == null || !roleService.isEnabled()) {
            return;
        }
        if (!PROJECT_KUBEADMIN_ACCOUNT_ROLE_NAME.equals(role.getDescription())) {
            logger.warn("Not adding missing APIs to role {}: its description is not \"{}\", as the Kubernetes service sets it",
                    role, PROJECT_KUBEADMIN_ACCOUNT_ROLE_NAME);
            return;
        }
        List<RolePermission> permissions = roleService.findAllPermissionsBy(role.getId());
        Set<String> existingRules = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        permissions.forEach(p -> existingRules.add(p.getRule().toString()));
        List<RolePermission> added = new ArrayList<>();
        for (Class<?> allowedApi : PROJECT_KUBERNETES_ACCOUNT_ROLE_ALLOWED_APIS) {
            final String apiName = BaseCmd.getCommandNameByClass(allowedApi);
            if (existingRules.add(apiName)) {
                added.add(createAllowedApiPermission(role, apiName));
            }
        }
        if (added.isEmpty()) {
            return;
        }
        List<RolePermission> newOrder = new ArrayList<>();
        boolean inserted = false;
        for (RolePermission permission : permissions) {
            if (!inserted && "*".equals(permission.getRule().toString())) {
                newOrder.addAll(added);
                inserted = true;
            }
            newOrder.add(permission);
        }
        if (inserted && !roleService.updateRolePermission(role, newOrder)) {
            throw new CloudRuntimeException(String.format("Unable to move the added APIs in front of the \"*\" rule of role %s", role));
        }
        logger.info("Added missing APIs {} to role for Kubernetes service account in projects: {}",
                added.stream().map(p -> p.getRule().toString()).collect(Collectors.toList()), role);
    }

    protected Account createProjectKubernetesAccount(final Project project, final String accountName) {
        CallContext.register(User.UID_SYSTEM, Account.ACCOUNT_ID_SYSTEM);
        try {
            Role role = getProjectKubernetesAccountRole();
            UserAccount userAccount = accountService.createUserAccount(accountName,
                    UUID.randomUUID().toString(), PROJECT_KUBERNETES_ACCOUNT_FIRST_NAME,
                    PROJECT_KUBERNETES_ACCOUNT_LAST_NAME, null, null, accountName, Account.Type.NORMAL, role.getId(),
                    project.getDomainId(), null, null, null, null, User.Source.NATIVE);
            projectManager.assignAccountToProject(project, userAccount.getAccountId(), ProjectAccount.Role.Regular,
                    userAccount.getId(), null);
            Account account = accountService.getAccount(userAccount.getAccountId());
            logger.debug(String.format("Created Kubernetes service account in project %s: %s", project, account));
            return account;
        } finally {
            CallContext.unregister();
        }
    }

    protected Account getProjectKubernetesAccount(final Account callerAccount, final boolean create) {
        Project project = ApiDBUtils.findProjectByProjectAccountId(callerAccount.getId());
        if (project == null && !create) {
            return null;
        }
        final String accountName = String.format("%s-%s", KUBEADMIN_ACCOUNT_NAME, UuidUtils.first(project.getUuid()));
        List<AccountVO> accounts = accountDao.findAccountsByName(accountName);
        for (AccountVO account : accounts) {
            if (projectManager.canAccessProjectAccount(account, project.getProjectAccountId())) {
                logger.debug(String.format("Created Kubernetes service account in project %s: %s", project, account));
                return account;
            }
        }
        return create ? createProjectKubernetesAccount(project, accountName) : null;
    }

    protected Account getProjectKubernetesAccount(final Account callerAccount) {
        return getProjectKubernetesAccount(callerAccount, true);
    }

    /**
     * A cluster renewing its certificates is refused, as the rotation has the control plane manifests moved aside
     * while it restarts the static pods.
     */
    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_STOP,
            eventDescription = "stopping Kubernetes cluster", async = true)
    public boolean stopKubernetesCluster(StopKubernetesClusterCmd cmd) throws CloudRuntimeException {
        long kubernetesClusterId = cmd.getId();
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        final KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Failed to find Kubernetes cluster with given ID");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Stop kubernetes cluster is not supported for an externally managed cluster (%s)", kubernetesCluster.getName()));
        }
        if (kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster : %s is already deleted", kubernetesCluster.getName()));
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (kubernetesCluster.getState().equals(KubernetesCluster.State.Stopped)) {
            if (logger.isDebugEnabled()) {
                logger.debug("Kubernetes cluster: {} is already stopped", kubernetesCluster);
            }
            return true;
        }
        if (kubernetesCluster.getState().equals(KubernetesCluster.State.Stopping)) {
            if (logger.isDebugEnabled()) {
                logger.debug("Kubernetes cluster: {} is getting stopped", kubernetesCluster);
            }
            return true;
        }
        if (KubernetesCluster.State.RotatingCertificates.equals(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is renewing its certificates, stop it once that is done",
                    kubernetesCluster.getName()));
        }
        KubernetesClusterStopWorker stopWorker = new KubernetesClusterStopWorker(kubernetesCluster, this);
        stopWorker = ComponentContext.inject(stopWorker);
        return stopWorker.stop();
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_DELETE,
            eventDescription = "deleting Kubernetes cluster", async = true)
    public boolean deleteKubernetesCluster(DeleteKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        Long kubernetesClusterId = cmd.getId();
        final KubernetesClusterVO cluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (cluster == null) {
            throw new InvalidParameterValueException("Invalid cluster id specified");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, cluster);
        if (cluster.getClusterType() == KubernetesCluster.ClusterType.CloudManaged) {
            return destroyKubernetesCluster(cluster);
        } else {
            boolean cleanup = cmd.getCleanup();
            boolean expunge = cmd.getExpunge();
            if (cleanup || expunge) {
                CallContext ctx = CallContext.current();

                if (expunge && !accountManager.isAdmin(ctx.getCallingAccount().getId()) && !AllowUserExpungeRecoverVm.valueIn(cmd.getEntityOwnerId())) {
                    throw new PermissionDeniedException("Parameter " + ApiConstants.EXPUNGE + " can be passed by Admin only. Or when the allow.user.expunge.recover.vm key is set.");
                }

                List<KubernetesClusterVmMapVO> vmMapList = kubernetesClusterVmMapDao.listByClusterId(kubernetesClusterId);
                List<VMInstanceVO> vms = vmMapList.stream().map(vmMap -> vmInstanceDao.findById(vmMap.getVmId())).collect(Collectors.toList());
                if (checkIfVmsAssociatedWithBackupOffering(vms)) {
                    throw new CloudRuntimeException("Unable to delete Kubernetes cluster, as node(s) are associated to a backup offering");
                }
                for (KubernetesClusterVmMapVO vmMap : vmMapList) {
                    try {
                        userVmService.destroyVm(vmMap.getVmId(), expunge);
                        if (expunge) {
                            userVmService.expungeVm(vmMap.getVmId());
                        }
                    } catch (Exception exception) {
                        logMessage(Level.WARN, String.format("Failed to destroy vm %d", vmMap.getVmId()), exception);
                    }
                }
            }
            return Transaction.execute((TransactionCallback<Boolean>) status -> {
                kubernetesClusterDetailsDao.removeDetails(kubernetesClusterId);
                kubernetesClusterVmMapDao.removeByClusterId(kubernetesClusterId);
                if (kubernetesClusterDao.remove(kubernetesClusterId)) {
                    deleteProjectKubernetesAccountIfNeeded(cluster);
                    return true;
                }
                return false;
            });
        }
    }

    public static boolean checkIfVmsAssociatedWithBackupOffering(List<VMInstanceVO> vms) {
        for(VMInstanceVO vm : vms) {
            if (vm != null && Objects.nonNull(vm.getBackupOfferingId())) {
               return true;
            }
        }
        return false;
    }

    /**
     * The project of a project-owned cluster the caller may list, so that a lookup by id finds the cluster without
     * projectid. The cluster autoscaler looks its cluster up by id only, with the key of a project member.
     */
    protected Long getProjectIdOfClusterIfAccessible(Account caller, long clusterId) {
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(clusterId);
        if (cluster == null) {
            return null;
        }
        Project project = projectManager.findByProjectAccountId(cluster.getAccountId());
        if (project == null) {
            return null;
        }
        try {
            accountManager.checkAccess(caller, SecurityChecker.AccessType.ListEntry, false, cluster);
        } catch (PermissionDeniedException e) {
            return null;
        }
        return project.getId();
    }

    @Override
    public ListResponse<KubernetesClusterResponse> listKubernetesClusters(ListKubernetesClustersCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        final CallContext ctx = CallContext.current();
        final Account caller = ctx.getCallingAccount();
        final Long clusterId = cmd.getId();
        final String state = cmd.getState();
        final String name = cmd.getName();
        final String keyword = cmd.getKeyword();
        final String cmdClusterType = cmd.getClusterType();
        List<KubernetesClusterResponse> responsesList = new ArrayList<KubernetesClusterResponse>();
        List<Long> permittedAccounts = new ArrayList<Long>();
        Ternary<Long, Boolean, Project.ListProjectResourcesCriteria> domainIdRecursiveListProject = new Ternary<Long, Boolean, Project.ListProjectResourcesCriteria>(cmd.getDomainId(), cmd.isRecursive(), null);
        Long projectId = cmd.getProjectId();
        if (projectId == null && clusterId != null && cmd.getAccountName() == null && cmd.getDomainId() == null
                && caller.getType() == Account.Type.NORMAL) {
            projectId = getProjectIdOfClusterIfAccessible(caller, clusterId);
        }
        accountManager.buildACLSearchParameters(caller, clusterId, cmd.getAccountName(), projectId, permittedAccounts, domainIdRecursiveListProject, cmd.listAll(), false);
        Long domainId = domainIdRecursiveListProject.first();
        Boolean isRecursive = domainIdRecursiveListProject.second();
        Project.ListProjectResourcesCriteria listProjectResourcesCriteria = domainIdRecursiveListProject.third();

        KubernetesCluster.ClusterType clusterType = null;

        if (cmdClusterType != null) {
            try {
             clusterType = KubernetesCluster.ClusterType.valueOf(cmdClusterType);
            } catch (IllegalArgumentException exception) {
                throw new InvalidParameterValueException("Unable to resolve cluster type " + cmdClusterType + " to a supported value (CloudManaged, ExternalManaged)");
            }
        }

        Filter searchFilter = new Filter(KubernetesClusterVO.class, "id", true, cmd.getStartIndex(), cmd.getPageSizeVal());
        SearchBuilder<KubernetesClusterVO> sb = kubernetesClusterDao.createSearchBuilder();
        accountManager.buildACLSearchBuilder(sb, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);
        sb.and("id", sb.entity().getId(), SearchCriteria.Op.EQ);
        sb.and("name", sb.entity().getName(), SearchCriteria.Op.EQ);
        sb.and("keyword", sb.entity().getName(), SearchCriteria.Op.LIKE);
        sb.and("state", sb.entity().getState(), SearchCriteria.Op.IN);
        sb.and("cluster_type", sb.entity().getClusterType(), SearchCriteria.Op.EQ);
        SearchCriteria<KubernetesClusterVO> sc = sb.create();
        accountManager.buildACLSearchCriteria(sc, domainId, isRecursive, permittedAccounts, listProjectResourcesCriteria);
        if (state != null) {
            sc.setParameters("state", state);
        }
        if(keyword != null){
            sc.setParameters("keyword", "%" + keyword + "%");
        }
        if (clusterId != null) {
            sc.setParameters("id", clusterId);
        }
        if (name != null) {
            sc.setParameters("name", name);
        }
        if (clusterType != null) {
            sc.setParameters("cluster_type", clusterType);
        }
        Pair<List<KubernetesClusterVO>, Integer> kubernetesClustersAndCount = kubernetesClusterDao.searchAndCount(sc, searchFilter);
        for (KubernetesClusterVO cluster : kubernetesClustersAndCount.first()) {
            KubernetesClusterResponse clusterResponse = createKubernetesClusterResponse(cluster.getId());
            responsesList.add(clusterResponse);
        }
        ListResponse<KubernetesClusterResponse> response = new ListResponse<>();
        response.setResponses(responsesList, kubernetesClustersAndCount.second());
        return response;
    }

    public KubernetesClusterConfigResponse getKubernetesClusterConfig(GetKubernetesClusterConfigCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        final Long clusterId = cmd.getId();
        KubernetesCluster kubernetesCluster = kubernetesClusterDao.findById(clusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID specified");
        }
        Account caller = CallContext.current().getCallingAccount();
        accountManager.checkAccess(caller, SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        KubernetesClusterConfigResponse response = new KubernetesClusterConfigResponse();
        response.setId(kubernetesCluster.getUuid());
        response.setName(kubernetesCluster.getName());
        String configData = "";
        KubernetesClusterDetailsVO clusterDetailsVO = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KubernetesClusterActionWorker.KUBE_CONFIG_DATA_DETAIL);
        if (clusterDetailsVO != null && StringUtils.isNotEmpty(clusterDetailsVO.getValue())) {
            configData = new String(Base64.decodeBase64(clusterDetailsVO.getValue()));
        } else {
            String exceptionMessage = KubernetesCluster.State.Starting.equals(kubernetesCluster.getState()) ?
                    String.format("Setup is in progress for Kubernetes cluster : %s, config not available at this moment", kubernetesCluster.getName()) :
                    String.format("Config not found for Kubernetes cluster : %s", kubernetesCluster.getName());
            throw new CloudRuntimeException(exceptionMessage);
        }
        if (KubernetesClusterUserKubeConfigEnabled.valueIn(kubernetesCluster.getDomainId())) {
            boolean canChangeCluster = canChangeKubernetesCluster(CallContext.current().getCallingUser(), cmd);
            if (!canChangeCluster || !accountManager.isRootAdmin(caller.getId())) {
                configData = issueUserKubeConfig(kubernetesCluster, configData, caller, canChangeCluster);
            }
        }
        response.setConfigData(configData);
        response.setObjectName("clusterconfig");
        return response;
    }

    /**
     * A caller whose role, project role and API key may scale the cluster already controls its nodes. Others, such as
     * read-only roles that are allowed every get* API, only get read access in the cluster.
     */
    protected boolean canChangeKubernetesCluster(User caller, GetKubernetesClusterConfigCmd cmd) {
        String apiKey = cmd.getFullUrlParams().entrySet().stream()
                .filter(e -> ApiConstants.API_KEY.equalsIgnoreCase(e.getKey()))
                .map(Map.Entry::getValue).findFirst().orElse(null);
        try {
            accountManager.checkApiAccess(caller, BaseCmd.getCommandNameByClass(ScaleKubernetesClusterCmd.class), apiKey);
            return true;
        } catch (PermissionDeniedException e) {
            return false;
        }
    }

    protected String issueUserKubeConfig(KubernetesCluster kubernetesCluster, String clusterKubeConfig, Account caller, boolean clusterAdmin) {
        int validityHours = KubernetesClusterUserKubeConfigValidity.valueIn(kubernetesCluster.getDomainId());
        if (validityHours < 1 || validityHours > MAX_USER_KUBECONFIG_VALIDITY_HOURS) {
            throw new CloudRuntimeException(String.format("%s must be between 1 and %d hours", KubernetesClusterUserKubeConfigValidity.key(), MAX_USER_KUBECONFIG_VALIDITY_HOURS));
        }
        KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (KubernetesVersionManagerImpl.compareSemanticVersions(version.getSemanticVersion(), MIN_KUBERNETES_VERSION_USER_KUBECONFIG) < 0) {
            throw new CloudRuntimeException(String.format("Kubernetes cluster %s runs Kubernetes %s; a kubeconfig of your own needs %s or later. Upgrade the cluster or ask an administrator for its kubeconfig.",
                    kubernetesCluster.getName(), version.getSemanticVersion(), MIN_KUBERNETES_VERSION_USER_KUBECONFIG));
        }
        KubernetesClusterUserKubeConfigWorker worker = ComponentContext.inject(new KubernetesClusterUserKubeConfigWorker(kubernetesCluster, this));
        return worker.issueKubeConfig(clusterKubeConfig, CallContext.current().getCallingUser(), caller, clusterAdmin, validityHours * 3600L);
    }

    /**
     * Offering changes are refused in Alert, so there the map is empty. With no offerings the worker
     * only changes the size, and doesn't apply the cluster offering to node types whose VMs use another one.
     */
    private Map<String, ServiceOffering> getScaleNodeTypeToServiceOfferingMap(ScaleKubernetesClusterCmd cmd, KubernetesClusterVO kubernetesCluster) {
        if (KubernetesCluster.State.Alert.equals(kubernetesCluster.getState())) {
            return new HashMap<>();
        }
        return createNodeTypeToServiceOfferingMap(cmd.getServiceOfferingNodeTypeMap(), cmd.getServiceOfferingId());
    }

    /**
     * The worker gets the cluster in the state the request was validated in, not a fresh read the
     * status scanner may have changed since.
     */
    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_SCALE,
            eventDescription = "scaling Kubernetes cluster", async = true)
    public boolean scaleKubernetesCluster(ScaleKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = validateKubernetesClusterScaleParameters(cmd);
        Map<String, ServiceOffering> nodeToOfferingMap = getScaleNodeTypeToServiceOfferingMap(cmd, kubernetesCluster);

        String[] keys = getKubernetesClusterKeys(kubernetesCluster);
        KubernetesClusterScaleWorker scaleWorker =
            new KubernetesClusterScaleWorker(kubernetesCluster,
                nodeToOfferingMap,
                cmd.getClusterSize(),
                cmd.getNodeIds(),
                cmd.isAutoscalingEnabled(),
                cmd.getMinSize(),
                cmd.getMaxSize(),
                this);
        scaleWorker.setKeys(keys);
        scaleWorker = ComponentContext.inject(scaleWorker);
        return scaleWorker.scaleCluster();
    }

    /**
     * Creates a map for the requested node type service offering
     * For the node type DEFAULT: Every node is scaled to the same offering
     * Empty when no offering is requested, so no node is scaled to a different offering
     */
    protected Map<String, ServiceOffering> createNodeTypeToServiceOfferingMap(Map<String, Long> idsMapping, Long serviceOfferingId) {
        Map<String, ServiceOffering> map = new HashMap<>();
        if (MapUtils.isEmpty(idsMapping)) {
            if (serviceOfferingId != null) {
                map.put(DEFAULT.name(), serviceOfferingDao.findById(serviceOfferingId));
            }
            return map;
        }
        for (String key : CLUSTER_NODES_TYPES_LIST) {
            if (!idsMapping.containsKey(key)) {
                continue;
            }
            map.put(key, serviceOfferingDao.findById(idsMapping.get(key)));
        }
        return map;
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_UPGRADE,
            eventDescription = "upgrading Kubernetes cluster", async = true)
    public boolean upgradeKubernetesCluster(UpgradeKubernetesClusterCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }

        validateKubernetesClusterUpgradeParameters(cmd);
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(cmd.getId());
        String[] keys = getKubernetesClusterKeys(kubernetesCluster);
        KubernetesClusterUpgradeWorker upgradeWorker =
            new KubernetesClusterUpgradeWorker(kubernetesClusterDao.findById(cmd.getId()),
                kubernetesSupportedVersionDao.findById(cmd.getKubernetesVersionId()), this, keys);
        upgradeWorker = ComponentContext.inject(upgradeWorker);
        return upgradeWorker.upgradeCluster();
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_CERTIFICATES_ROTATE,
            eventDescription = "rotating Kubernetes cluster certificates", async = true)
    public boolean rotateKubernetesClusterCertificates(RotateKubernetesClusterCertificatesCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = validateKubernetesClusterCertificateRotationParameters(cmd);
        return createCertificateWorker(kubernetesCluster).rotateCertificates();
    }

    /**
     * A cluster in Alert is accepted too, so that a failed rotation can be retried and a cluster whose certificates
     * already expired can be rescued.
     */
    protected KubernetesClusterVO validateKubernetesClusterCertificateRotationParameters(RotateKubernetesClusterCertificatesCmd cmd) {
        final Long kubernetesClusterId = cmd.getId();
        KubernetesClusterVO kubernetesCluster = kubernetesClusterId == null ? null : kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null || kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Certificate rotation is not supported for an externally managed Kubernetes cluster (%s)", kubernetesCluster.getName()));
        }
        if (!Arrays.asList(KubernetesCluster.State.Running, KubernetesCluster.State.Alert).contains(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is not in Running or Alert state", kubernetesCluster.getName()));
        }
        KubernetesSupportedVersionVO clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (!KubernetesClusterCertificateWorker.isCertificateManagementSupported(clusterVersion)) {
            throw new InvalidParameterValueException(String.format("Certificate rotation of Kubernetes cluster %s needs Kubernetes %s or later",
                    kubernetesCluster.getName(), KubernetesClusterCertificateUtil.MIN_KUBERNETES_VERSION_CERTIFICATES_SUPPORT));
        }
        return kubernetesCluster;
    }

    protected KubernetesClusterCertificateWorker createCertificateWorker(KubernetesCluster kubernetesCluster) {
        return ComponentContext.inject(new KubernetesClusterCertificateWorker(kubernetesCluster, this));
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_AFFINITY_UPDATE,
            eventDescription = "updating Kubernetes cluster affinity groups")
    public boolean updateKubernetesClusterAffinityGroups(UpdateKubernetesClusterAffinityGroupCmd cmd) throws CloudRuntimeException {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = validateClusterForAffinityGroupUpdate(cmd.getId());
        Map<String, List<Long>> affinityGroupNodeTypeMap = cmd.getAffinityGroupNodeTypeMap();
        validateNodeAffinityGroups(affinityGroupNodeTypeMap, kubernetesCluster.getAccountId());

        final Long clusterId = kubernetesCluster.getId();
        Transaction.execute(new TransactionCallbackNoReturn() {
            @Override
            public void doInTransactionWithoutResult(TransactionStatus status) {
                // as the migrations of the cluster read them
                kubernetesClusterDao.lockRow(clusterId, true);
                kubernetesClusterAffinityGroupMapDao.removeByClusterId(clusterId);
                persistAffinityGroupMappings(clusterId, affinityGroupNodeTypeMap);
                syncVmAffinityGroups(clusterId, affinityGroupNodeTypeMap);
            }
        });
        logger.info("Updated affinity groups for Kubernetes cluster {}", kubernetesCluster.getName());
        return true;
    }

    private KubernetesClusterVO validateClusterForAffinityGroupUpdate(Long clusterId) {
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(clusterId);
        if (Objects.isNull(kubernetesCluster) || Objects.nonNull(kubernetesCluster.getRemoved())) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        if (!KubernetesCluster.ClusterType.CloudManaged.equals(kubernetesCluster.getClusterType())) {
            throw new InvalidParameterValueException("Affinity groups can only be updated for CloudManaged Kubernetes clusters");
        }
        if (!KubernetesCluster.State.Stopped.equals(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format(
                    "Kubernetes cluster %s must be stopped before updating affinity groups (current state: %s)",
                    kubernetesCluster.getName(), kubernetesCluster.getState()));
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(),
                SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        return kubernetesCluster;
    }

    private void validateNodeAffinityGroups(Map<String, List<Long>> affinityGroupNodeTypeMap, long ownerAccountId) {
        if (MapUtils.isEmpty(affinityGroupNodeTypeMap)) {
            return;
        }
        Account owner = accountDao.findById(ownerAccountId);
        for (List<Long> affinityGroupIds : affinityGroupNodeTypeMap.values()) {
            for (Long affinityGroupId : affinityGroupIds) {
                AffinityGroupVO affinityGroup = affinityGroupDao.findById(affinityGroupId);
                if (Objects.isNull(affinityGroup)) {
                    throw new InvalidParameterValueException("Unable to find affinity group with ID: " + affinityGroupId);
                }
                if (affinityGroup.getAccountId() != owner.getAccountId()) {
                    throw new InvalidParameterValueException(String.format(
                            "Affinity group %s does not belong to the cluster owner account %s",
                            affinityGroup.getName(), owner.getAccountName()));
                }
            }
        }
    }

    private void syncVmAffinityGroups(Long clusterId, Map<String, List<Long>> affinityGroupNodeTypeMap) {
        List<KubernetesClusterVmMapVO> clusterVmMappings = kubernetesClusterVmMapDao.listByClusterId(clusterId);
        if (CollectionUtils.isEmpty(clusterVmMappings)) {
            return;
        }
        Map<String, List<Long>> nodeTypeAffinityMap = MapUtils.isEmpty(affinityGroupNodeTypeMap)
                ? Collections.emptyMap() : affinityGroupNodeTypeMap;
        for (KubernetesClusterVmMapVO clusterVmMapping : clusterVmMappings) {
            if (clusterVmMapping.isExternalNode()) {
                continue;
            }
            String nodeType = getNodeType(clusterVmMapping);
            affinityGroupVMMapDao.updateMap(clusterVmMapping.getVmId(),
                    nodeTypeAffinityMap.getOrDefault(nodeType, Collections.emptyList()));
        }
    }

    private String getNodeType(KubernetesClusterVmMapVO clusterVmMapping) {
        if (clusterVmMapping.isControlNode()) {
            return CONTROL.name();
        } else if (clusterVmMapping.isEtcdNode()) {
            return ETCD.name();
        }
        return WORKER.name();
    }

    public static final String ROLLOUT_CANCEL_DETAIL = "rollout.cancel";
    public static final String ROLLOUT_LAST_ERROR_DETAIL = "rollout.lasterror";
    protected static final long MIN_NODE_ROOT_DISK_SIZE = 1L;
    /** The largest size in GB whose size in bytes fits in a long */
    protected static final long MAX_NODE_ROOT_DISK_SIZE = Long.MAX_VALUE >> 30;
    protected static final String EXPLICIT_DEDICATION_AFFINITY_TYPE = "ExplicitDedication";

    /**
     * Stores the node settings of the cluster, and with rollout restarts its nodes with them. A rollout first takes
     * the cluster to Updating, so that no other operation works from the settings it stores.
     */
    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_UPDATE,
            eventDescription = "updating Kubernetes cluster", async = true)
    public boolean updateKubernetesCluster(UpdateKubernetesClusterCmd cmd) throws CloudRuntimeException {
        final KubernetesClusterVO kubernetesCluster = findKubernetesClusterToUpdate(cmd);
        if (cmd.isCancelRollout()) {
            return cancelRollout(cmd, kubernetesCluster);
        }
        validateKubernetesClusterUpdateParameters(cmd, kubernetesCluster);
        if (cmd.isRollout() && !KubernetesCluster.State.Running.equals(kubernetesCluster.getState()) && !KubernetesCluster.State.Alert.equals(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("The nodes of Kubernetes cluster %s can only be restarted while it is Running or Alert, it is %s. " +
                    "Use rollout=false to only store the new settings", kubernetesCluster.getName(), kubernetesCluster.getState()));
        }
        final KubernetesClusterRollingUpdateWorker worker = cmd.isRollout()
                ? createRollingUpdateWorker(kubernetesCluster, cmd.getMaxUnavailable() == null ? 1 : cmd.getMaxUnavailable()) : null;
        if (worker != null) {
            worker.setSurge(cmd.isSurge());
            worker.begin();
        }
        try {
            storeNodeTypeSettingsOfUpdate(cmd, kubernetesCluster, worker);
        } catch (RuntimeException e) {
            if (worker != null) {
                try {
                    worker.abort();
                } catch (RuntimeException releaseError) {
                    e.addSuppressed(releaseError);
                }
            }
            throw e;
        }
        if (worker == null) {
            logger.info("Stored the node settings of Kubernetes cluster {}, without restarting its nodes", kubernetesCluster);
            return true;
        }
        return worker.rollout();
    }

    private KubernetesClusterVO findKubernetesClusterToUpdate(UpdateKubernetesClusterCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        final KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(cmd.getId());
        if (kubernetesCluster == null || kubernetesCluster.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("Update of Kubernetes cluster is not supported for an externally managed cluster (%s)", kubernetesCluster.getName()));
        }
        return kubernetesCluster;
    }

    /**
     * Stores the node type settings of the update with the cluster's row locked. Without a rollout, a cluster in an
     * operation is refused, as other operations create nodes from the settings. The templates are checked again
     * against the node types, as another update may have left them.
     */
    private void storeNodeTypeSettingsOfUpdate(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO kubernetesCluster,
            KubernetesClusterRollingUpdateWorker worker) {
        Transaction.execute(new TransactionCallbackNoReturn() {
            @Override
            public void doInTransactionWithoutResult(TransactionStatus status) {
                KubernetesClusterVO cluster = kubernetesClusterDao.lockRow(kubernetesCluster.getId(), true);
                if (worker == null && (OPERATION_STATES.contains(cluster.getState()) || KubernetesCluster.State.Destroying.equals(cluster.getState())
                        || KubernetesCluster.State.Destroyed.equals(cluster.getState()))) {
                    throw new InvalidParameterValueException(String.format("The node settings of Kubernetes cluster %s can not be changed while it is %s",
                            cluster.getName(), cluster.getState()));
                }
                Set<KubernetesClusterNodeType> unrollable = worker == null ? Set.of() : getUnrollableNodeTypes(cluster);
                Set<Long> outOfDateBefore = worker == null ? Set.of() : getOutOfDateNodeIds(cluster, Set.of(CONTROL, ETCD, WORKER));
                boolean converted = kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(cluster.getId(), NodeTypeSettingsMigration.ID) != null;
                if (!converted) {
                    convertToNodeTypeSettings(cluster);
                }
                checkNodeTemplates(cluster, cmd.getTemplateNodeTypeMap(), kubernetesClusterVmMapDao.listByClusterId(cluster.getId()));
                storeNodeTypeSettings(cluster, cmd);
                if (!converted && hasNodeTypeServiceOfferings(cluster)) {
                    markMigrationApplied(cluster.getId(), NodeTypeSettingsMigration.ID);
                }
                storeNodeSettings(cluster, cmd);
                if (worker != null) {
                    checkUnrollableNodeTypes(cluster, unrollable, outOfDateBefore, cmd.isSurge());
                }
            }
        });
    }

    /** The root disk size new nodes of the type get, which may be the one set for the whole cluster at create */
    protected Long getNodeRootDiskSizeOrNull(KubernetesCluster cluster, KubernetesClusterNodeType nodeType) {
        long size = KubernetesClusterUtil.getNodeRootDiskSize(cluster, nodeType);
        return size > 0 ? size : null;
    }

    protected KubernetesClusterRollingUpdateWorker createRollingUpdateWorker(KubernetesCluster cluster, int maxUnavailable) {
        KubernetesClusterRollingUpdateWorker worker = new KubernetesClusterNodeSettingsWorker(cluster, maxUnavailable, this);
        return ComponentContext.inject(worker);
    }

    /** Asks the rollout in progress to stop between two batches of nodes */
    protected boolean cancelRollout(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO cluster) {
        if (cmd.isRollout() || cmd.getMaxUnavailable() != null || cmd.isSurge() || MapUtils.isNotEmpty(cmd.getServiceOfferingNodeTypeMap())
                || MapUtils.isNotEmpty(cmd.getRootDiskSizeNodeTypeMap()) || MapUtils.isNotEmpty(cmd.getAffinityGroupNodeTypeMap())
                || MapUtils.isNotEmpty(cmd.getTemplateNodeTypeMap()) || hasNodeSettings(cmd)) {
            throw new InvalidParameterValueException(String.format("%s takes no other parameter", ApiConstants.CANCEL_ROLLOUT));
        }
        if (!KubernetesCluster.State.Updating.equals(cluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s has no rollout in progress, it is %s", cluster.getName(), cluster.getState()));
        }
        kubernetesClusterDetailsDao.addDetail(cluster.getId(), ROLLOUT_CANCEL_DETAIL, "true", false);
        logger.info("Asked the rollout of Kubernetes cluster {} to stop", cluster);
        return true;
    }

    protected void validateKubernetesClusterUpdateParameters(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO kubernetesCluster) {
        final Map<String, Long> offerings = cmd.getServiceOfferingNodeTypeMap();
        final Map<String, Long> rootDiskSizes = cmd.getRootDiskSizeNodeTypeMap();
        final Map<String, List<Long>> affinityGroups = cmd.getAffinityGroupNodeTypeMap();
        final Map<String, Long> templates = cmd.getTemplateNodeTypeMap();
        if (!cmd.isRollout() && MapUtils.isEmpty(offerings) && MapUtils.isEmpty(rootDiskSizes) && MapUtils.isEmpty(affinityGroups) && MapUtils.isEmpty(templates)
                && !hasNodeSettings(cmd)) {
            throw new InvalidParameterValueException(String.format("Nothing to update for Kubernetes cluster %s: pass %s, %s, %s, %s, %s, %s or %s=true", kubernetesCluster.getName(),
                    ApiConstants.NODE_TYPE_OFFERING_MAP, ApiConstants.NODE_TYPE_ROOT_DISK_SIZE_MAP, ApiConstants.NODE_TYPE_AFFINITY_GROUP_MAP,
                    ApiConstants.NODE_TYPE_TEMPLATE_MAP, NODE_SETTINGS_UPDATE_PARAMETERS, ApiConstants.RESET_NODE_SETTINGS, ApiConstants.ROLLOUT));
        }
        validateNodeSettingsUpdate(cmd, kubernetesCluster);
        if (cmd.isSurge() && !cmd.isRollout()) {
            throw new InvalidParameterValueException(String.format("%s can only be passed with %s=true", ApiConstants.SURGE, ApiConstants.ROLLOUT));
        }
        if (cmd.isRollout()) {
            final KubernetesSupportedVersion clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
            final String unfinishedVersion = clusterVersion == null ? null : getUnfinishedUpgradeVersion(kubernetesCluster, clusterVersion);
            if (unfinishedVersion != null) {
                // a node it recreates or replaces would join at the version of the cluster, older than the upgraded control plane
                throw new InvalidParameterValueException(String.format("Kubernetes cluster %s has nodes at Kubernetes version %s from an upgrade that did not finish. " +
                        "Upgrade it to that version to finish that upgrade before a rollout", kubernetesCluster.getName(), unfinishedVersion));
            }
        }
        final List<KubernetesClusterVmMapVO> vmMaps = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        if (cmd.getMaxUnavailable() != null) {
            validateMaxUnavailable(cmd, kubernetesCluster, vmMaps);
        }
        final boolean hasEtcdNodes = KubernetesClusterUtil.isEtcdOnOwnNodes(kubernetesCluster);
        if (MapUtils.isNotEmpty(offerings)) {
            validateNodeTypeOfferings(offerings, kubernetesCluster, hasEtcdNodes);
        }
        validateNodeTypeRootDiskSizes(cmd, kubernetesCluster, rootDiskSizes, vmMaps, hasEtcdNodes);
        if (MapUtils.isNotEmpty(affinityGroups)) {
            validateNodeTypeAffinityGroups(affinityGroups, kubernetesCluster, hasEtcdNodes);
        }
        checkNodeTemplates(kubernetesCluster, templates, vmMaps);
    }

    private void validateMaxUnavailable(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO kubernetesCluster, List<KubernetesClusterVmMapVO> vmMaps) {
        if (!cmd.isRollout()) {
            throw new InvalidParameterValueException(String.format("%s can only be passed with %s=true", ApiConstants.MAX_UNAVAILABLE, ApiConstants.ROLLOUT));
        }
        long workers = KubernetesClusterUtil.countManagedNodes(vmMaps, WORKER);
        if (cmd.getMaxUnavailable() < 1 || cmd.getMaxUnavailable() > 1 && cmd.getMaxUnavailable() >= workers) {
            throw new InvalidParameterValueException(String.format("%s must be 1, or more and less than the %d worker nodes of Kubernetes cluster %s, " +
                    "for some to keep running the workloads", ApiConstants.MAX_UNAVAILABLE, workers, kubernetesCluster.getName()));
        }
    }

    private void validateNodeTypeOfferings(Map<String, Long> offerings, KubernetesClusterVO kubernetesCluster, boolean hasEtcdNodes) {
        final KubernetesSupportedVersion clusterVersion = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (clusterVersion == null) {
            throw new CloudRuntimeException(String.format("Invalid Kubernetes version associated with Kubernetes cluster : %s", kubernetesCluster.getName()));
        }
        for (Map.Entry<String, Long> entry : offerings.entrySet()) {
            checkUpdatableNodeType(entry.getKey(), hasEtcdNodes, ApiConstants.NODE_TYPE_OFFERING_MAP);
            ServiceOffering offering = serviceOfferingDao.findById(entry.getValue());
            if (offering == null) {
                throw new InvalidParameterValueException("Unable to find the service offering with ID " + entry.getValue());
            }
            checkServiceOfferingForNodesScale(offering, kubernetesCluster, clusterVersion);
        }
    }

    private void validateNodeTypeRootDiskSizes(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO kubernetesCluster, Map<String, Long> rootDiskSizes,
            List<KubernetesClusterVmMapVO> vmMaps, boolean hasEtcdNodes) {
        for (Map.Entry<String, Long> entry : Objects.requireNonNullElse(rootDiskSizes, Map.<String, Long>of()).entrySet()) {
            KubernetesClusterNodeType nodeType = checkUpdatableNodeType(entry.getKey(), hasEtcdNodes, ApiConstants.NODE_TYPE_ROOT_DISK_SIZE_MAP);
            if (entry.getValue() == null || entry.getValue() < MIN_NODE_ROOT_DISK_SIZE || entry.getValue() > MAX_NODE_ROOT_DISK_SIZE) {
                throw new InvalidParameterValueException(String.format("The root disk size of the %s nodes must be from %d to %d GB", nodeType.name().toLowerCase(),
                        MIN_NODE_ROOT_DISK_SIZE, MAX_NODE_ROOT_DISK_SIZE));
            }
            if (cmd.isRollout()) {
                checkRootDiskSizeRollout(vmMaps, nodeType, entry.getValue(), cmd.isSurge() && KubernetesClusterRollingUpdateWorker.getReplaceRefusal(nodeType,
                        KubernetesClusterUtil.countManagedNodes(vmMaps, nodeType), hasExternalLoadBalancer(kubernetesCluster.getId())) == null);
            }
        }
    }

    private void validateNodeTypeAffinityGroups(Map<String, List<Long>> affinityGroups, KubernetesClusterVO kubernetesCluster, boolean hasEtcdNodes) {
        validateNodeAffinityGroups(affinityGroups, kubernetesCluster.getAccountId());
        for (Map.Entry<String, List<Long>> entry : affinityGroups.entrySet()) {
            checkUpdatableNodeType(entry.getKey(), hasEtcdNodes, ApiConstants.NODE_TYPE_AFFINITY_GROUP_MAP);
            if (!filterAffinityGroupIds(entry.getValue(), true).isEmpty()) {
                throw new InvalidParameterValueException(String.format("%s takes no explicit dedication group: CKS gives the nodes of a dedicated domain " +
                        "or account theirs", ApiConstants.NODE_TYPE_AFFINITY_GROUP_MAP));
            }
        }
    }

    protected void checkNodeTemplates(KubernetesClusterVO cluster, Map<String, Long> templates, List<KubernetesClusterVmMapVO> vmMaps) {
        final boolean hasEtcdNodes = KubernetesClusterUtil.isEtcdOnOwnNodes(cluster);
        for (Map.Entry<String, Long> entry : Objects.requireNonNullElse(templates, Map.<String, Long>of()).entrySet()) {
            KubernetesClusterNodeType nodeType = checkUpdatableNodeType(entry.getKey(), hasEtcdNodes, ApiConstants.NODE_TYPE_TEMPLATE_MAP);
            checkNodeTemplate(cluster, nodeType, templateDao.findById(entry.getValue()), vmMaps, templates);
        }
    }

    /**
     * Refuses a template that can not run the nodes of a type: one that is not ready in the zone, is for another
     * hypervisor than the cluster, or another architecture than the binaries ISO of its Kubernetes version, or is
     * neither marked for CKS, nor the system VM template CKS deploys new nodes from, nor one the cluster uses already. The caller and the owner of the
     * cluster must be able to use it, as CKS only gives the owner access to that system VM template.
     */
    protected void checkNodeTemplate(KubernetesClusterVO cluster, KubernetesClusterNodeType nodeType, VMTemplateVO template, List<KubernetesClusterVmMapVO> vmMaps,
                                     Map<String, Long> templates) {
        if (template == null) {
            throw new InvalidParameterValueException(String.format("Unable to find the template for the %s nodes", nodeType.name().toLowerCase()));
        }
        final String name = template.getName();
        if (Storage.ImageFormat.ISO.equals(template.getFormat()) || !VirtualMachineTemplate.State.Active.equals(template.getState())) {
            throw new InvalidParameterValueException(String.format("Template %s is not an active template", name));
        }
        if (!isTemplateReadyInZone(template, cluster.getZoneId())) {
            throw new InvalidParameterValueException(String.format("Template %s is not ready in the zone of Kubernetes cluster %s", name, cluster.getName()));
        }
        VMTemplateVO clusterTemplate = cluster.getTemplateId() == null ? null : templateDao.findByIdIncludingRemoved(cluster.getTemplateId());
        KubernetesSupportedVersion version = checkTemplateHypervisorAndArch(cluster, template, clusterTemplate);
        final boolean systemTemplate = KubernetesClusterRollingUpdateWorker.isSystemTemplate(template);
        final boolean inUse = Stream.of(cluster.getTemplateId(), cluster.getControlNodeTemplateId(), cluster.getWorkerNodeTemplateId(), cluster.getEtcdNodeTemplateId())
                .anyMatch(id -> Objects.equals(id, template.getId()));
        if (!inUse && !template.isForCks() && !systemTemplate) {
            throw new InvalidParameterValueException(String.format("Template %s is not marked for CKS", name));
        }
        if (!inUse && systemTemplate && !isSystemTemplateGrantedForNewNodes(cluster, template, clusterTemplate, version, templates)) {
            throw new InvalidParameterValueException(String.format("CKS lets the owner of Kubernetes cluster %s deploy new nodes from system VM template %s " +
                    "only if it is the one ready in the zone now, and the control nodes keep the template of the cluster: pass that one for them " +
                    "in %s too. Or use a template marked for CKS", cluster.getName(), name, ApiConstants.NODE_TYPE_TEMPLATE_MAP));
        }
        if (!systemTemplate) {
            accountManager.checkAccess(CallContext.current().getCallingAccount(), null, false, template);
            accountManager.checkAccess(accountDao.findById(cluster.getAccountId()), null, false, template);
        }
    }

    /**
     * Refuses a template for another hypervisor than the cluster, or another architecture than the binaries ISO of its
     * Kubernetes version.
     *
     * @return the Kubernetes version of the cluster
     */
    private KubernetesSupportedVersion checkTemplateHypervisorAndArch(KubernetesClusterVO cluster, VMTemplateVO template, VMTemplateVO clusterTemplate) {
        final String name = template.getName();
        if (clusterTemplate != null && !Objects.equals(clusterTemplate.getHypervisorType(), template.getHypervisorType())) {
            throw new InvalidParameterValueException(String.format("Template %s is for %s, and the nodes of Kubernetes cluster %s run on %s", name,
                    template.getHypervisorType(), cluster.getName(), clusterTemplate.getHypervisorType()));
        }
        KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(cluster.getKubernetesVersionId());
        VMTemplateVO iso = version == null ? null : templateDao.findByIdIncludingRemoved(version.getIsoId());
        if (iso != null && iso.getArch() != null && !Objects.equals(iso.getArch(), template.getArch())) {
            throw new InvalidParameterValueException(String.format("Template %s is for the %s architecture, and the Kubernetes binaries of cluster %s are for %s", name,
                    template.getArch(), cluster.getName(), iso.getArch()));
        }
        return version;
    }

    /**
     * The control and etcd node types with too few nodes to restart one at a time, and the etcd nodes behind an
     * external load balancer, which has no SSH port for them
     */
    protected Set<KubernetesClusterNodeType> getUnrollableNodeTypes(KubernetesClusterVO cluster) {
        List<KubernetesClusterVmMapVO> vmMaps = kubernetesClusterVmMapDao.listByClusterId(cluster.getId());
        boolean hasEtcdNodes = KubernetesClusterUtil.isEtcdOnOwnNodes(cluster);
        Set<KubernetesClusterNodeType> types = new HashSet<>();
        for (KubernetesClusterNodeType nodeType : List.of(CONTROL, ETCD)) {
            int members = KubernetesClusterUtil.countManagedNodes(vmMaps, nodeType);
            if (members > 0 && (!KubernetesClusterRollingUpdateWorker.canRestartOneAtATime(nodeType, members, hasEtcdNodes)
                    || nodeType == ETCD && hasExternalLoadBalancer(cluster.getId()))) {
                types.add(nodeType);
            }
        }
        return types;
    }

    public boolean hasExternalLoadBalancer(long clusterId) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(clusterId, ApiConstants.EXTERNAL_LOAD_BALANCER_IP_ADDRESS);
        return detail != null && StringUtils.isNotEmpty(detail.getValue());
    }

    /**
     * Refuses settings that make a node differ from them that a rollout can neither restart nor replace: one to be
     * replaced for its template, if its type can not be, or else a control or etcd node of a type that can not be
     * restarted one at a time. Run once the settings are stored, before they are committed. A node that differed
     * already, or whose VM is not running, is left to the rollout, which skips its type and reports it.
     */
    protected void checkUnrollableNodeTypes(KubernetesClusterVO cluster, Set<KubernetesClusterNodeType> unrollable, Set<Long> outOfDateBefore, boolean surge) {
        List<KubernetesClusterVmMapVO> vmMaps = kubernetesClusterVmMapDao.listByClusterId(cluster.getId());
        boolean etcdOnOwnNodes = KubernetesClusterUtil.isEtcdOnOwnNodes(cluster);
        for (KubernetesClusterNodeType nodeType : List.of(CONTROL, ETCD, WORKER)) {
            int members = KubernetesClusterUtil.countManagedNodes(vmMaps, nodeType);
            String refusal = KubernetesClusterRollingUpdateWorker.getReplaceRefusal(nodeType, members, hasExternalLoadBalancer(cluster.getId()));
            for (KubernetesClusterVmMapVO vmMap : vmMaps) {
                VMInstanceVO vm = vmMap.isExternalNode() || KubernetesClusterUtil.getNodeType(vmMap) != nodeType ? null : vmInstanceDao.findById(vmMap.getVmId());
                if (vm == null || !VirtualMachine.State.Running.equals(vm.getState()) || outOfDateBefore.contains(vm.getId())
                        || getNodeOutOfDateReason(cluster, vmMap, vm) == null) {
                    continue;
                }
                String reason;
                if (isReplacedInRollout(cluster, nodeType, vm, surge)) {
                    reason = refusal == null ? null : "can not be replaced with new ones, as " + refusal;
                } else if (!unrollable.contains(nodeType)) {
                    reason = null;
                } else {
                    reason = KubernetesClusterRollingUpdateWorker.canRestartOneAtATime(nodeType, members, etcdOnOwnNodes)
                            ? "can not be reached over SSH behind the external load balancer"
                            : "can not be restarted one at a time, as the cluster can not keep running without one";
                }
                if (reason != null) {
                    throw new InvalidParameterValueException(String.format("The %d %s node(s) of Kubernetes cluster %s %s, so a rollout can not change their settings. " +
                            "Use rollout=false to store them without restarting the nodes", members, nodeType.name().toLowerCase(), cluster.getName(), reason));
                }
            }
        }
    }

    protected Set<Long> getOutOfDateNodeIds(KubernetesClusterVO cluster, Set<KubernetesClusterNodeType> nodeTypes) {
        Set<Long> ids = new HashSet<>();
        for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            VMInstanceVO vm = vmMap.isExternalNode() || !nodeTypes.contains(KubernetesClusterUtil.getNodeType(vmMap)) ? null : vmInstanceDao.findById(vmMap.getVmId());
            if (vm != null && getNodeOutOfDateReason(cluster, vmMap, vm) != null) {
                ids.add(vm.getId());
            }
        }
        return ids;
    }

    protected KubernetesClusterNodeType checkUpdatableNodeType(String nodeTypeName, boolean hasEtcdNodes, String parameter) {
        KubernetesClusterNodeType nodeType = KubernetesClusterNodeType.valueOf(nodeTypeName.toUpperCase());
        if (DEFAULT.equals(nodeType)) {
            throw new InvalidParameterValueException(String.format("%s takes the node types control, worker and etcd", parameter));
        }
        if (ETCD.equals(nodeType) && !hasEtcdNodes) {
            throw new InvalidParameterValueException(String.format("%s: the cluster has no etcd nodes", parameter));
        }
        return nodeType;
    }

    /**
     * Whether a rollout replaces a node with a new one: a control or etcd node whose template differs from that of its
     * type, and with surge, a worker node whose template differs or a node whose root disk is to shrink
     */
    protected boolean isReplacedInRollout(KubernetesClusterVO cluster, KubernetesClusterNodeType nodeType, VMInstanceVO vm, boolean surge) {
        Long templateId = getNodeTypeTemplateId(cluster, nodeType);
        if (templateId != null && templateId != vm.getTemplateId() && (WORKER != nodeType || surge)) {
            return true;
        }
        List<VolumeVO> roots = surge ? volumeDao.findByInstanceAndType(vm.getId(), Volume.Type.ROOT) : List.of();
        return !roots.isEmpty() && KubernetesClusterRollingUpdateWorker.isRootDiskLarger(roots.get(0).getSize(),
                KubernetesClusterUtil.getNodeRootDiskSize(cluster, nodeType), templateDao.findById(templateId != null ? templateId : vm.getTemplateId()));
    }

    /**
     * Refuses a rollout of a root disk size that would shrink the root disk of a node, unless the rollout replaces the
     * nodes of the type, or that its disk offering does not allow
     */
    protected void checkRootDiskSizeRollout(List<KubernetesClusterVmMapVO> vmMaps, KubernetesClusterNodeType nodeType, long sizeGb, boolean replaced) {
        for (KubernetesClusterVmMapVO vmMap : vmMaps) {
            if (vmMap.isExternalNode() || KubernetesClusterUtil.getNodeType(vmMap) != nodeType) {
                continue;
            }
            List<VolumeVO> roots = volumeDao.findByInstanceAndType(vmMap.getVmId(), Volume.Type.ROOT);
            if (CollectionUtils.isEmpty(roots) || roots.get(0).getSize() == null) {
                continue;
            }
            VMInstanceVO vm = vmInstanceDao.findById(vmMap.getVmId());
            String name = vm == null ? String.valueOf(vmMap.getVmId()) : vm.getHostName();
            if (roots.get(0).getSize() > (sizeGb << 30)) {
                if (replaced) {
                    continue;
                }
                throw new InvalidParameterValueException(String.format("The root disk of node %s is larger than %d GB, and a rollout only grows root disks, " +
                        "but with surge=true for the nodes it can replace. Use rollout=false to only store the size for new nodes", name, sizeGb));
            }
            DiskOfferingVO diskOffering = roots.get(0).getSize() < (sizeGb << 30) ? diskOfferingDao.findById(roots.get(0).getDiskOfferingId()) : null;
            if (diskOffering != null && diskOffering.getDiskSizeStrictness()) {
                throw new InvalidParameterValueException(String.format("The root disk of node %s can not be grown, as the size of its disk offering %s is strictly fixed",
                        name, diskOffering.getName()));
            }
        }
    }

    protected void storeNodeTypeSettings(KubernetesClusterVO cluster, UpdateKubernetesClusterCmd cmd) {
        for (Map.Entry<String, Long> entry : Objects.requireNonNullElse(cmd.getServiceOfferingNodeTypeMap(), Map.<String, Long>of()).entrySet()) {
            setNodeTypeServiceOfferingId(cluster, KubernetesClusterNodeType.valueOf(entry.getKey().toUpperCase()), entry.getValue());
        }
        for (Map.Entry<String, Long> entry : Objects.requireNonNullElse(cmd.getRootDiskSizeNodeTypeMap(), Map.<String, Long>of()).entrySet()) {
            setNodeTypeRootDiskSize(cluster, KubernetesClusterNodeType.valueOf(entry.getKey().toUpperCase()), entry.getValue());
        }
        for (Map.Entry<String, List<Long>> entry : Objects.requireNonNullElse(cmd.getAffinityGroupNodeTypeMap(), Map.<String, List<Long>>of()).entrySet()) {
            String nodeType = entry.getKey().toUpperCase();
            kubernetesClusterAffinityGroupMapDao.removeByClusterIdAndNodeType(cluster.getId(), nodeType);
            persistAffinityGroupMappings(cluster.getId(), Map.of(nodeType, new ArrayList<>(new LinkedHashSet<>(entry.getValue()))));
        }
        for (Map.Entry<String, Long> entry : Objects.requireNonNullElse(cmd.getTemplateNodeTypeMap(), Map.<String, Long>of()).entrySet()) {
            setNodeTypeTemplateId(cluster, KubernetesClusterNodeType.valueOf(entry.getKey().toUpperCase()), entry.getValue());
        }
        syncClusterServiceOfferingWithNodeOfferings(cluster);
        kubernetesClusterDao.update(cluster.getId(), cluster);
    }

    /**
     * Once every node type that has nodes is on the same offering, and every node VM has it, it becomes the offering of
     * the cluster. Otherwise the offering of the cluster stays as it is: a scale takes it as the offering the nodes
     * should run, so it never names one they have yet to be restarted with. Returns whether it changed; the caller
     * stores the cluster.
     */
    protected boolean syncClusterServiceOfferingWithNodeOfferings(KubernetesClusterVO cluster) {
        Long commonOfferingId = KubernetesClusterUtil.getCommonNodeServiceOfferingId(cluster);
        if (commonOfferingId == null || commonOfferingId.equals(cluster.getServiceOfferingId())) {
            return false;
        }
        for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            VMInstanceVO vm = vmMap.isExternalNode() ? null : vmInstanceDao.findById(vmMap.getVmId());
            if (vm != null && !VirtualMachine.State.Destroyed.equals(vm.getState()) && !VirtualMachine.State.Expunging.equals(vm.getState())
                    && vm.getServiceOfferingId() != commonOfferingId) {
                return false;
            }
        }
        logger.info("Changing the service offering ID of Kubernetes cluster {} from {} to {}, the offering of all its nodes",
                cluster, cluster.getServiceOfferingId(), commonOfferingId);
        cluster.setServiceOfferingId(commonOfferingId);
        return true;
    }

    /** Makes the offering every node VM has, once it is the offering of their types, the offering of the cluster */
    public void syncClusterServiceOffering(long clusterId) {
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(clusterId);
        if (cluster == null || !syncClusterServiceOfferingWithNodeOfferings(cluster)) {
            return;
        }
        KubernetesClusterVO update = kubernetesClusterDao.createForUpdate(clusterId);
        update.setServiceOfferingId(cluster.getServiceOfferingId());
        kubernetesClusterDao.update(clusterId, update);
    }

    /** Whether a VM can be deployed or restored from a template in a zone, as restoreVirtualMachine checks it */
    public boolean isTemplateReadyInZone(VMTemplateVO template, long zoneId) {
        if (!template.isDirectDownload()) {
            return templateDataStoreDao.findByTemplateZoneReady(template.getId(), zoneId) != null;
        }
        TemplateDataStoreVO store = templateDataStoreDao.findByTemplate(template.getId(), DataStoreRole.Image);
        return store != null && VMTemplateStorageResourceAssoc.Status.BYPASSED.equals(store.getDownloadState());
    }

    /**
     * Whether the owner can deploy new nodes from a system VM template the cluster does not use yet: the one ready in
     * the zone now, which CKS lets the owner use while a scale deploys nodes, as long as a control or etcd node type
     * still has the cluster's own template once the given templates are stored, as CKS checks before it does. It is
     * not granted when no system VM template is ready in the zone.
     */
    protected boolean isSystemTemplateGrantedForNewNodes(KubernetesClusterVO cluster, VMTemplateVO template, VMTemplateVO clusterTemplate,
                                                         KubernetesSupportedVersion version, Map<String, Long> templates) {
        Long controlTemplateId = templates.getOrDefault(CONTROL.name(), cluster.getControlNodeTemplateId());
        Long etcdTemplateId = templates.getOrDefault(ETCD.name(), cluster.getEtcdNodeTemplateId());
        if (clusterTemplate == null || !(Objects.equals(controlTemplateId, cluster.getTemplateId()) || Objects.equals(etcdTemplateId, cluster.getTemplateId()))) {
            return false;
        }
        try {
            VMTemplateVO current = getKubernetesServiceTemplate(dataCenterDao.findById(cluster.getZoneId()), clusterTemplate.getHypervisorType(), null, DEFAULT, version);
            return current != null && current.getId() == template.getId();
        } catch (CloudRuntimeException e) {
            return false;
        }
    }

    protected void setNodeTypeTemplateId(KubernetesClusterVO cluster, KubernetesClusterNodeType nodeType, Long templateId) {
        if (CONTROL == nodeType) {
            cluster.setControlNodeTemplateId(templateId);
        } else if (WORKER == nodeType) {
            cluster.setWorkerNodeTemplateId(templateId);
        } else if (ETCD == nodeType) {
            cluster.setEtcdNodeTemplateId(templateId);
        }
    }

    /** The template of a node type, or null if it has none of its own */
    public Long getNodeTypeTemplateId(KubernetesCluster cluster, KubernetesClusterNodeType nodeType) {
        if (CONTROL == nodeType) {
            return cluster.getControlNodeTemplateId();
        }
        return WORKER == nodeType ? cluster.getWorkerNodeTemplateId() : cluster.getEtcdNodeTemplateId();
    }

    protected void setNodeTypeServiceOfferingId(KubernetesClusterVO cluster, KubernetesClusterNodeType nodeType, Long serviceOfferingId) {
        if (CONTROL == nodeType) {
            cluster.setControlNodeServiceOfferingId(serviceOfferingId);
        } else if (WORKER == nodeType) {
            cluster.setWorkerNodeServiceOfferingId(serviceOfferingId);
        } else if (ETCD == nodeType) {
            cluster.setEtcdNodeServiceOfferingId(serviceOfferingId);
        }
    }

    protected void setNodeTypeRootDiskSize(KubernetesClusterVO cluster, KubernetesClusterNodeType nodeType, Long rootDiskSize) {
        if (CONTROL == nodeType) {
            cluster.setControlNodeRootDiskSize(rootDiskSize);
        } else if (WORKER == nodeType) {
            cluster.setWorkerNodeRootDiskSize(rootDiskSize);
        } else if (ETCD == nodeType) {
            cluster.setEtcdNodeRootDiskSize(rootDiskSize);
        }
    }

    /**
     * A cluster created before its node types had settings of their own has a service offering only for the whole
     * cluster. It is copied to the node types, so that a change to one node type keeps the others as they are. Templates
     * are not copied: a node type gets one when it is given one. A node type with no affinity groups of its
     * own gets those its nodes all have, if any, so that a rollout does not take them away. Nothing changes for node
     * types that have their settings already.
     */
    public void convertToNodeTypeSettings(KubernetesClusterVO cluster) {
        for (KubernetesClusterNodeType nodeType : copyServiceOfferingToNodeTypes(cluster)) {
            logger.info("Copied the service offering of Kubernetes cluster {} to its {} nodes", cluster, nodeType.name().toLowerCase());
        }
        for (KubernetesClusterNodeType nodeType : getNodeTypes(cluster)) {
            if (CollectionUtils.isNotEmpty(getNodeTypeAffinityGroupIds(cluster.getId(), nodeType))) {
                continue;
            }
            Set<Long> common = null;
            for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
                if (vmMap.isExternalNode() || KubernetesClusterUtil.getNodeType(vmMap) != nodeType) {
                    continue;
                }
                Set<Long> groups = getVmAffinityGroupIds(vmMap.getVmId(), false);
                if (common != null && !common.equals(groups)) {
                    common = null;
                    break;
                }
                common = groups;
            }
            if (CollectionUtils.isNotEmpty(common)) {
                persistAffinityGroupMappings(cluster.getId(), Map.of(nodeType.name(), new ArrayList<>(common)));
                logger.info("Recorded the affinity groups {} of the {} nodes of Kubernetes cluster {} as those of their type", common, nodeType.name().toLowerCase(), cluster);
            }
        }
        kubernetesClusterDao.update(cluster.getId(), cluster);
    }

    protected List<KubernetesClusterNodeType> getNodeTypes(KubernetesCluster cluster) {
        boolean hasEtcdNodes = cluster.getEtcdNodeCount() != null && cluster.getEtcdNodeCount() > 0;
        return hasEtcdNodes ? List.of(CONTROL, WORKER, ETCD) : List.of(CONTROL, WORKER);
    }

    /** Gives the node types with no service offering of their own that of the cluster, and returns them */
    protected List<KubernetesClusterNodeType> copyServiceOfferingToNodeTypes(KubernetesClusterVO cluster) {
        List<KubernetesClusterNodeType> copied = new ArrayList<>();
        for (KubernetesClusterNodeType nodeType : getNodeTypes(cluster)) {
            if (getNodeTypeServiceOfferingIdIfSet(cluster, nodeType) == null && cluster.getServiceOfferingId() != null) {
                setNodeTypeServiceOfferingId(cluster, nodeType, cluster.getServiceOfferingId());
                copied.add(nodeType);
            }
        }
        return copied;
    }

    /** Whether every node type of the cluster has a service offering of its own */
    public boolean hasNodeTypeServiceOfferings(KubernetesCluster cluster) {
        return getNodeTypes(cluster).stream().allMatch(type -> getNodeTypeServiceOfferingIdIfSet(cluster, type) != null);
    }

    public Long getNodeTypeServiceOfferingIdIfSet(KubernetesCluster cluster, KubernetesClusterNodeType nodeType) {
        if (CONTROL == nodeType) {
            return cluster.getControlNodeServiceOfferingId();
        }
        return WORKER == nodeType ? cluster.getWorkerNodeServiceOfferingId() : cluster.getEtcdNodeServiceOfferingId();
    }

    /** The service offering the nodes of a type get: their own, or else the one of the cluster */
    public Long getNodeTypeServiceOfferingId(KubernetesCluster cluster, KubernetesClusterNodeType nodeType) {
        Long offeringId = getNodeTypeServiceOfferingIdIfSet(cluster, nodeType);
        return offeringId != null ? offeringId : cluster.getServiceOfferingId();
    }

    public List<Long> getNodeTypeAffinityGroupIds(long clusterId, KubernetesClusterNodeType nodeType) {
        return new ArrayList<>(Objects.requireNonNullElse(kubernetesClusterAffinityGroupMapDao.listAffinityGroupIdsByClusterIdAndNodeType(clusterId, nodeType.name()),
                List.of()));
    }

    /**
     * The affinity groups, other than explicit dedication, that the nodes of a type are to have, or null if the type
     * has none of those recorded, in which case the nodes keep theirs: its nodes may have differed when it got its
     * settings. CKS gives the nodes their explicit dedication group on its own.
     */
    public Set<Long> getNodeTypeWantedAffinityGroupIds(long clusterId, KubernetesClusterNodeType nodeType) {
        Set<Long> groupIds = filterAffinityGroupIds(getNodeTypeAffinityGroupIds(clusterId, nodeType), false);
        return groupIds.isEmpty() ? null : groupIds;
    }

    /**
     * The affinity groups of a VM: either the explicit dedication groups, which CKS gives the nodes of a dedicated
     * domain or account on its own, or the others
     */
    public Set<Long> getVmAffinityGroupIds(long vmId, boolean explicitDedication) {
        return filterAffinityGroupIds(affinityGroupVMMapDao.listAffinityGroupIdsByVmId(vmId), explicitDedication);
    }

    protected Set<Long> filterAffinityGroupIds(List<Long> ids, boolean explicitDedication) {
        Set<Long> groupIds = new LinkedHashSet<>();
        for (Long groupId : Objects.requireNonNullElse(ids, List.<Long>of())) {
            AffinityGroupVO group = affinityGroupDao.findById(groupId);
            if (group != null && EXPLICIT_DEDICATION_AFFINITY_TYPE.equals(group.getType()) == explicitDedication) {
                groupIds.add(groupId);
            }
        }
        return groupIds;
    }

    /**
     * Why a node differs from the settings of its node type, or null if it does not: its template, its service offering,
     * a root disk smaller than the size of the type (only a rollout with surge shrinks disks), or its affinity groups
     */
    public String getNodeOutOfDateReason(KubernetesCluster cluster, KubernetesClusterVmMapVO vmMap, VMInstanceVO vm) {
        KubernetesClusterNodeType nodeType = KubernetesClusterUtil.getNodeType(vmMap);
        Long templateId = getNodeTypeTemplateId(cluster, nodeType);
        if (templateId != null && templateId != vm.getTemplateId()) {
            return "its template differs";
        }
        Long offeringId = getNodeTypeServiceOfferingId(cluster, nodeType);
        if (offeringId != null && offeringId != vm.getServiceOfferingId()) {
            return "its service offering differs";
        }
        long sizeGb = KubernetesClusterUtil.getNodeRootDiskSize(cluster, nodeType);
        if (sizeGb > 0) {
            List<VolumeVO> roots = volumeDao.findByInstanceAndType(vm.getId(), Volume.Type.ROOT);
            if (CollectionUtils.isNotEmpty(roots) && roots.get(0).getSize() != null && roots.get(0).getSize() < (sizeGb << 30)) {
                return String.format("its root disk is smaller than %d GB", sizeGb);
            }
        }
        Set<Long> wanted = getNodeTypeWantedAffinityGroupIds(cluster.getId(), nodeType);
        if (wanted != null && !wanted.equals(getVmAffinityGroupIds(vm.getId(), false))) {
            return "its affinity groups differ";
        }
        return null;
    }

    private boolean hasNodeSettings(UpdateKubernetesClusterCmd cmd) {
        return !cmd.getComponentArgs().isEmpty() || cmd.getKubeletConfig() != null || !cmd.getResetNodeSettings().isEmpty();
    }

    /**
     * Refuses node settings that are not valid, or would be given and reset at once; a cluster needs the Kubernetes
     * version node settings need at create to take any
     */
    protected void validateNodeSettingsUpdate(UpdateKubernetesClusterCmd cmd, KubernetesClusterVO cluster) {
        if (!hasNodeSettings(cmd)) {
            return;
        }
        Set<String> given = new HashSet<>();
        cmd.getComponentArgs().forEach((component, args) -> {
            KubeadmConfigBuilder.validateArgs(component, args);
            given.add(component.getParameter());
        });
        if (cmd.getKubeletConfig() != null) {
            if (KubeadmConfigBuilder.normalizeKubeletConfig(cmd.getKubeletConfig()) == null) {
                throw new InvalidParameterValueException(String.format("%s can not be empty; pass it in %s to remove it", ApiConstants.KUBELET_CONFIG,
                        ApiConstants.RESET_NODE_SETTINGS));
            }
            given.add(ApiConstants.KUBELET_CONFIG);
        }
        if ((given.contains(ApiConstants.ETCD_ARGS) || cmd.getResetNodeSettings().contains(ApiConstants.ETCD_ARGS))
                && KubernetesClusterUtil.isEtcdOnOwnNodes(cluster) && hasExternalLoadBalancer(cluster.getId())) {
            throw new InvalidParameterValueException(String.format("%s can not change on this cluster: its etcd nodes can not be reached over SSH behind the " +
                    "external load balancer", ApiConstants.ETCD_ARGS));
        }
        if (cmd.getKubeletConfig() != null || cmd.getResetNodeSettings().contains(ApiConstants.KUBELET_CONFIG)) {
            KubernetesClusterDetailsVO stored = kubernetesClusterDetailsDao.findDetail(cluster.getId(), ApiConstants.KUBELET_CONFIG);
            String field = KubernetesNodeSettings.getChangedCheckpointedField(stored == null ? null : stored.getValue(),
                    cmd.getKubeletConfig() == null ? null : KubeadmConfigBuilder.normalizeKubeletConfig(cmd.getKubeletConfig()));
            if (field != null) {
                throw new InvalidParameterValueException(String.format("%s can only be set when the cluster is created: the kubelet keeps it in a checkpoint and does " +
                        "not start with another value", field));
            }
        }
        for (String parameter : cmd.getResetNodeSettings()) {
            if (!KubernetesNodeSettings.PARAMETERS.contains(parameter)) {
                throw new InvalidParameterValueException(String.format("%s takes %s, not %s", ApiConstants.RESET_NODE_SETTINGS, NODE_SETTINGS_UPDATE_PARAMETERS, parameter));
            }
            if (given.contains(parameter)) {
                throw new InvalidParameterValueException(String.format("%s is both given and in %s", parameter, ApiConstants.RESET_NODE_SETTINGS));
            }
        }
        if (given.isEmpty()) {
            return;
        }
        checkNodeSettingsVersion(kubernetesSupportedVersionDao.findById(cluster.getKubernetesVersionId()), NODE_SETTINGS_UPDATE_PARAMETERS);
    }

    /**
     * Stores the node settings of the command. Before the first change, it records what the cluster was created with:
     * the flags and fields CKS set, which it is to manage from then on, and the settings its nodes and kubeadm
     * configuration hold, which a rollout brings to the new ones.
     */
    protected void storeNodeSettings(KubernetesClusterVO cluster, UpdateKubernetesClusterCmd cmd) {
        if (!hasNodeSettings(cmd)) {
            return;
        }
        final long clusterId = cluster.getId();
        Map<String, String> before = getNodeSettings(clusterId);
        // a cluster with no node yet (created without starting it) builds its nodes with the new settings
        final boolean hasNodes = !kubernetesClusterVmMapDao.listByClusterId(clusterId).isEmpty();
        if (hasNodes && kubernetesClusterDetailsDao.findDetail(clusterId, KubernetesNodeSettings.MANAGED_DETAIL) == null) {
            kubernetesClusterDetailsDao.addDetail(clusterId, KubernetesNodeSettings.MANAGED_DETAIL,
                    KubernetesNodeSettings.namesToJson(KubernetesNodeSettings.getNames(before, hasAuditPolicy(clusterId))), false);
        }
        if (hasNodes && kubernetesClusterDetailsDao.findDetail(clusterId, KubernetesNodeSettings.APPLIED_DETAIL) == null) {
            kubernetesClusterDetailsDao.addDetail(clusterId, KubernetesNodeSettings.APPLIED_DETAIL,
                    KubernetesNodeSettings.digestsToJson(KubernetesNodeSettings.digests(before, KubernetesClusterUtil.isEtcdOnOwnNodes(cluster))), false);
        }
        cmd.getComponentArgs().forEach((component, args) ->
                kubernetesClusterDetailsDao.addDetail(clusterId, component.getParameter(), KubeadmConfigBuilder.argsToJson(args), true));
        if (cmd.getKubeletConfig() != null) {
            kubernetesClusterDetailsDao.addDetail(clusterId, ApiConstants.KUBELET_CONFIG, KubeadmConfigBuilder.normalizeKubeletConfig(cmd.getKubeletConfig()), true);
        }
        for (String parameter : cmd.getResetNodeSettings()) {
            kubernetesClusterDetailsDao.removeDetail(clusterId, parameter);
        }
        logger.info("Stored the node settings {} of Kubernetes cluster {}, reset {}", cmd.getComponentArgs().keySet(), cluster, cmd.getResetNodeSettings());
    }

    /** The node settings of a cluster that are set, by parameter, see {@link KubernetesNodeSettings#PARAMETERS} */
    public Map<String, String> getNodeSettings(long clusterId) {
        Map<String, String> settings = new HashMap<>(kubernetesClusterDetailsDao.listDetailsKeyPairs(clusterId, KubernetesNodeSettings.PARAMETERS));
        settings.values().removeIf(StringUtils::isEmpty);
        return settings;
    }

    public boolean hasAuditPolicy(long clusterId) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(clusterId, ApiConstants.AUDIT_POLICY);
        return detail != null && StringUtils.isNotEmpty(detail.getValue());
    }

    /**
     * The digests, by node type, of the node settings the kubeadm configuration of the cluster holds, which the nodes
     * that join it get: those it was created with until settings are changed, then those a rollout applied last
     */
    public Map<String, String> getAppliedNodeSettingsDigests(KubernetesCluster cluster, Map<String, String> settings) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(cluster.getId(), KubernetesNodeSettings.APPLIED_DETAIL);
        Map<String, String> applied = detail == null ? null : KubernetesNodeSettings.digestsFromJson(detail.getValue());
        return applied != null ? applied : KubernetesNodeSettings.digests(settings, KubernetesClusterUtil.isEtcdOnOwnNodes(cluster));
    }

    /** The digest of the node settings a node runs with: those applied to it, or else those of the kubeadm configuration it joined with */
    public String getNodeSettingsDigest(KubernetesClusterVmMapVO vmMap, Map<String, String> applied) {
        VMInstanceDetailVO detail = vmInstanceDetailsDao.findDetail(vmMap.getVmId(), KubernetesNodeSettings.NODE_DETAIL);
        return detail != null ? detail.getValue() : applied.get(KubernetesClusterUtil.getNodeType(vmMap).name());
    }

    /** The nodes CKS manages that do not run with the node settings of the cluster */
    public List<KubernetesClusterVmMapVO> getNodesWithOutOfDateSettings(KubernetesCluster cluster) {
        if (kubernetesClusterDetailsDao.findDetail(cluster.getId(), KubernetesNodeSettings.APPLIED_DETAIL) == null) {
            // the settings never changed: every node has those the cluster was created with
            return List.of();
        }
        Map<String, String> settings = getNodeSettings(cluster.getId());
        Map<String, String> applied = getAppliedNodeSettingsDigests(cluster, settings);
        Map<String, String> wanted = KubernetesNodeSettings.digests(settings, KubernetesClusterUtil.isEtcdOnOwnNodes(cluster));
        List<KubernetesClusterVmMapVO> outOfDate = new ArrayList<>();
        for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            if (!vmMap.isExternalNode() && !Objects.equals(getNodeSettingsDigest(vmMap, applied), wanted.get(KubernetesClusterUtil.getNodeType(vmMap).name()))) {
                outOfDate.add(vmMap);
            }
        }
        return outOfDate;
    }

    protected Set<Long> getVmIdsWithOutOfDateSettings(KubernetesCluster cluster) {
        return getNodesWithOutOfDateSettings(cluster).stream().map(KubernetesClusterVmMapVO::getVmId).collect(Collectors.toSet());
    }

    protected Map<KubernetesClusterNodeType, Integer> countOutOfDateNodes(KubernetesCluster cluster) {
        return countOutOfDateNodes(cluster, getVmIdsWithOutOfDateSettings(cluster));
    }

    /** The nodes of each type that differ from the settings of their type, or do not run with the node settings of the cluster */
    protected Map<KubernetesClusterNodeType, Integer> countOutOfDateNodes(KubernetesCluster cluster, Set<Long> settingsOutOfDate) {
        Map<KubernetesClusterNodeType, Integer> counts = new HashMap<>(Map.of(CONTROL, 0, WORKER, 0));
        if (KubernetesClusterUtil.isEtcdOnOwnNodes(cluster)) {
            counts.put(ETCD, 0);
        }
        for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(cluster.getId())) {
            VMInstanceVO vm = vmMap.isExternalNode() ? null : vmInstanceDao.findById(vmMap.getVmId());
            if (vm != null && (getNodeOutOfDateReason(cluster, vmMap, vm) != null || settingsOutOfDate.contains(vm.getId()))) {
                counts.merge(KubernetesClusterUtil.getNodeType(vmMap), 1, Integer::sum);
            }
        }
        return counts;
    }

    /** Counts the CPU cores and memory of a cluster from the service offerings its VMs have */
    public void updateKubernetesClusterCapacity(long clusterId) {
        long cores = 0;
        long memory = 0;
        for (KubernetesClusterVmMapVO vmMap : kubernetesClusterVmMapDao.listByClusterId(clusterId)) {
            VMInstanceVO vm = vmInstanceDao.findById(vmMap.getVmId());
            ServiceOffering offering = vm == null ? null : serviceOfferingDao.findByIdIncludingRemoved(vm.getId(), vm.getServiceOfferingId());
            if (offering != null) {
                cores += Objects.requireNonNullElse(offering.getCpu(), 0);
                memory += Objects.requireNonNullElse(offering.getRamSize(), 0);
            }
        }
        KubernetesClusterVO update = kubernetesClusterDao.createForUpdate(clusterId);
        update.setCores(cores);
        update.setMemory(memory);
        kubernetesClusterDao.update(clusterId, update);
    }

    // migrations

    protected static final String MIGRATIONS_LOCK = "KubernetesCluster.Migrations.Lock";
    protected static final int MIGRATIONS_LOCK_TIMEOUT = 3;
    protected static final String MIGRATION_APPLIED = "Applied";
    protected static final String MIGRATION_PENDING = "Pending";
    private List<KubernetesClusterMigration> migrations;

    /**
     * The migrations, in order: those of a scope are applied in this order, the database ones first, then the cluster
     * ones, then the node ones in a single rolling pass. A new one goes at the end, with an ID never used before; one
     * that needs code that is not there yet is added with that code.
     */
    protected List<KubernetesClusterMigration> createMigrations() {
        return List.of(new NodeTypeSettingsMigration(this), new DynamicScalingMigration(this), new HeadlampMigration(this),
                new DeleteForeverJoinTokenMigration(this), new ExternalCloudProviderMigration(this), new PinnedAddonsMigration(this),
                new OwnApiKeyPairMigration(this), new HaOfferingMigration(this));
    }

    public synchronized List<KubernetesClusterMigration> getMigrations() {
        if (migrations == null) {
            migrations = createMigrations().stream().map(migration -> (KubernetesClusterMigration) ComponentContext.inject(migration)).collect(Collectors.toList());
        }
        return migrations;
    }

    public void markMigrationApplied(long clusterId, String migrationId) {
        if (kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(clusterId, migrationId) != null) {
            return;
        }
        try {
            kubernetesClusterMigrationDao.persist(new KubernetesClusterMigrationVO(clusterId, migrationId));
        } catch (RuntimeException e) {
            // recorded at the same time by another caller
            if (kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(clusterId, migrationId) == null) {
                throw e;
            }
        }
    }

    protected Map<String, KubernetesClusterMigrationVO> getAppliedMigrations(long clusterId) {
        return kubernetesClusterMigrationDao.listByClusterId(clusterId).stream()
                .collect(Collectors.toMap(KubernetesClusterMigrationVO::getMigrationId, applied -> applied, (a, b) -> a));
    }

    /** Applies the pending database migrations of every CloudManaged cluster, as the management server starts */
    public class KubernetesClusterMigrationRunner extends ManagedContextRunnable {
        @Override
        protected void runInContext() {
            if (!KubernetesServiceEnabled.value()) {
                return;
            }
            GlobalLock lock = GlobalLock.getInternLock(MIGRATIONS_LOCK);
            try {
                if (!lock.lock(MIGRATIONS_LOCK_TIMEOUT)) {
                    logger.info("Not applying the database migrations of Kubernetes clusters, as another management server is applying them");
                    return;
                }
                try {
                    applyDatabaseMigrations();
                } finally {
                    lock.unlock();
                }
            } finally {
                lock.releaseRef();
            }
        }
    }

    protected void applyDatabaseMigrations() {
        for (KubernetesClusterVO cluster : kubernetesClusterDao.listAll()) {
            if (!KubernetesCluster.ClusterType.CloudManaged.equals(cluster.getClusterType())) {
                continue;
            }
            try {
                applyDatabaseMigrations(cluster.getId());
            } catch (Exception e) {
                logger.warn("Failed to apply the database migrations of Kubernetes cluster {}", cluster, e);
            }
        }
    }

    /**
     * Applies the pending database migrations of a cluster, in order, each with the cluster locked and recorded as it
     * is applied. A cluster with an operation in progress, which may work from what they change, is left for later.
     */
    protected void applyDatabaseMigrations(long clusterId) {
        Set<String> recorded = getAppliedMigrations(clusterId).keySet();
        for (KubernetesClusterMigration migration : getMigrations()) {
            if (migration.getScope() != KubernetesClusterMigration.Scope.DATABASE || recorded.contains(migration.getId())) {
                continue;
            }
            boolean applied = Transaction.execute(new TransactionCallback<Boolean>() {
                @Override
                public Boolean doInTransaction(TransactionStatus status) {
                    KubernetesClusterVO cluster = kubernetesClusterDao.lockRow(clusterId, true);
                    if (cluster == null || cluster.getRemoved() != null) {
                        return false;
                    }
                    if (kubernetesClusterMigrationDao.findByClusterIdAndMigrationId(clusterId, migration.getId()) != null) {
                        return true;
                    }
                    if (OPERATION_STATES.contains(cluster.getState()) || KubernetesCluster.State.Destroying.equals(cluster.getState())
                            || KubernetesCluster.State.Destroyed.equals(cluster.getState())) {
                        logger.info("Not applying migration {} to Kubernetes cluster {} while it is {}", migration.getId(), cluster, cluster.getState());
                        return false;
                    }
                    String reason = migration.checkPrecondition(cluster);
                    if (reason != null) {
                        logger.info("Not applying migration {} to Kubernetes cluster {}: {}", migration.getId(), cluster, reason);
                        return false;
                    }
                    migration.applyToDatabase(cluster);
                    if (!migration.verify(cluster, null)) {
                        throw new CloudRuntimeException(String.format("Migration %s did not change Kubernetes cluster %s as expected", migration.getId(), cluster.getName()));
                    }
                    // no other caller records it while the cluster is locked
                    kubernetesClusterMigrationDao.persist(new KubernetesClusterMigrationVO(clusterId, migration.getId()));
                    logger.info("Applied migration {} to Kubernetes cluster {}", migration.getId(), cluster);
                    return true;
                }
            });
            if (!applied) {
                return;
            }
        }
    }

    protected KubernetesClusterVO getMigratableCluster(Long clusterId, String cmdName, SecurityChecker.AccessType accessType) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(clusterId);
        if (cluster == null || cluster.getRemoved() != null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), accessType, false, cluster);
        if (!isCommandSupported(cluster, cmdName)) {
            throw new InvalidParameterValueException(String.format("Migrations are not supported for an externally managed cluster (%s)", cluster.getName()));
        }
        return cluster;
    }

    @Override
    public ListResponse<KubernetesClusterMigrationResponse> listKubernetesClusterMigrations(ListKubernetesClusterMigrationsCmd cmd) {
        KubernetesClusterVO cluster = getMigratableCluster(cmd.getId(), cmd.getActualCommandName(), SecurityChecker.AccessType.ListEntry);
        Map<String, KubernetesClusterMigrationVO> applied = getAppliedMigrations(cluster.getId());
        List<KubernetesClusterMigrationResponse> responses = new ArrayList<>();
        for (KubernetesClusterMigration migration : getMigrations()) {
            KubernetesClusterMigrationResponse response = new KubernetesClusterMigrationResponse();
            response.setId(migration.getId());
            response.setDescription(migration.getDescription());
            response.setScope(migration.getScope().name());
            response.setDisruptive(migration.isDisruptive());
            KubernetesClusterMigrationVO record = applied.get(migration.getId());
            response.setState(record == null ? MIGRATION_PENDING : MIGRATION_APPLIED);
            if (record != null) {
                response.setApplied(record.getApplied());
            } else {
                response.setUnmetPrecondition(getUnmetPrecondition(cluster, migration, applied.keySet()));
            }
            responses.add(response);
        }
        ListResponse<KubernetesClusterMigrationResponse> listResponse = new ListResponse<>();
        listResponse.setResponses(responses, responses.size());
        return listResponse;
    }

    /** What keeps a pending migration from being applied to the cluster now, or null */
    protected String getUnmetPrecondition(KubernetesClusterVO cluster, KubernetesClusterMigration migration, Set<String> applied) {
        String reason = checkMigrationPrecondition(cluster, migration);
        if (reason != null) {
            return reason;
        }
        KubernetesCluster.State state = cluster.getState();
        if (migration.getScope() != KubernetesClusterMigration.Scope.DATABASE) {
            for (KubernetesClusterMigration database : getMigrations()) {
                // applied first by applyKubernetesClusterMigrations, unless something keeps it from it
                String unmet = database.getScope() == KubernetesClusterMigration.Scope.DATABASE && !applied.contains(database.getId())
                        ? getUnmetPrecondition(cluster, database, applied) : null;
                if (unmet != null) {
                    return String.format("the database migration %s, which comes first, can not be applied: %s", database.getId(), unmet);
                }
            }
        }
        if (migration.getScope() == KubernetesClusterMigration.Scope.DATABASE) {
            return OPERATION_STATES.contains(state) || KubernetesCluster.State.Destroying.equals(state) || KubernetesCluster.State.Destroyed.equals(state)
                    ? String.format("the cluster is %s", state) : null;
        }
        return KubernetesCluster.State.Running.equals(state) || KubernetesCluster.State.Alert.equals(state) ? null
                : String.format("the cluster is %s, not Running or Alert", state);
    }

    /**
     * The pending cluster and node migrations to apply, in their order: the requested ones, or all those whose
     * precondition is met. None while a database migration is pending, as the others come after them.
     */
    protected List<KubernetesClusterMigration> selectMigrations(KubernetesClusterVO cluster, List<String> requested) {
        Set<String> known = getMigrations().stream().map(KubernetesClusterMigration::getId).collect(Collectors.toSet());
        for (String id : Objects.requireNonNullElse(requested, List.<String>of())) {
            if (!known.contains(id)) {
                throw new InvalidParameterValueException(String.format("Unknown migration %s, the migrations are %s", id, known));
            }
        }
        Set<String> applied = getAppliedMigrations(cluster.getId()).keySet();
        List<KubernetesClusterMigration> selected = new ArrayList<>();
        for (KubernetesClusterMigration migration : getMigrations()) {
            if (applied.contains(migration.getId())) {
                continue;
            }
            if (migration.getScope() == KubernetesClusterMigration.Scope.DATABASE) {
                // applied just before, unless something kept it from it; the others come after it
                String reason = migration.checkPrecondition(cluster);
                throw new InvalidParameterValueException(String.format("Migration %s can not be applied to Kubernetes cluster %s: %s", migration.getId(),
                        cluster.getName(), reason != null ? reason : String.format("it is %s, or an earlier database migration is pending", cluster.getState())));
            }
            boolean named = CollectionUtils.isNotEmpty(requested);
            if (named && !requested.contains(migration.getId())) {
                continue;
            }
            String reason = checkMigrationPrecondition(cluster, migration);
            if (reason != null && named) {
                throw new InvalidParameterValueException(String.format("Migration %s can not be applied to Kubernetes cluster %s: %s", migration.getId(), cluster.getName(), reason));
            }
            if (reason != null) {
                logger.info("Not applying migration {} to Kubernetes cluster {}: {}", migration.getId(), cluster, reason);
                continue;
            }
            selected.add(migration);
        }
        return selected;
    }

    @Override
    @ActionEvent(eventType = KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_MIGRATE,
            eventDescription = "applying migrations to Kubernetes cluster", async = true)
    public boolean applyKubernetesClusterMigrations(ApplyKubernetesClusterMigrationsCmd cmd) throws CloudRuntimeException {
        KubernetesClusterVO cluster = getMigratableCluster(cmd.getId(), cmd.getActualCommandName(), SecurityChecker.AccessType.OperateEntry);
        if (cmd.getMaxUnavailable() != null && cmd.getMaxUnavailable() < 1) {
            throw new InvalidParameterValueException(String.format("%s must be at least 1", ApiConstants.MAX_UNAVAILABLE));
        }
        try {
            applyDatabaseMigrations(cluster.getId());
        } catch (CloudRuntimeException e) {
            throw new CloudRuntimeException(String.format("Failed to apply the database migrations of Kubernetes cluster %s: %s", cluster.getName(), e.getMessage()), e);
        }
        cluster = kubernetesClusterDao.findById(cluster.getId());
        List<KubernetesClusterMigration> selected = selectMigrations(cluster, cmd.getMigrations());
        if (selected.isEmpty()) {
            logger.info("No migration to apply to Kubernetes cluster {}", cluster);
            return true;
        }
        if (!KubernetesCluster.State.Running.equals(cluster.getState()) && !KubernetesCluster.State.Alert.equals(cluster.getState())) {
            throw new InvalidParameterValueException(String.format("Migrations can only be applied to Kubernetes cluster %s while it is Running or Alert, it is %s",
                    cluster.getName(), cluster.getState()));
        }
        KubernetesClusterRollingUpdateWorker worker = createRollingUpdateWorker(cluster, cmd.getMaxUnavailable() == null ? 1 : cmd.getMaxUnavailable());
        worker.setMigrations(selected);
        // once Updating, the settings of the node types can not change
        worker.begin();
        try {
            checkMigrationRollout(kubernetesClusterDao.findById(cluster.getId()), selected);
        } catch (RuntimeException e) {
            worker.abort();
            throw e;
        }
        worker.rollout();
        // without a list, those that turn out not to apply yet, such as a cluster migration refused on the cluster, are
        // left pending and told of by the last error of the cluster
        Set<String> applied = getAppliedMigrations(cluster.getId()).keySet();
        List<String> pending = selected.stream().map(KubernetesClusterMigration::getId).filter(id -> !applied.contains(id)).collect(Collectors.toList());
        if (CollectionUtils.isNotEmpty(cmd.getMigrations()) && !pending.isEmpty()) {
            KubernetesClusterDetailsVO lastError = kubernetesClusterDetailsDao.findDetail(cluster.getId(), ROLLOUT_LAST_ERROR_DETAIL);
            throw new CloudRuntimeException(String.format("The migrations %s were not applied to Kubernetes cluster %s, the others were: %s", pending, cluster.getName(),
                    lastError == null ? "see the management server log" : lastError.getValue()));
        }
        return true;
    }

    /**
     * Checks, with the cluster Updating, what a rollout of migrations needs: the preconditions, which may have changed
     * since they were checked, and, for node migrations, that no node it can restart differs from the settings of its
     * type, as the rollout would restart it with them too
     */
    protected void checkMigrationRollout(KubernetesClusterVO cluster, List<KubernetesClusterMigration> selected) {
        for (KubernetesClusterMigration migration : selected) {
            String reason = checkMigrationPrecondition(cluster, migration);
            if (reason != null) {
                throw new InvalidParameterValueException(String.format("Migration %s can not be applied to Kubernetes cluster %s: %s", migration.getId(), cluster.getName(), reason));
            }
        }
    }

    /**
     * The precondition of the migration, and, for a node migration, that no node the rollout can restart differs from
     * the settings of its type, as the rollout would restart it with them too
     */
    protected String checkMigrationPrecondition(KubernetesClusterVO cluster, KubernetesClusterMigration migration) {
        String reason = migration.checkPrecondition(cluster);
        if (reason != null || migration.getScope() != KubernetesClusterMigration.Scope.NODE) {
            return reason;
        }
        Set<KubernetesClusterNodeType> unrollable = getUnrollableNodeTypes(cluster);
        return countOutOfDateNodes(cluster).entrySet().stream().anyMatch(entry -> entry.getValue() > 0 && !unrollable.contains(entry.getKey()))
                ? "some nodes differ from the settings of their type, restart them with updateKubernetesCluster rollout=true first" : null;
    }

    private void updateNodeCount(KubernetesClusterVO kubernetesCluster) {
        List<KubernetesClusterVmMapVO> nodeList = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());
        kubernetesCluster.setControlNodeCount(nodeList.stream().filter(KubernetesClusterVmMapVO::isControlNode).count());
        kubernetesCluster.setNodeCount(nodeList.size() - kubernetesCluster.getControlNodeCount());
        kubernetesClusterDao.persist(kubernetesCluster);
    }

    @Override
    public boolean addVmsToCluster(AddVirtualMachinesToKubernetesClusterCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        List<Long> vmIds = cmd.getVmIds();
        Long clusterId = cmd.getId();

        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(clusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID specified");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException("VM cannot be added to a CloudStack managed Kubernetes cluster");
        }

        // User should have access to both VM and Kubernetes cluster
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);

        for (Long vmId : vmIds) {
            VMInstanceVO vmInstance = vmInstanceDao.findById(vmId);
            if (vmInstance == null) {
                throw new InvalidParameterValueException("Invalid VM ID specified");
            }
            accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, vmInstance);
        }

        KubernetesClusterVmMapVO clusterVmMap = null;
        List<KubernetesClusterVmMapVO> clusterVmMapList = kubernetesClusterVmMapDao.listByClusterIdAndVmIdsIn(clusterId, vmIds);
        ArrayList<Long> alreadyExistingVmIds = new ArrayList<>();
        for (KubernetesClusterVmMapVO clusterVmMapVO : clusterVmMapList) {
            alreadyExistingVmIds.add(clusterVmMapVO.getVmId());
        }
        vmIds.removeAll(alreadyExistingVmIds);
        for (Long vmId : vmIds) {
            clusterVmMap = new KubernetesClusterVmMapVO(clusterId, vmId, cmd.isControlNode());
            kubernetesClusterVmMapDao.persist(clusterVmMap);
        }
        updateNodeCount(kubernetesCluster);
        return true;
    }

    @Override
    public boolean addNodesToKubernetesCluster(AddNodesToKubernetesClusterCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = validateCluster(cmd.getClusterId());
        long networkId = kubernetesCluster.getNetworkId();
        NetworkVO networkVO = networkDao.findById(networkId);
        List<Long> validNodeIds = validateNodes(cmd.getNodeIds(), networkId, networkVO.getName(), false);
        if (validNodeIds.isEmpty()) {
            throw new CloudRuntimeException("No valid nodes found to be added to the Kubernetes cluster");
        }
        validateNodeAffinityGroups(validNodeIds, kubernetesCluster);
        KubernetesClusterAddWorker addWorker = new KubernetesClusterAddWorker(kubernetesCluster, KubernetesClusterManagerImpl.this);
        addWorker = ComponentContext.inject(addWorker);
        return addWorker.addNodesToCluster(validNodeIds, cmd.isMountCksIsoOnVr(), cmd.isManualUpgrade());
    }

    @Override
    public boolean removeNodesFromKubernetesCluster(RemoveNodesFromKubernetesClusterCmd cmd) throws Exception {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        KubernetesClusterVO kubernetesCluster = validateCluster(cmd.getClusterId());
        List<Long> validNodeIds = validateNodes(cmd.getNodeIds(), null, null, true);
        if (validNodeIds.isEmpty()) {
            throw new CloudRuntimeException("No valid nodes found to be removed from the Kubernetes cluster");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException(String.format("%s is not supported for the Kubernetes cluster %s of type %s, use removeVirtualMachinesFromKubernetesCluster",
                    cmd.getActualCommandName(), kubernetesCluster.getUuid(), kubernetesCluster.getClusterType()));
        }
        validateNodesRemovable(kubernetesCluster, validNodeIds);
        KubernetesClusterRemoveWorker removeWorker = new KubernetesClusterRemoveWorker(kubernetesCluster, KubernetesClusterManagerImpl.this);
        removeWorker = ComponentContext.inject(removeWorker);
        return removeWorker.removeNodesFromCluster(validNodeIds);
    }

    private KubernetesClusterVO validateCluster(long clusterId) {
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(clusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID specified");
        }
        Account caller = CallContext.current().getCallingAccount();
        accountManager.checkAccess(caller, SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);
        if (!Arrays.asList(KubernetesCluster.State.Running, KubernetesCluster.State.Alert).contains(kubernetesCluster.getState())) {
            throw new InvalidParameterValueException(String.format("Kubernetes cluster %s is in %s state, nodes can only be added or removed while it is Running or Alert",
                    kubernetesCluster.getName(), kubernetesCluster.getState()));
        }
        return kubernetesCluster;
    }

    protected List<Long> validateNodes(List<Long> nodeIds, Long networkId, String networkName, boolean removeNodes) {
        Account caller = CallContext.current().getCallingAccount();
        List<Long> validNodeIds = new ArrayList<>(new LinkedHashSet<>(nodeIds));
        List<String> invalidNodes = new ArrayList<>();
        for (Long id : new ArrayList<>(validNodeIds)) {
            VMInstanceVO node = vmInstanceDao.findById(id);
            if (Objects.isNull(node)) {
                if (removeNodes) {
                    logger.error(String.format("Failed to find node (physical or virtual machine) with ID: %s", id));
                    validNodeIds.remove(id);
                } else {
                    VMInstanceVO removedNode = vmInstanceDao.findByIdIncludingRemoved(id);
                    if (removedNode != null) {
                        accountManager.checkAccess(caller, SecurityChecker.AccessType.OperateEntry, false, removedNode);
                    }
                    invalidNodes.add(removedNode != null ? String.format("VM %s has been removed", removedNode.getUuid()) : String.format("VM %s was not found", id));
                }
                continue;
            }
            accountManager.checkAccess(caller, SecurityChecker.AccessType.OperateEntry, false, node);
            if (!removeNodes) {
                VMTemplateVO template = templateDao.findById(node.getTemplateId());
                if (Objects.isNull(template)) {
                    invalidNodes.add(String.format("The template of VM %s was not found or has been deleted", node.getUuid()));
                } else if (!template.isForCks()) {
                    invalidNodes.add(String.format("VM %s is deployed with template %s, which is not marked for CKS", node.getUuid(), template.getUuid()));
                }
                NicVO nicVO = nicDao.findDefaultNicForVM(id);
                if (nicVO == null || networkId != nicVO.getNetworkId()) {
                    invalidNodes.add(String.format("VM %s does not have its default NIC in the Kubernetes cluster network %s", node.getUuid(), networkName));
                }
                for (KubernetesClusterVmMapVO clusterVmMapVO : kubernetesClusterVmMapDao.listByVmId(id)) {
                    KubernetesClusterVO mappedCluster = kubernetesClusterDao.findById(clusterVmMapVO.getClusterId());
                    if (Objects.nonNull(mappedCluster)) {
                        invalidNodes.add(String.format("VM %s is already part of the Kubernetes cluster %s", node.getUuid(), mappedCluster.getUuid()));
                        break;
                    }
                }
            }
        }
        if (!invalidNodes.isEmpty()) {
            throw new InvalidParameterValueException(String.format("Unable to add the nodes to the Kubernetes cluster: %s", String.join("; ", invalidNodes)));
        }
        return validNodeIds;
    }

    protected void validateNodeAffinityGroups(List<Long> nodeIds, KubernetesCluster cluster) {
        List<Long> workerAffinityGroupIds = kubernetesClusterAffinityGroupMapDao.listAffinityGroupIdsByClusterIdAndNodeType(
                cluster.getId(), WORKER.name());
        if (CollectionUtils.isEmpty(workerAffinityGroupIds)) {
            return;
        }

        Set<Long> existingWorkerHostIds = getExistingWorkerHostIds(cluster);

        for (Long affinityGroupId : workerAffinityGroupIds) {
            AffinityGroupVO affinityGroup = affinityGroupDao.findById(affinityGroupId);
            if (affinityGroup == null) {
                continue;
            }

            validateNodesAgainstExistingWorkers(nodeIds, existingWorkerHostIds, affinityGroup, cluster);
            validateNewNodesAntiAffinity(nodeIds, affinityGroup, cluster);
        }
    }

    protected Set<Long> getExistingWorkerHostIds(KubernetesCluster cluster) {
        List<KubernetesClusterVmMapVO> existingWorkerVms = kubernetesClusterVmMapDao.listByClusterIdAndVmType(cluster.getId(), WORKER);
        Set<Long> existingWorkerHostIds = new HashSet<>();
        for (KubernetesClusterVmMapVO workerVmMap : existingWorkerVms) {
            VMInstanceVO workerVm = vmInstanceDao.findById(workerVmMap.getVmId());
            if (workerVm != null && workerVm.getHostId() != null) {
                existingWorkerHostIds.add(workerVm.getHostId());
            }
        }
        return existingWorkerHostIds;
    }

    protected void validateNodesAgainstExistingWorkers(List<Long> nodeIds, Set<Long> existingWorkerHostIds,
                                                       AffinityGroupVO affinityGroup, KubernetesCluster cluster) {
        for (Long nodeId : nodeIds) {
            VMInstanceVO node = vmInstanceDao.findById(nodeId);
            if (node == null || node.getHostId() == null) {
                continue;
            }
            Long nodeHostId = node.getHostId();
            String nodeHostName = getHostName(nodeHostId);

            if (AffinityProcessorBase.AFFINITY_TYPE_HOST_ANTI.equals(affinityGroup.getType())) {
                if (existingWorkerHostIds.contains(nodeHostId)) {
                    throw new InvalidParameterValueException(String.format(
                            "Cannot add VM %s to cluster %s. VM is running on host %s which violates the cluster's " +
                            "host anti-affinity rule (affinity group: %s). Existing worker VMs are already running on this host.",
                            node.getInstanceName(), cluster.getName(), nodeHostName, affinityGroup.getName()));
                }
            } else if (AffinityProcessorBase.AFFINITY_TYPE_HOST.equals(affinityGroup.getType())) {
                if (!existingWorkerHostIds.isEmpty() && !existingWorkerHostIds.contains(nodeHostId)) {
                    List<String> existingHostNames = existingWorkerHostIds.stream()
                            .map(this::getHostName)
                            .collect(Collectors.toList());
                    throw new InvalidParameterValueException(String.format(
                            "Cannot add VM %s to cluster %s. VM is running on host %s which violates the cluster's " +
                            "host affinity rule (affinity group: %s). All worker VMs must run on the same host. " +
                            "Existing workers are on host(s): %s.",
                            node.getInstanceName(), cluster.getName(), nodeHostName, affinityGroup.getName(),
                            String.join(", ", existingHostNames)));
                }
            }
        }
    }

    protected void validateNewNodesAntiAffinity(List<Long> nodeIds, AffinityGroupVO affinityGroup, KubernetesCluster cluster) {
        if (!AffinityProcessorBase.AFFINITY_TYPE_HOST_ANTI.equals(affinityGroup.getType())) {
            return;
        }

        Set<Long> newNodeHostIds = new HashSet<>();
        for (Long nodeId : nodeIds) {
            VMInstanceVO node = vmInstanceDao.findById(nodeId);
            if (node != null && node.getHostId() != null) {
                Long nodeHostId = node.getHostId();
                if (newNodeHostIds.contains(nodeHostId)) {
                    String nodeHostName = getHostName(nodeHostId);
                    throw new InvalidParameterValueException(String.format(
                            "Cannot add VM %s to cluster %s. Multiple VMs being added are running on the same host %s, " +
                            "which violates the cluster's host anti-affinity rule (affinity group: %s).",
                            node.getInstanceName(), cluster.getName(), nodeHostName, affinityGroup.getName()));
                }
                newNodeHostIds.add(nodeHostId);
            }
        }
    }

    protected String getHostName(Long hostId) {
        HostVO host = hostDao.findById(hostId);
        return host != null ? host.getName() : String.valueOf(hostId);
    }

    protected void validateNodesRemovable(KubernetesCluster cluster, List<Long> nodeIds) {
        Map<Long, KubernetesClusterVmMapVO> clusterNodes = kubernetesClusterVmMapDao.listByClusterIdAndVmIdsIn(cluster.getId(), nodeIds)
                .stream().collect(Collectors.toMap(KubernetesClusterVmMapVO::getVmId, map -> map, (first, second) -> first));
        for (Long id : nodeIds) {
            KubernetesClusterVmMapVO clusterNode = clusterNodes.get(id);
            if (clusterNode != null && clusterNode.isExternalNode() && !clusterNode.isControlNode() && !clusterNode.isEtcdNode()) {
                continue;
            }
            VMInstanceVO node = vmInstanceDao.findById(id);
            String nodeName = node != null ? node.getUuid() : String.valueOf(id);
            if (clusterNode == null) {
                throw new InvalidParameterValueException(String.format("VM %s is not a node of the Kubernetes cluster %s", nodeName, cluster.getUuid()));
            }
            if (clusterNode.isControlNode() || clusterNode.isEtcdNode()) {
                throw new InvalidParameterValueException(String.format("VM %s is %s node of the Kubernetes cluster %s and cannot be removed",
                        nodeName, clusterNode.isControlNode() ? "a control" : "an etcd", cluster.getUuid()));
            }
            throw new InvalidParameterValueException(String.format("VM %s is a CKS-managed worker of the Kubernetes cluster %s, use scaleKubernetesCluster to remove it",
                    nodeName, cluster.getUuid()));
        }
    }

    @Override
    public List<RemoveVirtualMachinesFromKubernetesClusterResponse> removeVmsFromCluster(RemoveVirtualMachinesFromKubernetesClusterCmd cmd) {
        if (!KubernetesServiceEnabled.value()) {
            logAndThrow(Level.ERROR, "Kubernetes Service plugin is disabled");
        }
        List<Long> vmIds = cmd.getVmIds();
        Long clusterId = cmd.getId();

        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(clusterId);
        if (kubernetesCluster == null) {
            throw new InvalidParameterValueException("Invalid Kubernetes cluster ID specified");
        }
        if (!isCommandSupported(kubernetesCluster, cmd.getActualCommandName())) {
            throw new InvalidParameterValueException("VM cannot be removed from a CloudStack Managed Kubernetes cluster");
        }
        accountManager.checkAccess(CallContext.current().getCallingAccount(), SecurityChecker.AccessType.OperateEntry, false, kubernetesCluster);

        List<KubernetesClusterVmMapVO> kubernetesClusterVmMap = kubernetesClusterVmMapDao.listByClusterIdAndVmIdsIn(clusterId, vmIds);
        List<RemoveVirtualMachinesFromKubernetesClusterResponse> responseList = new ArrayList<>();

        Set<Long> vmIdsRemoved = new HashSet<>();

        for (KubernetesClusterVmMapVO clusterVmMap : kubernetesClusterVmMap) {
            RemoveVirtualMachinesFromKubernetesClusterResponse response = new RemoveVirtualMachinesFromKubernetesClusterResponse();
            UserVm vm = userVmService.getUserVm(clusterVmMap.getVmId());
            response.setVmId(vm.getUuid());
            response.setSuccess(kubernetesClusterVmMapDao.remove(clusterVmMap.getId()));
            response.setObjectName(cmd.getCommandName());
            responseList.add(response);
            vmIdsRemoved.add(clusterVmMap.getVmId());
        }

        for (Long vmId : vmIds) {
            if (!vmIdsRemoved.contains(vmId)) {
                RemoveVirtualMachinesFromKubernetesClusterResponse response = new RemoveVirtualMachinesFromKubernetesClusterResponse();
                VMInstanceVO vm = vmInstanceDao.findByIdIncludingRemoved(vmId);
                if (vm == null) {
                    response.setVmId(vmId.toString());
                    response.setDisplayText("Not a valid vm id");
                    vmIdsRemoved.add(vmId);
                } else {
                    response.setVmId(vm.getUuid());
                    vmIdsRemoved.add(vmId);
                    if (vm.isRemoved()) {
                        response.setDisplayText("VM is already removed");
                    } else {
                        response.setDisplayText("VM is not part of the cluster");
                    }
                }
                response.setObjectName(cmd.getCommandName());
                response.setSuccess(false);
                responseList.add(response);
            }
        }
        updateNodeCount(kubernetesCluster);
        return responseList;
    }

    protected void deleteProjectKubernetesAccount(Account projectAccount) {
        CallContext.register(User.UID_SYSTEM, Account.ACCOUNT_ID_SYSTEM);
        try {
            Account serviceAccount = getProjectKubernetesAccount(projectAccount, false);
            if (serviceAccount != null) {
                accountManager.deleteAccount(accountDao.findById(serviceAccount.getId()), User.UID_SYSTEM,
                        accountService.getSystemAccount());
            }
        } finally {
            CallContext.unregister();
        }
    }

    protected void deleteProjectKubernetesAccountIfNeeded(final KubernetesCluster kubernetesCluster) {
        Account owner = accountService.getAccount(kubernetesCluster.getAccountId());
        if (owner == null) {
            return;
        }
        if (Account.Type.PROJECT.equals(owner.getType()) &&
                kubernetesClusterDao.countNotForGCByAccount(owner.getAccountId()) == 0) {
            deleteProjectKubernetesAccount(owner);
        }
    }

    protected boolean destroyKubernetesCluster(KubernetesCluster kubernetesCluster, boolean deleteProjectAccount) {
        KubernetesClusterDestroyWorker destroyWorker = new KubernetesClusterDestroyWorker(kubernetesCluster,
                KubernetesClusterManagerImpl.this);
        destroyWorker = ComponentContext.inject(destroyWorker);
        boolean result = destroyWorker.destroy();
        if (deleteProjectAccount) {
            deleteProjectKubernetesAccountIfNeeded(kubernetesCluster);
        }
        return result;
    }

    protected boolean destroyKubernetesCluster(KubernetesCluster kubernetesCluster) {
        return destroyKubernetesCluster(kubernetesCluster, true);
    }

    @Override
    public void cleanupForAccount(Account account) {
        List<KubernetesClusterVO> clusters = kubernetesClusterDao.listForCleanupByAccount(account.getId());
        if (CollectionUtils.isEmpty(clusters)) {
            return;
        }
        logger.debug(String.format("Cleaning up %d Kubernetes cluster for %s", clusters.size(), account));
        for (KubernetesClusterVO cluster : clusters) {
            try {
                destroyKubernetesCluster(cluster, false);
            } catch (CloudRuntimeException e) {
                logger.warn(String.format("Failed to destroy Kubernetes cluster: %s during cleanup for %s",
                        cluster.getName(), account), e);
            }
        }
        if (!Account.Type.PROJECT.equals(account.getType())) {
            return;
        }
        deleteProjectKubernetesAccount(account);
    }

    @Override
    public List<Class<?>> getCommands() {
        List<Class<?>> cmdList = new ArrayList<Class<?>>();
        if (!KubernetesServiceEnabled.value()) {
            return cmdList;
        }
        cmdList.add(CreateKubernetesClusterCmd.class);
        cmdList.add(StartKubernetesClusterCmd.class);
        cmdList.add(StopKubernetesClusterCmd.class);
        cmdList.add(RotateKubernetesClusterKeysCmd.class);
        cmdList.add(DeleteKubernetesClusterCmd.class);
        cmdList.add(ListKubernetesClustersCmd.class);
        cmdList.add(GetKubernetesClusterConfigCmd.class);
        cmdList.add(ScaleKubernetesClusterCmd.class);
        cmdList.add(UpgradeKubernetesClusterCmd.class);
        cmdList.add(RotateKubernetesClusterCertificatesCmd.class);
        cmdList.add(AddVirtualMachinesToKubernetesClusterCmd.class);
        cmdList.add(RemoveVirtualMachinesFromKubernetesClusterCmd.class);
        cmdList.add(AddNodesToKubernetesClusterCmd.class);
        cmdList.add(RemoveNodesFromKubernetesClusterCmd.class);
        cmdList.add(UpdateKubernetesClusterAffinityGroupCmd.class);
        cmdList.add(UpdateKubernetesClusterCmd.class);
        cmdList.add(ListKubernetesClusterMigrationsCmd.class);
        cmdList.add(ApplyKubernetesClusterMigrationsCmd.class);
        return cmdList;
    }

    @Override
    public KubernetesCluster findById(final Long id) {
        return kubernetesClusterDao.findById(id);
    }

    // Garbage collector periodically run through the Kubernetes clusters marked for GC. For each Kubernetes cluster
    // marked for GC, attempt is made to destroy cluster.
    public class KubernetesClusterGarbageCollector extends ManagedContextRunnable {
        @Override
        protected void runInContext() {
            GlobalLock gcLock = GlobalLock.getInternLock("KubernetesCluster.GC.Lock");
            try {
                if (gcLock.lock(3)) {
                    try {
                        reallyRun();
                    } finally {
                        gcLock.unlock();
                    }
                }
            } finally {
                gcLock.releaseRef();
            }
        }

        public void reallyRun() {
            try {
                List<KubernetesClusterVO> kubernetesClusters = kubernetesClusterDao.findKubernetesClustersToGarbageCollect();
                for (KubernetesCluster kubernetesCluster : kubernetesClusters) {
                    if (logger.isInfoEnabled()) {
                        logger.info("Running Kubernetes cluster garbage collector on Kubernetes cluster: {}", kubernetesCluster);
                    }
                    try {
                        if (destroyKubernetesCluster(kubernetesCluster)) {
                            logger.info("Garbage collection complete for Kubernetes cluster: {}", kubernetesCluster);
                        } else {
                            logger.warn("Garbage collection failed for Kubernetes cluster : {}, it will be attempted to garbage collected in next run", kubernetesCluster);
                        }
                    } catch (CloudRuntimeException e) {
                        logger.warn("Failed to destroy Kubernetes cluster : {} during GC", kubernetesCluster, e);
                        // proceed further with rest of the Kubernetes cluster garbage collection
                    }
                }
            } catch (Exception e) {
                logger.warn("Caught exception while running Kubernetes cluster gc: ", e);
            }
        }
    }

    /**
     * Reports the clusters whose VM map does not match their VMs or their Kubernetes nodes. Changes nothing. The check
     * runs on its own thread, as it needs SSH to each cluster.
     */
    protected void checkKubernetesClusterVmMaps() {
        try {
            if (vmMapChecker == null) {
                vmMapChecker = ComponentContext.inject(new KubernetesClusterVmMapChecker(this));
            }
            vmMapChecker.checkClustersIfDue();
        } catch (Exception e) {
            logger.warn("Caught exception while checking the VM maps of Kubernetes clusters", e);
        }
    }

    /* Kubernetes cluster scanner checks if the Kubernetes cluster is in desired state. If it detects Kubernetes cluster
       is not in desired state, it will trigger an event and marks the Kubernetes cluster to be 'Alert' state. For e.g a
       Kubernetes cluster in 'Running' state should mean all the cluster of node VM's in the custer should be running and
       number of the node VM's should be of cluster size, and the control node VM's is running. It is possible due to
       out of band changes by user or hosts going down, we may end up one or more VM's in stopped state. in which case
       scanner detects these changes and marks the cluster in 'Alert' state. Similarly cluster in 'Stopped' state means
       all the cluster VM's are in stopped state any mismatch in states should get picked up by Kubernetes cluster and
       mark the Kubernetes cluster to be 'Alert' state. Through recovery API, or reconciliation clusters in 'Alert' will
       be brought back to known good state or desired state.
     */
    public class KubernetesClusterStatusScanner extends ManagedContextRunnable {
        private boolean firstRun = true;
        @Override
        protected void runInContext() {
            GlobalLock gcLock = GlobalLock.getInternLock("KubernetesCluster.State.Scanner.Lock");
            try {
                if (gcLock.lock(3)) {
                    try {
                        reallyRun();
                    } finally {
                        gcLock.unlock();
                    }
                }
            } finally {
                gcLock.releaseRef();
            }
        }

        public void reallyRun() {
            try {
                // run through Kubernetes clusters in 'Running' state and ensure all the VM's are Running in the cluster
                List<KubernetesClusterVO> runningKubernetesClusters = kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Running);
                for (KubernetesCluster kubernetesCluster : runningKubernetesClusters) {
                    if (logger.isInfoEnabled()) {
                        logger.info("Running Kubernetes cluster state scanner on Kubernetes cluster: {}", kubernetesCluster);
                    }
                    try {
                        if (!isClusterVMsInDesiredState(kubernetesCluster, VirtualMachine.State.Running)) {
                            stateTransitTo(kubernetesCluster.getId(), KubernetesCluster.Event.FaultsDetected);
                        } else if (hasOutOfServiceTaintedNodes(kubernetesCluster)) {
                            syncNodeOutOfServiceTaints(kubernetesCluster);
                        }
                    } catch (Exception e) {
                        logger.warn("Failed to run Kubernetes cluster Running state scanner on Kubernetes cluster: {} status scanner", kubernetesCluster, e);
                    }
                }

                // run through Kubernetes clusters in 'Stopped' state and ensure all the VM's are Stopped in the cluster
                List<KubernetesClusterVO> stoppedKubernetesClusters = kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Stopped);
                for (KubernetesCluster kubernetesCluster : stoppedKubernetesClusters) {
                    if (logger.isInfoEnabled()) {
                        logger.info("Running Kubernetes cluster state scanner on Kubernetes cluster: {} for state: {}", kubernetesCluster, KubernetesCluster.State.Stopped.toString());
                    }
                    try {
                        if (!isClusterVMsInDesiredState(kubernetesCluster, VirtualMachine.State.Stopped)) {
                            stateTransitTo(kubernetesCluster.getId(), KubernetesCluster.Event.FaultsDetected);
                        }
                    } catch (Exception e) {
                        logger.warn("Failed to run Kubernetes cluster Stopped state scanner on Kubernetes cluster: {} status scanner", kubernetesCluster, e);
                    }
                }

                // run through Kubernetes clusters in 'Alert' state and reconcile state as 'Running' if the VM's are running or 'Stopped' if VM's are stopped
                List<KubernetesClusterVO> alertKubernetesClusters = kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Alert);
                for (KubernetesClusterVO kubernetesCluster : alertKubernetesClusters) {
                    if (logger.isInfoEnabled()) {
                        logger.info("Running Kubernetes cluster state scanner on Kubernetes cluster: {} for state: {}", kubernetesCluster, KubernetesCluster.State.Alert.toString());
                    }
                    try {
                        if (KubernetesClusterNodeOutOfServiceTaintEnabled.value() || hasOutOfServiceTaintedNodes(kubernetesCluster)) {
                            syncNodeOutOfServiceTaints(kubernetesCluster);
                        }
                        if (isClusterVMsInDesiredState(kubernetesCluster, VirtualMachine.State.Running)) {
                            KubernetesClusterStartWorker startWorker =
                                    new KubernetesClusterStartWorker(kubernetesCluster, KubernetesClusterManagerImpl.this);
                            startWorker = ComponentContext.inject(startWorker);
                            startWorker.reconcileAlertCluster();
                        } else if (isClusterVMsInDesiredState(kubernetesCluster, VirtualMachine.State.Stopped)) {
                            markAlertClusterStopped(kubernetesCluster);
                        }
                    } catch (Exception e) {
                        logger.warn("Failed to run Kubernetes cluster Alert state scanner on Kubernetes cluster: {} status scanner", kubernetesCluster, e);
                    }
                }

                try {
                    recoverOrphanedOperationStates();
                } catch (Exception e) {
                    logger.warn("Failed to recover Kubernetes clusters left in an operation's state", e);
                }

                if (firstRun) {
                    List<KubernetesClusterVO> destroyingKubernetesClusters = kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Destroying);
                    for (KubernetesCluster kubernetesCluster : destroyingKubernetesClusters) {
                        if (logger.isInfoEnabled()) {
                            logger.info("Running Kubernetes cluster state scanner on Kubernetes cluster: {} for state: {}", kubernetesCluster, KubernetesCluster.State.Destroying.toString());
                        }
                        try {
                            destroyKubernetesCluster(kubernetesCluster);
                        } catch (Exception e) {
                            logger.warn("Failed to run Kubernetes cluster Destroying state scanner on Kubernetes cluster : {} status scanner", kubernetesCluster, e);
                        }
                    }
                }
            } catch (Exception e) {
                logger.warn("Caught exception while running Kubernetes cluster state scanner", e);
            }
            checkKubernetesClusterVmMaps();
            firstRun = false;
        }
    }

    /**
     * States which a cluster holds only while an operation runs on it, and which nothing else moves it out of.
     */
    protected static final List<KubernetesCluster.State> OPERATION_STATES = List.of(KubernetesCluster.State.Starting,
            KubernetesCluster.State.Stopping, KubernetesCluster.State.Scaling, KubernetesCluster.State.ScalingStoppedCluster,
            KubernetesCluster.State.Upgrading, KubernetesCluster.State.Importing, KubernetesCluster.State.RemovingNodes,
            KubernetesCluster.State.Recovering, KubernetesCluster.State.Updating);

    /**
     * Fails the operation of each cluster in an operation's state which has no job in progress on any management
     * server. Such a cluster was left there by a management server that stopped during the operation: the jobs of a
     * stopped management server are failed when it starts again or when another one sees it leave, but nothing moved
     * the cluster on, and every later operation on it was refused.
     */
    protected void recoverOrphanedOperationStates() {
        List<KubernetesClusterVO> clusters = kubernetesClusterDao.findManagedKubernetesClustersInStates(OPERATION_STATES);
        for (KubernetesClusterVO cluster : clusters) {
            try {
                recoverOrphanedOperationState(cluster.getId());
            } catch (Exception e) {
                logger.warn("Failed to recover Kubernetes cluster {} from state {}", cluster, cluster.getState(), e);
            }
        }
    }

    /**
     * Moves a cluster in Alert whose VMs are all stopped to Stopped. The cluster is moved as it was listed, so that an
     * operation started on it since then, which may also allow a stop, is left alone.
     */
    private void markAlertClusterStopped(KubernetesClusterVO cluster) throws NoTransitionException {
        if (_stateMachine.transitTo(cluster, KubernetesCluster.Event.StopRequested, null, kubernetesClusterDao)) {
            _stateMachine.transitTo(cluster, KubernetesCluster.Event.OperationSucceeded, null, kubernetesClusterDao);
        }
    }

    /**
     * Whether a job in progress may be acting on the cluster: one that records the cluster, or one that does not record
     * its cluster and either names the cluster or has no parameters. A management server of an older version does not
     * record the cluster of its start, stop, scale and upgrade jobs, but their parameters name it by its UUID. The jobs
     * are read each time, so that a job submitted since the clusters were listed is seen too.
     */
    private boolean hasPendingJob(KubernetesClusterVO cluster) {
        String instanceType = ApiCommandResourceType.KubernetesCluster.toString();
        if (asyncJobDao.findInstancePendingAsyncJob(instanceType, cluster.getId()) != null) {
            return true;
        }
        for (AsyncJobVO job : asyncJobDao.findInstancePendingAsyncJobs(instanceType, null)) {
            String cmdInfo = StringUtils.defaultString(job.getCmdInfo());
            if (job.getInstanceId() == null && (cmdInfo.isEmpty() || cmdInfo.contains(cluster.getUuid()))) {
                logger.debug("Not recovering Kubernetes cluster {} from state {} while a job of an older management server may be acting on it",
                        cluster, cluster.getState());
                return true;
            }
        }
        return false;
    }

    /**
     * The cluster is read before its jobs. An operation that ends between the two reads moves the cluster to another
     * state, so the compare-and-set of the state as read misses. For it to hit a live operation instead, one operation
     * would have to end and another start and reach the same state between the two reads and the update right after.
     * A rollout may have changed the offering of some nodes, so the capacity of an Updating cluster is recomputed. Its
     * nodes are left as they are: the next rollout takes up the ones it stopped or cordoned first.
     */
    protected void recoverOrphanedOperationState(long clusterId) throws NoTransitionException {
        KubernetesClusterVO cluster = kubernetesClusterDao.findById(clusterId);
        if (cluster == null || !OPERATION_STATES.contains(cluster.getState()) || hasPendingJob(cluster)) {
            return;
        }
        final KubernetesCluster.State state = cluster.getState();
        KubernetesClusterScaleWorker.InterruptedScaleUpCleanup cleanup = KubernetesClusterScaleWorker.InterruptedScaleUpCleanup.DONE;
        if (KubernetesCluster.State.Scaling.equals(state)) {
            KubernetesClusterVO current = findStillOrphanedCluster(clusterId, state);
            if (current == null) {
                return;
            }
            cleanup = removeWorkersOfInterruptedScaleUp(current);
            if (cleanup == KubernetesClusterScaleWorker.InterruptedScaleUpCleanup.WAIT) {
                return;
            }
        }
        if (_stateMachine.transitTo(cluster, KubernetesCluster.Event.OperationFailed, null, kubernetesClusterDao)) {
            logger.warn("Kubernetes cluster {} was in state {} with no operation in progress, as its operation ended without moving it on, for example because the management server running it stopped; marked the operation as failed", cluster, state);
            if (cleanup == KubernetesClusterScaleWorker.InterruptedScaleUpCleanup.LEFT_OVER) {
                markLeftOverWorkersAsFault(cluster, state);
            }
            if (KubernetesCluster.State.Updating.equals(state)) {
                updateKubernetesClusterCapacity(clusterId);
            }
            // left out by the database migrations at startup while it was in that state
            try {
                applyDatabaseMigrations(clusterId);
            } catch (Exception e) {
                logger.warn("Failed to apply the database migrations of Kubernetes cluster {}", cluster, e);
            }
        }
    }

    /* Checks the control plane certificate expiry of running clusters every few hours, raises alerts and events as
       configured thresholds are reached and renews the certificates automatically shortly before they expire. Runs on
       its own thread, as a renewal restarts the control plane one node at a time and can take minutes.
     */
    public class KubernetesClusterCertificateScanner extends ManagedContextRunnable {
        @Override
        protected void runInContext() {
            GlobalLock lock = GlobalLock.getInternLock("KubernetesCluster.Certificate.Scanner.Lock");
            try {
                if (lock.lock(3)) {
                    try {
                        reallyRun();
                    } finally {
                        lock.unlock();
                    }
                }
            } finally {
                lock.releaseRef();
            }
        }

        /**
         * Checks the certificates of the clusters in Running and in Alert, as a cluster can sit in Alert for long (for
         * example with a stopped worker) and its certificates still expire. A pass can take minutes, so a cluster
         * stopped or otherwise taken since it was listed is skipped.
         */
        public void reallyRun() {
            if (!KubernetesServiceEnabled.value()) {
                return;
            }
            try {
                recoverInterruptedCertificateRotations(new Date());
                List<KubernetesClusterVO> clusters = new ArrayList<>(kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Running));
                clusters.addAll(kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.Alert));
                for (KubernetesClusterVO listed : clusters) {
                    KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(listed.getId());
                    if (kubernetesCluster == null || !Arrays.asList(KubernetesCluster.State.Running, KubernetesCluster.State.Alert).contains(kubernetesCluster.getState())) {
                        continue;
                    }
                    try {
                        processKubernetesClusterCertificates(kubernetesCluster, new Date());
                    } catch (Exception e) {
                        logger.warn("Failed to process the certificates of Kubernetes cluster: {}", kubernetesCluster, e);
                    }
                }
            } catch (Exception e) {
                logger.warn("Caught exception while running the Kubernetes cluster certificate scanner", e);
            }
        }
    }

    private Long getLongDetail(long kubernetesClusterId, String name) {
        KubernetesClusterDetailsVO detail = kubernetesClusterDetailsDao.findDetail(kubernetesClusterId, name);
        if (detail == null || StringUtils.isBlank(detail.getValue())) {
            return null;
        }
        try {
            return Long.parseLong(detail.getValue().trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /**
     * A cluster stays RotatingCertificates if the management server running the rotation went away. Move it to Alert,
     * so the status scanner can reconcile it and the operator is told: right away when the rotation belonged to this
     * management server and is no longer running here (it restarted), otherwise once the rotation is well past its
     * timeout.
     */
    protected void recoverInterruptedCertificateRotations(Date now) {
        long staleAfterMs = 2 * KubernetesClusterCertificateRotationTimeout.value() * 1000L + TimeUnit.MINUTES.toMillis(10);
        for (KubernetesClusterVO kubernetesCluster : kubernetesClusterDao.findManagedKubernetesClustersInState(KubernetesCluster.State.RotatingCertificates)) {
            if (KubernetesClusterCertificateWorker.isRotationActive(kubernetesCluster.getId())) {
                continue;
            }
            Long started = getRotationStart(kubernetesCluster, now);
            if (started == null) {
                continue;
            }
            Long owner = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_OWNER_DETAIL);
            boolean ownedHere = owner != null && owner == ManagementServerNode.getManagementServerId();
            if (!ownedHere && now.getTime() - started < staleAfterMs) {
                continue;
            }
            if (isRotationStillInterrupted(kubernetesCluster)) {
                failInterruptedCertificateRotation(kubernetesCluster, now);
            }
        }
    }

    /**
     * When the rotation of the cluster started, or null if that is not known yet. A rotation writes its start just
     * after entering the state; that detail is never written here, as it would race with it. When the rotation was
     * first seen is noted instead, to time a rotation that died in between. The rotation may have only just entered
     * the state, or just finished, so it is timed from now only if it is still interrupted.
     */
    private Long getRotationStart(KubernetesClusterVO kubernetesCluster, Date now) {
        Long started = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_STARTED_DETAIL);
        if (started == null) {
            started = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_SEEN_DETAIL);
        }
        if (started == null && isRotationStillInterrupted(kubernetesCluster)) {
            kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_SEEN_DETAIL, String.valueOf(now.getTime()), false);
        }
        return started;
    }

    /**
     * Whether the cluster is still RotatingCertificates without a rotation running on this management server.
     */
    private boolean isRotationStillInterrupted(KubernetesCluster kubernetesCluster) {
        KubernetesClusterVO current = kubernetesClusterDao.findById(kubernetesCluster.getId());
        return current != null && KubernetesCluster.State.RotatingCertificates.equals(current.getState())
                && !KubernetesClusterCertificateWorker.isRotationActive(kubernetesCluster.getId());
    }

    private void failInterruptedCertificateRotation(KubernetesClusterVO kubernetesCluster, Date now) {
        if (!stateTransitTo(kubernetesCluster.getId(), KubernetesCluster.Event.OperationFailed)) {
            return;
        }
        logger.warn("Certificate rotation of Kubernetes cluster {} did not finish, moved it to Alert", kubernetesCluster);
        kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_STARTED_DETAIL);
        kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_OWNER_DETAIL);
        kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_SEEN_DETAIL);
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_FAILED_DETAIL, String.valueOf(now.getTime()), false);
        createCertificateWorker(kubernetesCluster).sendAlert(
                String.format("Certificate rotation of Kubernetes cluster %s did not finish", kubernetesCluster.getName()),
                String.format("The certificate rotation of Kubernetes cluster %s was interrupted, possibly by a management server restart. " +
                        "Check the cluster and run rotateKubernetesClusterCertificates again", kubernetesCluster.getName()));
    }

    /**
     * Checks the expiry of the cluster's certificates once per check interval, alerts on the ones that expire soon and
     * renews them automatically when that is due. The check is recorded before it runs, so an unreachable cluster is
     * retried at the next interval, not on every pass.
     */
    protected void processKubernetesClusterCertificates(KubernetesCluster kubernetesCluster, Date now) {
        if (!isCertificateCheckDue(kubernetesCluster, now)) {
            return;
        }
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.CERTIFICATE_CHECK_DETAIL, String.valueOf(now.getTime()), false);

        KubernetesClusterCertificateWorker worker = createCertificateWorker(kubernetesCluster);
        CertificateExpiryReport report = checkCertificateExpiry(kubernetesCluster, worker);
        boolean allNodesChecked = report.getUncheckedNodes().isEmpty();
        if (!allNodesChecked) {
            logger.warn("Unable to check the certificate expiry on control nodes {} of Kubernetes cluster {}", report.getUncheckedNodes(), kubernetesCluster);
        }
        if (report.isEmpty()) {
            alertOnFailedCertificateCheck(kubernetesCluster, worker, report, now);
            return;
        }
        kubernetesClusterDetailsDao.removeDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.CERTIFICATE_CHECK_FAILED_ALERT_DETAIL);
        logger.info("Kubernetes cluster {}: first control plane certificate to expire is {}, first certificate authority is {}",
                kubernetesCluster, report.getFirstLeafExpiry(), report.getFirstAuthorityExpiry());

        int autoRenewDays = Math.min(Objects.requireNonNullElse(KubernetesClusterCertificateAutoRenewDays.valueIn(kubernetesCluster.getAccountId()), 0),
                KubernetesClusterCertificateUtil.MAX_AUTO_RENEW_DAYS);
        boolean autoRenew = autoRenewDays > 0 && Boolean.TRUE.equals(KubernetesClusterCertificateAutoRenewEnabled.valueIn(kubernetesCluster.getAccountId()));
        alertOnCertificateExpiries(kubernetesCluster, worker, report, now,
                getLeafCertificateAdvice(report, autoRenew, allNodesChecked, autoRenewDays));
        if (autoRenew) {
            renewCertificatesIfDue(kubernetesCluster, report, allNodesChecked, autoRenewDays, now);
        }
    }

    private boolean isCertificateCheckDue(KubernetesCluster kubernetesCluster, Date now) {
        Integer checkIntervalHours = KubernetesClusterCertificateCheckInterval.value();
        if (checkIntervalHours == null || checkIntervalHours <= 0) {
            return false;
        }
        Long lastCheck = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.CERTIFICATE_CHECK_DETAIL);
        if (lastCheck != null && now.getTime() - lastCheck < TimeUnit.HOURS.toMillis(checkIntervalHours)) {
            return false;
        }
        KubernetesSupportedVersion version = kubernetesSupportedVersionDao.findById(kubernetesCluster.getKubernetesVersionId());
        if (!KubernetesClusterCertificateWorker.isCertificateManagementSupported(version)) {
            logger.debug("Skipping the certificate expiry check of Kubernetes cluster {}, its Kubernetes version is older than {}",
                    kubernetesCluster, KubernetesClusterCertificateUtil.MIN_KUBERNETES_VERSION_CERTIFICATES_SUPPORT);
            return false;
        }
        return true;
    }

    /**
     * Checks the certificate expiry on the control nodes. A failure of the whole check, for example with no address
     * to reach the cluster on, leaves the cluster as unwatched as when every node fails.
     */
    private CertificateExpiryReport checkCertificateExpiry(KubernetesCluster kubernetesCluster, KubernetesClusterCertificateWorker worker) {
        try {
            return worker.checkCertificateExpiry();
        } catch (Exception e) {
            logger.warn("Unable to check the certificate expiry of Kubernetes cluster {}", kubernetesCluster, e);
            CertificateExpiryReport report = new CertificateExpiryReport();
            report.addUncheckedNode("all control nodes");
            return report;
        }
    }

    private String getLeafCertificateAdvice(CertificateExpiryReport report, boolean autoRenew, boolean allNodesChecked, int autoRenewDays) {
        CertificateExpiry firstLeaf = report.getFirstLeafExpiry();
        if (firstLeaf != null && firstLeaf.isExternallyManaged()) {
            return "It is externally managed, so it has to be renewed outside CloudStack.";
        } else if (autoRenew && !allNodesChecked) {
            return String.format("Automatic renewal is on hold until control nodes %s can be checked; fix their access or run rotateKubernetesClusterCertificates.",
                    report.getUncheckedNodes());
        } else if (autoRenew) {
            return String.format("They are renewed automatically %d days before they expire while the cluster is Running, or run rotateKubernetesClusterCertificates.",
                    autoRenewDays);
        }
        return "Run rotateKubernetesClusterCertificates to renew them.";
    }

    private void alertOnCertificateExpiries(KubernetesCluster kubernetesCluster, KubernetesClusterCertificateWorker worker,
            CertificateExpiryReport report, Date now, String leafAdvice) {
        List<Integer> thresholds = KubernetesClusterCertificateUtil.parseAlertThresholds(KubernetesClusterCertificateExpiryAlertDays.value());
        alertOnCertificateExpiry(kubernetesCluster, worker, report.getFirstLeafExpiry(), thresholds, KubernetesClusterCertificateWorker.CERTIFICATE_ALERT_DETAIL, now,
                "control plane certificate", leafAdvice);
        alertOnCertificateExpiry(kubernetesCluster, worker, report.getUserKubeConfigExpiry(), thresholds, KubernetesClusterCertificateWorker.USER_KUBECONFIG_ALERT_DETAIL,
                now, "kubeconfig certificate", "It comes from the operator-supplied /etc/kubernetes/user.conf and must be renewed there.");
        alertOnCertificateExpiry(kubernetesCluster, worker, report.getFirstAuthorityExpiry(), thresholds, KubernetesClusterCertificateWorker.CA_CERTIFICATE_ALERT_DETAIL, now,
                "certificate authority", "CloudStack does not rotate certificate authorities; it has to be done by hand.");
    }

    /**
     * Schedules an automatic rotation once the first renewable leaf certificate is within the renewal period.
     * Externally managed certificates are not counted: kubeadm can't renew them, so they would make every check renew
     * again. A cluster in Alert may have nodes down, so renewing it is left to the operator. Nor is a cluster renewed
     * while a control node can't be reached, as the rotation would renew the reachable nodes and then fail on the
     * others, leaving the cluster in Alert.
     */
    private void renewCertificatesIfDue(KubernetesCluster kubernetesCluster, CertificateExpiryReport report, boolean allNodesChecked,
            int autoRenewDays, Date now) {
        CertificateExpiry firstRenewable = report.getFirstRenewableLeafExpiry();
        if (firstRenewable == null || !KubernetesCluster.State.Running.equals(kubernetesCluster.getState()) ||
                !KubernetesClusterCertificateUtil.isAutoRenewDue(KubernetesClusterCertificateUtil.daysUntil(firstRenewable.getExpires(), now), autoRenewDays)) {
            return;
        }
        Long lastFailure = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.ROTATION_FAILED_DETAIL);
        if (!allNodesChecked) {
            logger.warn("Not renewing the certificates of Kubernetes cluster {} automatically while control nodes {} can't be reached",
                    kubernetesCluster, report.getUncheckedNodes());
            return;
        }
        if (lastFailure != null && now.getTime() - lastFailure < CERTIFICATE_AUTO_RENEW_RETRY_BACKOFF_MS) {
            logger.info("Not renewing the certificates of Kubernetes cluster {} automatically, the last rotation failed less than {} hours ago",
                    kubernetesCluster, TimeUnit.MILLISECONDS.toHours(CERTIFICATE_AUTO_RENEW_RETRY_BACKOFF_MS));
            return;
        }
        logger.info("Renewing the certificates of Kubernetes cluster {} automatically, {} expires on {}", kubernetesCluster, firstRenewable.getName(), firstRenewable.getExpires());
        scheduleAutomaticRotation(kubernetesCluster);
    }

    /**
     * Runs the rotation on its own thread, so a renewal that takes minutes holds up neither the expiry checks of the
     * other clusters nor the scanner lock. The state transition keeps a second rotation of the same cluster out, and a
     * renewal still waiting for a thread is not queued again by a later scan.
     */
    protected void scheduleAutomaticRotation(KubernetesCluster kubernetesCluster) {
        if (_certificateRotationExecutor == null) {
            runAutomaticRotation(kubernetesCluster);
            return;
        }
        if (!queuedCertificateRotations.add(kubernetesCluster.getId())) {
            return;
        }
        final long queuedAt = System.currentTimeMillis();
        final Long queuedVersionId = kubernetesCluster.getKubernetesVersionId();
        try {
            _certificateRotationExecutor.execute(new ManagedContextRunnable() {
                @Override
                protected void runInContext() {
                    try {
                        runQueuedAutomaticRotation(kubernetesCluster.getId(), queuedAt, queuedVersionId);
                    } finally {
                        queuedCertificateRotations.remove(kubernetesCluster.getId());
                    }
                }
            });
        } catch (RejectedExecutionException e) {
            queuedCertificateRotations.remove(kubernetesCluster.getId());
            logger.warn("Unable to queue the automatic certificate renewal of Kubernetes cluster {}", kubernetesCluster, e);
        }
    }

    /** The cluster may have changed while the renewal waited for a thread, e.g. been renewed through the API. */
    protected void runQueuedAutomaticRotation(long kubernetesClusterId, long queuedAt, Long queuedVersionId) {
        KubernetesClusterVO kubernetesCluster = kubernetesClusterDao.findById(kubernetesClusterId);
        if (kubernetesCluster == null || !KubernetesCluster.State.Running.equals(kubernetesCluster.getState())) {
            logger.info("Skipping the queued automatic certificate renewal of Kubernetes cluster {}, it is no longer Running", kubernetesClusterId);
            return;
        }
        if (!Objects.equals(queuedVersionId, kubernetesCluster.getKubernetesVersionId())) {
            logger.info("Skipping the queued automatic certificate renewal of Kubernetes cluster {}, it was upgraded meanwhile", kubernetesCluster);
            return;
        }
        Long lastSuccess = getLongDetail(kubernetesClusterId, KubernetesClusterCertificateWorker.ROTATION_SUCCEEDED_DETAIL);
        Long lastFailure = getLongDetail(kubernetesClusterId, KubernetesClusterCertificateWorker.ROTATION_FAILED_DETAIL);
        if ((lastSuccess != null && lastSuccess >= queuedAt) || (lastFailure != null && lastFailure >= queuedAt)) {
            logger.info("Skipping the queued automatic certificate renewal of Kubernetes cluster {}, it was rotated meanwhile", kubernetesCluster);
            return;
        }
        runAutomaticRotation(kubernetesCluster);
    }

    protected void runAutomaticRotation(KubernetesCluster kubernetesCluster) {
        KubernetesClusterCertificateWorker rotationWorker = createCertificateWorker(kubernetesCluster);
        rotationWorker.setAutomatic(true);
        try {
            rotationWorker.rotateCertificates();
        } catch (Exception e) {
            logger.warn("Automatic certificate renewal of Kubernetes cluster {} failed", kubernetesCluster, e);
        }
    }

    /** Alerts, at most once a day, when the expiry of no control node could be checked, so expiry can't go unnoticed */
    protected void alertOnFailedCertificateCheck(KubernetesCluster kubernetesCluster, KubernetesClusterCertificateWorker worker,
                                                 CertificateExpiryReport report, Date now) {
        if (report.getUncheckedNodes().isEmpty()) {
            return;
        }
        Long lastAlert = getLongDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.CERTIFICATE_CHECK_FAILED_ALERT_DETAIL);
        if (lastAlert != null && now.getTime() - lastAlert < TimeUnit.DAYS.toMillis(1)) {
            return;
        }
        String subject = String.format("Unable to check the certificate expiry of Kubernetes cluster %s", kubernetesCluster.getName());
        worker.sendAlert(subject, String.format("%s: none of its control nodes %s could be checked over SSH. Its certificates are not watched " +
                "or renewed automatically until they can.", subject, report.getUncheckedNodes()));
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), KubernetesClusterCertificateWorker.CERTIFICATE_CHECK_FAILED_ALERT_DETAIL,
                String.valueOf(now.getTime()), false);
    }

    protected void alertOnCertificateExpiry(KubernetesCluster kubernetesCluster, KubernetesClusterCertificateWorker worker, CertificateExpiry expiry,
                                            List<Integer> thresholds, String alertDetail, Date now, String what, String advice) {
        if (expiry == null) {
            return;
        }
        long daysLeft = KubernetesClusterCertificateUtil.daysUntil(expiry.getExpires(), now);
        KubernetesClusterDetailsVO alertState = kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), alertDetail);
        Integer lastAlerted = KubernetesClusterCertificateUtil.getLastAlertedThreshold(alertState == null ? null : alertState.getValue(), expiry.getExpires());
        Integer threshold = KubernetesClusterCertificateUtil.getThresholdToAlert(daysLeft, thresholds, lastAlerted);
        if (threshold == null) {
            return;
        }
        String subject = daysLeft < 0 ?
                String.format("A %s of Kubernetes cluster %s has expired", what, kubernetesCluster.getName()) :
                String.format("A %s of Kubernetes cluster %s expires in %d days", what, kubernetesCluster.getName(), daysLeft);
        String body = String.format("%s: %s expires on %s. %s", subject, expiry.getName(), expiry.getExpires(), advice);
        worker.sendAlert(subject, body);
        worker.recordEvent(KubernetesClusterEventTypes.EVENT_KUBERNETES_CLUSTER_CERTIFICATES_EXPIRY, EventVO.LEVEL_WARN, body);
        kubernetesClusterDetailsDao.addDetail(kubernetesCluster.getId(), alertDetail,
                KubernetesClusterCertificateUtil.buildAlertState(expiry.getExpires(), threshold), false);
    }

    private boolean hasOutOfServiceTaintedNodes(KubernetesCluster kubernetesCluster) {
        return kubernetesClusterDetailsDao.findDetail(kubernetesCluster.getId(), KubernetesClusterNodeTaintWorker.OUT_OF_SERVICE_TAINTED_VMS) != null;
    }

    private void syncNodeOutOfServiceTaints(KubernetesCluster kubernetesCluster) {
        try {
            KubernetesClusterNodeTaintWorker taintWorker = new KubernetesClusterNodeTaintWorker(kubernetesCluster, this);
            taintWorker = ComponentContext.inject(taintWorker);
            taintWorker.syncOutOfServiceTaints(KubernetesClusterNodeOutOfServiceTaintEnabled.value());
        } catch (Exception e) {
            logger.warn("Failed to sync out-of-service node taints on Kubernetes cluster: {}", kubernetesCluster, e);
        }
    }

    /**
     * Reads the cluster again, before its VMs are changed. An operation that ended since the cluster was read has
     * moved it on, and none can start in Scaling, so a cluster still in that state with no job is orphaned.
     *
     * @return the cluster, or null when it is no longer orphaned in the given state
     */
    private KubernetesClusterVO findStillOrphanedCluster(long clusterId, KubernetesCluster.State state) {
        KubernetesClusterVO current = kubernetesClusterDao.findById(clusterId);
        if (current == null || !state.equals(current.getState()) || hasPendingJob(current)) {
            return null;
        }
        return current;
    }

    /**
     * Removes the workers that an interrupted scale-up added. A scale-up removes them itself when it fails, but not
     * when the management server running it stopped.
     */
    private KubernetesClusterScaleWorker.InterruptedScaleUpCleanup removeWorkersOfInterruptedScaleUp(KubernetesClusterVO cluster) {
        try {
            return createScaleWorker(cluster).removeWorkersOfInterruptedScaleUp();
        } catch (Exception e) {
            logger.warn("Unable to remove the workers of an interrupted scale-up of Kubernetes cluster {}", cluster, e);
            return KubernetesClusterScaleWorker.InterruptedScaleUpCleanup.LEFT_OVER;
        }
    }

    /**
     * Moves the cluster to Alert when its failed operation returned it to Running but left workers behind, as they
     * still need attention.
     */
    private void markLeftOverWorkersAsFault(KubernetesClusterVO cluster, KubernetesCluster.State failedState) throws NoTransitionException {
        if (KubernetesCluster.State.Running.equals(_stateMachine.getNextState(failedState, KubernetesCluster.Event.OperationFailed))) {
            _stateMachine.transitTo(cluster, KubernetesCluster.Event.FaultsDetected, null, kubernetesClusterDao);
        }
    }

    protected KubernetesClusterScaleWorker createScaleWorker(KubernetesCluster cluster) {
        return ComponentContext.inject(new KubernetesClusterScaleWorker(cluster, this));
    }

    // checks if Kubernetes cluster is in desired state
    private boolean isClusterVMsInDesiredState(KubernetesCluster kubernetesCluster, VirtualMachine.State state) {
        List<KubernetesClusterVmMapVO> clusterVMs = kubernetesClusterVmMapDao.listByClusterId(kubernetesCluster.getId());

        // check cluster is running at desired capacity include control nodes as well
        if (clusterVMs.size() < kubernetesCluster.getTotalNodeCount()) {
            if (logger.isDebugEnabled()) {
                logger.debug("Found only {} VMs in the Kubernetes cluster {} while expected {} VMs to be in state: {}",
                        clusterVMs.size(), kubernetesCluster, kubernetesCluster.getTotalNodeCount(), state.toString());
            }
            return false;
        }
        // check if all the VM's are in same state
        for (KubernetesClusterVmMapVO clusterVm : clusterVMs) {
            VMInstanceVO vm = vmInstanceDao.findByIdIncludingRemoved(clusterVm.getVmId());
            if (vm.getState() != state) {
                if (logger.isDebugEnabled()) {
                    logger.debug("Found VM: {} in the Kubernetes cluster {} in state: {} while " +
                            "expected to be in state: {}. So moving the cluster to Alert state for reconciliation",
                            vm, kubernetesCluster, vm.getState().toString(), state.toString());
                }
                return false;
            }
        }

        return true;
    }

    /**
     * The certificate scanner is separate from the status scanner, as the SSH checks of many clusters take a while
     * and must not hold up its 30s passes.
     */
    @Override
    public boolean start() {
        createNetworkOfferingForKubernetes(DEFAULT_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME,
                DEFAULT_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT, null, false);

        createNetworkOfferingForKubernetes(DEFAULT_NSX_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME,
                DEFAULT_NSX_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT, Network.Provider.Nsx, false);

        createNetworkOfferingForKubernetes(DEFAULT_NSX_VPC_TIER_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME,
                DEFAULT_NSX_VPC_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT , Network.Provider.Nsx, true);

        createNetworkOfferingForKubernetes(DEFAULT_NETRIS_VPC_TIER_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_NAME,
                DEFAULT_NETRIS_VPC_NETWORK_OFFERING_FOR_KUBERNETES_SERVICE_DISPLAY_TEXT , Network.Provider.Netris, true);

        Role projectKubernetesAccountRole = getProjectKubernetesAccountRole();
        try {
            Transaction.execute(new TransactionCallbackNoReturn() {
                @Override
                public void doInTransactionWithoutResult(TransactionStatus status) {
                    addMissingProjectKubernetesAccountRolePermissions(projectKubernetesAccountRole);
                }
            });
        } catch (RuntimeException e) {
            logger.warn("Unable to add missing APIs to role for Kubernetes service account in projects: {}", projectKubernetesAccountRole, e);
        }

        _gcExecutor.scheduleWithFixedDelay(new KubernetesClusterGarbageCollector(), 300, 300, TimeUnit.SECONDS);
        _stateScanner.scheduleWithFixedDelay(new KubernetesClusterStatusScanner(), 300, 30, TimeUnit.SECONDS);
        _stateScanner.schedule(new KubernetesClusterMigrationRunner(), 0, TimeUnit.SECONDS);
        _certificateScanner.scheduleWithFixedDelay(new KubernetesClusterCertificateScanner(), 600, CERTIFICATE_SCANNER_INTERVAL_SECONDS, TimeUnit.SECONDS);

        return true;
    }

    /**
     * Running rotations are left to finish; one cut short is recovered by the scanner after a restart. Renewals still
     * waiting for a thread must not start now; they are scheduled again after the restart. The rotation executor is
     * shut down before its queue is cleared, as a scanner pass still running may queue a renewal until then.
     */
    @Override
    public boolean stop() {
        if (_certificateScanner != null) {
            _certificateScanner.shutdown();
        }
        if (_certificateRotationExecutor != null) {
            _certificateRotationExecutor.shutdown();
            if (_certificateRotationExecutor instanceof ThreadPoolExecutor) {
                ((ThreadPoolExecutor) _certificateRotationExecutor).getQueue().clear();
            }
            queuedCertificateRotations.clear();
        }
        return super.stop();
    }

    private void createNetworkOfferingForKubernetes(String offeringName, String offeringDesc, Network.Provider extNetProvider, boolean forVpc) {
        final Map<Network.Service, Network.Provider> defaultKubernetesServiceNetworkOfferingProviders = new HashMap<Service, Network.Provider>();
        Network.Provider provider = forVpc ? Network.Provider.VPCVirtualRouter : Network.Provider.VirtualRouter;
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.Dhcp, provider);
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.Dns, provider);
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.UserData, provider);
        if (forVpc) {
            defaultKubernetesServiceNetworkOfferingProviders.put(Service.NetworkACL, Objects.requireNonNullElse(extNetProvider, provider));
        } else {
            defaultKubernetesServiceNetworkOfferingProviders.put(Service.Firewall, Objects.requireNonNullElse(extNetProvider, provider));
        }
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.Lb, Objects.requireNonNullElse(extNetProvider, provider));
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.SourceNat, Objects.requireNonNullElse(extNetProvider, provider));
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.StaticNat, Objects.requireNonNullElse(extNetProvider, provider));
        defaultKubernetesServiceNetworkOfferingProviders.put(Service.PortForwarding, Objects.requireNonNullElse(extNetProvider, provider));

        if (Objects.isNull(extNetProvider)) {
            defaultKubernetesServiceNetworkOfferingProviders.put(Service.Gateway, Network.Provider.VirtualRouter);
            defaultKubernetesServiceNetworkOfferingProviders.put(Service.Vpn, Network.Provider.VirtualRouter);
        }

        NetworkOfferingVO defaultKubernetesServiceNetworkOffering =
                new NetworkOfferingVO(offeringName,
                        offeringDesc, Networks.TrafficType.Guest,
                        false, false, null, null, true,
                        NetworkOffering.Availability.Required, null, Network.GuestType.Isolated, true,
                        true, false, false, false, false,
                        false, false, false, true, true, false,
                        forVpc, true, false, false);
        if (Objects.nonNull(extNetProvider)) {
            defaultKubernetesServiceNetworkOffering.setNetworkMode(NetworkOffering.NetworkMode.NATTED);
        }
        defaultKubernetesServiceNetworkOffering.setSupportsVmAutoScaling(true);
        defaultKubernetesServiceNetworkOffering.setState(NetworkOffering.State.Enabled);
        defaultKubernetesServiceNetworkOffering = networkOfferingDao.persistDefaultNetworkOffering(defaultKubernetesServiceNetworkOffering);

        for (Service service : defaultKubernetesServiceNetworkOfferingProviders.keySet()) {
            NetworkOfferingServiceMapVO offService =
                    new NetworkOfferingServiceMapVO(defaultKubernetesServiceNetworkOffering.getId(), service,
                            defaultKubernetesServiceNetworkOfferingProviders.get(service));
            networkOfferingServiceMapDao.persist(offService);
            logger.trace("Added service for the network offering: {}", offService);
        }
    }

    @Override
    public boolean isDirectAccess(Network network) {
        return Network.GuestType.Shared.equals(network.getGuestType()) || routedIpv4Manager.isRoutedNetwork(network);
    }

    @Override
    public boolean configure(String name, Map<String, Object> params) throws ConfigurationException {
        _name = name;
        _configParams = params;
        _gcExecutor = Executors.newScheduledThreadPool(1, new NamedThreadFactory("Kubernetes-Cluster-Scavenger"));
        _stateScanner = Executors.newScheduledThreadPool(1, new NamedThreadFactory("Kubernetes-Cluster-State-Scanner"));
        _certificateScanner = Executors.newScheduledThreadPool(1, new NamedThreadFactory("Kubernetes-Cluster-Certificate-Scanner"));
        _certificateRotationExecutor = Executors.newFixedThreadPool(CERTIFICATE_ROTATION_THREADS, new NamedThreadFactory("Kubernetes-Cluster-Certificate-Rotation"));

        return true;
    }

    @Override
    public String getConfigComponentName() {
        return KubernetesClusterService.class.getSimpleName();
    }

    @Override
    public ConfigKey<?>[] getConfigKeys() {
        return new ConfigKey<?>[] {
            KubernetesServiceEnabled,
            KubernetesClusterVmMapChecker.KubernetesClusterVmMapCheckEnabled,
            KubernetesClusterNetworkOffering,
            KubernetesClusterStartTimeout,
            KubernetesClusterScaleTimeout,
            KubernetesClusterUpgradeTimeout,
            KubernetesClusterUpgradeRetries,
            KubernetesClusterNodeDrainTimeout,
            KubernetesClusterAddNodeTimeout,
            KubernetesClusterRemoveNodeTimeout,
            KubernetesClusterUpdateNodeTimeout,
            KubernetesClusterExperimentalFeaturesEnabled,
            KubernetesMaxClusterSize,
            KubernetesControlNodeInstallAttemptWait,
            KubernetesControlNodeInstallReattempts,
            KubernetesWorkerNodeInstallAttemptWait,
            KubernetesWorkerNodeInstallReattempts,
            KubernetesEtcdNodeStartPort,
            KubernetesClusterCertificateCheckInterval,
            KubernetesClusterCertificateExpiryAlertDays,
            KubernetesClusterCertificateAutoRenewEnabled,
            KubernetesClusterCertificateAutoRenewDays,
            KubernetesClusterCertificateRotationTimeout,
            KubernetesClusterNodeOutOfServiceTaintEnabled,
            KubernetesClusterDefaultAntiAffinityEnabled,
            KubernetesClusterExternalCloudProviderEnabled,
            KubernetesClusterImagesFromRegistry,
            KubernetesClusterUserKubeConfigEnabled,
            KubernetesClusterUserKubeConfigValidity
        };
    }
}
